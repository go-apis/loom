package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ErrStaleProjectionCursor requires discarding local state and starting again.
var ErrStaleProjectionCursor = errors.New("loom: stale projection cursor")

// ProjectionPageRequest selects one enabled scope on this client's service.
// MinSeq waits for the local projection runner's durable checkpoint.
type ProjectionPageRequest struct {
	Projection, Namespace, Cursor string
	Limit                         int
	MinSeq                        int64
}

// ProjectionChange describes the current row at a scope-local revision.
// A deleted row carries its ID and revision only.
type ProjectionChange struct {
	ID       uuid.UUID       `json:"id"`
	Revision int64           `json:"revision"`
	Deleted  bool            `json:"deleted"`
	Data     json.RawMessage `json:"data,omitempty"`
}

// ProjectionPage carries the cursor to persist with its changes.
type ProjectionPage struct {
	Changes []ProjectionChange `json:"changes"`
	Cursor  string             `json:"cursor"`
	More    bool               `json:"more"`
}

type pagePosition struct {
	epoch        string
	after, until int64
}

func parsePagePosition(s string) (p pagePosition, err error) {
	if s == "" {
		return p, nil
	}
	bad := errors.New("loom: invalid projection cursor")
	if len(s) > 80 {
		return p, bad
	}
	fields := strings.Split(s, "/")
	if len(fields) != 4 || fields[0] != "v1" {
		return p, bad
	}
	id, err := uuid.Parse(fields[1])
	if err != nil {
		return p, bad
	}
	p.epoch = id.String()
	p.after, err = strconv.ParseInt(fields[2], 10, 64)
	if err != nil || p.after < 0 {
		return p, bad
	}
	p.until, err = strconv.ParseInt(fields[3], 10, 64)
	if err != nil || p.until < 0 || (p.until != 0 && p.until <= p.after) {
		return p, bad
	}
	return p, nil
}

// ReadProjectionPage returns current documents and deletion markers in revision
// order. More continues the same high-water mark. Poll the final cursor again
// to start the next window. Changes to the same key coalesce. The registry must
// declare a public document projection matching the enabled scope.
func (c *Client) ReadProjectionPage(ctx context.Context, r ProjectionPageRequest) (ProjectionPage, error) {
	return c.projectionPage(ctx, r, false)
}

// ReadTrustedProjectionPage permits a storage operator with a service-only
// registry to read the registered entity. The operator must independently
// verify that the current model is public. Clients with projection declarations
// are subject to the same checks as ReadProjectionPage.
func (c *Client) ReadTrustedProjectionPage(ctx context.Context, r ProjectionPageRequest) (ProjectionPage, error) {
	return c.projectionPage(ctx, r, true)
}

func (c *Client) projectionPage(ctx context.Context, r ProjectionPageRequest, trustRegistration bool) (ProjectionPage, error) {
	if r.Namespace == "" || r.Projection == "" || r.MinSeq < 0 || r.Limit < 0 || r.Limit > MaxPage {
		return ProjectionPage{}, errors.New("loom: invalid projection page request")
	}
	pos, err := parsePagePosition(r.Cursor)
	if err != nil {
		return ProjectionPage{}, err
	}
	var entity string
	if !trustRegistration || len(c.reg.Projections) != 0 {
		entity, err = c.pagingEntity(r.Projection)
		if err != nil {
			return ProjectionPage{}, err
		}
	}
	r.Limit = clampLimit(r.Limit)
	var q querier = c.db
	tr, inTx := ctx.Value(readerKey{}).(txReader)
	if inTx {
		if tr.c != c {
			return ProjectionPage{}, errors.New("loom: transaction belongs to another client")
		}
		q = tr.q
	}
	for {
		page, reached, err := c.readPage(ctx, q, r, pos, entity)
		if err != nil || reached {
			return page, err
		}
		if inTx {
			return ProjectionPage{}, errors.New("loom: projection checkpoint not reached in transaction")
		}
		select {
		case <-ctx.Done():
			return ProjectionPage{}, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (c *Client) readPage(ctx context.Context, q querier, r ProjectionPageRequest, pos pagePosition, entity string) (ProjectionPage, bool, error) {
	hooks := `5=(SELECT count(*) FROM pg_catalog.pg_trigger WHERE tgrelid='loom_entities'::regclass AND tgenabled='A'
	AND tgname IN ('loom_page_'||s.scope||'_ins','loom_page_'||s.scope||'_del','loom_page_'||s.scope||'_upd','loom_page_'||s.scope||'_move','loom_page_'||s.scope||'_trunc'))
	AND 3=(SELECT count(*) FROM pg_catalog.pg_class WHERE oid IN ('loom_entities'::regclass,'loom_page_keys'::regclass,'loom_page_scopes'::regclass) AND relkind='r' AND NOT relhassubclass AND NOT relrowsecurity)`
	if c.pool == nil {
		hooks = `4=(SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name='loom_entities' AND name IN
			('loom_page_'||s.scope||'_ins','loom_page_'||s.scope||'_del','loom_page_'||s.scope||'_upd','loom_page_'||s.scope||'_move'))
		AND NOT EXISTS (SELECT 1 FROM pragma_index_list('loom_entities') WHERE "unique"=1 AND origin<>'pk')`
	}
	// One statement snapshot ties generation, checkpoint, key revisions,
	// deletions and the returned live payloads together on both engines.
	rows, err := q.Query(ctx, `WITH s AS MATERIALIZED (
			SELECT s.*, `+hooks+` AS valid, (cast($9 as text)='' OR s.entity=$9) AS matches,
				coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$7),0) >= $8 AS ready
			FROM loom_page_scopes s WHERE service=$1 AND namespace=$2 AND projection=$3),
		k AS MATERIALIZED (SELECT id,revision FROM loom_page_keys
			WHERE scope=(SELECT scope FROM s WHERE ready AND valid AND matches) AND revision>$4 AND revision<=CASE WHEN cast($5 as bigint)=0 THEN (SELECT revision FROM s) ELSE $5 END
			ORDER BY revision LIMIT $6)
		SELECT s.epoch,s.revision,s.valid,s.ready,s.matches,
			coalesce(k.revision,0),coalesce(cast(k.id as text),''),e.data
		FROM s LEFT JOIN k ON true LEFT JOIN loom_entities e ON e.service=s.service AND e.namespace=s.namespace AND e.entity_type=s.entity AND e.id=k.id
		ORDER BY k.revision`, c.reg.Service, r.Namespace, r.Projection, pos.after, pos.until, r.Limit+1, "projection:"+r.Projection, r.MinSeq, entity)
	if err != nil {
		return ProjectionPage{}, false, err
	}
	defer rows.Close()
	page := ProjectionPage{Changes: []ProjectionChange{}}
	var epoch string
	var head int64
	for rows.Next() {
		var valid, ready, matches bool
		var rev int64
		var id string
		var data []byte
		if err := rows.Scan(&epoch, &head, &valid, &ready, &matches, &rev, &id, &data); err != nil {
			return ProjectionPage{}, false, err
		}
		if !matches {
			return ProjectionPage{}, false, errors.New("loom: registered paging entity differs from the declared projection")
		}
		gen, err := uuid.Parse(epoch)
		if err != nil || !valid {
			return ProjectionPage{}, false, errors.New("loom: invalid paging metadata or triggers; re-enable paging")
		}
		epoch = gen.String()
		if pos.epoch != "" && (pos.epoch != epoch || pos.after > head || pos.until > head) {
			return ProjectionPage{}, false, ErrStaleProjectionCursor
		}
		if !ready {
			return ProjectionPage{}, false, nil
		}
		if rev == 0 {
			continue
		}
		if len(page.Changes) == r.Limit {
			page.More = true
			continue
		}
		key, err := uuid.Parse(id)
		if err != nil {
			return ProjectionPage{}, false, err
		}
		page.Changes = append(page.Changes, ProjectionChange{ID: key, Revision: rev, Deleted: data == nil, Data: data})
	}
	if err := rows.Err(); err != nil {
		return ProjectionPage{}, false, err
	}
	if epoch == "" {
		if pos.epoch != "" {
			return ProjectionPage{}, false, ErrStaleProjectionCursor
		}
		return ProjectionPage{}, false, errors.New("loom: projection paging scope is not enabled")
	}
	until := pos.until
	if until == 0 {
		until = head
	}
	after := until
	if page.More {
		after = page.Changes[len(page.Changes)-1].Revision
	} else {
		until = 0
	}
	page.Cursor = fmt.Sprintf("v1/%s/%d/%d", epoch, after, until)
	return page, true, nil
}
