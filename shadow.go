package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ShadowOptions selects one namespace and one opted-in projection.
// SampleLimit defaults to 8 (maximum 128). MaxEvents defaults to 10,000.
type ShadowOptions struct {
	Namespace, Projection  string
	SampleLimit, MaxEvents int
}

// ShadowSample locates a candidate row by its first contributing event.
// Kind is changed, candidate_only or failed. No row keys or values are exposed.
type ShadowSample struct {
	First int64  `json:"first"`
	Kind  string `json:"kind"`
}

// ShadowReport describes a single committed snapshot. Lag is measured in
// global sequence positions. Failed counts rows whose candidate fold failed.
type ShadowReport struct {
	Checkpoint    int64          `json:"checkpoint"`
	Head          int64          `json:"head"`
	Lag           int64          `json:"lag"`
	Events        int            `json:"events"`
	Matched       int            `json:"matched"`
	Changed       int            `json:"changed"`
	CandidateOnly int            `json:"candidate_only"`
	LiveOnly      int64          `json:"live_only"`
	Failed        int            `json:"failed"`
	Samples       []ShadowSample `json:"samples"`
}

type shadowEntity struct {
	id     uuid.UUID
	first  int64
	state  EntityState
	failed bool
}

var errShadowRead = errors.New("loom: shadow snapshot, history or state unavailable")

// EvaluateShadow replays subscribed events through the alternative fold at
// the durable projection checkpoint, then compares with the stored live rows.
// An error invalidates the entire report. Candidate failures are row findings.
func (c *Client) EvaluateShadow(ctx context.Context, o ShadowOptions) (report ShadowReport, err error) {
	if strings.TrimSpace(o.Namespace) == "" || o.Projection == "" || o.SampleLimit < 0 || o.SampleLimit > 128 || o.MaxEvents < 0 {
		return report, errors.New("loom: invalid shadow scope or bounds")
	}
	if o.SampleLimit == 0 {
		o.SampleLimit = 8
	}
	if o.MaxEvents == 0 {
		o.MaxEvents = 10000
	}
	p, err := c.localEntityProjection(o.Projection)
	if err != nil {
		return report, err
	}
	if p.ShadowFold == nil {
		return report, errors.New("loom: projection has no shadow fold")
	}
	// Codecs, key selectors and state factories can panic with private values.
	defer func() {
		if recover() != nil {
			err = errShadowRead
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		if err != nil {
			report = ShadowReport{}
		}
	}()
	tx, err := c.beginHistory(ctx)
	if err != nil {
		return report, errShadowRead
	}
	defer tx.Rollback(ctx)
	report.Checkpoint, err = checkpoint(ctx, tx, c.reg.Service, "projection:"+p.Name)
	if err != nil {
		return report, errShadowRead
	}
	if err = tx.QueryRow(ctx, "SELECT coalesce(max(global_seq),0) FROM loom_events WHERE service=$1", c.reg.Service).Scan(&report.Head); err != nil {
		return report, errShadowRead
	}
	report.Lag = max(0, report.Head-report.Checkpoint)
	if err = c.checkProjectionHistory(ctx, tx, o.Namespace, p, report.Checkpoint); err != nil {
		return report, errShadowRead
	}
	reader := c.historyReader()
	rows, err := reader.replayShadow(ctx, tx, p, o, &report)
	if err != nil {
		return report, err
	}
	err = c.compareShadow(ctx, tx, reader, p, o, rows, &report)
	return report, err
}

func (r *Client) replayShadow(ctx context.Context, tx Tx, p *ProjectionDef, o ShadowOptions, report *ShadowReport) ([]*shadowEntity, error) {
	match, types := r.typeIn("type", 5, p.Events)
	query := `SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at,
		correlation_id, causation_id, actor, ` + eventPayloadSQL + `
		FROM loom_events WHERE service=$1 AND namespace=$2
		AND global_seq>$3 AND global_seq<=$4 AND ` + match + ` ORDER BY global_seq LIMIT $6`
	byID := make(map[uuid.UUID]*shadowEntity)
	var ordered []*shadowEntity
	var after int64
	for after < report.Checkpoint {
		// Read at most one beyond the budget to distinguish an exact fit.
		limit := min(replayBatch-1, o.MaxEvents-report.Events) + 1
		events, err := r.queryEvents(ctx, tx, query, r.reg.Service, o.Namespace, after, report.Checkpoint, types, limit)
		if err != nil {
			return nil, errShadowRead
		}
		if len(events) > o.MaxEvents-report.Events {
			return nil, errors.New("loom: shadow replay exceeds event budget")
		}
		for _, raw := range events {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			event, err := r.decodeEvent(ctx, raw)
			if err != nil {
				return nil, errShadowRead
			}
			after = event.GlobalSeq
			id := p.EntityID(event)
			row := byID[id]
			if row == nil {
				row = &shadowEntity{id: id, first: after, state: p.NewState()}
				byID[id] = row
				ordered = append(ordered, row)
			}
			if !row.failed {
				row.failed = !applyShadow(p, row.state, event)
			}
			report.Events++
		}
		if len(events) < limit {
			break
		}
	}
	return ordered, nil
}

func (c *Client) compareShadow(ctx context.Context, tx Tx, reader *Client, p *ProjectionDef, o ShadowOptions, ordered []*shadowEntity, report *ShadowReport) error {
	// Count live-only rows without retaining their identifiers. Each distinct
	// replay key found in the snapshot accounts for exactly one live row.
	args := []any{c.reg.Service, o.Namespace}
	countSQL := "SELECT count(*) FROM loom_entities WHERE service=$1 AND namespace=$2 AND entity_type=$3"
	rowSQL := "SELECT data, updated_at FROM loom_entities WHERE service=$1 AND namespace=$2 AND entity_type=$3 AND id=$4"
	if table := c.tables[p.Entity]; table != nil {
		countSQL = "SELECT count(*) FROM " + quoteIdent(table.def.Name) + " WHERE service=$1 AND namespace=$2"
		rowSQL = table.selectDoc
	} else {
		args = append(args, p.Entity)
	}
	if err := tx.QueryRow(ctx, countSQL, args...).Scan(&report.LiveOnly); err != nil {
		return errShadowRead
	}
	report.Samples = []ShadowSample{}
	for _, row := range ordered {
		var data []byte
		var updated time.Time
		into := []any{&data, &updated}
		if c.tables[p.Entity] != nil { // no @pii, so nobody asks when
			into = into[:1]
		}
		err := tx.QueryRow(ctx, rowSQL, append(args, row.id)...).Scan(into...)
		exists := err == nil
		if exists {
			report.LiveOnly--
		} else if !errors.Is(err, ErrNoRows) {
			return errShadowRead
		}
		var kind string
		switch {
		case row.failed:
			report.Failed++
			kind = "failed"
		case !exists:
			report.CandidateOnly++
			kind = "candidate_only"
		default:
			data, err = reader.decryptFields(ctx, tx, o.Namespace, row.id, data, p.PII, sealedWhen{at: updated})
			if err != nil {
				return errShadowRead
			}
			live := p.NewState()
			if json.Unmarshal(data, live) != nil {
				return errShadowRead
			}
			want, err := replayDocument(live)
			if err != nil {
				return errShadowRead
			}
			got, err := replayDocument(row.state)
			if err != nil {
				return errShadowRead
			}
			if bytes.Equal(want, got) {
				report.Matched++
				continue
			}
			report.Changed++
			kind = "changed"
		}
		if len(report.Samples) < o.SampleLimit {
			report.Samples = append(report.Samples, ShadowSample{row.first, kind})
		}
	}
	return nil
}

// Discard a partially mutated row after a fold error or panic.
func applyShadow(p *ProjectionDef, state EntityState, event *Event) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return p.ShadowFold(state, event) == nil
}
