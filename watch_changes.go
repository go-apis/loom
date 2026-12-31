package loom

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// changePoll finds what no wake told of: a lost notify, or a write by
	// another instance when this client has no LISTEN session (it was not
	// started, or its store is SQLite).
	changePoll = 2 * time.Second
	changePage = 500
)

// ChangeFilter picks the events that WatchChanges tells about. An event
// matches when every field that is set holds its value; an empty field is
// no filter.
type ChangeFilter struct {
	Types          []string
	AggregateTypes []string
	AggregateIDs   []uuid.UUID
	Namespaces     []string
}

// Change is what the log records about one committed event, without its
// payload: load the aggregate or read model for the data.
type Change struct {
	GlobalSeq     int64     `json:"global_seq"`
	Namespace     string    `json:"namespace"`
	AggregateType string    `json:"aggregate_type"`
	AggregateID   uuid.UUID `json:"aggregate_id"`
	Version       int       `json:"version"`
	Type          string    `json:"type"`
	At            time.Time `json:"at"`
	Meta          Metadata  `json:"meta"`
}

// WatchChanges is Watch with a filter: the channel receives each matching
// event that commits after WatchChanges returns, by any instance, once and in
// log order. Dispatches that append nothing, fail, or append only other
// events send nothing.
//
// Changes are read back from the log, so a lost notify delays them by a poll
// and a slow receiver holds up its own channel alone. An event that is
// deleted before it is read is not sent. The channel closes when ctx ends or
// the client closes. To resume after that, read on from the last GlobalSeq
// with QueryLog.
func (c *Client) WatchChanges(ctx context.Context, filter ChangeFilter) (changes <-chan Change, err error) {
	c.asOwned(ctx, func(ctx context.Context) { changes, err = c.watchChanges(ctx, filter) })
	return changes, err
}

func (c *Client) watchChanges(ctx context.Context, filter ChangeFilter) (<-chan Change, error) {
	ctx, leave, err := c.enter(ctx, "watch changes")
	if err != nil {
		return nil, err
	}
	ctx, end := c.untilClose(ctx)
	// Registered before the head is read: a commit in between leaves a wake.
	wake, unwatch := c.watchLog()
	stop := func() {
		unwatch()
		end()
		leave()
	}
	cursor, err := c.maxLogSeq(ctx)
	if err != nil {
		stop()
		return nil, err
	}
	where, args := c.changeWhere(filter)
	out := make(chan Change)
	go func() {
		defer stop()
		defer close(out)
		poll := time.NewTicker(changePoll)
		defer poll.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake:
			case <-poll.C:
			}
			next, err := c.sendChanges(ctx, out, cursor, where, args)
			cursor = next
			if err != nil && ctx.Err() == nil {
				c.log.WarnContext(ctx, "watch changes: log read failed, trying again", "error", err)
			}
		}
	}()
	return out, nil
}

// sendChanges sends the matching events after cursor and returns the
// position it got to, also on an error. Every event up to the head it reads
// is visible: appends commit in log order (appendEvents).
func (c *Client) sendChanges(ctx context.Context, out chan<- Change, cursor int64, where string, args []any) (int64, error) {
	head, err := c.maxLogSeq(ctx)
	if err != nil {
		return cursor, err
	}
	for cursor < head {
		page, err := c.readChanges(ctx, cursor, head, where, args)
		if err != nil {
			return cursor, err
		}
		for _, change := range page {
			select {
			case out <- change:
				cursor = change.GlobalSeq
			case <-ctx.Done():
				return cursor, ctx.Err()
			}
		}
		if len(page) < changePage {
			cursor = head
		}
	}
	return cursor, nil
}

// changeWhere compiles filter to predicates and their arguments, numbered
// after the three that readChanges binds itself.
func (c *Client) changeWhere(filter ChangeFilter) (string, []any) {
	var where strings.Builder
	var args []any
	in := func(col string, values []string) {
		if len(values) == 0 {
			return
		}
		match, arg := c.typeIn(col, 4+len(args), values)
		where.WriteString(" AND " + match)
		args = append(args, arg)
	}
	in("type", filter.Types)
	in("aggregate_type", filter.AggregateTypes)
	in("namespace", filter.Namespaces)
	ids := make([]string, len(filter.AggregateIDs))
	for i, id := range filter.AggregateIDs {
		ids[i] = id.String()
	}
	idCol := "aggregate_id"
	if c.pool != nil {
		idCol = "aggregate_id::text"
	}
	in(idCol, ids)
	return where.String(), args
}

func (c *Client) readChanges(ctx context.Context, after, head int64, where string, args []any) ([]Change, error) {
	rows, err := c.db.Query(ctx, fmt.Sprintf(`
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, at, correlation_id, causation_id, actor
		FROM loom_events
		WHERE service=$1 AND global_seq > $2 AND global_seq <= $3%s
		ORDER BY global_seq ASC
		LIMIT %d`, where, changePage),
		append([]any{c.reg.Service, after, head}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Change
	for rows.Next() {
		var e Change
		if err := rows.Scan(&e.GlobalSeq, &e.Namespace, &e.AggregateType, &e.AggregateID, &e.Version, &e.Type, &e.At,
			&e.Meta.CorrelationID, &e.Meta.CausationID, &e.Meta.Actor); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
