package loom

import (
	"context"
	"fmt"
)

// loopAdoptBatch is how many streams one read of AdoptLoop covers.
const loopAdoptBatch = 500

// loopNeverLooked holds for a loom_loop_due row that only Client.Wait wrote:
// no event was noted on it and no look has settled it.
const loopNeverLooked = `loom_loop_due.event_at IS NULL AND loom_loop_due.event_observed_at IS NULL`

// AdoptLoop gives a first look to every instance of a @loop aggregate that
// has had none, without an event for it. An instance gets its looks from its
// first event, so those with events from before the aggregate was marked
// @loop stay idle until this is run. It answers how many it made due; the
// loop runner then makes the looks, each told of pending input
// (Looking.Event), as for a new instance.
//
// Run it after Migrate, once no build without the @loop is appending: such a
// build notes no look for the instances it creates. It may be run again at
// any time, by several clients at once, and after an error it carries on
// where it is needed. An instance that already has its looks keeps its
// waits, its next look and its failures, and one whose loop said LookDone is
// left alone unless a build without the @loop has appended to it since.
// Loops that ended before loom recorded that (loom_loop_ended) cannot be told
// from idle streams, and are looked at once more.
func (c *Client) AdoptLoop(ctx context.Context, aggregate string) (int, error) {
	ctx, leave, err := c.enter(ctx, "adopt loop")
	if err != nil {
		return 0, err
	}
	defer leave()
	if c.looping(aggregate) == nil {
		return 0, fmt.Errorf("loom: %s declares no @loop: there are no looks to give it", aggregate)
	}
	var after *loopInstance
	adopted := 0
	for {
		streams, idle, err := c.idleStreams(ctx, aggregate, after)
		if err != nil {
			return adopted, err
		}
		// One transaction each: a batch would hold rows that a look's
		// settlement or a dispatch takes in another order.
		for _, in := range idle {
			n, err := c.adoptStream(ctx, in)
			if err != nil {
				return adopted, err
			}
			adopted += n
		}
		if len(streams) < loopAdoptBatch {
			return adopted, nil
		}
		after = &streams[len(streams)-1]
	}
}

// idleStreams reads the next batch of an aggregate's streams, in order, and
// which of them have never had a look due.
func (c *Client) idleStreams(ctx context.Context, aggregate string, after *loopInstance) (streams, idle []loopInstance, err error) {
	args := []any{c.reg.Service, aggregate, loopAdoptBatch}
	from := ""
	if after != nil {
		from = ` AND (namespace, aggregate_id) > ($4, $5)`
		args = append(args, after.namespace, after.id)
	}
	rows, err := c.db.Query(ctx, `
		SELECT s.namespace, s.aggregate_id,
		       s.version > COALESCE(e.version, -1) AND (loom_loop_due.service IS NULL OR (`+loopNeverLooked+`))
		FROM (
			SELECT namespace, aggregate_id, max(version) AS version FROM loom_events
			WHERE service=$1 AND aggregate_type=$2`+from+`
			GROUP BY namespace, aggregate_id ORDER BY namespace, aggregate_id LIMIT $3
		) s
		LEFT JOIN loom_loop_due ON loom_loop_due.service=$1 AND loom_loop_due.aggregate_type=$2
			AND loom_loop_due.namespace=s.namespace AND loom_loop_due.aggregate_id=s.aggregate_id
		LEFT JOIN loom_loop_ended e ON e.service=$1 AND e.aggregate_type=$2
			AND e.namespace=s.namespace AND e.aggregate_id=s.aggregate_id
		ORDER BY s.namespace, s.aggregate_id`, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		in := loopInstance{aggregate: aggregate}
		var never bool
		if err := rows.Scan(&in.namespace, &in.id, &never); err != nil {
			return nil, nil, err
		}
		streams = append(streams, in)
		if never {
			idle = append(idle, in)
		}
	}
	return streams, idle, rows.Err()
}

// adoptStream makes one stream's first look due, as its first event would
// have. An event, a look or a deletion may have come since idleStreams read
// it. The write waits for any other writer of the row, so what it waited for
// is asked after it, in a statement that sees it committed: a look that said
// LookDone meanwhile keeps its loop ended.
func (c *Client) adoptStream(ctx context.Context, in loopInstance) (int, error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `
		INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, event_at, outside_at, event_version, outside_version)
		VALUES ($1,$2,$3,$4, clock_timestamp(), clock_timestamp(), clock_timestamp(), 1, 1)
		ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE
		SET next_look = LEAST(loom_loop_due.next_look, EXCLUDED.next_look), event_at = EXCLUDED.event_at, outside_at = EXCLUDED.outside_at,
		    event_version = EXCLUDED.event_version, outside_version = EXCLUDED.outside_version
		WHERE `+loopNeverLooked,
		c.reg.Service, in.aggregate, in.namespace, in.id)
	if err != nil || tag.RowsAffected() == 0 {
		return 0, err
	}
	var idle bool
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE((SELECT max(version) FROM loom_events WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4), -1)
		     > COALESCE((SELECT version FROM loom_loop_ended WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4), -1)`,
		c.reg.Service, in.aggregate, in.namespace, in.id).Scan(&idle); err != nil || !idle {
		return 0, err
	}
	return 1, tx.Commit(ctx)
}

// noteLoopEnded records that an instance's looks have ended, and at which
// version of its stream. It goes with the delete of the instance's row, which
// otherwise leaves nothing to tell it from a stream that never had a look.
func (c *Client) noteLoopEnded(ctx context.Context, tx Tx, in loopInstance) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_loop_ended (service, aggregate_type, namespace, aggregate_id, version)
		VALUES ($1,$2,$3,$4, COALESCE((SELECT max(version) FROM loom_events WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4), 0))
		ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE SET version = EXCLUDED.version`,
		c.reg.Service, in.aggregate, in.namespace, in.id)
	return err
}
