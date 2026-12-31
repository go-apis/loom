package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Online projection rebuild.
//
// Rebuild (runner_projection.go) empties a read model and resets its checkpoint, so
// readers see an empty, then partially refolded view until the runner
// catches up. RebuildOnline instead folds the whole log into shadow rows
// and switches them in atomically: readers see the old view until one
// transaction replaces it with a view complete up to the log head.
//
// Shadow rows live in the read model's own table under a shadow service
// key, "<service>#rebuild:<id>" (loom_entities, or the @table's table):
// every reader filters by service, so they are invisible, and the fold
// is the runner's own (foldEventsAs), keyed per build so two builds
// never share rows. A marker row in loom_checkpoints under the shadow
// service (so no runner listing, lag gauge or flusher sees it) records
// the build and its heartbeat; a build whose marker goes stale (a
// crashed process) is cleaned up by the next RebuildOnline of the same
// projection.
//
// Staging runs in short transactions, one batch each, so it never holds
// the log or SQLite's writer for long. The switch is one transaction
// under the runner's advisory lock: it folds whatever was appended since
// the last batch, deletes the live rows, moves the shadow rows in, and
// sets the checkpoint to the last folded event. A live runner that keeps
// stepping on an older position finds its checkpoint moved, so its
// conditional checkpoint write misses and its folds roll back
// (passCheckpoint) — it never folds an event twice into the new view.
//
// Shredding: events are read and decrypted straight from the log, never
// from the fan-out buffer. Every batch holds a shared lock on the service's
// durable shred epoch. Shred increments it under an exclusive lock in
// the same transaction as key deletion. A changed epoch forces a restart.
const shredEpochDDL = `CREATE TABLE IF NOT EXISTS loom_shred_epochs (
 service text PRIMARY KEY, epoch bigint NOT NULL
);`

// Remember streams without a key throughout this attempt. A fold's zero values
// need none, and must not mint one. Values from after a shred have the key that
// was made for them, and are kept under it.
type rebuildRedactions struct{}

func rebuildRedacted(ctx context.Context, ns string, id uuid.UUID) bool {
	m, _ := ctx.Value(rebuildRedactions{}).(map[string]bool)
	return m != nil && m[ns+"/"+id.String()]
}

var errShredChanged = errors.New("shred epoch changed during rebuild")

// Rebuild phases reported through RebuildProgress.Phase.
const (
	RebuildStaging   = "staging"   // folding the log into shadow rows
	RebuildSwitching = "switching" // final catch-up and atomic switch
	RebuildDone      = "done"      // switched in; Seq is the new checkpoint
)

// RebuildProgress is one progress report of RebuildOnline.
type RebuildProgress struct {
	Projection string
	Phase      string
	Seq        int64 // last event folded into the shadow (the checkpoint once done)
	Head       int64 // the log head when last read
	Events     int64 // events read by this attempt
	Restarts   int   // times the build restarted after a shred
}

// RebuildOnlineOptions tunes RebuildOnline; the zero value is usable.
type RebuildOnlineOptions struct {
	// Progress, when set, is called after every staged batch and at the
	// switch, from the calling goroutine.
	Progress func(RebuildProgress)
	// BatchSize is events per staging transaction (default logBatch).
	BatchSize int
	// MaxRestarts bounds restarts after a concurrent shred (default 3).
	MaxRestarts int
}

// ErrRebuildAborted is returned when a build's marker disappeared under
// it (taken as stale and cleaned up by another rebuild) or it restarted
// more often than RebuildOnlineOptions.MaxRestarts. The live read model
// is untouched; try again.
var ErrRebuildAborted = errors.New("loom: online rebuild aborted")

const (
	rebuildShadowSep  = "#rebuild:"
	rebuildStaleAfter = 10 * time.Minute
)

// RebuildOnline rebuilds a projection's read model from the full log
// without readers ever seeing it empty or partially rebuilt; see the
// file comment. It returns once the new view is switched in, with the
// checkpoint at the last event it folded. Cancelling ctx, or a fold
// failure, leaves the live view and checkpoint untouched and removes
// the shadow rows. Rebuild's contract is unchanged.
func (c *Client) RebuildOnline(ctx context.Context, projection string, opts *RebuildOnlineOptions) error {
	ctx, leave, err := c.enter(ctx, "rebuild online")
	if err != nil {
		return err
	}
	defer leave()
	var def *ProjectionDef
	for _, p := range c.reg.Projections {
		if p.Name == projection {
			def = p
		}
	}
	if def == nil {
		if err := c.reg.notForLedgers("rebuild", projection, rebuildsItself); err != nil {
			return err
		}
		return fmt.Errorf("loom: unknown projection %s", projection)
	}
	var o RebuildOnlineOptions
	if opts != nil {
		o = *opts
	}
	if o.BatchSize <= 0 {
		o.BatchSize = logBatch
	}
	if o.MaxRestarts <= 0 {
		o.MaxRestarts = 3
	}
	if err := c.looksAgain(ctx, c.db); err != nil {
		return err
	}
	if err := c.cleanStaleRebuilds(ctx, def); err != nil {
		return err
	}
	for restarts := 0; ; restarts++ {
		if restarts > o.MaxRestarts {
			return fmt.Errorf("%w: projection %s restarted %d times after concurrent shreds", ErrRebuildAborted, projection, restarts-1)
		}
		b := &onlineBuild{c: c, def: def, opts: o, restarts: restarts,
			shadow: c.reg.Service + rebuildShadowSep + strings.ReplaceAll(uuid.NewString(), "-", "")}
		done, err := b.run(context.WithValue(ctx, rebuildRedactions{}, make(map[string]bool)))
		if errors.Is(err, errShredChanged) {
			err = nil
		}
		if !done || err != nil {
			// best effort: a leftover is cleaned once its marker is stale
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			_ = c.dropShadow(cctx, def, b.shadow)
			cancel()
		}
		if err != nil || done {
			return err
		}
	}
}

type onlineBuild struct {
	c        *Client
	def      *ProjectionDef
	opts     RebuildOnlineOptions
	shadow   string
	restarts int
	seq      int64
	events   int64
	epoch    int64
}

// rebuildMarkerOf names a projection's build markers, so a cleanup
// drops only shadows of that projection's entity.
func rebuildMarkerOf(def *ProjectionDef) string { return "rebuild:" + def.Name }

func (b *onlineBuild) marker() string { return rebuildMarkerOf(b.def) }

func (b *onlineBuild) report(ctx context.Context, phase string) {
	if b.opts.Progress != nil {
		b.opts.Progress(RebuildProgress{Projection: b.def.Name, Phase: phase, Seq: b.seq,
			Head: max(b.seq, b.c.headOrZero(ctx)), Events: b.events, Restarts: b.restarts})
	}
}

// headOrZero is the service's log head, 0 when it cannot be read.
func (c *Client) headOrZero(ctx context.Context) int64 {
	var head int64
	_ = c.db.QueryRow(ctx, `SELECT coalesce(max(global_seq), 0) FROM loom_events WHERE service=$1`, c.reg.Service).Scan(&head)
	return head
}

// run stages and switches one build. done false with a nil error means a
// shred was seen: start again.
func (b *onlineBuild) run(ctx context.Context) (bool, error) {
	c := b.c
	if _, err := c.db.Exec(ctx, `INSERT INTO loom_shred_epochs(service,epoch) VALUES ($1,0) ON CONFLICT DO NOTHING`, c.reg.Service); err != nil {
		return false, err
	}
	if err := c.db.QueryRow(ctx, `SELECT epoch FROM loom_shred_epochs WHERE service=$1`, c.reg.Service).Scan(&b.epoch); err != nil {
		return false, err
	}
	// This client need not even have started its notification listener.
	if c.keys != nil {
		c.clearKeyCache()
	}
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,$2,$3, now())`,
		b.shadow, b.marker(), time.Now().UnixMilli()); err != nil {
		return false, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		n, err := b.stage(ctx)
		if err != nil {
			return false, err
		}
		b.report(ctx, RebuildStaging)
		if n < b.opts.BatchSize {
			break
		}
	}
	b.report(ctx, RebuildSwitching)
	for {
		switched, err := b.switchIn(ctx)
		if err != nil {
			return false, err
		}
		if switched {
			break
		}
		select { // the live runner holds its lock for one step
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	runner := "projection:" + b.def.Name
	c.fan.kickRunner(runner) // drop any stale in-memory position at once
	b.report(ctx, RebuildDone)
	return true, nil
}

// heartbeat is each transaction's first statement: it proves the build
// still owns its marker, and on SQLite takes the writer lock before
// anything is read, so the transaction never fails on a stale snapshot.
func (b *onlineBuild) heartbeat(ctx context.Context, tx Tx) error {
	tag, err := tx.Exec(ctx, `
		UPDATE loom_checkpoints SET global_seq = $3, updated_at = now() WHERE service=$1 AND runner=$2`,
		b.shadow, b.marker(), time.Now().UnixMilli())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: projection %s: build marker gone", ErrRebuildAborted, b.def.Name)
	}
	stmt := `SELECT epoch FROM loom_shred_epochs WHERE service=$1`
	if b.c.pool != nil {
		stmt += " FOR SHARE"
	} // SQLite already holds the writer
	var epoch int64
	if err := tx.QueryRow(ctx, stmt, b.c.reg.Service).Scan(&epoch); err != nil {
		return err
	}
	if epoch != b.epoch {
		return errShredChanged
	}
	return nil
}

// stage folds one batch after b.seq into the shadow rows.
func (b *onlineBuild) stage(ctx context.Context) (int, error) {
	c := b.c
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	if err := b.heartbeat(ctx, tx); err != nil {
		return 0, err
	}
	n, last, err := b.foldBatch(ctx, tx)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	b.seq, b.events = last, b.events+int64(n)
	return n, nil
}

// foldBatch reads and folds one batch into the shadow inside tx,
// answering the events read and the last seq.
func (b *onlineBuild) foldBatch(ctx context.Context, tx Tx) (int, int64, error) {
	events, err := b.c.readLogFor(ctx, tx, b.seq, b.opts.BatchSize)
	if err != nil {
		return 0, b.seq, err
	}
	if len(events) == 0 {
		return 0, b.seq, nil
	}
	if _, err := b.c.foldEventsAs(ctx, tx, b.def, events, b.shadow); err == errKeyReplaced {
		return 0, b.seq, errShredChanged
	} else if err != nil {
		return 0, b.seq, fmt.Errorf("loom: online rebuild of %s: %w", b.def.Name, err)
	}
	return len(events), events[len(events)-1].GlobalSeq, nil
}

// switchIn catches the shadow up to the head and replaces the live rows
// with it in one transaction, under the runner's lock. It answers false
// with no error when the lock is busy or a shred was seen.
func (b *onlineBuild) switchIn(ctx context.Context) (bool, error) {
	c := b.c
	runner := "projection:" + b.def.Name
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if err := b.heartbeat(ctx, tx); err != nil {
		return false, err
	}
	locked, err := c.tryRunnerLock(ctx, tx, runner)
	if err != nil || !locked {
		return false, err
	}
	seq := b.seq
	for {
		n, last, err := b.foldBatch(ctx, tx)
		if err != nil {
			b.seq = seq
			return false, err
		}
		b.seq, b.events = last, b.events+int64(n)
		if n < b.opts.BatchSize {
			break
		}
	}
	if table := c.tables[b.def.Entity]; table != nil {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE service=$1`, table.def.Name), c.reg.Service); err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET service=$1 WHERE service=$2`, table.def.Name), c.reg.Service, b.shadow); err != nil {
			return false, err
		}
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM loom_entities WHERE service=$1 AND entity_type=$2`, c.reg.Service, b.def.Entity); err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `UPDATE loom_entities SET service=$1 WHERE service=$2 AND entity_type=$3`, c.reg.Service, b.shadow, b.def.Entity); err != nil {
			return false, err
		}
	}
	if err := c.invalidateProjectionPages(ctx, tx, b.def.Name); err != nil {
		return false, err
	}
	if err := saveCheckpoint(ctx, tx, c.reg.Service, runner, b.seq); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM loom_checkpoints WHERE service=$1 AND runner=$2`, b.shadow, b.marker()); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// dropShadow removes a build's shadow rows and marker.
func (c *Client) dropShadow(ctx context.Context, def *ProjectionDef, shadow string) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `DELETE FROM loom_checkpoints WHERE service=$1 AND runner=$2`, shadow, rebuildMarkerOf(def)); err != nil {
		return err
	}
	if table := c.tables[def.Entity]; table != nil {
		_, err = tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE service=$1`, table.def.Name), shadow)
	} else {
		_, err = tx.Exec(ctx, `DELETE FROM loom_entities WHERE service=$1 AND entity_type=$2`, shadow, def.Entity)
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// cleanStaleRebuilds drops the shadows of this service's builds whose
// heartbeat is older than rebuildStaleAfter: a process that crashed or
// was killed mid-build. A live build heartbeats every batch.
func (c *Client) cleanStaleRebuilds(ctx context.Context, def *ProjectionDef) error {
	prefix := c.reg.Service + rebuildShadowSep
	rows, err := c.db.Query(ctx, `
		SELECT service FROM loom_checkpoints
		WHERE runner=$1 AND substr(service, 1, length($2::text)) = $2::text AND global_seq < $3`,
		rebuildMarkerOf(def), prefix, time.Now().Add(-rebuildStaleAfter).UnixMilli())
	if err != nil {
		return err
	}
	var stale []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return err
		}
		stale = append(stale, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, s := range stale {
		if err := c.dropShadow(ctx, def, s); err != nil {
			return err
		}
	}
	return nil
}
