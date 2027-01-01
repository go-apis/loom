package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/go-apis/loom/internal/e2e"
)

// TestAnInterruptedBatchCompletes stops a client at each of its calls to the
// store, has two settle one batch at the same time, and leaves batches as
// v0.223.0 leaves them. Each batch has to complete, and once.
func TestAnInterruptedBatchCompletes(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("stopped at any point", func(t *testing.T) {
			b := newBatchTest(t, store.Another(t))
			point, stopped := 0, true
			for ; stopped; point++ {
				if point == 500 {
					t.Fatal("a chunk of two commands does not end")
				}
				id := b.enqueue(t, 2)
				ctx, stop := context.WithCancel(t.Context())
				calls := 0
				stopped = false
				dying := openResourceTest(t, b.cfg)
				// The tap runs in whatever goroutine calls the store, so it only
				// notes what is wrong. This one reports it.
				var (
					mu    sync.Mutex
					wrong []error
				)
				life := t.Context()
				dying.db = &tappedStorage{dying.db, func() error {
					mu.Lock()
					defer mu.Unlock()
					// A service that is killed here leaves what is committed.
					if got, open, err := b.progress(life, id); err != nil {
						wrong = append(wrong, fmt.Errorf("reading the batch before call %d: %w", calls, err))
					} else if open == 0 && got.Status != "completed" {
						wrong = append(wrong, fmt.Errorf("killed before call %d, it leaves every item settled and the batch %s", calls, got.Status))
					}
					if calls++; calls > point {
						stopped = true
						stop()
						return errKilled // also of what may go on after a stop
					}
					return nil
				}}
				_, err := dying.batchStep(ctx)
				stop()
				// Close writes nothing, so the store stays as the killed service
				// left it. It waits for the client's work, and from then on the
				// client's gauges, which any later test may collect, do not read.
				if err := dying.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
				for _, err := range wrong {
					t.Error(err)
				}
				if stopped != (err != nil) {
					t.Fatalf("stopped=%v at call %d: %v", stopped, point, err)
				}
				// The next service takes over once the claims are stale. Only
				// settling an item may complete the batch here, no later look.
				b.expireClaims(t)
				b.work(t, b.Client)
				b.completedOnce(t, id, 2)
			}
			if point < 10 {
				t.Errorf("stopped at %d points of a chunk only", point-1)
			}
		})

		// A client that stops starts no other item, and what has committed does not run again.
		t.Run("the client stops", func(t *testing.T) {
			b := newBatchTest(t, store.Another(t))
			id := b.enqueue(t, 3)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			stops := openResourceTest(t, b.cfg)
			stops.db = &stopAt{Storage: stops.db, text: "INSERT INTO loom_events", commit: true, after: true, then: stop}
			if _, err := stops.batchStep(ctx); !errors.Is(err, context.Canceled) {
				t.Errorf("the step ended with %v", err)
			}
			events := func() int { return countResource(t, b.Client, `SELECT count(*) FROM loom_events`) }
			if n := events(); n != 1 {
				t.Errorf("%d commands have run", n)
			}
			b.expireClaims(t)
			b.work(t, b.Client)
			b.completedOnce(t, id, 3)
			if n := events(); n != 3 {
				t.Errorf("3 commands have run %d times", n)
			}
		})

		t.Run("two instances", func(t *testing.T) {
			b := newBatchTest(t, store.Another(t))
			other := openResourceTest(t, b.cfg)
			settle := func(c *Client, id uuid.UUID, seq int, status string) func() error {
				return func() error { return c.markBatchItem(t.Context(), id, seq, status, "", status, nil) }
			}
			for range 40 {
				id := b.enqueue(t, 2)
				b.exec(t, `UPDATE loom_batch_items SET status='working', claimed_at=now() WHERE batch_id=$1`, id)
				// Each settles one of the last two items, and the second is
				// settled twice, since a stale claim is given to another.
				together(t, settle(b.Client, id, 0, "done"), settle(other, id, 1, "done"), settle(b.Client, id, 1, "failed"))
				b.completedOnce(t, id, 2)
			}

			id := b.enqueue(t, 3*batchChunk+7)
			step := func(c *Client) func() error {
				return func() error {
					for {
						if n, err := c.batchStep(t.Context()); n == 0 || err != nil {
							return err
						}
					}
				}
			}
			together(t, step(b.Client), step(other), func() error {
				for range 5 { // each takes over what the other is at
					time.Sleep(5 * time.Millisecond)
					b.expireClaims(t)
				}
				return nil
			})
			b.expireClaims(t)
			b.work(t, other)
			b.completedOnce(t, id, 3*batchChunk+7)
		})

		t.Run("left by v0.223.0", func(t *testing.T) {
			b := newBatchTest(t, store.Another(t))
			// What v0.223.0 runs for an item, and at the end of a chunk. The
			// first is no SQLite, where no batch got so far.
			mark := func(id uuid.UUID, seq int, status string) {
				t.Helper()
				if b.sqlite != nil {
					b.exec(t, `UPDATE loom_batch_items SET status=$3, claimed_at=NULL WHERE batch_id=$1 AND seq=$2`, id, seq, status)
					b.exec(t, `UPDATE loom_batches SET `+status+`=`+status+`+1, updated_at=now() WHERE id=$1`, id)
					return
				}
				b.exec(t, `
					WITH marked AS (
						UPDATE loom_batch_items SET status=$4, error=$5, claimed_at=NULL
						WHERE service=$1 AND batch_id=$2 AND seq=$3 AND status='working'
						RETURNING 1
					)
					UPDATE loom_batches SET `+status+` = `+status+` + (SELECT count(*) FROM marked), updated_at=now()
					WHERE service=$1 AND id=$2`, "Lease", id, seq, status, "")
			}
			end := func(id uuid.UUID) int64 {
				return b.exec(t, `
					UPDATE loom_batches SET status='completed', updated_at=now()
					WHERE service=$1 AND id=$2 AND status='running' AND done + failed >= total`, "Lease", id)
			}
			claimed := func() uuid.UUID {
				id := b.enqueue(t, 2)
				b.exec(t, `UPDATE loom_batch_items SET status='working', claimed_at=now() WHERE batch_id=$1`, id)
				mark(id, 0, "done")
				return id
			}
			before, during, ended := claimed(), claimed(), claimed()
			mark(before, 1, "failed") // and v0.223.0 was stopped

			// To complete a batch runs no command, so it needs no newest build.
			b.superseded.Store(true)
			b.startBatchRunner(b.ownWork(t.Context()), closePoll)
			completed := func(id uuid.UUID) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				awaitBackground(t, ctx, "the batch to complete", func() bool {
					got, _ := b.read(t, id)
					return got.Status == "completed"
				})
				b.completedOnce(t, id, 2)
			}
			completed(before)

			// A v0.223.0 that still runs is not done with its chunk.
			for _, id := range []uuid.UUID{during, ended} {
				if got, open := b.read(t, id); got.Status != "running" || open != 1 {
					t.Errorf("completed with an item open: %+v", got)
				}
			}
			mark(during, 1, "done") // and is stopped now
			completed(during)
			mark(ended, 1, "done") // and gets to the end of its chunk
			end(ended)
			completed(ended)
			if n := end(ended) + end(during) + end(before); n != 0 {
				t.Errorf("v0.223.0 completed %d batches again", n)
			}
		})
	})
}

// countingKeys is a KMS that counts what it is asked for.
type countingKeys struct {
	KeyWrapper
	asked atomic.Int64
}

func (k *countingKeys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	k.asked.Add(1)
	return k.KeyWrapper.Wrap(ctx, dek)
}

func (k *countingKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	k.asked.Add(1)
	return k.KeyWrapper.Unwrap(ctx, wrapped)
}

// TestADuplicateBatchTouchesNoKey: a reaction that is delivered again enqueues its batch again. That
// adds nothing, so it needs no key, and makes none if the stream was shredded.
func TestADuplicateBatchTouchesNoKey(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 3)
		ctx, id := t.Context(), uuid.New()
		kms := &countingKeys{KeyWrapper: s.keys.KeyWrapper}
		s.keys.KeyWrapper = kms
		batch := func(key uuid.UUID) Command {
			return AsBatchKeyed(key, &tinCmd{CommandBase{Namespace: "default", AggregateID: id}, "abc", "name"})
		}
		key := uuid.New()
		s.ok(s.Dispatch(ctx, batch(key)))
		again := func(what string, keys int) {
			t.Helper()
			s.clearKeyCache()
			kms.asked.Store(0)
			if err := s.Dispatch(ctx, batch(key)); err != nil {
				t.Errorf("%s: %v", what, err)
			}
			if n := kms.asked.Load(); n != 0 {
				t.Errorf("%s: the KMS was asked %d times", what, n)
			}
			if n := s.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1`, id); n != keys {
				t.Errorf("%s: the stream has %d keys, want %d", what, n, keys)
			}
			if n := s.count(`SELECT count(*) FROM loom_batch_items`); n != 1 {
				t.Errorf("%s: %d items", what, n)
			}
		}
		again("again", 1)
		s.keys.down = errors.New("the KMS is down")
		again("without the KMS", 1)
		s.keys.down = nil
		s.ok(s.Shred(ctx, "default", id))
		again("after a shred", 0)

		// At the same time as the first: it waits for that one, as in v0.223.0.
		if store.Postgres() {
			key = uuid.New()
			first, err := s.db.Begin(ctx)
			s.ok(err)
			defer first.Rollback(ctx)
			s.ok(s.enqueueBatchTx(ctx, first, key, "default", batch(key).(*asBatch).cmds))
			s.clearKeyCache()
			kms.asked.Store(0)
			done := make(chan error, 1)
			go func() { done <- s.Dispatch(ctx, batch(key)) }()
			waitUntil(t, "the second waits", 10*time.Second, func() bool {
				return s.count(`SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`) > 0
			})
			s.ok(first.Commit(ctx))
			s.ok(<-done)
			if n := kms.asked.Load(); n != 0 {
				t.Errorf("at the same time: the KMS was asked %d times", n)
			}
		}
	})
}

// TestADamagedBatchIsNotErased: a batch gets its row before its commands are sealed, and one of them can be what
// the stream's key is made for. It is not older than that key: if it does not open that is an error.
func TestADamagedBatchIsNotErased(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 3)
		ctx := t.Context()
		batch, err := s.EnqueueBatch(ctx, "default", []Command{&tinCmd{CommandBase{Namespace: "default", AggregateID: uuid.New()}, "abc", "name"}})
		s.ok(err)
		s.damage("loom_batch_items", "command", "batch_id=$1", batch)
		if n, err := s.batchStep(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		failed, err := s.BatchFailures(ctx, batch)
		if err != nil || len(failed) != 1 || !strings.Contains(failed[0].Error, "message authentication failed") {
			t.Errorf("failed: %+v, %v", failed, err)
		}
	})
}

// batchTest is a client whose store notes each write to a completed batch.
type batchTest struct {
	*Client
	cfg Config
}

func newBatchTest(t *testing.T, store e2e.ResourceStore) *batchTest {
	t.Helper()
	b := &batchTest{cfg: closeConfig(store)}
	b.Client = openCloseTest(t, b.cfg)
	b.exec(t, `CREATE TABLE completions (id text NOT NULL)`)
	if b.sqlite == nil {
		b.exec(t, `CREATE FUNCTION note_completion() RETURNS trigger LANGUAGE plpgsql AS
			$$BEGIN INSERT INTO completions VALUES (NEW.id::text); RETURN NULL; END$$`)
		b.exec(t, `CREATE TRIGGER completions AFTER UPDATE ON loom_batches FOR EACH ROW
			WHEN (NEW.status = 'completed') EXECUTE FUNCTION note_completion()`)
	} else if _, err := b.sqlite.ExecContext(t.Context(), `CREATE TRIGGER completions AFTER UPDATE ON loom_batches
		WHEN NEW.status = 'completed' BEGIN INSERT INTO completions VALUES (NEW.id); END`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // before the store goes
		if err := b.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return b
}

func (b *batchTest) exec(t *testing.T, sql string, args ...any) int64 {
	t.Helper()
	tag, err := b.db.Exec(t.Context(), sql, args...)
	if err != nil {
		t.Fatal(err)
	}
	return tag.RowsAffected()
}

func (b *batchTest) enqueue(t *testing.T, n int) uuid.UUID {
	t.Helper()
	cmds := make([]Command, n)
	for i := range cmds {
		cmds[i] = noteLease()
	}
	id, err := b.EnqueueBatch(t.Context(), "ns", cmds)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (b *batchTest) read(t *testing.T, id uuid.UUID) (Batch, int) {
	t.Helper()
	got, open, err := b.progress(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return got, open
}

// progress is a batch and how many of its items are not settled, at one moment.
func (b *batchTest) progress(ctx context.Context, id uuid.UUID) (got Batch, open int, err error) {
	err = b.db.QueryRow(ctx, `
		SELECT status, total, done, failed,
			(SELECT count(*) FROM loom_batch_items i WHERE i.batch_id=b.id AND i.status IN ('pending','working'))
		FROM loom_batches b WHERE id=$1`, id).Scan(&got.Status, &got.Total, &got.Done, &got.Failed, &open)
	return got, open, err
}

// expireClaims makes every claim as old as one that a killed service left.
func (b *batchTest) expireClaims(t *testing.T) {
	t.Helper()
	b.exec(t, `UPDATE loom_batch_items SET claimed_at = now() - make_interval(secs => $1::float8) WHERE status='working'`, 2*batchStaleReclaim.Seconds())
}

func (b *batchTest) work(t *testing.T, c *Client) {
	t.Helper()
	for {
		n, err := c.batchStep(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
}

func (b *batchTest) completedOnce(t *testing.T, id uuid.UUID, total int) {
	t.Helper()
	got, open := b.read(t, id)
	if got.Status != "completed" || got.Total != total || got.Done+got.Failed != total || open != 0 {
		t.Errorf("%d items are open of the batch %+v, want it completed", open, got)
	}
	if n := countResource(t, b.Client, `SELECT count(*) FROM completions WHERE id=$1`, id.String()); n != 1 {
		t.Errorf("the batch completed %d times", n)
	}
}

// together runs all of do at the same time.
func together(t *testing.T, do ...func() error) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make([]error, len(do))
	for i, f := range do {
		wg.Go(func() { errs[i] = f() })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

// tappedStorage calls tap before every call to the store, in a transaction too. If tap answers an
// error the call is not made.
// Only the notice to other instances is left out: a goroutine of its own sends
// it, and no item waits for it.
type tappedStorage struct {
	Storage
	tap func() error
}

func (s *tappedStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if err := s.tap(); err != nil {
		return nil, err
	}
	return s.Storage.Query(ctx, sql, args...)
}

func (s *tappedStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if err := s.tap(); err != nil {
		return faultRow{}
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *tappedStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if !strings.Contains(sql, "pg_notify") {
		if err := s.tap(); err != nil {
			return nil, err
		}
	}
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *tappedStorage) Begin(ctx context.Context) (Tx, error) {
	if err := s.tap(); err != nil {
		return nil, err
	}
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &tappedTx{tx, s.tap}, nil
}

type tappedTx struct {
	Tx
	tap func() error
}

func (x *tappedTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if err := x.tap(); err != nil {
		return nil, err
	}
	return x.Tx.Query(ctx, sql, args...)
}

func (x *tappedTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if err := x.tap(); err != nil {
		return faultRow{}
	}
	return x.Tx.QueryRow(ctx, sql, args...)
}

func (x *tappedTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if err := x.tap(); err != nil {
		return nil, err
	}
	return x.Tx.Exec(ctx, sql, args...)
}

func (x *tappedTx) Commit(ctx context.Context) error {
	if err := x.tap(); err != nil {
		return err
	}
	return x.Tx.Commit(ctx)
}

func (x *tappedTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error) {
	if err := x.tap(); err != nil {
		return 0, err
	}
	return x.Tx.CopyFrom(ctx, table, columns, rows)
}

// TestABatchIsNotUpdatedBeforeItIsMade: a client with keys moves the time of a new batch to when its commands are sealed. A batch
// that nothing has worked on yet was updated when it was made, with keys and without.
func TestABatchIsNotUpdatedBeforeItIsMade(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, is := range map[string]struct {
			c   *Client
			cmd Command
		}{
			"with keys":    {replacedClient(t, store, 100).Client, &tinCmd{CommandBase{Namespace: "ns", AggregateID: uuid.New()}, "personal", "name"}},
			"without keys": {openCloseTest(t, closeConfig(store)), noteLease()},
		} {
			id, err := is.c.EnqueueBatch(t.Context(), "ns", []Command{is.cmd})
			if err != nil {
				t.Fatal(err)
			}
			b, err := is.c.GetBatch(t.Context(), id)
			if err != nil || b == nil {
				t.Fatal(b, err)
			}
			if b.CreatedAt.IsZero() || b.UpdatedAt.Before(b.CreatedAt) {
				t.Errorf("%s: made at %v, updated at %v", name, b.CreatedAt, b.UpdatedAt)
			}
		}
	})
}
