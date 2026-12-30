package loom

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

type deadlockAccount struct {
	Balance int `json:"balance"`
}

// deadlockMoved carries the account its policy moves next, if any.
type deadlockMoved struct {
	Next uuid.UUID `json:"next"`
}

func (*deadlockMoved) LoomEvent() string { return "Moved" }

type deadlockMove struct {
	CommandBase
	Next uuid.UUID `json:"next"`
}

func (*deadlockMove) LoomCommand() string { return "Move" }

// deadlockBench is a client with accounts a and b: moving a with next set
// has a policy move b in the same transaction.
type deadlockBench struct {
	t       *testing.T
	c       *Client
	a, b    uuid.UUID
	replies *lostReplies
	moves   atomic.Int32                  // handler runs
	reacts  atomic.Int32                  // policy runs that moved another account
	handled func(cmd *deadlockMove) error // called by the handler, under the row's lock
	reacted func()                        // called by the policy, under the log's lock
}

func newDeadlockBench(t *testing.T, store string) *deadlockBench {
	t.Helper()
	b := &deadlockBench{t: t, a: uuid.New(), b: uuid.New()}
	cfg := Config{Generation: -1, Registry: &Registry{
		Service: "deadlock",
		Records: []*RecordDef{{
			Name: "Account", NewState: func() any { return &deadlockAccount{} },
			Commands: []*RecordCommandDef{{
				Name: "Move", New: func() Command { return &deadlockMove{} }, Emits: []string{"Moved"},
				Handle: func(_ context.Context, state any, cmd Command) ([]any, error) {
					move := cmd.(*deadlockMove)
					b.moves.Add(1)
					if b.handled != nil {
						if err := b.handled(move); err != nil {
							return nil, err
						}
					}
					state.(*deadlockAccount).Balance++
					return []any{&deadlockMoved{Next: move.Next}}, nil
				},
			}},
		}},
		Events: []*EventDef{{Name: "Moved", SchemaVersion: 1, New: func() any { return &deadlockMoved{} }}},
		Policies: []*ReactorDef{{
			Name: "MoveNext", Events: []string{"Moved"},
			React: func(_ context.Context, evt *Event) ([]Command, error) {
				next := evt.Data.(*deadlockMoved).Next
				if next == uuid.Nil {
					return nil, nil
				}
				b.reacts.Add(1)
				if b.reacted != nil {
					b.reacted()
				}
				return []Command{b.move(next, uuid.Nil)}, nil
			},
		}},
	}}
	if store == "sqlite" {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "deadlock.db")
	} else {
		cfg.DB = checkpointPG(t, nil)
	}
	b.c = openResourceTest(t, cfg)
	b.replies = &lostReplies{Storage: b.c.db}
	b.c.db = b.replies
	if err := b.c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	// both rows exist, so that a move locks one
	if err := b.c.Dispatch(t.Context(), b.move(b.a, uuid.Nil), b.move(b.b, uuid.Nil)); err != nil {
		t.Fatal(err)
	}
	b.moves.Store(0)
	return b
}

func (b *deadlockBench) move(id, next uuid.UUID) *deadlockMove {
	return &deadlockMove{CommandBase: CommandBase{AggregateID: id, Namespace: "ns"}, Next: next}
}

// stands checks how often each account moved since the bench was made, by
// its state, its version and its events.
func (b *deadlockBench) stands(moves int) {
	b.t.Helper()
	for _, id := range []uuid.UUID{b.a, b.b} {
		var version, events int
		if err := b.c.db.QueryRow(b.t.Context(), `SELECT version, (SELECT count(*) FROM loom_events WHERE service=$1 AND aggregate_id=$2)
			FROM loom_records WHERE service=$1 AND id=$2`, b.c.reg.Service, id).Scan(&version, &events); err != nil {
			b.t.Fatal(err)
		}
		state, err := b.c.Record(b.t.Context(), "Account", "ns", id)
		if err != nil {
			b.t.Fatal(err)
		}
		if got := state.(*deadlockAccount).Balance; got != moves+1 || version != moves+1 || events != moves+1 {
			b.t.Errorf("account has balance %d, version %d and %d events, want %d of each", got, version, events, moves+1)
		}
	}
}

func (b *deadlockBench) ran(attempts int32) {
	b.t.Helper()
	if b.moves.Load() != 2*attempts || b.reacts.Load() != attempts {
		b.t.Errorf("ran %d handlers and %d policies, want %d whole attempts", b.moves.Load(), b.reacts.Load(), attempts)
	}
}

// abort has PostgreSQL abort the first n writes of account b with 40P01: at
// the write or, when deferred, at the commit. A sequence counts them, as it
// survives the rollback.
func (b *deadlockBench) abort(n int, deferred bool) {
	b.t.Helper()
	w05Exec(b.t, b.c, `CREATE SEQUENCE aborted`)
	w05Exec(b.t, b.c, fmt.Sprintf(`CREATE FUNCTION abort_write() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
		IF NEW.id = '%s' AND nextval('aborted') <= %d THEN RAISE EXCEPTION 'deadlock detected' USING ERRCODE='40P01'; END IF;
		RETURN NEW; END $$`, b.b, n))
	trigger := `CREATE TRIGGER abort_write BEFORE UPDATE ON loom_records FOR EACH ROW EXECUTE FUNCTION abort_write()`
	if deferred {
		trigger = `CREATE CONSTRAINT TRIGGER abort_write AFTER UPDATE ON loom_records DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION abort_write()`
	}
	w05Exec(b.t, b.c, trigger)
}

func isDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

// lostReplies commits and then loses the reply, once lost is set.
type lostReplies struct {
	Storage
	lost atomic.Pointer[error]
}

type lostReplyTx struct {
	Tx
	err error
}

func (s *lostReplies) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	lost := s.lost.Load()
	if err != nil || lost == nil {
		return tx, err
	}
	return &lostReplyTx{Tx: tx, err: *lost}, nil
}

func (tx *lostReplyTx) Commit(ctx context.Context) error {
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	return tx.err
}

// A dispatch PostgreSQL aborts with 40P01 runs again, whole, within the
// budget for conflicts, and commits once. A commit whose outcome is unknown
// is not run again.
func TestProductGapG26(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			t.Run("lost commit reply", func(t *testing.T) {
				for name, lost := range map[string]error{
					"connection":     io.ErrUnexpectedEOF,
					"after deadlock": errors.Join(io.ErrUnexpectedEOF, &pgconn.PgError{Code: "40P01"}),
				} {
					t.Run(name, func(t *testing.T) {
						b := newDeadlockBench(t, store)
						b.replies.lost.Store(&lost)
						err := b.c.Dispatch(t.Context(), b.move(b.a, b.b))
						b.replies.lost.Store(nil)
						if !errors.Is(err, io.ErrUnexpectedEOF) {
							t.Errorf("dispatch: %v, want the lost reply", err)
						}
						b.ran(1)
						b.stands(1)
					})
				}
			})
			t.Run("deadlock elsewhere", func(t *testing.T) {
				// a handler's own database: this transaction was not aborted
				b := newDeadlockBench(t, store)
				b.handled = func(*deadlockMove) error { return &pgconn.PgError{Code: "40P01"} }
				if err := b.c.Dispatch(t.Context(), b.move(b.a, uuid.Nil)); !isDeadlock(err) || b.moves.Load() != 1 {
					t.Errorf("ran %d times: %v", b.moves.Load(), err)
				}
				b.stands(0)
			})
			if store == "sqlite" {
				return // one writer: nothing to deadlock with
			}
			t.Run("reverse order", func(t *testing.T) {
				b := newDeadlockBench(t, store)
				// The policy's dispatch holds a and the log and wants b, the
				// direct one holds b and wants the log.
				logHeld, bHeld := make(chan struct{}), make(chan struct{})
				var react, direct sync.Once
				b.reacted = func() { react.Do(func() { close(logHeld); <-bHeld }) }
				b.handled = func(cmd *deadlockMove) error {
					if cmd.AggregateID == b.b {
						direct.Do(func() { close(bHeld); <-logHeld })
					}
					return nil
				}
				done := make(chan error, 2)
				go func() { done <- b.c.Dispatch(t.Context(), b.move(b.a, b.b)) }()
				go func() { done <- b.c.Dispatch(t.Context(), b.move(b.b, uuid.Nil), b.move(b.a, uuid.Nil)) }()
				for range 2 {
					if err := <-done; err != nil {
						t.Errorf("dispatch: %v", err)
					}
				}
				var events int
				if err := b.c.db.QueryRow(t.Context(), `SELECT count(*) FROM loom_events`).Scan(&events); err != nil || events != 6 {
					t.Errorf("%d events in the log (%v), want 6", events, err)
				}
				// Each dispatch handles two moves. A victim's attempt handled
				// one of its own, and it may be a victim more than once.
				if got := b.moves.Load(); got < 5 {
					t.Errorf("handled %d moves, want a victim's too", got)
				}
				b.stands(2)
			})
			for _, deferred := range []bool{false, true} {
				at := map[bool]string{false: "write", true: "commit"}[deferred]
				t.Run("within budget at "+at, func(t *testing.T) {
					b := newDeadlockBench(t, store)
					b.abort(b.c.retries, deferred)
					if err := b.c.Dispatch(t.Context(), b.move(b.a, b.b)); err != nil {
						t.Errorf("dispatch: %v", err)
					}
					b.ran(int32(b.c.retries) + 1)
					b.stands(1)
				})
				t.Run("past budget at "+at, func(t *testing.T) {
					b := newDeadlockBench(t, store)
					b.abort(b.c.retries+1, deferred)
					if err := b.c.Dispatch(t.Context(), b.move(b.a, b.b)); !isDeadlock(err) {
						t.Errorf("dispatch: %v, want 40P01", err)
					}
					b.ran(int32(b.c.retries) + 1)
					b.stands(0)
				})
			}
		})
	}
}
