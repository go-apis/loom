package loom

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom/internal/e2e"
)

// wrapHook runs before once, when the first key is about to be wrapped.
type wrapHook struct {
	KeyWrapper
	before func()
}

func (h *wrapHook) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	if before := h.before; before != nil {
		h.before = nil
		before()
	}
	return h.KeyWrapper.Wrap(ctx, dek)
}

// Rewrap runs beside services. A stream that is shredded after it has read the
// key keeps no trace of that key, whether newer data has made another or not.
func TestRewrapLeavesAShredAlone(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			t.Skip("Rewrap is for PostgreSQL")
		}
		for _, again := range []bool{true, false} {
			s := replacedClient(t, e2e.ResourceStore{DB: store.Another(t).DB}, 100)
			id := uuid.New()
			s.tell(id, "erased")
			want := 0
			if again {
				want = 1
			}
			master, err := LocalKeys(bytes.Repeat([]byte("n"), 32))
			s.ok(err)
			to := &wrapHook{master, func() {
				s.ok(s.Shred(t.Context(), "default", id))
				if again {
					s.tell(id, "new")
				}
			}}
			n, err := Rewrap(t.Context(), s.pool, s.keys, to)
			s.ok(err)
			if n != want {
				t.Errorf("new data %t: rewrapped %d keys, want %d", again, n, want)
			}
			if keys := s.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1`, id); keys != want {
				t.Errorf("new data %t: the stream has %d keys, want %d", again, keys, want)
			}
			s.keys.KeyWrapper = master
			if again {
				s.fresh().loads("default", id, "new", 2)
			} else {
				s.fresh().loads("default", id, "", 1)
			}
		}
	})
}

// The runners read one log, so an event that does not open stops them all. The
// error says which one it is.
func TestAnUnreadableEventIsNamed(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		id := uuid.New()
		s.tell(id, "a")
		s.damage("loom_events", "data", "aggregate_id=$1", id)
		s.fresh()
		_, err := s.readLog(t.Context(), s.db, 0, 10)
		if err == nil || !strings.Contains(err.Error(), "event 1, a Told of Person default/"+id.String()) || !strings.Contains(err.Error(), "message authentication failed") {
			t.Errorf("the log read says %v", err)
		}
	})
}

// afterWrap runs then once, before the second key is unwrapped.
type afterWrap struct {
	KeyWrapper
	calls int
	then  func()
}

func (h *afterWrap) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if h.calls++; h.calls == 2 {
		h.then()
	}
	return h.KeyWrapper.Unwrap(ctx, wrapped)
}

// eitherKeys wraps with one master and opens what either has wrapped.
type eitherKeys struct {
	KeyWrapper
	old KeyWrapper
}

func (k eitherKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if dek, err := k.KeyWrapper.Unwrap(ctx, wrapped); err == nil {
		return dek, nil
	}
	return k.old.Unwrap(ctx, wrapped)
}

// A Rewrap that succeeds leaves no key under the old master, whether another runs
// beside it, ran before it, or a service writes new keys with the old one.
func TestRewrapLeavesNoKeyBehind(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			t.Skip("Rewrap is for PostgreSQL")
		}
		master, err := LocalKeys(bytes.Repeat([]byte("n"), 32))
		if err != nil {
			t.Fatal(err)
		}
		rewrap := func(s replacedStore, from, to KeyWrapper) {
			t.Helper()
			if _, err := Rewrap(t.Context(), s.pool, from, to); err != nil {
				t.Error(err)
			}
		}
		for name, run := range map[string]func(s replacedStore, old KeyWrapper, id uuid.UUID){
			"another from the start": func(s replacedStore, old KeyWrapper, _ uuid.UUID) {
				rewrap(s, old, &wrapHook{master, func() { rewrap(s, old, master) }})
			},
			"another after the first key": func(s replacedStore, old KeyWrapper, _ uuid.UUID) {
				rewrap(s, &afterWrap{KeyWrapper: old, then: func() { rewrap(s, old, master) }}, master)
			},
			"again after one that stopped": func(s replacedStore, old KeyWrapper, _ uuid.UUID) {
				ctx, stop := context.WithCancel(t.Context())
				if _, err := Rewrap(ctx, s.pool, &afterWrap{KeyWrapper: old, then: stop}, master); err == nil {
					t.Error("it did not stop")
				}
				rewrap(s, old, master)
			},
			"a new key under the old master": func(s replacedStore, old KeyWrapper, id uuid.UUID) {
				rewrap(s, old, &wrapHook{eitherKeys{master, old}, func() {
					s.ok(s.Shred(t.Context(), "default", id))
					s.tell(id, "x")
				}})
			},
		} {
			t.Run(name, func(t *testing.T) {
				s := replacedClient(t, e2e.ResourceStore{DB: store.Another(t).DB}, 100)
				ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
				for _, id := range ids {
					s.tell(id, "x")
				}
				var first uuid.UUID // in the order that Rewrap reads them
				s.ok(s.pool.QueryRow(t.Context(), `SELECT stream_id FROM loom_keys LIMIT 1`).Scan(&first))
				run(s, s.keys.KeyWrapper, first)
				for _, id := range ids {
					var wrapped []byte
					s.ok(s.pool.QueryRow(t.Context(), `SELECT wrapped_dek FROM loom_keys WHERE stream_id=$1`, id).Scan(&wrapped))
					if _, err := master.Unwrap(t.Context(), wrapped); err != nil {
						t.Errorf("a key is not under the new master: %v", err)
					}
				}
			})
		}
	})
}

// rewrapTest is a store with n streams, and the master that Rewrap is to move their keys to.
func rewrapTest(t *testing.T, store e2e.ResourceStore, n int) (s replacedStore, master KeyWrapper, ids []uuid.UUID) {
	t.Helper()
	s = replacedClient(t, store, 100)
	master, err := LocalKeys(bytes.Repeat([]byte("n"), 32))
	s.ok(err)
	for range n {
		ids = append(ids, uuid.New())
		s.tell(ids[len(ids)-1], "original")
	}
	return s, master, ids
}

func (s replacedStore) allUnder(master KeyWrapper) {
	s.t.Helper()
	rows, err := s.db.Query(s.t.Context(), `SELECT wrapped_dek FROM loom_keys`)
	s.ok(err)
	keys, err := collectRows(rows, func(r ScanRow) (wrapped []byte, err error) { return wrapped, r.Scan(&wrapped) })
	s.ok(err)
	for _, wrapped := range keys {
		if _, err := master.Unwrap(s.t.Context(), wrapped); err != nil {
			s.t.Errorf("a key still needs the old master: %v", err)
		}
	}
}

// TestRewrapRevisitsAReplacedKey: Rewrap has done with a stream when it is shredded and written again
// by an instance that has the old master.
func TestRewrapRevisitsAReplacedKey(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			return // Rewrap is for PostgreSQL
		}
		for _, interrupted := range []bool{false, true} {
			s, next, ids := rewrapTest(t, e2e.ResourceStore{DB: store.Another(t).DB}, 2)
			ctx, old := t.Context(), s.keys.KeyWrapper
			if interrupted {
				stopped, stop := context.WithCancel(ctx)
				if n, err := Rewrap(stopped, s.pool, &afterWrap{KeyWrapper: old, then: stop}, next); err == nil || n != 1 {
					t.Fatalf("the first run: %d, %v", n, err)
				}
			}
			before := map[uuid.UUID]string{}
			for _, id := range ids {
				before[id] = s.keyRow(id)
			}
			replaced := uuid.Nil
			_, err := Rewrap(ctx, s.pool, old, &wrapsAt{KeyWrapper: next, call: 2, then: func() {
				for _, id := range ids {
					if s.keyRow(id) != before[id] {
						replaced = id
						s.ok(s.Shred(ctx, "default", id))
						s.tell(id, "new")
						return
					}
				}
				t.Fatal("no key is done yet")
			}})
			s.ok(err)
			s.allUnder(next)
			s.keys.KeyWrapper = next
			s.fresh().loads("default", replaced, "new", 2)
		}
	})
}

// wrapsAt runs then before one call.
type wrapsAt struct {
	KeyWrapper
	call, calls int
	then        func()
}

func (h *wrapsAt) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	if h.calls++; h.calls == h.call {
		h.then()
	}
	return h.KeyWrapper.Wrap(ctx, dek)
}

// oneBuffer is a wrapper that has one buffer, and works in the slices that it is given.
type oneBuffer struct {
	KeyWrapper
	buffer []byte
}

func (w *oneBuffer) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	out, err := w.KeyWrapper.Wrap(ctx, dek)
	clear(dek)
	w.buffer = append(w.buffer[:0], out...)
	return w.buffer, err
}

func (w *oneBuffer) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	out, err := w.KeyWrapper.Unwrap(ctx, wrapped)
	clear(wrapped)
	return wrapped[:copy(wrapped, out)], err
}

func TestRewrapWithAnInPlaceWrapper(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			return // Rewrap is for PostgreSQL
		}
		s, next, ids := rewrapTest(t, store, 3)
		old := s.keys.KeyWrapper
		wraps := &countingKeys{KeyWrapper: next}
		for _, calls := range []int64{3, 6} { // the second time it also has to open them
			wraps.asked.Store(0)
			n, err := Rewrap(t.Context(), s.pool, &oneBuffer{KeyWrapper: old}, &oneBuffer{KeyWrapper: wraps})
			if err != nil || n != 3 {
				t.Fatalf("rewrapped %d keys: %v", n, err)
			}
			if asked := wraps.asked.Load(); asked != calls {
				t.Errorf("the new master was asked %d times for 3 keys, want %d", asked, calls)
			}
			s.allUnder(next)
		}
		s.keys.KeyWrapper = &oneBuffer{KeyWrapper: next}
		for _, id := range ids {
			s.fresh().loads("default", id, "original", 1)
		}
	})
}

// TestRewrapEndsBesideAWriter: an instance makes keys while Rewrap runs. If it never stops Rewrap cannot know which
// master the last ones are under, and says so.
func TestRewrapEndsBesideAWriter(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			return // Rewrap is for PostgreSQL
		}
		s, next, ids := rewrapTest(t, store, 2)
		ctx, old := t.Context(), s.keys.KeyWrapper
		busy := &alwaysBefore{KeyWrapper: eitherKeys{next, old}}

		busy.then = func() { s.tell(uuid.New(), "more") }
		if _, err := Rewrap(ctx, s.pool, old, busy); err == nil || !strings.Contains(err.Error(), "may need the old keys") {
			t.Errorf("beside a writer with the old master: %v", err)
		}
		busy.then = func() { // so that no key that it has read is still there
			for _, id := range ids {
				s.ok(s.Shred(ctx, "default", id))
				s.tell(id, "x")
			}
		}
		if _, err := Rewrap(ctx, s.pool, old, busy); err == nil {
			t.Error("beside a writer that replaces every key: no error")
		}

		s.keys.KeyWrapper = eitherKeys{next, old}
		made := 0
		busy.then = func() {
			if made++; made <= 5 {
				s.tell(uuid.New(), "more")
			}
		}
		n, err := Rewrap(ctx, s.pool, old, busy)
		s.ok(err)
		if n == 0 {
			t.Error("nothing was left to rewrap")
		}
		s.allUnder(next)

		if _, err := Rewrap(ctx, s.pool, old, busy); err != nil {
			t.Errorf("again: %v", err)
		}
	})
}

// alwaysBefore runs then before each key is wrapped.
type alwaysBefore struct {
	KeyWrapper
	then func()
}

func (h *alwaysBefore) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	h.then()
	return h.KeyWrapper.Wrap(ctx, dek)
}

// TestRewrapsSideBySide: several at once all succeed.
func TestRewrapsSideBySide(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			return // Rewrap is for PostgreSQL
		}
		s, next, _ := rewrapTest(t, store, 20)
		old := s.keys.KeyWrapper
		run := func() error { _, err := Rewrap(t.Context(), s.pool, old, next); return err }
		together(t, run, run, run)
		s.allUnder(next)
		together(t, run, run, run)
	})
}

// refusesOthers is a master that opens what it has wrapped itself, or is told of, and nothing else, as one
// that lacks a version of its key.
type refusesOthers struct {
	KeyWrapper
	known map[string]bool
}

func (k *refusesOthers) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	wrapped, err := k.KeyWrapper.Wrap(ctx, dek)
	k.known[string(wrapped)] = true
	return wrapped, err
}

func (k *refusesOthers) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if !k.known[string(wrapped)] {
		return nil, errors.New("no such key version")
	}
	return k.KeyWrapper.Unwrap(ctx, wrapped)
}

// TestRewrapTakesNoFailureForProof: that the old master does not open a key does not say that the key is under
// the new one, however often it fails and whatever else it opens. The wrapper for the new keys opens both.
func TestRewrapTakesNoFailureForProof(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			return // Rewrap is for PostgreSQL
		}
		s, next, ids := rewrapTest(t, store, 2)
		ctx, old := t.Context(), s.keys.KeyWrapper
		from := &refusesOthers{old, map[string]bool{s.keyRow(ids[0]): true}} // not the other one, from the start
		_, err := Rewrap(ctx, s.pool, from, &wrapsAt{KeyWrapper: eitherKeys{next, old}, call: 2, then: func() {
			s.ok(s.Shred(ctx, "default", ids[0])) // which it has done
			s.tell(ids[0], "new")
		}})
		s.ok(err)
		s.allUnder(next)
		// Nor does it pass over a key that neither opens.
		s.keys.KeyWrapper = old
		s.tell(uuid.New(), "x")
		if _, err := Rewrap(ctx, s.pool, from, next); err == nil {
			t.Error("a key that neither master opens: no error")
		}
	})
}

// TestRewrapLeavesThePoolToItsWrappers: a wrapper can use the pool that Rewrap was given, also if that has one connection, before
// Rewrap has its turn and with it. Rewrap waits for a connection as long as for its turn.
func TestRewrapLeavesThePoolToItsWrappers(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			return // Rewrap is for PostgreSQL
		}
		s, next, ids := rewrapTest(t, store, 2)
		cfg := s.pool.Config()
		cfg.MaxConns = 1
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		s.ok(err)
		defer pool.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second) // and not for ever
		defer cancel()
		calls := 0
		asks := &alwaysBefore{KeyWrapper: next, then: func() {
			if calls++; calls == 1 { // so that there is a key left for its turn
				s.ok(s.Shred(ctx, "default", ids[0]))
				s.tell(ids[0], "new")
			}
			var one int
			if err := pool.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil {
				t.Errorf("call %d: %v", calls, err)
			}
		}}
		if n, err := Rewrap(ctx, pool, s.keys.KeyWrapper, asks); err != nil || n != 2 || calls < 3 {
			t.Fatalf("%d keys after %d calls: %v", n, calls, err)
		}
		s.allUnder(next)
		// It has given back what it had: another one gets its turn, and the pool its connection.
		if _, err := rewrapWithin(ctx, pool, s.keys.KeyWrapper, next, time.Second); err != nil {
			t.Fatal(err)
		}

		held, err := pool.Acquire(ctx)
		s.ok(err)
		defer held.Release()
		if _, err := rewrapWithin(ctx, pool, s.keys.KeyWrapper, next, 50*time.Millisecond); err == nil || !strings.Contains(err.Error(), "no connection was free") || !strings.Contains(err.Error(), "run it again") {
			t.Errorf("without a connection: %v", err)
		}
	})
}

// TestRewrapInsideARewrapEnds: a wrapper that starts a Rewrap waits for a turn that its caller has. That one ends with an error,
// also if the pool has no connection for it, and the outer one can go on.
func TestRewrapInsideARewrapEnds(t *testing.T) {
	const wait = 50 * time.Millisecond
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			return // Rewrap is for PostgreSQL
		}
		for name, conns := range map[string]int32{"another connection": 4, "the pool has one": 1} {
			t.Run(name, func(t *testing.T) {
				s, next, ids := rewrapTest(t, e2e.ResourceStore{DB: store.Another(t).DB}, 1)
				cfg := s.pool.Config()
				cfg.MaxConns = conns
				pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
				s.ok(err)
				defer pool.Close()
				// It fails, and does not hang, if the wait has no end.
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				old := s.keys.KeyWrapper
				var inner error
				to := &alwaysBefore{KeyWrapper: next}
				calls := 0
				to.then = func() {
					if calls++; calls == 1 { // so that there is a key left for its turn
						s.ok(s.Shred(ctx, "default", ids[0]))
						s.tell(ids[0], "new")
						return
					}
					_, inner = rewrapWithin(ctx, pool, old, next, wait)
				}
				_, err = rewrapWithin(ctx, pool, old, to, wait)
				s.ok(err)
				if inner == nil || ctx.Err() != nil {
					t.Fatalf("the inner one: %v, %v", inner, ctx.Err())
				}
				for _, says := range []string{"another Rewrap", "may still need the old master", "run it again"} {
					if !strings.Contains(inner.Error(), says) {
						t.Errorf("the inner one does not say %q: %v", says, inner)
					}
				}
				s.allUnder(next)
			})
		}
	})
}
