package loom

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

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
