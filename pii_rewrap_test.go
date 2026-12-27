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

// Two at once do each key once between them.
func TestTwoRewrapsAtOnce(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			t.Skip("Rewrap is for PostgreSQL")
		}
		s := replacedClient(t, store, 100)
		ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
		for _, id := range ids {
			s.tell(id, "x")
		}
		to, err := LocalKeys(bytes.Repeat([]byte("n"), 32))
		s.ok(err)
		others := 0
		first := &wrapHook{to, func() {
			others, err = Rewrap(t.Context(), s.pool, s.keys, to)
			s.ok(err)
		}}
		n, err := Rewrap(t.Context(), s.pool, s.keys, first)
		s.ok(err)
		if n != 0 || others != len(ids) {
			t.Errorf("rewrapped %d and %d keys of %d", n, others, len(ids))
		}
		s.keys.KeyWrapper = to
		for _, id := range ids {
			s.fresh().loads("default", id, "x", 1)
		}
	})
}
