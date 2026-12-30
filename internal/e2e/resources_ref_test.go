package e2e_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
)

// sameRef compares as JSON: PostgreSQL does not keep a reference's spelling.
func sameRef(t *testing.T, a, b json.RawMessage) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatalf("%q: %v", a, err)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatalf("%q: %v", b, err)
	}
	return reflect.DeepEqual(x, y)
}

func TestProductGapG07(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		h := newHeldLease(t, store.Own(t), time.Minute, false)
		h.driver = &leakyDriver{resourceBackend: h.backend, fails: map[string]string{}} // its refs are JSON objects
		c, stop := h.open(t, false)
		// Nothing has started it yet.
		if pod := h.sees(t, loom.ResourceRequested); pod.Ref != nil {
			t.Fatalf("a look was told %s before the start", pod.Ref)
		}
		// restart replaces the controller, and forgets what looks were told.
		restart := func() {
			t.Helper()
			stop()
			if h.clock.Settle() != nil {
				t.Fatal("the old controller did not end")
			}
			h.mu.Lock()
			h.told = loom.Looking{}
			h.mu.Unlock()
			c = h.client(t, true)
			stop = h.start(t, c)
		}
		// bound is what the backend itself has for the nth start.
		bound := func(n int) loom.ResourceHandle {
			t.Helper()
			h.backend.mu.Lock()
			key := h.backend.keys[n-1]
			h.backend.mu.Unlock()
			handle, found, err := h.driver.Find(ctx, key)
			if err != nil || !found {
				t.Fatalf("found=%v err=%v", found, err)
			}
			return handle
		}
		check := func(when string, pod loom.ResourceRecord, attempt int, want loom.ResourceHandle) {
			t.Helper()
			if pod.Attempt != attempt || pod.Outside != want.Key.Name || !sameRef(t, pod.Ref, want.Ref) {
				t.Fatalf("%s: told %+v with ref %s, want attempt %d of %s with %s", when, pod, pod.Ref, attempt, want.Key.Name, want.Ref)
			}
			if strings.Contains(string(want.Ref), pod.Name) || strings.Contains(string(want.Ref), pod.Outside) {
				t.Fatalf("the ref %s is not distinct from the names %s and %s", want.Ref, pod.Name, pod.Outside)
			}
		}

		restart()
		pod, first := h.sees(t, loom.ResourceRunning), bound(1)
		check("started", pod, 1, first)
		clear(pod.Ref) // a look's copy is its own
		h.more(t, 2)
		check("a later look", h.sees(t, loom.ResourceRunning), 1, first)

		restart()
		check("after a restart", h.sees(t, loom.ResourceRunning), 1, first)
		h.backend.want(t, 1, 1)

		// Only the look is told.
		h.mu.Lock()
		shown, err := json.Marshal([]any{h.told, h.notes})
		h.mu.Unlock()
		if err != nil || strings.Contains(string(shown), sentinel) {
			t.Fatalf("%v: %s", err, shown)
		}
		if r := h.pod(t, c); r.Ref != nil {
			t.Fatalf("an inspection shows %s", r.Ref)
		}

		// The next attempt is another binding, with a reference of its own.
		h.say(func(ctx context.Context) error {
			if pod, _ := loom.LookingAt(ctx).Resource("pod"); pod.Attempt == 1 && pod.Status == loom.ResourceRunning {
				return loom.Restart(ctx, "pod", map[string]any{"template": "job"})
			}
			return nil
		})
		h.until(t, "the second pod", func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			pod, _ = h.told.Resource("pod")
			return pod.Attempt == 2 && pod.Status == loom.ResourceRunning
		})
		second := bound(2)
		check("replaced", pod, 2, second)
		if sameRef(t, first.Ref, second.Ref) {
			t.Fatalf("both attempts have %s", first.Ref)
		}
		restart()
		check("replaced, after a restart", h.sees(t, loom.ResourceRunning), 2, second)
	})
}
