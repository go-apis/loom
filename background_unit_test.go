package loom

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func watchClient() *Client {
	return &Client{fan: &logFanout{}, watchers: map[chan struct{}]bool{}, readerNudge: make(chan struct{}, 1)}
}

func TestWatchCoalescesAndCancelsIndependently(t *testing.T) {
	c := watchClient()
	a, cancelA := c.Watch()
	b, cancelB := c.Watch()
	defer cancelB()
	for range 1000 {
		c.broadcastLog()
	}
	if len(a) != 1 || len(b) != 1 || len(c.readerNudge) != 1 {
		t.Fatal("wakes must coalesce, independently for every consumer")
	}
	<-a
	<-b
	cancelA()
	cancelA()
	c.broadcastLog()
	if len(a) != 0 || len(b) != 1 {
		t.Fatal("cancel affected the wrong watcher")
	}
}

func TestWatchConcurrentRegistrationAndCancellation(t *testing.T) {
	c := watchClient()
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 100 {
				_, cancel := c.Watch()
				c.broadcastLog()
				cancel()
				cancel()
			}
		})
	}
	wg.Wait()
	if len(c.watchers) != 0 {
		t.Fatal("watchers leaked")
	}
}

func TestStreamLoopPollsAndUnregistersWithFakeTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := watchClient()
		w := httptest.NewRecorder()
		sse, _ := newSSE(w)
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int64
		go c.streamLoop(ctx, sse, func() error { calls.Add(1); return nil })
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("initial calls = %d", calls.Load())
		}
		c.broadcastLog()
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatalf("wake calls = %d", calls.Load())
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if calls.Load() != 3 {
			t.Fatalf("fallback calls = %d", calls.Load())
		}
		time.Sleep(13 * time.Second)
		synctest.Wait()
		if got := w.Body.String(); got != ": ping\n\n" {
			t.Fatalf("heartbeat = %q", got)
		}
		cancel()
		synctest.Wait()
		if len(c.watchers) != 0 {
			t.Fatal("cancelled stream leaked a watcher")
		}
	})
}

func TestStreamLoopStopsOnStepFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := watchClient()
		sse, _ := newSSE(httptest.NewRecorder())
		calls := 0
		go c.streamLoop(context.Background(), sse, func() error { calls++; return errors.New("load failed") })
		synctest.Wait()
		if calls != 1 || len(c.watchers) != 0 {
			t.Fatal("failed stream was not removed")
		}
	})
}

type failingStreamWriter struct {
	header               http.Header
	failWrite, failFlush atomic.Bool
}

func (w *failingStreamWriter) Header() http.Header { return w.header }
func (*failingStreamWriter) WriteHeader(int)       {}
func (w *failingStreamWriter) Write(p []byte) (int, error) {
	if w.failWrite.Load() {
		return 0, errors.New("disconnected")
	}
	return len(p), nil
}
func (*failingStreamWriter) Flush() {}
func (w *failingStreamWriter) FlushError() error {
	if w.failFlush.Load() {
		return errors.New("flush failed")
	}
	return nil
}

func TestSSEPropagatesWriteAndFlushErrors(t *testing.T) {
	for _, flush := range []bool{false, true} {
		t.Run(fmt.Sprintf("flush=%v", flush), func(t *testing.T) {
			w := &failingStreamWriter{header: http.Header{}}
			s, err := newSSE(w)
			if err != nil {
				t.Fatal("initial stream")
			}
			w.failFlush.Store(flush)
			w.failWrite.Store(!flush)
			if err := s.event("42", "change", map[string]int{"v": 1}); err == nil {
				t.Fatal("event swallowed disconnect")
			}
			if err := s.ping(); err == nil {
				t.Fatal("heartbeat swallowed disconnect")
			}
		})
	}
}

func TestStreamLoopStopsOnHeartbeatFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := watchClient()
		w := &failingStreamWriter{header: http.Header{}}
		sse, _ := newSSE(w)
		go c.streamLoop(context.Background(), sse, func() error { return nil })
		synctest.Wait()
		w.failWrite.Store(true)
		time.Sleep(streamHeartbeat)
		synctest.Wait()
		if len(c.watchers) != 0 {
			t.Fatal("disconnected stream retained its watcher")
		}
	})
}

func TestSSEFrame(t *testing.T) {
	w := httptest.NewRecorder()
	s, err := newSSE(w)
	if err != nil {
		t.Fatal("newSSE")
	}
	if err := s.event("42", "changed", map[string]int{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if got, want := w.Body.String(), "id: 42\nevent: changed\ndata: {\"v\":1}\n\n"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if err := s.event("", "", make(chan int)); err == nil {
		t.Fatal("marshal error swallowed")
	}
}

func TestReactionRetriesWithFakeTime(t *testing.T) {
	broken := errors.New("broken")
	for _, tc := range []struct {
		name      string
		fail      int
		err       error
		wantCalls int
		elapsed   time.Duration
	}{
		{"success", 0, nil, 1, 0},
		{"one retry", 1, broken, 2, 100 * time.Millisecond},
		{"two retries", 2, broken, 3, 300 * time.Millisecond},
		{"exhausted", 10, broken, 3, 300 * time.Millisecond},
		{"persistent", 10, Persistent(broken), 1, 0},
		{"not ready", 10, NotYet("pending"), 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				p := &ReactorDef{React: func(context.Context, *Event) ([]Command, error) {
					calls++
					if calls <= tc.fail {
						return nil, tc.err
					}
					return nil, nil
				}}
				start := time.Now()
				_, attempts, err := (&Client{}).reactWithRetry(context.Background(), p, &Event{}, processRetries)
				if attempts != tc.wantCalls {
					t.Fatalf("attempts=%d, want %d", attempts, tc.wantCalls)
				}
				if calls != tc.wantCalls || time.Since(start) != tc.elapsed {
					t.Fatalf("calls=%d elapsed=%s, want %d/%s", calls, time.Since(start), tc.wantCalls, tc.elapsed)
				}
				if tc.fail >= processRetries && !errors.Is(err, tc.err) {
					t.Fatalf("error=%v", err)
				}
				if tc.fail < processRetries && err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestReactionRetryCancellation(t *testing.T) {
	for _, already := range []bool{true, false} {
		t.Run(fmt.Sprintf("already=%v", already), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				calls := 0
				p := &ReactorDef{React: func(context.Context, *Event) ([]Command, error) { calls++; return nil, errors.New("blip") }}
				if already {
					cancel()
				} else {
					go func() { time.Sleep(50 * time.Millisecond); cancel() }()
				}
				if _, _, err := (&Client{}).reactWithRetry(ctx, p, &Event{}, processRetries); !errors.Is(err, context.Canceled) {
					t.Fatalf("error=%v", err)
				}
				want := 1
				if already {
					want = 0
				}
				if calls != want {
					t.Fatalf("calls=%d, want %d", calls, want)
				}
			})
		})
	}
}

type fakeNotificationSession struct {
	notices chan *pgconn.Notification
	pings   []time.Time
	probe   func(context.Context) error
}

func (s *fakeNotificationSession) WaitForNotification(ctx context.Context) (*pgconn.Notification, error) {
	select {
	case n := <-s.notices:
		return n, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (s *fakeNotificationSession) Ping(ctx context.Context) error {
	s.pings = append(s.pings, time.Now())
	if s.probe != nil {
		return s.probe(ctx)
	}
	return nil
}

func TestNotificationSessionKeepaliveWithFakeTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		s := &fakeNotificationSession{notices: make(chan *pgconn.Notification)}
		ctx, cancel := context.WithCancel(context.Background())
		var err error
		go func() { _, err = waitLogNotification(ctx, s) }()
		time.Sleep(61 * time.Second)
		synctest.Wait()
		if !reflect.DeepEqual(s.pings, []time.Time{start.Add(30 * time.Second), start.Add(60 * time.Second)}) {
			t.Fatalf("pings=%v", s.pings)
		}
		cancel()
		synctest.Wait()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error=%v", err)
		}
	})
}

func TestNotificationSessionProbeTimeoutWithFakeTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeNotificationSession{probe: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }}
		start := time.Now()
		if _, err := waitLogNotification(context.Background(), s); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if time.Since(start) != 35*time.Second {
			t.Fatalf("timeout=%s", time.Since(start))
		}
	})
}

func TestNotificationSessionDeliversImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &pgconn.Notification{Payload: "changed"}
		s := &fakeNotificationSession{notices: make(chan *pgconn.Notification, 1)}
		s.notices <- n
		got, err := waitLogNotification(context.Background(), s)
		if got != n || err != nil || len(s.pings) != 0 {
			t.Fatalf("got=%v err=%v pings=%v", got, err, s.pings)
		}
	})
}

func TestPGIdentifierQuotes(t *testing.T) {
	if got := pgIdent(`loom_a"b`); got != `"loom_a""b"` {
		t.Fatalf("identifier=%s", got)
	}
}

func TestNewestRequiresSuccessfulRecentBeatWithFakeTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ready := make(chan struct{})
		c := &Client{beatFreshFor: 20 * time.Second}
		c.setBeatReady(ready)
		if c.newest() {
			t.Fatal("work ran before the first beat")
		}
		close(ready) // the first beat failed: readiness is not a successful check
		if c.newest() {
			t.Fatal("work ran without any successful beat")
		}
		at := time.Now()
		c.beatAt.Store(&at)
		if !c.newest() {
			t.Fatal("fresh newest instance blocked")
		}
		time.Sleep(20*time.Second - time.Nanosecond)
		if !c.newest() {
			t.Fatal("fresh beat expired early")
		}
		time.Sleep(time.Nanosecond)
		if c.newest() {
			t.Fatal("resumed instance trusted an expired generation check")
		}
		at = time.Now()
		c.beatAt.Store(&at)
		c.superseded.Store(true)
		if c.newest() {
			t.Fatal("superseded instance ran work")
		}
		c.superseded.Store(false)
		if !c.newest() {
			t.Fatal("successful refresh did not restore work")
		}
	})
}

func TestNewestWithoutGenerationsKeepsExistingBehavior(t *testing.T) {
	c := &Client{}
	if !c.newest() {
		t.Fatal("unstarted client blocked direct work")
	}
	c.setBeatReady(make(chan struct{}))
	close(c.beatReady())
	if !c.newest() {
		t.Fatal("generation-disabled client needs no heartbeat")
	}
}

func TestStaleGenerationDoesNotTakeAProcessStep(t *testing.T) {
	ready := make(chan struct{})
	close(ready)
	c := &Client{beatFreshFor: time.Second}
	c.setBeatReady(ready)
	c.leader.Store(true)
	pos := &runnerPos{known: true}
	n, err := c.processStep(&ReactorDef{Name: "stale"}, []string{"T"}, pos)(context.Background())
	if n != 0 || err != nil || pos.known {
		t.Fatalf("stale process stepped: n=%d err=%v known=%v", n, err, pos.known)
	}
}

type setupFailureWriter struct {
	failingStreamWriter
	statuses []int
}

func (w *setupFailureWriter) WriteHeader(status int) { w.statuses = append(w.statuses, status) }
func TestSSESetupDisconnectDoesNotWriteAnotherStatus(t *testing.T) {
	w := &setupFailureWriter{failingStreamWriter: failingStreamWriter{header: http.Header{}}}
	w.failFlush.Store(true)
	req := httptest.NewRequest(http.MethodGet, "/?namespace=default", nil)
	req.SetPathValue("id", "11111111-1111-1111-1111-111111111111")
	(&Client{}).docStream(w, req, func(string, uuid.UUID) (any, error) { t.Fatal("loaded after failed setup"); return nil, nil })
	if !reflect.DeepEqual(w.statuses, []int{http.StatusOK}) {
		t.Fatalf("statuses after disconnect=%v, want only 200", w.statuses)
	}
}
