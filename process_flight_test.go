package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// flightProbe is the process "ship", which reacts to every Noted with an
// effect that is recorded and may be held up.
type flightProbe struct {
	mu      sync.Mutex
	handed  []string // every delivery that was not made to fail
	started []string // in the order that effects began
	done    []string // in the order that they ended
	running map[string]int
	most    int  // effects at once
	overlap bool // two effects of one instance at once
	gates   map[string]chan struct{}
	fail    map[string]int // how many more deliveries of an event fail
}

func flightName(e *Event) string {
	return fmt.Sprintf("%s/%s/%d@%d", e.Namespace, e.AggregateType, e.AggregateID[15], e.Version)
}

// hold has the effect of the named event wait until the answer is called.
func (p *flightProbe) hold(name string) (release func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.gates == nil {
		p.gates = map[string]chan struct{}{}
	}
	gate := make(chan struct{})
	p.gates[name] = gate
	return sync.OnceFunc(func() { close(gate) })
}

func (p *flightProbe) react(ctx context.Context, e *Event) ([]Command, error) {
	name := flightName(e)
	p.mu.Lock()
	failing := p.fail[name] > 0
	if failing {
		p.fail[name]--
	} else {
		p.handed = append(p.handed, name)
	}
	p.mu.Unlock()
	if failing {
		return nil, errors.New("not today")
	}
	_, err := Once(ctx, "ship", func(ctx context.Context) (string, error) {
		instance, _, _ := strings.Cut(name, "@")
		p.mu.Lock()
		if p.running == nil {
			p.running = map[string]int{}
		}
		p.started = append(p.started, name)
		p.running[instance]++
		p.overlap = p.overlap || p.running[instance] > 1
		at := 0
		for _, n := range p.running {
			at += n
		}
		p.most = max(p.most, at)
		gate := p.gates[name]
		p.mu.Unlock()
		var err error
		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.running[instance]--
		if err == nil {
			p.done = append(p.done, name)
		}
		return name, err
	})
	return nil, err
}

// of answers what began and what ended of one instance ("" for all).
func (p *flightProbe) of(instance string) (started, done []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pick := func(all []string) (out []string) {
		for _, name := range all {
			if instance == "" || strings.HasPrefix(name, instance+"@") {
				out = append(out, name)
			}
		}
		return out
	}
	return pick(p.started), pick(p.done)
}

func flightRun(instance string, first, last int) (names []string) {
	for v := first; v <= last; v++ {
		names = append(names, fmt.Sprintf("%s@%d", instance, v))
	}
	return names
}

// flightClient has no bound on "ship" if limit is 0.
func flightClient(t *testing.T, store e2e.ResourceStore, p *flightProbe, limit int, opts ...func(*Config)) *Client {
	t.Helper()
	r := onlineRebuildRegistry(false)
	r.Projections = nil
	r.Aggregates = append(r.Aggregates, &AggregateDef{Name: "Memo", NewState: r.Aggregates[0].NewState})
	r.Events = append(r.Events, &EventDef{Name: "Ignored", New: func() any { return &onlineNote{} }})
	r.Processes = []*ReactorDef{{Name: "ship", Events: []string{"Noted"}, Effects: []string{"ship"},
		From: FromOrigin, React: p.react}}
	cfg := Config{Registry: r, DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1,
		CheckpointEvery: 20 * time.Millisecond}
	if limit > 0 {
		cfg.ProcessConcurrency = map[string]int{"ship": limit}
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	var file *sqliteStorage
	// runs once the store is closed and before its directory is removed: a
	// loop that is still ending would write to it
	t.Cleanup(func() {
		if file != nil {
			flightWait(t, "the store to be let go", func() bool { return file.db.Stats().OpenConnections == 0 })
		}
	})
	c := openResourceTest(t, cfg)
	file, _ = c.db.(*sqliteStorage) // a test may wrap c.db
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// flightStart starts a client; stop ends it and waits for its reactions.
func flightStart(t *testing.T, c *Client) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stop = func() {
		cancel()
		flightWait(t, "the client to stop", func() bool { return c.procSteps.Load() == 0 && !c.leading() })
	}
	t.Cleanup(stop)
	if err := c.Start(ctx, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	return stop
}

func flightWait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// flightFaults fails the reads that look past ignored events, while there are
// any left to fail.
type flightFaults struct {
	Storage
	left atomic.Int32
}

type flightFault struct{}

func (flightFault) Scan(...any) error { return errors.New("the connection is gone") }

func (s *flightFaults) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if strings.Contains(sql, "WITH w AS") && s.left.Add(-1) >= 0 {
		return flightFault{}
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

// flightRetry has "ship" retry durably.
func flightRetry(max int, wait time.Duration) func(*Config) {
	return func(cfg *Config) {
		cfg.Registry.Processes[0].Retry = &RetryPolicy{Max: max, Min: wait, MaxBackoff: wait}
	}
}

// flightForeign has "ship" react to Told of another service too.
func flightForeign(bus Bus) func(*Config) {
	return func(cfg *Config) {
		cfg.Bus = bus
		cfg.Registry.Events = append(cfg.Registry.Events, &EventDef{Name: "Told", Service: "far", New: func() any { return &onlineNote{} }})
		cfg.Registry.Processes[0].Events = append(cfg.Registry.Processes[0].Events, "Told")
	}
}

// flightTold is "default/Note/9@1".
var flightTold = &Envelope{Service: "far", Namespace: "default", AggregateType: "Note", AggregateID: uuid.UUID{15: 9}.String(),
	Version: 1, GlobalSeq: 1, Type: "Told", SchemaVersion: 1, Data: json.RawMessage(`{}`)}

// flightAppend appends events of consecutive versions to an instance
// ("ns/Aggregate/id") and answers their sequences.
func flightAppend(t *testing.T, c *Client, typ, instance string, first, last int, data any) (seqs []int64) {
	t.Helper()
	part := strings.Split(instance, "/")
	var id uuid.UUID
	if _, err := fmt.Sscan(part[2], &id[15]); err != nil {
		t.Fatal(err)
	}
	var evts []*Event
	for v := first; v <= last; v++ {
		evts = append(evts, &Event{Service: c.reg.Service, Namespace: part[0], AggregateType: part[1], AggregateID: id,
			Version: v, Type: typ, SchemaVersion: 1, At: nowUTC(), Data: data})
	}
	tx, err := c.db.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if err := c.appendEvents(t.Context(), tx, evts); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, evt := range evts {
		seqs = append(seqs, evt.GlobalSeq)
	}
	return seqs
}

func flightNotes(t *testing.T, c *Client, instance string, first, last int) (seqs []int64) {
	t.Helper()
	return flightAppend(t, c, "Noted", instance, first, last, map[string]any{"email": "x"})
}

// flightRow is the stored progress of "ship", zero before it has any.
func flightRow(t *testing.T, c *Client) (seq int64, past flightAhead) {
	t.Helper()
	var ahead string
	if err := c.db.QueryRow(t.Context(), `SELECT global_seq, ahead FROM loom_checkpoints WHERE service=$1 AND runner=$2`,
		c.reg.Service, "process:ship").Scan(&seq, &ahead); err != nil && !errors.Is(err, ErrNoRows) {
		t.Fatal(err)
	}
	if ahead != "" {
		if err := json.Unmarshal([]byte(ahead), &past); err != nil {
			t.Fatal(err)
		}
	}
	return seq, past
}

func flightSame(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s:\n got %v\nwant %v", what, got, want)
	}
}

const flightA, flightB = "default/Note/1", "default/Note/2"

func TestProductGapG08(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("a blocked instance holds up no other", func(t *testing.T) {
			p := &flightProbe{}
			c := flightClient(t, store.Another(t), p, 8)
			release := p.hold(flightA + "@1")
			defer release()
			flightStart(t, c)
			first := flightNotes(t, c, flightA, 1, 1)[0]
			flightWait(t, "A's first effect", func() bool { s, _ := p.of(flightA); return len(s) == 1 })

			// the same ID elsewhere is another instance
			others := []string{flightB, "other/Note/1", "default/Memo/1"}
			for v := 1; v <= 4; v++ {
				for _, instance := range others {
					flightNotes(t, c, instance, v, v)
				}
				flightNotes(t, c, flightA, v+1, v+1)
			}
			flightNotes(t, c, flightA, 6, 60) // more than are held
			last := flightAppend(t, c, "Ignored", flightB, 5, 5, map[string]any{})[0]
			for _, instance := range others {
				flightWait(t, instance, func() bool { _, d := p.of(instance); return len(d) == 4 })
				_, done := p.of(instance)
				flightSame(t, instance, done, flightRun(instance, 1, 4))
			}
			started, done := p.of(flightA)
			flightSame(t, "A began while blocked", started, flightRun(flightA, 1, 1))
			flightSame(t, "A ended while blocked", done, nil)
			flightWait(t, "the finished events to be kept", func() bool { _, past := flightRow(t, c); return past.Upto > first })
			if seq, _ := flightRow(t, c); seq >= first {
				t.Fatalf("checkpoint at %d passed the unfinished event %d", seq, first)
			}

			release()
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == last })
			started, done = p.of(flightA)
			flightSame(t, "A began", started, flightRun(flightA, 1, 60))
			flightSame(t, "A ended", done, flightRun(flightA, 1, 60))
			if _, past := flightRow(t, c); past.Upto != 0 {
				t.Fatalf("nothing is unfinished, but the row holds %+v", past)
			}
			if p.overlap {
				t.Fatal("two events of one instance were delivered at once")
			}
		})

		t.Run("the bound holds", func(t *testing.T) {
			const limit = 3
			p := &flightProbe{}
			c := flightClient(t, store.Another(t), p, limit)
			var releases []func()
			var last int64
			for i := 1; i <= 8; i++ {
				instance := fmt.Sprintf("default/Note/%d", i)
				releases = append(releases, p.hold(instance+"@1"))
				last = flightNotes(t, c, instance, 1, 2)[1]
			}
			flightStart(t, c)
			flightWait(t, "the bound", func() bool { s, _ := p.of(""); return len(s) == limit })
			time.Sleep(200 * time.Millisecond) // several polls
			if s, _ := p.of(""); len(s) != limit {
				t.Fatalf("%d effects began, want %d: %v", len(s), limit, s)
			}
			for _, release := range releases {
				release()
			}
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == last })
			if p.most != limit || p.overlap {
				t.Fatalf("at most %d effects at once, want %d; overlap within an instance: %v", p.most, limit, p.overlap)
			}
		})

		t.Run("a pile behind a blocked instance holds up no other", func(t *testing.T) {
			const pile = 3000 // several read batches, and far more than are held
			own := store.Another(t)
			p := &flightProbe{}
			c := flightClient(t, own, p, 4)
			p.hold(flightA + "@1") // for good
			stop := flightStart(t, c)
			first := flightNotes(t, c, flightA, 1, pile)[0]
			b := flightNotes(t, c, flightB, 1, 40)
			flightWait(t, "B", func() bool { _, d := p.of(flightB); return len(d) == 40 })
			flightWait(t, "B to be kept", func() bool { _, past := flightRow(t, c); return past.Upto == b[39] })
			if seq, past := flightRow(t, c); seq >= first || len(past.Open) != 1 || past.Open[0].Seq != first {
				t.Fatalf("row at %d with %+v, want it below %d with A open from there", seq, past, first)
			}
			stop()
			pagingExec(t, c.db, `DELETE FROM loom_effects`) // so that a delivery shows as an effect

			p = &flightProbe{}
			c = flightClient(t, own, p, 4)
			release := p.hold(flightA + "@1")
			defer release()
			flightStart(t, c)
			flightWait(t, "A's first effect", func() bool { s, _ := p.of(flightA); return len(s) == 1 })
			flightNotes(t, c, flightB, 41, 80)
			flightWait(t, "B after the restart", func() bool { _, d := p.of(flightB); return len(d) == 40 })
			started, _ := p.of(flightA)
			flightSame(t, "A began while blocked", started, flightRun(flightA, 1, 1))
			release()
			flightWait(t, "A to get on", func() bool { _, d := p.of(flightA); return len(d) >= 100 })
			_, done := p.of(flightA)
			flightSame(t, "A", done, flightRun(flightA, 1, len(done)))
			_, done = p.of(flightB)
			flightSame(t, "B after the restart", done, flightRun(flightB, 41, 80))
		})

		t.Run("a read that fails takes nothing up again", func(t *testing.T) {
			p := &flightProbe{}
			c := flightClient(t, store.Another(t), p, 4)
			faults := &flightFaults{Storage: c.db}
			faults.left.Store(2) // one for each full batch below
			c.db = faults
			release := p.hold(flightA + "@1")
			defer release()
			// a full batch that ends in ignored events, so that the flight looks
			// for where they end
			first := flightNotes(t, c, flightA, 1, 3)[0]
			flightNotes(t, c, flightB, 1, 1)
			flightAppend(t, c, "Ignored", "default/Memo/3", 1, 2*logBatch, map[string]any{})
			flightStart(t, c)
			flightWait(t, "the reads to fail", func() bool { return faults.left.Load() <= 0 })
			last := flightNotes(t, c, flightA, 4, 5)[1]
			flightNotes(t, c, flightB, 2, 2)
			flightWait(t, "B", func() bool { _, d := p.of(flightB); return len(d) == 2 })
			if seq, _ := flightRow(t, c); seq >= first {
				t.Fatalf("checkpoint at %d passed the unfinished event %d", seq, first)
			}
			release()
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq > last })
			p.mu.Lock()
			defer p.mu.Unlock()
			var a, b []string
			for _, name := range p.handed {
				if strings.HasPrefix(name, flightA+"@") {
					a = append(a, name)
				} else {
					b = append(b, name)
				}
			}
			flightSame(t, "A was handed", a, flightRun(flightA, 1, 5))
			flightSame(t, "B was handed", b, flightRun(flightB, 1, 2))
		})

		t.Run("a durable retry holds up its instance alone", func(t *testing.T) {
			for _, tc := range []struct {
				name        string
				fails, park int
			}{{"until it is handled", processRetries + 1, 0}, {"until it is parked", 100, 1}} {
				t.Run(tc.name, func(t *testing.T) {
					p := &flightProbe{fail: map[string]int{flightA + "@1": tc.fails}}
					c := flightClient(t, store.Another(t), p, 2, flightRetry(2, 700*time.Millisecond))
					flightStart(t, c)
					a := flightNotes(t, c, flightA, 1, 3)
					flightWait(t, "the retry to be armed", func() bool {
						n := 0
						if err := c.db.QueryRow(t.Context(), `SELECT count(*) FROM loom_timers WHERE command_type=$1`, retryTimerType).Scan(&n); err != nil {
							t.Fatal(err)
						}
						return n == 1
					})
					last := flightNotes(t, c, flightB, 1, 3)[2]
					flightWait(t, "B", func() bool { _, d := p.of(flightB); return len(d) == 3 })
					if s, _ := p.of(flightA); s != nil {
						t.Fatalf("A went on past the event that waits for a retry: %v", s)
					}
					if seq, _ := flightRow(t, c); seq >= a[0] {
						t.Fatalf("checkpoint at %d passed the event %d, which waits for a retry", seq, a[0])
					}
					flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == last })
					_, done := p.of(flightA)
					flightSame(t, "A", done, flightRun(flightA, 1+tc.park, 3))
					letters, err := c.DeadLetters(t.Context(), 10)
					if err != nil || len(letters) != tc.park {
						t.Fatalf("%d dead letters, want %d: %v", len(letters), tc.park, err)
					}
				})
			}
		})

		t.Run("durable retries keep to the bound", func(t *testing.T) {
			const limit, all = 2, 8
			p := &flightProbe{fail: map[string]int{}}
			var releases []func()
			for i := 1; i <= all; i++ {
				name := fmt.Sprintf("default/Note/%d@1", i)
				p.fail[name] = processRetries
				releases = append(releases, p.hold(name))
			}
			c := flightClient(t, store.Another(t), p, limit, flightRetry(5, 10*time.Millisecond))
			flightStart(t, c)
			var last int64
			for i := 1; i <= all; i++ {
				last = flightNotes(t, c, fmt.Sprintf("default/Note/%d", i), 1, 2)[1]
			}
			flightWait(t, "the bound", func() bool { s, _ := p.of(""); return len(s) == limit })
			time.Sleep(500 * time.Millisecond) // every other retry is due by now
			if s, _ := p.of(""); len(s) != limit {
				t.Fatalf("%d effects began, want %d: %v", len(s), limit, s)
			}
			for _, release := range releases {
				release()
			}
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == last })
			if p.most != limit || p.overlap {
				t.Fatalf("at most %d effects at once, want %d; overlap within an instance: %v", p.most, limit, p.overlap)
			}
		})

		t.Run("whatever else delivers keeps to the bound", func(t *testing.T) {
			p := &flightProbe{fail: map[string]int{flightA + "@1": processRetries}}
			bus := NewMemoryBus()
			c := flightClient(t, store.Another(t), p, 1, flightForeign(bus))
			release := p.hold(flightB + "@1")
			defer release()
			flightStart(t, c)
			flightNotes(t, c, flightA, 1, 1)
			var letters []DeadLetter
			flightWait(t, "A to be parked", func() bool {
				var err error
				if letters, err = c.DeadLetters(t.Context(), 10); err != nil {
					t.Fatal(err)
				}
				return len(letters) == 1
			})
			flightNotes(t, c, flightB, 1, 1)
			flightWait(t, "B's effect", func() bool { s, _ := p.of(flightB); return len(s) == 1 })

			var wg sync.WaitGroup
			errs := make(chan error, 3)
			for _, deliver := range []func() error{
				func() error { return c.RedriveDeadLetter(context.Background(), letters[0].ID) },
				func() error {
					_, err := c.ReplayProcess(context.Background(), "ship", ReplayOptions{AggregateID: uuid.UUID{15: 1}})
					return err
				},
				func() error {
					return bus.Publish(context.Background(), flightTold)
				},
			} {
				wg.Go(func() { errs <- deliver() })
			}
			time.Sleep(200 * time.Millisecond)
			if s, _ := p.of(""); len(s) != 1 {
				t.Errorf("began beside the one that the bound allows: %v", s)
			}
			release()
			wg.Wait()
			for range 3 {
				if err := <-errs; err != nil {
					t.Error(err)
				}
			}
			if s, _ := p.of(""); p.most != 1 || len(s) != 4 {
				t.Fatalf("at most %d effects at once, want 1; began %v", p.most, s)
			}
		})

		t.Run("a foreign event's durable retry keeps to the bound", func(t *testing.T) {
			p := &flightProbe{fail: map[string]int{"default/Note/9@1": processRetries}}
			bus := NewMemoryBus()
			c := flightClient(t, store.Another(t), p, 1, flightRetry(5, time.Second), flightForeign(bus))
			release := p.hold(flightB + "@1")
			defer release()
			flightStart(t, c)
			// arms the retry, once the client takes foreign events
			flightWait(t, "the foreign event", func() bool { return bus.Publish(t.Context(), flightTold) == nil })
			flightNotes(t, c, flightB, 1, 1)
			flightWait(t, "B's effect", func() bool { s, _ := p.of(flightB); return len(s) == 1 })
			time.Sleep(1500 * time.Millisecond) // the retry is due by now
			if s, _ := p.of(""); len(s) != 1 {
				t.Fatalf("began beside the one that the bound allows: %v", s)
			}
			release()
			flightWait(t, "the retry", func() bool { _, d := p.of("default/Note/9"); return len(d) == 1 })
			if p.most != 1 {
				t.Fatalf("at most %d effects at once, want 1", p.most)
			}
		})

		t.Run("a retry of before is fired in its turn", func(t *testing.T) {
			own := store.Another(t)
			p := &flightProbe{fail: map[string]int{flightA + "@1": processRetries}}
			c := flightClient(t, own, p, 0, flightRetry(5, 2*time.Second))
			stop := flightStart(t, c)
			first := flightNotes(t, c, flightA, 1, 1)[0]
			// a process that is not named moves on past it
			flightWait(t, "the retry to be passed", func() bool { seq, _ := flightRow(t, c); return seq == first })
			stop()

			p = &flightProbe{}
			c = flightClient(t, own, p, 2, flightRetry(5, 2*time.Second))
			flightStart(t, c)
			last := flightNotes(t, c, flightA, 2, 2)[0]
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == last })
			_, done := p.of(flightA)
			flightSame(t, "A", done, flightRun(flightA, 1, 2))
		})

		t.Run("a restart takes up what was unfinished", func(t *testing.T) {
			own := store.Another(t)
			p := &flightProbe{}
			c := flightClient(t, own, p, 4)
			p.hold(flightA + "@1") // for good
			stop := flightStart(t, c)
			a := flightNotes(t, c, flightA, 1, 2)
			b := flightNotes(t, c, flightB, 1, 2)
			a = append(a, flightNotes(t, c, flightA, 3, 3)...)
			b = append(b, flightNotes(t, c, flightB, 3, 3)...)
			flightWait(t, "B to be kept", func() bool { _, past := flightRow(t, c); return past.Upto == b[2] })
			seq, past := flightRow(t, c)
			if seq >= a[0] || past.From != seq || len(past.Open) != 1 || past.Open[0].Seq != a[0] || past.Open[0].ID[15] != 1 {
				t.Fatalf("row at %d with %+v, want it below %d with A open from there", seq, past, a[0])
			}
			stop()
			pagingExec(t, c.db, `DELETE FROM loom_effects`) // so that a delivery shows as an effect

			p = &flightProbe{}
			c = flightClient(t, own, p, 4)
			stop = flightStart(t, c)
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == b[2] })
			_, done := p.of("")
			flightSame(t, "delivered after the restart", done, flightRun(flightA, 1, 3))
			stop()

			// a rewind voids what was kept: everything past it comes again
			pagingExec(t, c.db, `DELETE FROM loom_effects`)
			stale, _ := json.Marshal(flightAhead{From: a[1], Upto: b[2]})
			pagingExec(t, c.db, `UPDATE loom_checkpoints SET global_seq=$1, ahead=$2 WHERE runner='process:ship'`, a[0], string(stale))
			p = &flightProbe{}
			c = flightClient(t, own, p, 4)
			flightStart(t, c)
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == b[2] })
			_, done = p.of(flightA)
			flightSame(t, "A after the rewind", done, flightRun(flightA, 2, 3))
			_, done = p.of(flightB)
			flightSame(t, "B after the rewind", done, flightRun(flightB, 1, 3))
		})

		t.Run("an event that cannot be handled is not skipped", func(t *testing.T) {
			p := &flightProbe{}
			c := flightClient(t, store.Another(t), p, 4)
			flightStart(t, c)
			bad := flightAppend(t, c, "Noted", flightA, 1, 1, map[string]any{"email": 5})[0] // does not decode
			flightNotes(t, c, flightA, 2, 2)
			last := flightNotes(t, c, flightB, 1, 3)[2]
			flightWait(t, "B", func() bool { _, d := p.of(flightB); return len(d) == 3 })
			flightWait(t, "B to be kept", func() bool { _, past := flightRow(t, c); return past.Upto == last })
			if seq, _ := flightRow(t, c); seq >= bad {
				t.Fatalf("checkpoint at %d passed the unhandled event %d", seq, bad)
			}
			if s, _ := p.of(flightA); s != nil {
				t.Fatalf("A went on past its unhandled event: %v", s)
			}
			pagingExec(t, c.db, `UPDATE loom_events SET data='{"email":"x"}' WHERE global_seq=$1`, bad)
			c.fan.flush()
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == last })
			_, done := p.of(flightA)
			flightSame(t, "A", done, flightRun(flightA, 1, 2))
		})

		t.Run("a store of before is migrated", func(t *testing.T) {
			p := &flightProbe{}
			c := flightClient(t, store.Another(t), p, 2)
			pagingExec(t, c.db, `ALTER TABLE loom_checkpoints DROP COLUMN ahead`)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			flightStart(t, c)
			last := flightNotes(t, c, flightA, 1, 2)[1]
			flightWait(t, "the whole log", func() bool { seq, _ := flightRow(t, c); return seq == last })
		})

		t.Run("a bound must name a process and be positive", func(t *testing.T) {
			for name, n := range map[string]int{"shop": 2, "ship": 0} {
				r := onlineRebuildRegistry(false)
				r.Processes = []*ReactorDef{{Name: "ship", Events: []string{"Noted"}, React: (&flightProbe{}).react}}
				_, err := New(Config{Registry: r, DB: store.DB, SQLitePath: store.SQLitePath, ProcessConcurrency: map[string]int{name: n}})
				if err == nil || !strings.Contains(err.Error(), "Config.ProcessConcurrency") {
					t.Errorf("%s: %d: %v", name, n, err)
				}
			}
		})
	})
}
