package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// stopTimeout is every resource's in these tests.
const stopTimeout = 10 * time.Second

// releaseBackend keeps instances by their identity and names them pod/1. It
// fails the test if two attempts at one resource are ever live together, or
// if two calls to Stop for one loop overlap.
type releaseBackend struct {
	inventoryTestDriver
	t      *testing.T
	replay bool

	mu       sync.Mutex
	nextID   int
	names    map[string]string         // outside name to resource/attempt
	live     map[string]ResourceHandle // by outside name
	exited   map[string]bool
	created  map[string]int // by resource/attempt
	calls    []string
	stopping int

	start func(ResourceKey) (ResourceHandle, error) // stands in for Start when set
	stop  func(name string) error                   // runs before an instance is removed
	alive func(name string) error
	find  func(name string) error
}

func (d *releaseBackend) ReplaySafe() bool { return d.replay }

func (d *releaseBackend) called(call, outside string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, call+" "+d.names[outside])
	return d.names[outside]
}

func (d *releaseBackend) create(key ResourceKey) ResourceHandle {
	d.mu.Lock()
	defer d.mu.Unlock()
	name := d.names[key.Name]
	resource, _, _ := strings.Cut(name, "/")
	for outside := range d.live {
		if strings.HasPrefix(d.names[outside], resource+"/") {
			d.t.Errorf("%s was created beside %s", name, d.names[outside])
		}
	}
	d.nextID++
	h := ResourceHandle{Key: key, Ref: json.RawMessage(fmt.Sprint(d.nextID))}
	d.live[key.Name] = h
	d.created[name]++
	return h
}

func (d *releaseBackend) Start(_ context.Context, key ResourceKey, _ json.RawMessage) (ResourceHandle, error) {
	d.called("start", key.Name)
	if d.start != nil {
		return d.start(key)
	}
	return d.create(key), nil
}

func (d *releaseBackend) Find(_ context.Context, key ResourceKey) (ResourceHandle, bool, error) {
	name := d.called("find", key.Name)
	if d.find != nil {
		if err := d.find(name); err != nil {
			return ResourceHandle{}, false, err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	h, ok := d.live[key.Name]
	return h, ok, nil
}

func (d *releaseBackend) Alive(_ context.Context, h ResourceHandle) (ResourceStatus, error) {
	name := d.called("alive", h.Key.Name)
	if d.alive != nil {
		if err := d.alive(name); err != nil {
			return ResourceStatus{}, err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.live[h.Key.Name]; !ok {
		return ResourceStatus{State: ResourceGone}, nil
	}
	if d.exited[h.Key.Name] {
		return ResourceStatus{State: ResourceExited}, nil
	}
	return ResourceStatus{State: ResourceRunning}, nil
}

func (d *releaseBackend) Stop(_ context.Context, h ResourceHandle) error {
	name := d.called("stop", h.Key.Name)
	d.mu.Lock()
	if d.stopping++; d.stopping > 1 {
		d.t.Errorf("%s is stopped during another stop", name)
	}
	stop := d.stop
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.stopping--
	}()
	if stop != nil {
		if err := stop(name); err != nil {
			return err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if live, ok := d.live[h.Key.Name]; ok {
		if string(live.Ref) != string(h.Ref) || live.Key != h.Key {
			d.t.Errorf("stopped %+v by the handle %+v", live, h)
		}
		delete(d.live, h.Key.Name)
	}
	return nil
}

// took answers the calls since it was last asked.
func (d *releaseBackend) took() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	calls := strings.Join(d.calls, ", ")
	d.calls = nil
	return calls
}

// releases is one supervised loop with a pod and an egress. Nothing runs by
// itself: work and look do what is due at the instant of a clock that only
// advance moves, which is also the store's.
type releases struct {
	*Client
	t        *testing.T
	backend  *releaseBackend
	in       loopInstance
	parent   uuid.UUID
	client   func() *Client // another controller on the same store and clock
	schedule *faultschedule.Schedule
	elapsed  time.Duration

	say   func(context.Context) error
	looks int
	told  Looking
	heard []string    // every note a successful look was told
	child []ChildNote // every note the parent was told
}

func newReleases(t *testing.T, store e2e.ResourceStore, change ...func(*Config)) *releases {
	t.Helper()
	h := &releases{
		t: t, in: newResourceTestInstance(), parent: uuid.New(),
		schedule: faultschedule.New(0, time.Now().UTC().Truncate(time.Microsecond)),
		backend: &releaseBackend{t: t, names: map[string]string{}, live: map[string]ResourceHandle{},
			exited: map[string]bool{}, created: map[string]int{}},
	}
	h.client = func() *Client {
		cfg := resourceTestConfig(store, h.backend)
		cfg.Logger = slog.New(slog.DiscardHandler)
		lease := cfg.Registry.Aggregates[0]
		for i := range lease.Resources {
			lease.Resources[i].StartTimeout, lease.Resources[i].StopTimeout = time.Minute, stopTimeout
		}
		lease.NewState = func() AggregateState { return &intentState{} }
		lease.Parent = &ParentDef{Aggregate: "Node", ID: func(AggregateState) any { return h.parent }}
		lease.Look = func(ctx context.Context) ([]Command, error) {
			h.looks++
			h.told = LookingAt(ctx)
			if err := h.say(ctx); err != nil {
				return nil, err
			}
			for _, n := range h.told.ResourceNotes {
				h.heard = append(h.heard, fmt.Sprintf("%s/%d %s", n.Name, n.Attempt, n.What))
			}
			return nil, nil
		}
		lease.Commands = []*CommandDef{{
			Name: "NoteLease", New: func() Command { return &intentCommand{} }, Emits: []string{"LeaseNoted"},
			Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{&intentEvent{}}, nil },
		}}
		cfg.Registry.Aggregates = append(cfg.Registry.Aggregates, &AggregateDef{Name: "Node", Look: func(ctx context.Context) ([]Command, error) {
			h.child = append(h.child, LookingAt(ctx).ChildNotes...)
			return nil, nil
		}})
		cfg.Registry.Events = []*EventDef{{Name: "LeaseNoted", SchemaVersion: 1, New: func() any { return &intentEvent{} }}}
		for _, f := range change {
			f(&cfg)
		}
		c := openResourceTest(t, cfg)
		if b, ok, err := c.ResourceBinding(t.Context()); err != nil || !ok || !b.Trusted {
			provisionResources(t, c)
		}
		c.db = &workflowTestStorage{workflowTestSQL{c.db, h.schedule.Clock(), c.pool == nil}, c.db}
		return c
	}
	h.Client = h.client()
	// What earlier cases left is not this one's.
	execResource(t, h.Client, `UPDATE loom_resources SET desired='release', status='released'`)
	execResource(t, h.Client, `DELETE FROM loom_loop_due`)
	execResource(t, h.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
		VALUES ('Lease',$1,$2,$3,clock_timestamp())`, h.in.aggregate, h.in.namespace, h.in.id)
	return h
}

func (h *releases) advance(d time.Duration) {
	h.t.Helper()
	h.elapsed += d
	h.schedule.At(h.elapsed, "advance", func(time.Time) error { return nil })
	if err := h.schedule.Run(nil); err != nil {
		h.t.Fatal(err)
	}
}

// work does everything the runner has due now, one after another.
func (h *releases) work() {
	h.t.Helper()
	for range 50 {
		all, err := h.dueResourceAttempts(h.t.Context(), 1000)
		if err != nil {
			h.t.Fatal(err)
		}
		if len(all) == 0 {
			return
		}
		for _, a := range all {
			h.one(h.Client, a)
		}
	}
	h.t.Fatal("work without end")
}

func (h *releases) one(c *Client, a resourceAttempt) bool {
	h.t.Helper()
	h.backend.mu.Lock()
	h.backend.names[a.outside] = fmt.Sprintf("%s/%d", a.name, a.attempt)
	h.backend.mu.Unlock()
	ok, err := c.advanceResource(h.t.Context(), a)
	if err != nil {
		h.t.Fatal(err)
	}
	return ok
}

// look makes the looks that are due now.
func (h *releases) look() {
	h.t.Helper()
	if _, err := h.lookDue(h.t.Context(), 10); err != nil {
		h.t.Fatal(err)
	}
}

// says brings the loop's look forward and has it say this.
func (h *releases) says(say func(context.Context) error) {
	h.t.Helper()
	h.say = say
	execResource(h.t, h.Client, `UPDATE loom_loop_due SET next_look=clock_timestamp() WHERE aggregate_id=$1`, h.in.id)
	before := h.looks
	if h.look(); h.looks != before+1 {
		h.t.Fatalf("%d looks", h.looks-before)
	}
	if due, ok, err := h.LoopDue(h.t.Context(), h.in.aggregate, h.in.namespace, h.in.id); err != nil || ok && due.Failures != 0 {
		h.t.Fatalf("the look failed: %v %s", err, due.LastError)
	}
}

func (h *releases) event() {
	h.t.Helper()
	if err := h.Dispatch(h.t.Context(), &intentCommand{CommandBase: CommandBase{Namespace: h.in.namespace, AggregateID: h.in.id}}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *releases) live() bool {
	h.t.Helper()
	_, ok, err := h.LoopDue(h.t.Context(), h.in.aggregate, h.in.namespace, h.in.id)
	if err != nil {
		h.t.Fatal(err)
	}
	return ok
}

func (h *releases) attempt(name string, n int) resourceAttempt {
	h.t.Helper()
	all, err := h.resourceAttempts(h.t.Context(), h.db, h.in)
	if err != nil {
		h.t.Fatal(err)
	}
	i := slices.IndexFunc(all, func(a resourceAttempt) bool { return a.name == name && a.attempt == n })
	if i < 0 {
		h.t.Fatalf("no %s/%d in %+v", name, n, all)
	}
	return all[i]
}

// state is every attempt's intent and status, in the order they opened.
func (h *releases) state() string {
	h.t.Helper()
	all, err := h.resourceAttempts(h.t.Context(), h.db, h.in)
	if err != nil {
		h.t.Fatal(err)
	}
	var out []string
	for _, a := range all {
		out = append(out, fmt.Sprintf("%s/%d %s %s", a.name, a.attempt, a.desired, a.status))
	}
	return strings.Join(out, ", ")
}

func (h *releases) want(state, calls string) {
	h.t.Helper()
	if got := h.state(); got != state {
		h.t.Fatalf("\ngot  %s\nwant %s", got, state)
	}
	if got := h.backend.took(); got != calls {
		h.t.Fatalf("calls %q, want %q", got, calls)
	}
}

// notes checks every note the loop was told so far.
func (h *releases) notes(want ...string) {
	h.t.Helper()
	if !slices.Equal(h.heard, want) {
		h.t.Fatalf("notes %q, want %q", h.heard, want)
	}
}

// ended checks that the loop is gone and its parent was told so once.
func (h *releases) ended() {
	h.t.Helper()
	if h.live() {
		h.t.Fatal("the loop is still live")
	}
	if n := countRows(h.t, h.t.Context(), h.Client, "loom_loop_ended", "aggregate_id=$1", h.in.id); n != 1 {
		h.t.Fatalf("%d records of the ended loop, want 1", n)
	}
	h.advance(LoopSoon)
	h.look()
	h.advance(LoopEvery)
	h.look()
	if len(h.child) != 1 || h.child[0].What != ChildDone || h.child[0].ID != h.in.id {
		h.t.Fatalf("the parent was told %+v", h.child)
	}
}

func (h *releases) ending() resourceEnding {
	h.t.Helper()
	generation := int64(countResource(h.t, h.Client, `SELECT ending_generation FROM loom_resource_instances WHERE aggregate_id=$1`, h.in.id))
	e, err := h.resourceEnding(h.t.Context(), h.db, h.in, generation)
	if err != nil {
		h.t.Fatal(err)
	}
	return e
}

func holdBoth(ctx context.Context) error {
	return errors.Join(Hold(ctx, "egress", intentSpec("proxy")), Hold(ctx, "pod", intentSpec("job")))
}

func nothing(context.Context) error { return nil }

// running has the loop hold both resources and both run.
func (h *releases) running() {
	h.t.Helper()
	h.says(holdBoth)
	h.work()
	h.want("egress/1 hold running, pod/1 hold running", "start egress/1, start pod/1")
	h.says(holdBoth)
	h.notes("egress/1 started", "pod/1 started")
	h.heard = nil
}

// beforeCommitStore runs hook before each commit.
type beforeCommitStore struct {
	Storage
	hook func()
}

type beforeCommitTx struct {
	Tx
	hook func()
}

func (s *beforeCommitStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return &beforeCommitTx{tx, s.hook}, err
}

func (tx *beforeCommitTx) Commit(ctx context.Context) error { tx.hook(); return tx.Tx.Commit(ctx) }

var errStop = errors.New("stop refused by secret-backend.internal")

func TestLookDoneReleasesInReverse(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("one at a time", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.says(ended)
			h.backend.stop = func(name string) error {
				if name != "pod/1" {
					return nil
				}
				// The egress has to wait, for this and any other controller.
				if all, err := h.dueResourceAttempts(ctx, 10); err != nil || len(all) != 0 {
					t.Errorf("due during the stop: %+v %v", all, err)
				}
				if h.one(h.client(), h.attempt("egress", 1)) {
					t.Error("the egress was worked on during the pod's stop")
				}
				return nil
			}
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.ended()
		})

		t.Run("a failing stop holds up those before it", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.backend.stop = func(string) error { return errStop }
			h.says(ended)
			h.work()
			h.want("egress/1 release running, pod/1 release stopping", "stop pod/1")
			h.backend.stop = nil
			h.advance(LoopBackoffFirst)
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.ended()
		})

		t.Run("a later one released during an earlier one's stop", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.says(func(ctx context.Context) error { return Release(ctx, "egress") })
			h.backend.stop = func(name string) error {
				if name == "egress/1" {
					h.says(ended)
					if all, err := h.dueResourceAttempts(ctx, 10); err != nil || len(all) != 0 {
						t.Errorf("due during the stop: %+v %v", all, err)
					}
				}
				return nil
			}
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop egress/1, stop pod/1")
			h.ended()
		})

		t.Run("competing controllers", func(t *testing.T) {
			// One is claiming the egress, not yet committed, when the pod is
			// released as well and another claims that.
			h := newReleases(t, store)
			h.running()
			h.says(func(ctx context.Context) error { return Release(ctx, "egress") })
			other := h.client()
			podWas := h.attempt("pod", 1)
			var pod bool
			var wg sync.WaitGroup
			first := h.client()
			first.db = &beforeCommitStore{Storage: first.db, hook: func() {
				wg.Go(func() {
					if err := inResourceTx(t, other, func(tx Tx) error {
						_, err := other.settleResourceIntent(ctx, tx, h.in, resourceIntent{ResourceIntent: ResourceIntent{Name: "pod", Action: resourceRelease}})
						return err
					}); err != nil {
						t.Error(err)
						return
					}
					a, err := other.resourceAttempt(ctx, other.db, podWas)
					if err == nil {
						_, pod, err = other.claimResourceAttempt(ctx, a, "other", time.Minute)
					}
					if err != nil {
						t.Error(err)
					}
				})
				time.Sleep(300 * time.Millisecond) // it waits for this commit
			}}
			_, egress, err := first.claimResourceAttempt(ctx, h.attempt("egress", 1), "first", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			wg.Wait()
			if !egress || pod {
				t.Fatalf("claimed the egress: %v, and the pod: %v", egress, pod)
			}
		})

		t.Run("nothing started", func(t *testing.T) {
			// Requests nobody has claimed are released with the look, and a
			// start that is proven to have failed needs no driver either.
			h := newReleases(t, store)
			h.says(holdBoth)
			h.says(ended)
			h.want("egress/1 release released, pod/1 release released", "")
			h.ended()

			h = newReleases(t, store)
			h.backend.start = func(ResourceKey) (ResourceHandle, error) { return ResourceHandle{}, &ResourceNotStarted{} }
			h.says(holdPod("job"))
			h.work()
			h.want("pod/1 hold requested", "start pod/1")
			h.says(ended)
			h.work()
			h.want("pod/1 release released", "")
			h.ended()
		})

		t.Run("an operation run keeps the loop from ending", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			execResource(t, h.Client, `INSERT INTO loom_operation_runs (service, aggregate_type, namespace, aggregate_id, operation_id, revision, joined, state)
				VALUES ('Lease',$1,$2,$3,'op',1,false,'{}')`, h.in.aggregate, h.in.namespace, h.in.id)
			h.says(ended)
			h.work()
			h.want("egress/1 hold running, pod/1 hold running", "")
			execResource(t, h.Client, `UPDATE loom_operation_runs SET joined=true WHERE aggregate_id=$1`, h.in.id)
			h.says(ended)
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.ended()
		})
	})
}

func TestAStopThatFailsComesBackToTheLoop(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// until advances to each retry until the time is up, and answers how
		// many tries of the pod's stop that took. No look is made.
		until := func(h *releases, end time.Time) (tries int) {
			h.t.Helper()
			looks := h.looks
			for {
				h.work()
				if calls := h.backend.took(); calls != "" {
					if calls != "stop pod/1" {
						h.t.Fatalf("calls %q", calls)
					}
					tries++
				}
				pod := h.attempt("pod", 1)
				now := h.schedule.Clock().Now()
				if !now.Before(end) {
					return tries
				}
				if pod.retryAt == nil || !pod.retryAt.After(now) || pod.retryAt.After(end) {
					h.t.Fatalf("at %s the next try is at %v, and the time is up at %s", now, pod.retryAt, end)
				}
				if h.look(); h.looks != looks {
					h.t.Fatalf("looked at while ending, told %+v", h.told)
				}
				h.advance(pod.retryAt.Sub(now))
			}
		}

		t.Run("LookDone", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.backend.stop = func(string) error { return errStop }
			h.says(ended)
			first := h.ending()
			// Both can take their time. The first stop fails before that.
			if first.generation != 1 || first.deadline.Sub(first.startedAt) != 2*3*stopTimeout {
				t.Fatalf("ending %+v", first)
			}
			firstStop := h.schedule.Clock().Now()
			tries := until(h, firstStop.Add(3*stopTimeout))
			if tries < 4 {
				t.Fatalf("%d tries in the window", tries)
			}
			pod := h.attempt("pod", 1)
			if pod.stopTries != tries || !pod.firstStopAt.Equal(firstStop) || pod.err != ResourceStopFailed || len(pod.notes) != 1 {
				t.Fatalf("after %d tries %+v", tries, pod)
			}
			// It is tried every LoopEvery from now on, and is no more news.
			if wait := pod.retryAt.Sub(h.schedule.Clock().Now()); wait != LoopEvery {
				t.Fatalf("the next try is in %s", wait)
			}
			before := h.looks
			h.say = nothing
			if h.look(); h.looks != before+1 {
				t.Fatal("the loop was not woken")
			}
			h.notes("pod/1 stop_failed")
			note := h.told.ResourceNotes[0]
			if r, _ := h.told.Resource("pod"); note.Error != ResourceDriverError || r.Status != "stopping" || r.Error != ResourceStopFailed {
				t.Fatalf("told %+v and %+v", note, r)
			}
			if told, err := json.Marshal(h.told); err != nil || strings.Contains(string(told), "secret-backend") {
				t.Fatalf("a backend error is public: %s %v", told, err)
			}
			for range 3 {
				h.advance(LoopEvery)
				h.work()
				h.look()
			}
			h.notes("pod/1 stop_failed")
			h.want("egress/1 release running, pod/1 release stopping", "stop pod/1, stop pod/1, stop pod/1")
			if !h.live() || len(h.child) != 0 {
				t.Fatalf("live=%v, the parent was told %+v", h.live(), h.child)
			}

			// Another LookDone has a time of its own, and tries at once. What
			// was tried before still counts.
			h.says(ended)
			second := h.ending()
			now := h.schedule.Clock().Now()
			if second.generation != 2 || !second.startedAt.Equal(now) || second.deadline.Sub(now) != first.deadline.Sub(first.startedAt) {
				t.Fatalf("ending %+v at %s", second, now)
			}
			if again := until(h, now.Add(3*stopTimeout)); again < 1 {
				t.Fatal("not tried in the second ending")
			}
			pod = h.attempt("pod", 1)
			if pod.stopTries <= tries+3 || !pod.firstStopAt.Equal(firstStop) || len(pod.notes) != 1 {
				t.Fatalf("history lost: %+v", pod)
			}
			h.say = nothing
			h.look()
			h.notes("pod/1 stop_failed", "pod/1 stop_failed")

			// The release goes on without an ending. Its end is news, and the
			// loop then ends at once.
			h.backend.stop = nil
			h.advance(LoopEvery)
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.look()
			h.notes("pod/1 stop_failed", "pod/1 stop_failed", "egress/1 released", "pod/1 released") // at one instant, by name
			if len(h.child) != 0 {
				t.Fatalf("the parent was told %+v before the loop was done", h.child)
			}
			h.says(ended)
			h.ended()
		})

		t.Run("while parked", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.backend.stop = func(string) error { return errStop }
			h.says(ended)
			until(h, h.schedule.Clock().Now().Add(3*stopTimeout))
			h.say = func(context.Context) error {
				return &WorkflowFailure{Class: FailureDependency, Code: "stuck", Remedy: "stop the pod"}
			}
			h.look()
			due, ok, err := h.LoopDue(t.Context(), h.in.aggregate, h.in.namespace, h.in.id)
			if err != nil || !ok || !due.Parked {
				t.Fatalf("not parked: %+v %v", due, err)
			}
			looks := h.looks
			h.backend.took()
			h.advance(LoopEvery)
			h.work()
			h.want("egress/1 release running, pod/1 release stopping", "stop pod/1")
			h.backend.stop = nil
			h.advance(LoopEvery)
			h.work()
			h.look()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			if h.looks != looks || !h.live() || len(h.child) != 1 || h.child[0].What != ChildParked {
				t.Fatalf("%d looks, live=%v, the parent was told %+v", h.looks-looks, h.live(), h.child)
			}
			// The notes keep until its parent restarts it.
			h.child = nil
			if err := inResourceTx(t, h.Client, func(tx Tx) error {
				return h.restartChildren(t.Context(), tx, ChildRef{"Node", h.in.namespace, h.parent}, []ChildRef{{h.in.aggregate, h.in.namespace, h.in.id}})
			}); err != nil {
				t.Fatal(err)
			}
			h.say = ended
			h.look()
			h.notes("pod/1 stop_failed", "egress/1 released", "pod/1 released")
			h.ended()
		})

		t.Run("Release", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.backend.stop = func(string) error { panic("secret") }
			h.says(releasePod)
			h.say = nothing
			start := h.schedule.Clock().Now()
			for range 40 {
				h.work()
				h.look()
				h.advance(5 * time.Second)
				if early := h.schedule.Clock().Now().Sub(start) < 3*stopTimeout; early && len(h.heard) != 0 {
					t.Fatalf("told %q too early", h.heard)
				}
			}
			h.notes("pod/1 stop_failed") // once, however long it goes on
			h.backend.stop = nil
			h.advance(LoopEvery)
			h.work()
			h.look()
			h.notes("pod/1 stop_failed", "pod/1 released")
			if got := h.state(); got != "egress/1 hold running, pod/1 release released" {
				t.Fatal(got)
			}
		})
	})
}

func TestResourceRestartStates(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, c := range []struct {
			from string
			// reach takes a pod that was requested to the state.
			reach func(h *releases)
			// stops is how the first attempt is released.
			stops string
		}{
			{ResourceRunning, func(h *releases) { h.work() }, "stop pod/1"},
			{ResourceExited, func(h *releases) {
				h.work()
				h.backend.exited[h.attempt("pod", 1).outside] = true
				h.advance(LoopEvery)
				h.work()
			}, "stop pod/1"},
			{ResourceGone, func(h *releases) {
				h.work()
				delete(h.backend.live, h.attempt("pod", 1).outside)
				h.advance(LoopEvery)
				h.work()
			}, "stop pod/1"},
			{ResourceUnknown, func(h *releases) {
				h.work()
				h.backend.alive = func(string) error { return errStop }
				h.advance(LoopEvery)
				h.work()
			}, ""},
			{ResourceStartFailed, func(h *releases) {
				h.backend.start = func(ResourceKey) (ResourceHandle, error) { return ResourceHandle{}, &ResourceNotStarted{} }
				for h.attempt("pod", 1).status != ResourceStartFailed {
					h.work()
					h.advance(5 * time.Second)
				}
				h.backend.start = nil
			}, "none"},
		} {
			t.Run(c.from, func(t *testing.T) {
				h := newReleases(t, store)
				h.says(holdPod("job"))
				c.reach(h)
				h.backend.took()
				if a := h.attempt("pod", 1); a.status != c.from {
					t.Fatalf("reached %s", a.status)
				}
				// However it stands, a hold starts nothing in its place.
				h.says(holdPod("job"))
				h.work()
				h.want("pod/1 hold "+c.from, "")

				if c.from == ResourceUnknown {
					// How it stands is not known, so it is not replaced.
					h.says(func(ctx context.Context) error {
						if err := restartPod("next")(ctx); !errors.Is(err, errResourceUnresolved) {
							t.Errorf("restarted an unknown attempt: %v", err)
						}
						return nil
					})
					h.want("pod/1 hold unknown", "")
					return
				}

				failing := true
				h.backend.stop = func(string) error {
					if failing {
						return errStop
					}
					return nil
				}
				h.says(restartPod("next"))
				if c.stops == "none" { // there is nothing to stop
					h.work()
				} else {
					h.want("pod/1 release "+c.from+", pod/2 hold requested", "")
					for range 3 {
						h.work()
						h.want("pod/1 release stopping, pod/2 hold requested", c.stops)
						// Restarted again meanwhile, and held.
						h.says(func(ctx context.Context) error {
							if err := restartPod("third")(ctx); !errors.Is(err, errResourceUnresolved) {
								t.Errorf("a second pending restart: %v", err)
							}
							told := LookingAt(ctx).Resources
							if len(told) != 2 || told[0].Attempt != 1 || told[0].Status != "stopping" || told[0].Queued || told[1].Attempt != 2 || !told[1].Queued {
								t.Errorf("told %+v", told)
							}
							return holdPod("job")(ctx)
						})
						h.advance(LoopBackoff(h.attempt("pod", 1).stopTries))
					}
					failing = false
					h.work()
				}
				calls := strings.TrimPrefix(c.stops+", start pod/2", "none, ")
				h.want("pod/1 release released, pod/2 hold running", calls)
				if one, two := h.attempt("pod", 1), h.attempt("pod", 2); one.outside == two.outside || two.startedAt.Before(*one.endedAt) {
					t.Fatalf("%+v and %+v", one, two)
				}
				if n := h.backend.created["pod/2"]; n != 1 || h.backend.created["pod/3"] != 0 {
					t.Fatalf("created %v", h.backend.created)
				}
			})
		}
	})
}

func TestResourceReleaseDuringStart(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		errLost := errors.New("connection reset")
		// during has the pod's first start take effect as it will, and runs
		// then before the start returns.
		during := func(h *releases, first func(ResourceKey) (ResourceHandle, error), then func()) {
			h.t.Helper()
			h.says(holdPod("job"))
			h.backend.start = func(key ResourceKey) (ResourceHandle, error) {
				if h.backend.start = nil; first == nil {
					then()
					return ResourceHandle{}, errLost
				}
				then()
				return first(key)
			}
			h.work()
		}
		const starting = "pod/1 release starting"

		t.Run("a late arrival", func(t *testing.T) {
			h := newReleases(t, store)
			var key ResourceKey
			during(h, nil, func() {
				h.says(releasePod)
				key = h.attempt("pod", 1).key("Lease")
				h.want(starting, "start pod/1")
				h.work() // it is looked for, and not there yet
				h.want("pod/1 release unknown", "find pod/1")
			})
			h.backend.took()
			// It stays unresolved however long that takes. Nothing succeeds it.
			for range 5 {
				h.says(holdPod("job"))
				h.advance(LoopEvery)
				h.work()
				h.want("pod/1 release unknown", "find pod/1")
			}
			h.notes("pod/1 unknown")
			h.backend.create(key)
			h.advance(LoopEvery)
			h.work()
			h.want("pod/1 release released", "find pod/1, stop pod/1")
			h.says(holdPod("job"))
			h.notes("pod/1 unknown", "pod/1 released")
			h.work()
			h.want("pod/1 release released, pod/2 hold running", "start pod/2")
		})

		t.Run("a hint of the arrival", func(t *testing.T) {
			h := newReleases(t, store)
			during(h, nil, func() { h.says(releasePod) })
			h.advance(30 * time.Second)
			h.work()
			h.backend.took()
			a := h.attempt("pod", 1)
			h.backend.create(a.key("Lease"))
			h.work()
			h.want("pod/1 release unknown", "") // it backs off
			h.resourceHints.add("fake", a.outside)
			if err := h.hastenHintedResources(t.Context()); err != nil {
				t.Fatal(err)
			}
			h.work()
			h.want("pod/1 release released", "find pod/1, stop pod/1")
		})

		t.Run("the start answers late", func(t *testing.T) {
			// What it says cannot be recorded, but the next claim may use it.
			for _, c := range []struct {
				name    string
				answer  func(*releases, ResourceKey) (ResourceHandle, error)
				release string
			}{
				{"nothing started", func(*releases, ResourceKey) (ResourceHandle, error) {
					return ResourceHandle{}, &ResourceNotStarted{}
				}, "find pod/1"},
				{"started, and gone since", func(h *releases, key ResourceKey) (ResourceHandle, error) {
					defer delete(h.backend.live, key.Name)
					return h.backend.create(key), nil
				}, "find pod/1, stop pod/1"},
				{"no answer", func(*releases, ResourceKey) (ResourceHandle, error) {
					return ResourceHandle{}, errLost
				}, ""},
			} {
				t.Run(c.name, func(t *testing.T) {
					h := newReleases(t, store)
					h.says(holdPod("job"))
					h.backend.start = func(key ResourceKey) (ResourceHandle, error) {
						h.says(releasePod)
						return c.answer(h, key)
					}
					if h.one(h.Client, h.attempt("pod", 1)) {
						t.Fatal("a superseded start published")
					}
					h.want(starting, "start pod/1")
					// Another controller has not heard the answer.
					if !h.one(h.client(), h.attempt("pod", 1)) {
						t.Fatal("not looked for")
					}
					h.want("pod/1 release unknown", "find pod/1")
					h.advance(LoopEvery)
					h.work()
					if c.release == "" {
						h.want("pod/1 release unknown", "find pod/1")
						return
					}
					h.want("pod/1 release released", c.release)
				})
			}
		})

		t.Run("a replay that failed settles nothing", func(t *testing.T) {
			h := newReleases(t, store)
			h.backend.replay = true
			h.says(holdPod("job"))
			tries := 0
			h.backend.start = func(ResourceKey) (ResourceHandle, error) {
				if tries++; tries == 1 {
					return ResourceHandle{}, errLost // and still under way
				}
				return ResourceHandle{}, &ResourceNotStarted{}
			}
			h.work()
			h.advance(LoopBackoffFirst)
			h.work()
			h.want("pod/1 hold starting", "start pod/1, find pod/1, start pod/1")
			h.says(releasePod)
			h.work()
			h.want("pod/1 release unknown", "find pod/1")
			h.backend.create(h.attempt("pod", 1).key("Lease"))
			h.advance(LoopEvery)
			h.work()
			h.want("pod/1 release released", "find pod/1, stop pod/1")
		})

		t.Run("a crash after the late arrival was stopped", func(t *testing.T) {
			h := newReleases(t, store)
			during(h, nil, func() { h.says(releasePod) })
			h.backend.create(h.attempt("pod", 1).key("Lease"))
			h.advance(LoopEvery)
			h.backend.took()
			h.one(h.Client, h.attempt("pod", 1))
			h.want("pod/1 release stopping", "find pod/1")
			h.crashDuringStop(func() { h.one(h.Client, h.attempt("pod", 1)) })
			h.want("pod/1 release stopping", "stop pod/1")
			if len(h.backend.live) != 0 {
				t.Fatal("not stopped")
			}
			// A new controller stops the instance on record again. Finding
			// nothing would have told it nothing.
			h.Client = h.client()
			h.work()
			h.want("pod/1 release stopping", "")
			h.advance(stopTimeout + resourceClaimMargin)
			h.work()
			h.want("pod/1 release released", "stop pod/1")
		})
	})
}

// crashDuringStop runs work whose controller dies once its Stop has taken
// effect: nothing it writes after that lands.
func (h *releases) crashDuringStop(work func()) {
	h.t.Helper()
	db, crashed := h.db, errors.New("crashed")
	store := &fenceStore{Storage: db, before: func(sql string) error {
		if strings.Contains(sql, completeWrite) {
			return crashed
		}
		return nil
	}}
	h.db = store
	defer func() { h.db = db }()
	for range 3 { // workResource answers the error, which one() takes for a failure
		all, err := h.dueResourceAttempts(h.t.Context(), 10)
		if err != nil {
			h.t.Fatal(err)
		}
		for _, a := range all {
			if _, err := h.advanceResource(h.t.Context(), a); err != nil && !errors.Is(err, crashed) {
				h.t.Fatal(err)
			}
		}
	}
}

func TestResourceEndingRecovery(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		done := func(h *releases) {
			h.t.Helper()
			h.says(ended)
			h.looks = 0
			h.say = func(context.Context) error { h.t.Error("looked at while ending"); return nil }
		}

		t.Run("a crash after the stop", func(t *testing.T) {
			// Of the first of the two, and of the last.
			for _, name := range []string{"pod", "egress"} {
				h := newReleases(t, store)
				h.running()
				done(h)
				if name == "egress" {
					h.one(h.Client, h.attempt("pod", 1))
				}
				h.backend.took()
				h.crashDuringStop(nil)
				if got := h.backend.took(); got != "stop "+name+"/1" {
					t.Fatalf("calls %q", got)
				}
				if a := h.attempt(name, 1); a.status != ResourceStopping || a.stopTries != 1 || a.firstStopAt == nil {
					t.Fatalf("after the crash %+v", a)
				}
				h.Client = h.client()
				h.work()
				h.look()
				if h.backend.took() != "" || !h.live() || len(h.child) != 0 {
					t.Fatalf("live=%v, the parent was told %+v", h.live(), h.child)
				}
				h.advance(stopTimeout + resourceClaimMargin) // the dead one's lease
				h.work()
				want := "stop egress/1"
				if name == "pod" {
					want = "stop pod/1, stop egress/1"
				}
				h.want("egress/1 release released, pod/1 release released", want)
				h.ended()
				if h.looks != 0 {
					t.Fatalf("%d looks", h.looks)
				}
			}
		})

		t.Run("a crash before the last release lands", func(t *testing.T) {
			// The release, the loop's end and the parent's note are one write.
			for _, write := range []string{"UPDATE loom_resource_endings SET completed_at", "INSERT INTO loom_loop_due", "DELETE FROM loom_loop_due"} {
				h := newReleases(t, store)
				h.running()
				done(h)
				h.one(h.Client, h.attempt("pod", 1))
				h.backend.took()
				db, crashed := h.db, errors.New("crashed")
				h.db = &fenceStore{Storage: db, before: func(sql string) error {
					if strings.Contains(sql, write) {
						return crashed
					}
					return nil
				}}
				if ok, err := h.advanceResource(ctx, h.attempt("egress", 1)); ok || !errors.Is(err, crashed) {
					t.Fatalf("%s: ok=%v err=%v", write, ok, err)
				}
				h.db = db
				h.look()
				h.want("egress/1 release stopping, pod/1 release released", "stop egress/1")
				if !h.live() || len(h.child) != 0 || !h.ending().open() {
					t.Fatalf("%s: live=%v, the parent was told %+v", write, h.live(), h.child)
				}
				h.advance(stopTimeout + resourceClaimMargin)
				h.work()
				h.ended()
			}
		})

		t.Run("the commit's acknowledgement is lost", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			done(h)
			h.one(h.Client, h.attempt("pod", 1))
			db := h.db
			h.db = &fenceStore{Storage: db, commit: func(sql string) commitFault {
				if strings.Contains(sql, "DELETE FROM loom_loop_due") {
					return commitUnacked
				}
				return commitKept
			}}
			if !h.one(h.Client, h.attempt("egress", 1)) {
				t.Fatal("refused")
			}
			h.db = db
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.ended()
		})

		t.Run("no look, whatever happens", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.backend.stop = func(string) error { return errStop }
			done(h)
			deadline := h.ending().deadline
			wake := func() {
				h.t.Helper()
				execResource(t, h.Client, `UPDATE loom_loop_due SET next_look=clock_timestamp() WHERE aggregate_id=$1`, h.in.id)
				h.look()
				if due, ok, err := h.LoopDue(ctx, h.in.aggregate, h.in.namespace, h.in.id); err != nil || !ok || due.Leased || !due.NextLook.Equal(deadline) {
					t.Fatalf("ok=%v err=%v %+v", ok, err, due)
				}
			}
			wake()
			h.event()
			wake()
			if err := inResourceTx(t, h.Client, func(tx Tx) error {
				return h.restartChildren(ctx, tx, ChildRef{"Node", h.in.namespace, h.parent}, []ChildRef{{h.in.aggregate, h.in.namespace, h.in.id}})
			}); err != nil {
				t.Fatal(err)
			}
			wake()
			if children, err := h.childrenOf(ctx, "Node", h.in.namespace, h.parent); err != nil || len(children) != 1 {
				t.Fatalf("its parent sees %+v, %v", children, err)
			}
			if h.looks != 0 {
				t.Fatalf("%d looks", h.looks)
			}
		})

		t.Run("input during the ending", func(t *testing.T) {
			// It is looked at once everything is released, and the loop is
			// done when that look says so again.
			for name, input := range map[string]func(*releases) error{
				"an event": func(h *releases) error { h.event(); return nil },
				"a wait": func(h *releases) error {
					return h.Wait(ctx, h.in.aggregate, h.in.namespace, h.in.id, Wait{Name: "answer", Owner: "someone", Deadline: h.schedule.Clock().Now().Add(time.Hour)})
				},
			} {
				h := newReleases(t, store)
				h.running()
				done(h)
				if err := input(h); err != nil {
					t.Fatal(err)
				}
				h.advance(LoopSoon)
				h.look()
				h.work()
				h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
				if !h.live() || len(h.child) != 0 {
					t.Fatalf("%s: live=%v, the parent was told %+v", name, h.live(), h.child)
				}
				h.say = ended
				if h.look(); h.looks != 1 {
					t.Fatalf("%s: %d looks", name, h.looks)
				}
				h.ended()
			}
		})

		t.Run("an unresolved start", func(t *testing.T) {
			h := newReleases(t, store)
			h.backend.start = func(ResourceKey) (ResourceHandle, error) { return ResourceHandle{}, errors.New("connection reset") }
			h.says(holdPod("job"))
			h.work()
			h.says(func(ctx context.Context) error { return Hold(ctx, "egress", intentSpec("proxy")) })
			h.heard = nil
			done(h)
			first := h.ending()
			if first.deadline.Sub(first.startedAt) != 3*stopTimeout {
				t.Fatalf("ending %+v", first)
			}
			for range 2 {
				from := h.schedule.Clock().Now()
				for h.schedule.Clock().Now().Sub(from) < 3*stopTimeout {
					h.work()
					h.look()
					h.advance(LoopSoon)
				}
				if h.looks != 0 {
					t.Fatalf("%d looks before the deadline", h.looks)
				}
				h.say = nothing
				h.look()
				if h.looks != 1 {
					t.Fatalf("%d looks at the deadline", h.looks)
				}
				n := h.told.ResourceNotes[len(h.told.ResourceNotes)-1]
				if n.Name != "pod" || n.What != "stop_failed" || n.Error != ResourceStartUnresolved {
					t.Fatalf("told %+v", h.told.ResourceNotes)
				}
				if h.look(); !h.live() || len(h.child) != 0 {
					t.Fatalf("live=%v, the parent was told %+v", h.live(), h.child)
				}
				done(h) // once more, with a time of its own
			}
			if e := h.ending(); e.generation != 3 || !e.open() {
				t.Fatalf("ending %+v", e)
			}
			h.backend.took()
			h.backend.create(h.attempt("pod", 1).key("Lease"))
			h.work()
			h.want("pod/1 release released, egress/1 release released", "find pod/1, stop pod/1")
			h.ended()
		})

		t.Run("nobody releases anything", func(t *testing.T) {
			// With the store quarantined or no runner, the loop still hears.
			h := newReleases(t, store)
			h.running()
			done(h)
			h.advance(2 * 3 * stopTimeout)
			h.say = nothing
			h.look()
			h.notes("pod/1 stop_failed")
			h.work()
			h.look()
			h.notes("pod/1 stop_failed", "egress/1 released", "pod/1 released")
		})

		t.Run("a failing stop past the ending's deadline", func(t *testing.T) {
			// The look comes first, and the failure is not told again.
			h := newReleases(t, store)
			h.running()
			h.backend.stop = func(string) error { return errStop }
			done(h)
			h.work()
			h.advance(2 * 3 * stopTimeout)
			h.say = nothing
			h.look()
			h.work()
			h.advance(LoopEvery)
			h.work()
			h.look()
			h.notes("pod/1 stop_failed")
		})

		t.Run("fault schedules", func(t *testing.T) { testResourceFaults(t, store) })

		t.Run("a busy parent", func(t *testing.T) {
			if store.DB == nil {
				return // SQLite has one writer
			}
			h := newReleases(t, store)
			h.running()
			done(h)
			h.one(h.Client, h.attempt("pod", 1))
			h.backend.took()
			execResource(t, h.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
				VALUES ('Lease','Node',$1,$2,clock_timestamp())`, h.in.namespace, h.parent)
			locked := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() {
				if err := inResourceTx(t, h.client(), func(tx Tx) error {
					defer close(locked)
					_, err := tx.Exec(ctx, `UPDATE loom_loop_due SET failures=0 WHERE aggregate_id=$1`, h.parent)
					return errors.Join(err, func() error { locked <- struct{}{}; time.Sleep(500 * time.Millisecond); return nil }())
				}); err != nil {
					t.Error(err)
				}
			})
			<-locked
			h.work()
			wg.Wait()
			h.want("egress/1 release released, pod/1 release released", "stop egress/1") // not twice
			h.ended()
		})
	})
}
