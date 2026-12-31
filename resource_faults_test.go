package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// One loop's whole life runs here under every fault schedule of a kind. It
// holds two resources, has a refused start, an exit, a restart and a refused
// stop, and ends. Each commit and each driver call of a controller is two
// points, one before it takes effect and one after. A schedule names the
// points at which a controller is killed, or stalls while another runs.
//
// Nothing sleeps: the clock is logical, and one goroutine does all the work
// unless a case is about racing. So a schedule replays exactly, and its name
// is all it takes:
//
//	go test . -run 'TestResourceFaultSchedules$/sqlite/crash_at_12$' -v
//
// A failure logs the trace: logical times, controllers, points and attempt
// names, and no identity, spec, handle or error text.

const (
	faultStep   = 20 * time.Second
	faultBudget = 3 * time.Minute // start_timeout, longer than an abandoned claim
)

// errKilled is every answer that a killed controller gets. A live one tries to
// record what a call established for resourceClaimMargin, in real time, and
// errResourceAnswer ends that: a dead one tries nothing. Those tries are the
// subject of TestAProvenRefusalSurvivesALostCommit.
var errKilled = fmt.Errorf("the controller was killed: %w", errResourceAnswer)

// childDoneCommand has the parent record that it was told its child is done.
type childDoneCommand struct{ CommandBase }

func (*childDoneCommand) LoomCommand() string { return "NoteChildDone" }

type childDoneEvent struct{}

func (*childDoneEvent) LoomEvent() string { return "ChildDoneNoted" }

type faultLife struct {
	*releases
	replay bool
	crash  []int // points at which the running controller dies
	stall  int   // the point at which it stalls and another takes over, if any
	pause  int   // another makes one round at every point whose number this divides, if any

	mu       sync.Mutex
	points   int
	other    *faultController // the one that runs inside points
	nested   bool             // another controller runs inside a point
	trace    []string
	done     bool // the loop has said LookDone
	starts   map[string]int
	stops    map[string]int
	handles  map[string]ResourceHandle // everything ever created, by outside name
	resolved map[string]bool           // attempts an operator had to settle
	locked   map[int]bool              // points inside a transaction, where no other controller can run
	moved    bool                      // something was written since the last point
	same     map[int]bool              // points where the store and backend stand as at the one before
	starting map[int]bool              // points of a start: its launch, its call
	started  int                       // controllers
	ends     int                       // commits that ended the lease and told its parent
	told     map[time.Time]bool        // the ChildDone notes delivered, by when they were sent
}

// faultController is one controller. Once killed, nothing it does has any
// effect on the store or the backend.
type faultController struct {
	*Client
	life *faultLife
	name string
	dead bool // guarded by life.mu
}

func (f *faultLife) note(who, what string) {
	f.trace = append(f.trace, fmt.Sprintf("+%s %s %s", f.elapsed, who, what))
}

func (c *faultController) killed() bool {
	c.life.mu.Lock()
	defer c.life.mu.Unlock()
	return c.dead
}

// at is one point. inTx says that the store is locked, so that no other
// controller can run there. It reports whether the controller is dead.
func (c *faultController) at(what string, inTx bool) bool {
	f := c.life
	f.mu.Lock()
	if c.dead {
		f.mu.Unlock()
		return true
	}
	if f.nested {
		f.note(c.name, what)
		f.mu.Unlock()
		return false
	}
	f.points++
	n := f.points
	f.locked[n] = inTx
	before := strings.HasPrefix(what, "commit ") || strings.HasPrefix(what, "call ")
	f.same[n] = before && !f.moved && n > 1
	f.moved = false
	f.starting[n] = strings.Contains(what, "launch") || strings.Contains(what, " start ")
	f.note(c.name, fmt.Sprintf("#%d %s", n, what))
	if slices.Contains(f.crash, n) {
		c.dead = true
		f.note(c.name, "is killed")
		f.mu.Unlock()
		return true
	}
	rounds := 0
	if !inTx && n == f.stall {
		rounds = int((resourceLease+resourceClaimMargin)/faultStep) + 2
	} else if !inTx && f.pause > 0 && n%f.pause == 0 {
		rounds = 1
	}
	if rounds == 0 {
		f.mu.Unlock()
		return false
	}
	f.nested = true
	f.note(c.name, "stalls")
	f.mu.Unlock()
	other := f.other
	if other == nil {
		other = f.controller()
		f.other = other
	}
	for i := range rounds {
		if i > 0 {
			f.advance(faultStep)
		}
		if err := f.round(other); err != nil {
			f.t.Errorf("the other controller: %v", err)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nested = false
	f.note(c.name, "goes on")
	return false
}

// wrote notes a statement outside a transaction that takes effect at once,
// such as the lease of a look.
func (c *faultController) wrote(sql string) {
	if strings.Contains(sql, "UPDATE") || strings.Contains(sql, "INSERT") || strings.Contains(sql, "DELETE") {
		c.life.mu.Lock()
		defer c.life.mu.Unlock()
		c.life.moved = true
	}
}

// faultStore makes each commit two points.
type faultStore struct {
	Storage
	c *faultController
}

type faultTx struct {
	Tx
	c      *faultController
	writes map[string]bool
}

type faultRow struct{}

func (faultRow) Scan(...any) error { return errKilled }

// faultWrites name a commit by what is written, in this order.
var faultWrites = []struct{ sql, name string }{
	{"INSERT INTO loom_resources", "intent"}, {claimWrite, "claim"}, {beginWrite, "launch"}, {completeWrite, "answer"},
	{"UPDATE loom_resource_endings SET completed_at", "ending"}, {"DELETE FROM loom_loop_due", "end"},
	{"loom_loop_due", "loop"},
}

func (s *faultStore) Begin(ctx context.Context) (Tx, error) {
	if s.c.killed() {
		return nil, errKilled
	}
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &faultTx{Tx: tx, c: s.c, writes: map[string]bool{}}, nil
}

func (s *faultStore) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if s.c.killed() {
		return nil, errKilled
	}
	s.c.wrote(sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *faultStore) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if s.c.killed() {
		return nil, errKilled
	}
	s.c.wrote(sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *faultStore) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if s.c.killed() {
		return faultRow{}
	}
	s.c.wrote(sql)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (tx *faultTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if tx.c.killed() {
		return nil, errKilled
	}
	for _, w := range faultWrites {
		if strings.Contains(sql, w.sql) {
			tx.writes[w.name] = true
		}
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *faultTx) Commit(ctx context.Context) error {
	var names []string
	for _, w := range faultWrites {
		if tx.writes[w.name] {
			names = append(names, w.name)
		}
	}
	what := strings.Join(names, "+")
	if what == "" { // it changes nothing that this is about
		tx.c.wrote("UPDATE")
		if tx.c.killed() {
			return errors.Join(errKilled, tx.Tx.Rollback(context.WithoutCancel(ctx)))
		}
		return tx.Tx.Commit(ctx)
	}
	if tx.c.at("commit "+what, true) {
		return errors.Join(errKilled, tx.Tx.Rollback(context.WithoutCancel(ctx)))
	}
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	if tx.writes["end"] {
		tx.c.life.mu.Lock()
		tx.c.life.ends++
		tx.c.life.mu.Unlock()
	}
	if tx.c.at("committed "+what, false) {
		return errKilled
	}
	return nil
}

// faultDriver makes each call two points.
type faultDriver struct {
	*releaseBackend
	c *faultController
}

func faultCall[T any](d *faultDriver, op, outside string, call func() (T, error)) (T, error) {
	d.mu.Lock()
	what := op + " " + d.names[outside]
	d.mu.Unlock()
	var none T
	if d.c.at("call "+what, false) {
		return none, errKilled
	}
	answer, err := call()
	if d.c.at("called "+what, false) {
		return none, errKilled
	}
	return answer, err
}

func (d *faultDriver) Start(ctx context.Context, key ResourceKey, spec json.RawMessage) (ResourceHandle, error) {
	return faultCall(d, "start", key.Name, func() (ResourceHandle, error) { return d.releaseBackend.Start(ctx, key, spec) })
}

func (d *faultDriver) Find(ctx context.Context, key ResourceKey) (h ResourceHandle, found bool, err error) {
	h, err = faultCall(d, "find", key.Name, func() (h ResourceHandle, err error) {
		h, found, err = d.releaseBackend.Find(ctx, key)
		return h, err
	})
	return h, found && err == nil, err
}

func (d *faultDriver) Alive(ctx context.Context, h ResourceHandle) (ResourceStatus, error) {
	return faultCall(d, "alive", h.Key.Name, func() (ResourceStatus, error) { return d.releaseBackend.Alive(ctx, h) })
}

func (d *faultDriver) Stop(ctx context.Context, h ResourceHandle) error {
	_, err := faultCall(d, "stop", h.Key.Name, func() (struct{}, error) { return struct{}{}, d.releaseBackend.Stop(ctx, h) })
	return err
}

func newFaultLife(t *testing.T, store e2e.ResourceStore, replay bool) *faultLife {
	t.Helper()
	f := &faultLife{replay: replay, starts: map[string]int{}, stops: map[string]int{}, handles: map[string]ResourceHandle{}, resolved: map[string]bool{}, told: map[time.Time]bool{}, locked: map[int]bool{}, starting: map[int]bool{}, same: map[int]bool{}}
	f.releases = newReleases(t, store, func(cfg *Config) {
		lease, node := cfg.Registry.Aggregates[0], cfg.Registry.Aggregates[1]
		for i := range lease.Resources {
			lease.Resources[i].StartTimeout = faultBudget
		}
		lease.Look = f.lookAtLease
		// A look commits its commands before it acknowledges its notes, as
		// any loop's does (looprun.go). A crash between the two has the same
		// note delivered again, which is not a second completion.
		node.NewState = lease.NewState
		node.Commands = []*CommandDef{{
			Name: "NoteChildDone", New: func() Command { return &childDoneCommand{} }, Emits: []string{"ChildDoneNoted"},
			Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{&childDoneEvent{}}, nil },
		}}
		cfg.Registry.Events = append(cfg.Registry.Events, &EventDef{Name: "ChildDoneNoted", SchemaVersion: 1, New: func() any { return &childDoneEvent{} }})
		node.Look = func(ctx context.Context) (all []Command, err error) {
			told := LookingAt(ctx)
			for _, n := range told.ChildNotes {
				if n.What == ChildDone {
					f.mu.Lock()
					f.told[n.At] = true
					f.mu.Unlock()
					all = append(all, &childDoneCommand{CommandBase: CommandBase{Namespace: told.Namespace, AggregateID: told.ID}})
				}
			}
			return all, nil
		}
	})
	f.backend.replay = replay
	f.backend.start = func(key ResourceKey) (ResourceHandle, error) {
		f.backend.mu.Lock()
		name := f.backend.names[key.Name]
		f.backend.mu.Unlock()
		f.mu.Lock()
		f.starts[name]++
		first := f.starts[name] == 1
		h, known := f.handles[key.Name]
		f.mu.Unlock()
		if name == "pod/1" && first {
			return ResourceHandle{}, &ResourceNotStarted{}
		}
		if replay && known {
			return h, nil // durable deduplication, as ReplaySafe promises
		}
		h = f.backend.create(key)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.handles[key.Name] = h
		return h, nil
	}
	f.backend.stop = func(name string) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.stops[name]++; name == "egress/1" && f.stops[name] == 1 {
			return errStop
		}
		return nil
	}
	return f
}

// lookAtLease decides from what it is told alone, so a look that was lost
// is made again. It holds both, restarts what ended, and says LookDone once
// the pod's second attempt runs beside the egress.
func (f *faultLife) lookAtLease(ctx context.Context) ([]Command, error) {
	told := LookingAt(ctx)
	pod, _ := told.Resource("pod")
	egress, _ := told.Resource("egress")
	f.mu.Lock()
	f.done = f.done || pod.Attempt > 1 && pod.Status == ResourceRunning && egress.Status == ResourceRunning
	done := f.done
	f.mu.Unlock()
	if done {
		LookDone(ctx)
		return nil, nil
	}
	var errs []error
	for _, r := range []ResourceRecord{egress, pod} {
		name, template := "egress", "proxy"
		if reflect.DeepEqual(r, pod) {
			name, template = "pod", "job"
		}
		queued := slices.ContainsFunc(told.Resources, func(o ResourceRecord) bool { return o.Name == name && o.Attempt > r.Attempt })
		if ended := r.Status == ResourceExited || r.Status == ResourceGone || r.Status == ResourceStartFailed; ended && !queued {
			errs = append(errs, Restart(ctx, name, intentSpec(template)))
		} else {
			errs = append(errs, Hold(ctx, name, intentSpec(template)))
		}
	}
	return nil, errors.Join(errs...)
}

func (f *faultLife) controller() *faultController {
	c := &faultController{Client: f.client(), life: f}
	// Under the logical clock, which the client looks for on top.
	clocked := c.db.(*workflowTestStorage)
	store := &faultStore{Storage: clocked.store, c: c}
	c.db = &workflowTestStorage{workflowTestSQL{store, clocked.clock, clocked.sqlite}, store}
	c.resourceDrivers = map[string]ResourceDriver{"fake": &faultDriver{f.backend, c}}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started++
	c.name = fmt.Sprintf("c%d", f.started)
	f.note(c.name, "starts")
	return c
}

// round has a controller make the looks and do the work that are due now.
func (f *faultLife) round(c *faultController) error {
	ctx := f.t.Context()
	if _, err := c.lookDue(ctx, 10); err != nil && !errors.Is(err, errKilled) {
		return err
	}
	for range 10 {
		all, err := c.dueResourceAttempts(ctx, 1000)
		if c.killed() {
			return nil
		}
		if err != nil {
			return err
		}
		if len(all) == 0 {
			return nil
		}
		for _, a := range all {
			f.backend.mu.Lock()
			f.backend.names[a.outside] = fmt.Sprintf("%s/%d", a.name, a.attempt)
			f.backend.mu.Unlock()
			if _, err := c.advanceResource(ctx, a); err != nil && !errors.Is(err, errKilled) {
				return err
			}
		}
	}
	return nil // the rest is due again next time
}

// outside is what happens beside the controllers: the first pod exits once
// it is known to run, and an operator settles what needs one.
func (f *faultLife) outside() {
	f.t.Helper()
	ctx := f.t.Context()
	all, err := f.Resources(ctx, f.in.aggregate, f.in.namespace, f.in.id)
	if err != nil {
		f.t.Fatal(err)
	}
	for _, r := range all {
		name := fmt.Sprintf("%s/%d", r.Name, r.Attempt)
		if name == "pod/1" && r.Status == ResourceRunning {
			f.backend.mu.Lock()
			f.backend.exited[r.Outside] = true
			f.backend.mu.Unlock()
		}
		if r.NextAction != ResourceActionResolve {
			continue
		}
		if r.Status != ResourceUnknown || r.Error != ResourceStartUnresolved || r.Deadline == nil || r.Deadline.After(f.schedule.Clock().Now()) {
			f.t.Fatalf("%s needs an operator, and shows %+v", name, r)
		}
		binding, _, err := f.ResourceBinding(ctx)
		if err != nil {
			f.t.Fatal(err)
		}
		if err := f.ResolveResource(ctx, ResourceResolution{
			ResourceTarget: ResourceTarget{
				ResourceOwner: ResourceOwner{Aggregate: r.Aggregate, Namespace: r.Namespace, InstanceID: f.in.id, Resource: r.Name},
				Incarnation:   uuid.MustParse(r.Incarnation), Attempt: r.Attempt,
			},
			ClaimEpoch: r.ClaimEpoch, Terminated: true, NoPendingLaunch: true,
		}, resourceTestAuthority(f.Client, binding.Incarnation)); err != nil {
			f.t.Fatalf("resolving %s: %v", name, err)
		}
		f.resolved[name] = true
		f.mu.Lock()
		f.note("operator", "resolves "+name)
		f.mu.Unlock()
	}
}

// heard counts the events by which the parent recorded a completion.
func (f *faultLife) heard() int {
	f.t.Helper()
	return countResource(f.t, f.Client, `SELECT count(*) FROM loom_events WHERE aggregate_type='Node' AND aggregate_id=$1`, f.parent)
}

// live out the schedule with this many controllers at once, and check it.
func (f *faultLife) run(together int) {
	f.t.Helper()
	f.t.Cleanup(func() {
		if f.t.Failed() {
			f.t.Logf("schedule %s\n%s", f.t.Name(), strings.Join(f.trace, "\n"))
		}
	})
	controllers := make([]*faultController, together)
	for i := range controllers {
		controllers[i] = f.controller()
	}
	for rounds := 0; f.live() || f.heard() == 0; rounds++ {
		if rounds > 150 {
			due, _, err := f.LoopDue(f.t.Context(), "Node", f.in.namespace, f.parent)
			f.t.Fatalf("no end after %s: %s; the parent: %+v, %v", f.elapsed, f.state(), due, err)
		}
		if together == 1 {
			if err := f.round(controllers[0]); err != nil {
				f.t.Fatal(err)
			}
		} else {
			var wg sync.WaitGroup
			for _, c := range controllers {
				wg.Go(func() {
					if err := f.round(c); err != nil {
						f.t.Error(err)
					}
				})
			}
			wg.Wait()
		}
		for i, c := range controllers {
			if c.killed() {
				controllers[i] = f.controller()
			}
		}
		f.outside()
		f.advance(faultStep)
	}
	// Nothing more happens, however long it is left.
	for range 3 {
		f.advance(LoopEvery)
		for _, c := range controllers {
			if err := f.round(c); err != nil {
				f.t.Fatal(err)
			}
		}
	}
	f.check()
}

func (f *faultLife) check() {
	f.t.Helper()
	if f.ends != 1 || len(f.told) != 1 || f.live() {
		f.t.Errorf("%d completions, of which the parent was told %d; live=%v", f.ends, len(f.told), f.live())
	}
	if n := f.heard(); len(f.crash) == 0 && f.stall == 0 && n != 1 {
		f.t.Errorf("the parent recorded %d completions", n)
	}
	if len(f.backend.live) != 0 {
		f.t.Errorf("%d instances left behind", len(f.backend.live))
	}
	all, err := f.resourceAttempts(f.t.Context(), f.db, f.in)
	if err != nil {
		f.t.Fatal(err)
	}
	faults := len(f.crash)
	if f.stall > 0 {
		faults++
	}
	for _, a := range all {
		name := fmt.Sprintf("%s/%d", a.name, a.attempt)
		created, starts, stops := f.backend.created[name], f.starts[name], f.stops[name]
		if a.status != ResourceReleased || a.uncertainStart || a.claimID != nil {
			f.t.Errorf("%s ended as %s, uncertain=%v", name, a.status, a.uncertainStart)
		}
		// Created once, unless an operator settled that it never was.
		if want := 1; created != want && !(f.resolved[name] && created == 0) {
			f.t.Errorf("%s was created %d times", name, created)
		}
		most := 1
		if name == "pod/1" {
			most++ // the refused start
		}
		if f.replay {
			most += faults
		}
		if starts > most {
			f.t.Errorf("%s was started %d times, want at most %d", name, starts, most)
		}
		most = 1 + faults
		if name == "egress/1" {
			most++ // the refused stop
		}
		if stops > most {
			f.t.Errorf("%s was stopped %d times, want at most %d", name, stops, most)
		}
	}
	if len(f.resolved) > 0 && (f.replay || faults == 0) {
		f.t.Errorf("an operator had to settle %v", f.resolved)
	}
	trace := strings.Join(f.trace, "\n")
	private := []string{f.in.id.String(), f.parent.String(), "secret-backend", "template"}
	for _, a := range all {
		private = append(private, a.outside, a.ownerDigest, a.specDigest)
	}
	for _, text := range private {
		if strings.Contains(trace, text) {
			f.t.Errorf("the trace shows %q", text)
		}
	}
}

// noGoroutinesLeft runs test, and fails it for any goroutine that it started
// and that outlives the test's cleanups.
func noGoroutinesLeft(t *testing.T, test func()) {
	t.Helper()
	// Its cleanup is registered before those of test, so it runs after them.
	pprof.Do(t.Context(), goroutinesEnd(t), func(context.Context) { test() })
}

// goroutinesEnd answers labels, which goroutines inherit from the one that
// starts them. The test's cleanup waits for all that carry them to end.
func goroutinesEnd(t testing.TB) pprof.LabelSet {
	t.Helper()
	label := uuid.NewString()
	t.Cleanup(func() {
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			var all bytes.Buffer
			if err := pprof.Lookup("goroutine").WriteTo(&all, 1); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(all.String(), label) {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("goroutines were left behind:\n%s", &all)
				return
			}
		}
	})
	return pprof.Labels("test", label)
}

// startResourceTest is Start for a controller whose store the test's cleanups
// close and delete. Start returns with work under way, which goes on for a
// moment after ctx ends: the cleanups have to wait for it, or SQLite creates
// its files again while their directory is being removed.
func startResourceTest(t testing.TB, ctx context.Context, c *Client, every time.Duration) (err error) {
	t.Helper()
	labels := goroutinesEnd(t)
	ctx, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	pprof.Do(ctx, labels, func(ctx context.Context) { err = c.Start(ctx, every) })
	return err
}

// The schedules are two tests, so that shards of this package can share them.
func TestResourceFaultSchedules(t *testing.T) { testResourceFaults(t, false) }

// The same life with a driver whose starts are safe to replay.
func TestResourceFaultSchedulesReplaySafe(t *testing.T) { testResourceFaults(t, true) }

func testResourceFaults(t *testing.T, replay bool) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// So many schedules run at once, each on a database that no other
		// uses meanwhile. More do not make SQLite faster, and take the
		// processor from tests that measure time.
		workers := 6
		if store.Postgres() {
			workers = 8
		}
		stores := make(chan e2e.ResourceStore, workers)
		for range workers {
			stores <- store.Another(t)
		}
		testFaultSchedules(t, stores, replay)
	})
}

func testFaultSchedules(t *testing.T, stores chan e2e.ResourceStore, replay bool) {
	live := func(t *testing.T, store e2e.ResourceStore, together int, set func(*faultLife)) *faultLife {
		var f *faultLife
		noGoroutinesLeft(t, func() {
			f = newFaultLife(t, store, replay)
			set(f)
			f.run(together)
		})
		return f
	}
	borrow := func(t *testing.T) e2e.ResourceStore {
		store := <-stores
		t.Cleanup(func() { stores <- store })
		return store
	}
	run := func(name string, together int, set func(*faultLife), then func(*testing.T, e2e.ResourceStore, *faultLife)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := borrow(t)
			f := live(t, store, together, set)
			if then != nil {
				then(t, store, f)
			}
		})
	}
	// The points are counted on a life without a fault, which has to pass
	// before the schedules mean anything. It is no subtest, so that it runs
	// whichever schedule -run selects.
	store := <-stores
	plain := live(t, store, 1, func(*faultLife) {})
	stores <- store
	trace := strings.Join(plain.trace, "\n")
	// The schedules reach every step of the life.
	for _, point := range []string{"committed intent", "commit claim", "committed claim", "commit launch", "committed launch", "call start pod/1", "called start pod/1",
		"commit answer", "committed answer", "called alive pod/1", "call stop pod/1", "called stop pod/1", "called start pod/2", "called stop egress/1", "ending", "+end"} {
		if !strings.Contains(trace, point) {
			t.Errorf("no point %q in\n%s", point, trace)
		}
	}
	if t.Failed() {
		return
	}
	points, postgres := plain.points, plain.pool != nil
	crashes := 0
	var resolved, ran atomic.Int32
	t.Cleanup(func() { // after every schedule
		if n := resolved.Load(); int(ran.Load()) == crashes && !t.Failed() && (n > 0) == replay {
			t.Errorf("operators settled %d attempts", n)
		}
	})
	for n := 1; n <= points; n++ {
		if replay && !plain.starting[n] {
			continue // ReplaySafe changes only how a start is recovered
		}
		if plain.same[n] {
			continue // a fault here is a fault at the point before
		}
		crashes++
		run(fmt.Sprintf("crash at %d", n), 1, func(f *faultLife) { f.crash = []int{n} },
			func(_ *testing.T, _ e2e.ResourceStore, f *faultLife) {
				ran.Add(1)
				resolved.Add(int32(len(f.resolved)))
			})
		if plain.locked[n] {
			continue
		}
		run(fmt.Sprintf("takeover at %d", n), 1, func(f *faultLife) { f.stall = n }, nil)
	}
	// A second controller works at the points of the first, always while the
	// first one's claims are live: at all of them, and at some.
	for _, every := range []int{1, 2, 3, 5, 7} {
		run(fmt.Sprintf("another in between at every %d", every), 1, func(f *faultLife) { f.pause = every }, nil)
	}
	// Two crashes, and the same again: a schedule is all a replay needs.
	random := rand.New(rand.NewPCG(15, 11))
	for range 6 {
		a := 1 + random.IntN(points)
		b := a + 1 + random.IntN(points)
		crash := func(f *faultLife) { f.crash = []int{a, b} }
		run(fmt.Sprintf("crash at %d and %d", a, b), 1, crash, func(t *testing.T, store e2e.ResourceStore, first *faultLife) {
			t.Run("replayed", func(t *testing.T) {
				if again := live(t, store, 1, crash); !slices.Equal(first.trace, again.trace) {
					t.Errorf("first\n%s\n\nthen\n%s", strings.Join(first.trace, "\n"), strings.Join(again.trace, "\n"))
				}
			})
		})
	}
	if postgres { // SQLite has one writer, and the same interleavings serially above
		for i := range 5 {
			run(fmt.Sprintf("two controllers race %d", i+1), 2, func(*faultLife) {}, nil)
		}
	}
}
