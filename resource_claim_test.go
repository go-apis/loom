package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// fenceBackend keeps instances by outside name. Before a call returns it
// runs the test's hook, which stands for whatever happens meanwhile.
type fenceBackend struct {
	inventoryTestDriver
	replay bool

	mu                       sync.Mutex
	live                     map[string]ResourceHandle
	starts, creations, stops int
	onStart, onStop          func(ResourceKey)
	startErr                 error
	onAlive                  func(context.Context, ResourceHandle) (ResourceStatus, error) // answers probes when set
}

func (d *fenceBackend) ReplaySafe() bool { return d.replay }

func (d *fenceBackend) Start(_ context.Context, key ResourceKey, _ json.RawMessage) (ResourceHandle, error) {
	d.mu.Lock()
	d.starts++
	h, err := ResourceHandle{Key: key, Ref: json.RawMessage(fmt.Sprintf(`{"id":%d}`, d.starts))}, d.startErr
	if err == nil {
		d.creations++
		d.live[key.Name] = h
	}
	hook := d.onStart
	d.mu.Unlock()
	if hook != nil {
		hook(key)
	}
	return h, err
}

func (d *fenceBackend) List(context.Context, ResourceScope) (all []ResourceHandle, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, h := range d.live {
		all = append(all, h)
	}
	return all, nil
}

func (d *fenceBackend) Find(_ context.Context, key ResourceKey) (ResourceHandle, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	h, ok := d.live[key.Name]
	return h, ok, nil
}

func (d *fenceBackend) Stop(_ context.Context, h ResourceHandle) error {
	d.mu.Lock()
	d.stops++
	delete(d.live, h.Key.Name)
	hook := d.onStop
	d.mu.Unlock()
	if hook != nil {
		hook(h.Key)
	}
	return nil
}

func (d *fenceBackend) counts() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return fmt.Sprintf("starts=%d creations=%d stops=%d", d.starts, d.creations, d.stops)
}

// The driver calls of a worker, and what each answers.
func fenceStart(ctx context.Context, d ResourceDriver, a resourceAttempt) resourceAnswer {
	h, err := d.Start(ctx, a.key("Lease"), a.spec)
	if resourceErrorCode(err) == ResourceStartRefused {
		return resourceAnswer{status: ResourceRequested, err: ResourceStartRefused, retry: time.Hour}
	}
	if err != nil {
		return resourceAnswer{status: ResourceUnknown, err: resourceErrorCode(err), uncertain: true}
	}
	return fenceRunning(h)
}

func fenceFind(ctx context.Context, d ResourceDriver, a resourceAttempt) resourceAnswer {
	h, ok, err := d.Find(ctx, a.key("Lease"))
	if err != nil || !ok {
		return resourceAnswer{status: ResourceUnknown, uncertain: true}
	}
	return fenceRunning(h)
}

func fenceStop(ctx context.Context, d ResourceDriver, a resourceAttempt) resourceAnswer {
	h, ok, err := d.Find(ctx, a.key("Lease"))
	if err == nil && ok {
		err = d.Stop(ctx, h)
	}
	if err != nil {
		return resourceAnswer{status: ResourceStopping, err: resourceErrorCode(err), uncertain: a.uncertainStart}
	}
	return resourceAnswer{status: ResourceReleased}
}

func fenceRunning(h ResourceHandle) resourceAnswer {
	return resourceAnswer{status: ResourceRunning, handle: &h, last: &ResourceStatus{State: ResourceRunning}, retry: time.Hour}
}

// fenceStore counts open transactions and can lose a commit.
type fenceStore struct {
	Storage
	open atomic.Int32
	// before runs ahead of each write in a transaction. Its error is the
	// write's.
	before func(sql string) error
	// commit decides what happens to a transaction that made this write.
	commit func(sql string) commitFault
}

type commitFault int

const (
	commitKept    commitFault = iota
	commitUnacked             // committed, and the acknowledgement lost
	commitLost                // rolled back, and reported by the same error
)

var errFenceCommit = errors.New("connection lost during commit")

type fenceTx struct {
	Tx
	store *fenceStore
	fault commitFault
	once  sync.Once
}

func (s *fenceStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	s.open.Add(1)
	return &fenceTx{Tx: tx, store: s}, nil
}

func (tx *fenceTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if tx.store.before != nil {
		if err := tx.store.before(sql); err != nil {
			return nil, err
		}
	}
	if tx.store.commit != nil {
		tx.fault = max(tx.fault, tx.store.commit(sql))
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *fenceTx) end() { tx.once.Do(func() { tx.store.open.Add(-1) }) }

func (tx *fenceTx) Commit(ctx context.Context) error {
	defer tx.end()
	if tx.fault == commitLost {
		return errors.Join(errFenceCommit, tx.Tx.Rollback(ctx))
	}
	if err := tx.Tx.Commit(ctx); err != nil || tx.fault == commitKept {
		return err
	}
	return errFenceCommit
}

func (tx *fenceTx) Rollback(ctx context.Context) error {
	defer tx.end()
	return tx.Tx.Rollback(ctx)
}

// The three writes of a launch, by what only they contain.
const (
	claimWrite    = "SET claim_id=$9"
	beginWrite    = "SET status='starting'"
	completeWrite = "SET status=$13"
	wakeWrite     = "UPDATE loom_loop_due"
)

// fence is one attempt of a loop, its backend and a worker on its store.
type fence struct {
	*Client
	store   *fenceStore
	backend *fenceBackend
	other   *Client // a second controller on the same store
	in      loopInstance
	a       resourceAttempt
}

func newFence(t *testing.T, store e2e.ResourceStore) *fence {
	t.Helper()
	return newFenceOn(t, store, func(t testing.TB, cfg Config) *Client { return openResourceTest(t, cfg) })
}

// newFenceOn is a fence whose controllers are opened by open, for a clock of
// the test's own.
func newFenceOn(t *testing.T, store e2e.ResourceStore, open func(testing.TB, Config) *Client) *fence {
	t.Helper()
	f := &fence{backend: &fenceBackend{live: map[string]ResourceHandle{}}, in: newResourceTestInstance()}
	client := func() *Client { return open(t, resourceTestConfig(store, f.backend)) }
	f.Client, f.other = client(), client()
	if b, ok, err := f.ResourceBinding(t.Context()); err != nil || !ok || !b.Trusted {
		provisionResources(t, f.Client)
	}
	f.store = &fenceStore{Storage: f.db}
	f.db = f.store
	execResource(t, f.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, event_version)
		VALUES ('Lease',$1,$2,$3,$4,0)`, f.in.aggregate, f.in.namespace, f.in.id, f.clock.Now().Add(time.Hour))
	f.a = openResource(t, f.Client, f.in, "pod")
	return f
}

func (f *fence) now(t *testing.T) resourceAttempt { t.Helper(); return reloadResource(t, f.other, f.a) }

// state is everything about the attempt a loop or worker can come to see.
func (f *fence) state(t *testing.T) string {
	t.Helper()
	a := f.now(t)
	what := []string{}
	for _, n := range a.notes {
		what = append(what, n.What)
	}
	return fmt.Sprintf("%s/%s epoch=%d claimed=%v uncertain=%v handle=%v due=%v notes=%v wakes=%d", a.desired, a.status, a.claimEpoch, a.claimID != nil,
		a.uncertainStart, a.ref != nil, a.retryAt == nil, what,
		countResource(t, f.other, `SELECT event_version FROM loom_loop_due WHERE aggregate_id=$1`, f.in.id))
}

func (f *fence) want(t *testing.T, state, counts string) {
	t.Helper()
	if got := f.state(t); got != state {
		t.Fatalf("\ngot  %s\nwant %s", got, state)
	}
	if got := f.backend.counts(); got != counts {
		t.Fatalf("backend: %s, want %s", got, counts)
	}
}

func (f *fence) work(t *testing.T, c *Client, a resourceAttempt, launch bool, call func(context.Context, ResourceDriver, resourceAttempt) resourceAnswer) bool {
	t.Helper()
	accepted, err := c.workResource(t.Context(), a, "worker", time.Minute, launch, call)
	if err != nil {
		t.Fatal(err)
	}
	return accepted
}

func (f *fence) claim(t *testing.T, c *Client) resourceAttempt {
	t.Helper()
	claim, ok, err := c.claimResourceAttempt(t.Context(), f.now(t), "worker", time.Minute)
	if err != nil || !ok {
		t.Fatalf("not claimed: %v; %s", err, f.state(t))
	}
	return claim
}

func (f *fence) begin(t *testing.T, claim resourceAttempt) resourceAttempt {
	t.Helper()
	claim, ok, err := f.beginResourceStart(t.Context(), claim)
	if err != nil || !ok {
		t.Fatalf("not begun: %v; %s", err, f.state(t))
	}
	return claim
}

func (f *fence) complete(t *testing.T, claim resourceAttempt, answer resourceAnswer) bool {
	t.Helper()
	accepted, err := f.completeResourceClaim(t.Context(), claim, answer)
	if err != nil {
		t.Fatal(err)
	}
	return accepted
}

func (f *fence) expire(t *testing.T) {
	t.Helper()
	execResource(t, f.other, `UPDATE loom_resources SET lease_until=clock_timestamp() - 1 * interval '1 second' WHERE outside=$1`, f.a.outside)
}

func (f *fence) release(t *testing.T) {
	t.Helper()
	if err := inResourceTx(t, f.other, func(tx Tx) error {
		_, err := f.other.settleResourceIntent(t.Context(), tx, f.in, resourceIntent{ResourceIntent: ResourceIntent{Name: "pod", Action: resourceRelease}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func (f *fence) barrier(t *testing.T, change func(Tx) (int64, error)) {
	t.Helper()
	if err := inResourceTx(t, f.other, func(tx Tx) error { _, err := change(tx); return err }); err != nil {
		t.Fatal(err)
	}
}

func (f *fence) due(t *testing.T) bool {
	t.Helper()
	all, err := f.dueResourceAttempts(t.Context(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range all {
		if a.outside == f.a.outside {
			return true
		}
	}
	return false
}

func TestResourceClaimFence(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("a launch is on record before the call", func(t *testing.T) {
			f := newFence(t, store)
			f.backend.onStart = func(ResourceKey) {
				if n := f.store.open.Load(); n != 0 {
					t.Errorf("%d transactions open during the driver call", n)
				}
				f.want(t, "hold/starting epoch=1 claimed=true uncertain=true handle=false due=true notes=[] wakes=0", "starts=1 creations=1 stops=0")
				if a := f.now(t); a.firstStartAt == nil || a.startTries != 1 || *a.claimedBy != "worker" || a.leaseUntil.Sub(*a.firstStartAt) < time.Minute {
					t.Errorf("launching %+v", a)
				}
				// Another writer is not blocked either.
				execResource(t, f.other, `UPDATE loom_resources SET stop_tries=stop_tries WHERE outside=$1`, f.a.outside)
			}
			if !f.work(t, f.Client, f.a, true, fenceStart) {
				t.Fatal("refused")
			}
			f.want(t, "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1", "starts=1 creations=1 stops=0")
			if a := f.now(t); a.startedAt == nil || a.observedAt == nil || a.retryAt.Sub(*a.observedAt) != time.Hour || a.notes[0].ID == "" {
				t.Fatalf("running %+v", a)
			}
		})

		t.Run("competing workers", func(t *testing.T) {
			f := newFence(t, store)
			const workers = 8
			clients := []*Client{f.Client}
			for len(clients) < workers {
				clients = append(clients, openResourceTest(t, resourceTestConfig(store, f.backend)))
			}
			// On PostgreSQL every worker is inside its claim transaction
			// before any of them claims. SQLite admits one writer at a time.
			var arrived sync.WaitGroup
			if store.DB != nil {
				arrived.Add(workers)
			}
			for _, c := range clients {
				s, ok := c.db.(*fenceStore)
				if !ok {
					s = &fenceStore{Storage: c.db}
					c.db = s
				}
				s.before = func(sql string) error {
					if store.DB != nil && strings.Contains(sql, claimWrite) {
						arrived.Done()
						arrived.Wait()
					}
					return nil
				}
			}
			// The winner's call returns only after every other worker lost.
			var lost sync.WaitGroup
			lost.Add(workers - 1)
			f.backend.onStart = func(ResourceKey) { lost.Wait() }
			var accepted atomic.Int32
			var wg sync.WaitGroup
			for i, c := range clients {
				wg.Go(func() {
					ok, err := c.workResource(ctx, f.a, fmt.Sprint("worker-", i), time.Minute, true, fenceStart)
					if err != nil {
						t.Error(err)
					}
					if ok {
						accepted.Add(1)
					} else {
						lost.Done()
					}
				})
			}
			wg.Wait()
			if accepted.Load() != 1 {
				t.Fatalf("%d workers accepted", accepted.Load())
			}
			f.want(t, "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1", "starts=1 creations=1 stops=0")
		})

		t.Run("serial interleavings", func(t *testing.T) {
			// Each step of the second worker, between each step of the first.
			for step, state := range []string{
				"hold/requested epoch=1 claimed=true uncertain=false handle=false due=true notes=[] wakes=0",
				"hold/starting epoch=1 claimed=true uncertain=true handle=false due=true notes=[] wakes=0",
				"hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1",
			} {
				f := newFence(t, store)
				claim := f.claim(t, f.Client)
				counts := "starts=0 creations=0 stops=0"
				if step > 0 {
					claim = f.begin(t, claim)
					counts = "starts=1 creations=1 stops=0"
					answer := fenceStart(ctx, f.backend, claim)
					if step > 1 && !f.complete(t, claim, answer) {
						t.Fatal("refused")
					}
				}
				for _, read := range []resourceAttempt{f.a, f.now(t)} { // read before and after
					if f.work(t, f.other, read, true, fenceStart) || f.work(t, f.other, read, false, fenceFind) {
						t.Fatalf("step %d: a second worker got in", step)
					}
				}
				f.want(t, state, counts)
				if f.due(t) {
					t.Fatalf("step %d: still due", step)
				}
			}
		})

		t.Run("takeover", func(t *testing.T) {
			f := newFence(t, store)
			f.backend.onStart = func(ResourceKey) { f.expire(t) }
			// The lease runs out during the call: its answer is refused even
			// before anyone else claims.
			if f.work(t, f.Client, f.a, true, fenceStart) {
				t.Fatal("an expired claim published")
			}
			lapsed := "hold/starting epoch=1 claimed=true uncertain=true handle=false due=true notes=[] wakes=0"
			f.want(t, lapsed, "starts=1 creations=1 stops=0")
			late := f.now(t)
			answer := fenceFind(ctx, f.backend, late)

			if !f.due(t) {
				t.Fatal("an abandoned launch is not due")
			}
			next := f.claim(t, f.other)
			if next.claimEpoch != 2 || *next.claimID == *late.claimID {
				t.Fatalf("takeover %+v", next)
			}
			// Launching again could make a second instance.
			if _, ok, err := f.beginResourceStart(ctx, next); ok || err != nil {
				t.Fatalf("an ambiguous start was repeated: ok=%v err=%v", ok, err)
			}
			held := "hold/starting epoch=2 claimed=true uncertain=true handle=false due=true notes=[] wakes=0"
			for _, stale := range []resourceAnswer{answer, {status: ResourceGone}, {status: ResourceRequested}} {
				if f.complete(t, late, stale) {
					t.Fatalf("a superseded claim published %+v", stale)
				}
				f.want(t, held, "starts=1 creations=1 stops=0")
			}
			if !f.complete(t, next, answer) {
				t.Fatal("the current claim was refused")
			}
			running := "hold/running epoch=2 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1"
			f.want(t, running, "starts=1 creations=1 stops=0")
			if f.complete(t, late, resourceAnswer{status: ResourceGone}) {
				t.Fatal("a superseded claim published after its successor")
			}
			if a := f.now(t); a.status != ResourceRunning || a.last.State != ResourceRunning || len(a.notes) != 1 {
				t.Fatalf("overwritten: %+v", a)
			}

			// Taken over between its claim and its launch, a worker may not launch.
			f = newFence(t, store)
			first := f.claim(t, f.Client)
			f.expire(t)
			next = f.claim(t, f.other)
			if _, ok, err := f.beginResourceStart(ctx, first); ok || err != nil {
				t.Fatalf("a superseded claim launched: ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/requested epoch=2 claimed=true uncertain=false handle=false due=true notes=[] wakes=0", "starts=0 creations=0 stops=0")
			f.begin(t, next)
			// Nor does the claim as it was before the launch say how that went.
			if f.complete(t, next, resourceAnswer{status: ResourceStartFailed}) {
				t.Fatal("an answer from before the launch was accepted")
			}
			f.want(t, "hold/starting epoch=2 claimed=true uncertain=true handle=false due=true notes=[] wakes=0", "starts=0 creations=0 stops=0")

			// A driver that is safe to replay may launch under the same key.
			f = newFence(t, store)
			f.backend.replay = true
			f.begin(t, f.claim(t, f.Client))
			f.expire(t)
			if !f.work(t, f.other, f.now(t), true, fenceStart) {
				t.Fatal("a safe replay was refused")
			}
			f.want(t, "hold/running epoch=2 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1", "starts=1 creations=1 stops=0")
			if a := f.now(t); a.startTries != 2 {
				t.Fatalf("%d tries", a.startTries)
			}
		})

		t.Run("duplicate answers", func(t *testing.T) {
			f := newFence(t, store)
			claim := f.begin(t, f.claim(t, f.Client))
			answer := fenceStart(ctx, f.backend, claim)
			var accepted atomic.Int32
			var wg sync.WaitGroup
			begin := make(chan struct{})
			for i := range 8 {
				c := []*Client{f.Client, f.other}[i%2]
				wg.Go(func() {
					<-begin
					ok, err := c.completeResourceClaim(ctx, claim, answer)
					if err != nil {
						t.Error(err)
					}
					if ok {
						accepted.Add(1)
					}
				})
			}
			close(begin)
			wg.Wait()
			if accepted.Load() != 1 {
				t.Fatalf("%d answers accepted", accepted.Load())
			}
			running := "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1"
			f.want(t, running, "starts=1 creations=1 stops=0")
			if f.complete(t, claim, resourceAnswer{status: ResourceGone}) {
				t.Fatal("a second, different answer was accepted")
			}
			f.want(t, running, "starts=1 creations=1 stops=0") // nor did it hurry the next probe

			// Another claim that finds the same state changes nothing the loop sees.
			execResource(t, f.other, `UPDATE loom_resources SET retry_at=NULL WHERE outside=$1`, f.a.outside)
			if !f.work(t, f.Client, f.now(t), false, fenceFind) {
				t.Fatal("refused")
			}
			f.want(t, strings.Replace(running, "epoch=1", "epoch=2", 1), "starts=1 creations=1 stops=0")
		})

		t.Run("transitions", func(t *testing.T) {
			f := newFence(t, store)
			if !f.work(t, f.Client, f.a, true, fenceStart) {
				t.Fatal("refused")
			}
			code := 3
			for _, answer := range []resourceAnswer{
				{status: ResourceUnknown, err: ResourceDriverError},
				{status: ResourceUnknown, err: ResourceDriverError}, // no news
				{status: ResourceRunning, last: &ResourceStatus{State: ResourceRunning}},
				{status: ResourceExited, last: &ResourceStatus{State: ResourceExited, ExitCode: &code}},
			} {
				execResource(t, f.other, `UPDATE loom_resources SET retry_at=NULL WHERE outside=$1`, f.a.outside)
				if !f.complete(t, f.claim(t, f.Client), answer) {
					t.Fatalf("refused %+v", answer)
				}
			}
			f.want(t, "hold/exited epoch=5 claimed=false uncertain=false handle=true due=true notes=[started unknown recovered exited] wakes=4", "starts=1 creations=1 stops=0")
			a := f.now(t)
			if n := a.notes[3]; n.ExitCode == nil || *n.ExitCode != code || a.notes[1].Error != ResourceDriverError || a.endedAt == nil {
				t.Fatalf("exited %+v", a)
			}
			if f.due(t) {
				t.Fatal("an ended attempt the loop still holds is due")
			}
			f.release(t)
			if !f.due(t) {
				t.Fatal("an ended attempt to release is not due")
			}
		})

		t.Run("invalid answers", func(t *testing.T) {
			f := newFence(t, store)
			claim := f.begin(t, f.claim(t, f.Client))
			before := f.state(t)
			foreign := resourceTestHandle(claim, `{"id":1}`)
			foreign.Key.OwnerDigest = "other"
			for _, c := range []struct {
				answer resourceAnswer
				want   error
			}{
				{fenceRunning(foreign), errResourceIdentity},
				{fenceRunning(resourceTestHandle(claim, `{}`)), errResourceIdentity},
				{resourceAnswer{status: ResourceRunning}, errResourceAnswer},                      // of what?
				{resourceAnswer{status: ResourceReleased}, errResourceAnswer},                     // still wanted
				{resourceAnswer{status: ResourceStartFailed, uncertain: true}, errResourceAnswer}, // not known to have failed
				{resourceAnswer{status: ResourceRequested, uncertain: true}, errResourceAnswer},   // nor to be startable
				{resourceAnswer{status: "done"}, errResourceAnswer},
			} {
				if ok, err := f.completeResourceClaim(ctx, claim, c.answer); ok || !errors.Is(err, c.want) {
					t.Fatalf("%+v: ok=%v err=%v", c.answer, ok, err)
				}
			}
			if after := f.state(t); after != before {
				t.Fatalf("\nbefore %s\nafter  %s", before, after)
			}
			f.release(t)
			f.claim(t, f.Client)
			if ok, err := f.completeResourceClaim(ctx, f.now(t), resourceAnswer{status: ResourceReleased, uncertain: true}); ok || !errors.Is(err, errResourceAnswer) {
				t.Fatalf("released with a start outstanding: ok=%v err=%v", ok, err)
			}
		})

		t.Run("barriers", func(t *testing.T) {
			f := newFence(t, store)
			set := func(tx Tx) (int64, error) { return f.other.barResource(ctx, tx, f.in, "pod") }
			clear := func(tx Tx) (int64, error) { return f.other.clearResourceBarrier(ctx, tx, f.in, "pod", 1) }
			none := "starts=0 creations=0 stops=0"
			// Set between the claim and the launch.
			claim := f.claim(t, f.Client)
			f.barrier(t, set)
			if _, ok, err := f.beginResourceStart(ctx, claim); ok || err != nil {
				t.Fatalf("launched past a barrier: ok=%v err=%v", ok, err)
			}
			f.expire(t)
			for range 2 { // while it is set, and once it is cleared
				if f.due(t) || f.work(t, f.Client, f.now(t), true, fenceStart) {
					t.Fatal("a hold from before the barrier is due")
				}
				f.want(t, "hold/requested epoch=1 claimed=true uncertain=false handle=false due=true notes=[] wakes=0", none)
				if mark, err := f.readResourceMark(ctx, f.db, f.in, "pod"); err != nil {
					t.Fatal(err)
				} else if mark.barred {
					f.barrier(t, clear)
				}
			}
			if _, ok, err := f.beginResourceStart(ctx, claim); ok || err != nil {
				t.Fatalf("launched on a stale generation: ok=%v err=%v", ok, err)
			}
			// It only withholds launches: the attempt can still be released,
			// and a later hold is of the new generation.
			f.release(t)
			if !f.work(t, f.Client, f.now(t), false, fenceStop) {
				t.Fatal("release refused")
			}
			f.want(t, "release/released epoch=2 claimed=false uncertain=false handle=false due=true notes=[released] wakes=1", none)
			a, err := tryOpenResource(t, f.other, f.in, "pod", 2)
			if err != nil {
				t.Fatal(err)
			}
			f.a = a
			if !f.work(t, f.Client, a, true, fenceStart) {
				t.Fatal("a hold after reauthorization was refused")
			}
			f.want(t, "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=2", "starts=1 creations=1 stops=0")
		})

		t.Run("a release during the start", func(t *testing.T) {
			f := newFence(t, store)
			f.backend.onStart = func(ResourceKey) {
				f.release(t)
				// The new claimant is backing off when the answer arrives.
				execResource(t, f.other, `UPDATE loom_resources SET retry_at=clock_timestamp() + 60 * interval '1 second' WHERE outside=$1`, f.a.outside)
				if f.due(t) {
					t.Error("due before its retry time")
				}
			}
			if f.work(t, f.Client, f.a, true, fenceStart) {
				t.Fatal("a start superseded by a release published")
			}
			// Nothing it said is recorded, but the attempt is due at once.
			f.want(t, "release/starting epoch=1 claimed=false uncertain=true handle=false due=true notes=[] wakes=0", "starts=1 creations=1 stops=0")
			if !f.due(t) {
				t.Fatal("the late start prompted nothing")
			}
			if _, ok, err := f.beginResourceStart(ctx, f.claim(t, f.other)); ok || err != nil {
				t.Fatalf("launched a released attempt: ok=%v err=%v", ok, err)
			}
			f.expire(t)
			if !f.work(t, f.Client, f.now(t), false, fenceStop) {
				t.Fatal("stop refused")
			}
			f.want(t, "release/released epoch=3 claimed=false uncertain=false handle=false due=true notes=[released] wakes=1", "starts=1 creations=1 stops=1")
			if f.due(t) {
				t.Fatal("a released attempt is due")
			}
		})

		t.Run("a release before or after the start", func(t *testing.T) {
			f := newFence(t, store)
			f.release(t) // nobody had claimed it
			if f.work(t, f.Client, f.a, true, fenceStart) || f.work(t, f.Client, f.now(t), true, fenceStart) {
				t.Fatal("launched a released attempt")
			}
			f.want(t, "release/released epoch=0 claimed=false uncertain=false handle=false due=true notes=[released] wakes=0", "starts=0 creations=0 stops=0")

			f = newFence(t, store)
			claim := f.claim(t, f.Client)
			f.release(t) // between the claim and the launch
			if _, ok, err := f.beginResourceStart(ctx, claim); ok || err != nil {
				t.Fatalf("launched: ok=%v err=%v", ok, err)
			}
			f.want(t, "release/requested epoch=1 claimed=false uncertain=false handle=false due=true notes=[] wakes=0", "starts=0 creations=0 stops=0")
		})

		t.Run("competing stops", func(t *testing.T) {
			f := newFence(t, store)
			if !f.work(t, f.Client, f.a, true, fenceStart) {
				t.Fatal("refused")
			}
			execResource(t, f.other, `UPDATE loom_resources SET retry_at=NULL WHERE outside=$1`, f.a.outside)
			probe := f.claim(t, f.Client)
			f.release(t)
			// A probe from before the release does not undo it.
			if f.complete(t, probe, resourceAnswer{status: ResourceRunning, last: &ResourceStatus{State: ResourceRunning}}) {
				t.Fatal("a probe outlived the release")
			}
			read := f.now(t)
			inner := false
			f.backend.onStop = func(ResourceKey) {
				if inner {
					return
				}
				inner = true
				if n := f.store.open.Load(); n != 0 {
					t.Errorf("%d transactions open during the stop", n)
				}
				if f.work(t, f.other, read, false, fenceStop) || f.work(t, f.other, f.now(t), false, fenceStop) {
					t.Error("a second stop was admitted")
				}
				// This worker stalls, and another finishes the job.
				f.expire(t)
				if !f.work(t, f.other, f.now(t), false, fenceStop) {
					t.Error("the takeover was refused")
				}
			}
			if f.work(t, f.Client, read, false, fenceStop) {
				t.Fatal("the stalled stop published too")
			}
			f.want(t, "release/released epoch=4 claimed=false uncertain=false handle=true due=true notes=[started released] wakes=2", "starts=1 creations=1 stops=1")
		})

		t.Run("a proven failure keeps its backoff", func(t *testing.T) {
			f := newFence(t, store)
			old := f.begin(t, f.claim(t, f.other))
			f.expire(t)
			f.backend.replay = true
			f.backend.startErr = &ResourceNotStarted{}
			if !f.work(t, f.Client, f.now(t), true, fenceStart) {
				t.Fatal("refused")
			}
			backoff := "hold/requested epoch=2 claimed=false uncertain=false handle=false due=false notes=[] wakes=0"
			f.want(t, backoff, "starts=1 creations=0 stops=0")
			// Making it due would launch it, which is no way to look into a
			// stale answer.
			if f.complete(t, old, resourceAnswer{status: ResourceUnknown, uncertain: true}) || f.due(t) {
				t.Fatal("a stale answer cut the backoff short")
			}
			f.want(t, backoff, "starts=1 creations=0 stops=0")
			execResource(t, f.other, `UPDATE loom_resources SET retry_at=clock_timestamp() WHERE outside=$1`, f.a.outside)
			if !f.due(t) {
				t.Fatal("not due after its backoff")
			}
		})

		t.Run("lost commit acknowledgements", func(t *testing.T) {
			const (
				running  = "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1"
				launched = "starts=1 creations=1 stops=0"
				none     = "starts=0 creations=0 stops=0"
			)
			for _, c := range []struct {
				name, write   string
				fault         commitFault
				state, counts string
			}{
				// What the store confirms on a second look counts as done.
				{"claim landed", claimWrite, commitUnacked, running, launched},
				{"launch landed", beginWrite, commitUnacked, running, launched},
				{"answer landed", completeWrite, commitUnacked, running, launched},
				// What it does not is an error, and nothing is started on it.
				{"claim lost", claimWrite, commitLost, "hold/requested epoch=0 claimed=false uncertain=false handle=false due=true notes=[] wakes=0", none},
				{"launch lost", beginWrite, commitLost, "hold/requested epoch=1 claimed=true uncertain=false handle=false due=true notes=[] wakes=0", none},
				// Only the answer is recorded again: no one else knows it.
				{"answer lost", completeWrite, commitLost, running, launched},
			} {
				t.Run(c.name, func(t *testing.T) {
					f := newFence(t, store)
					fired := 0
					f.store.commit = func(sql string) commitFault {
						if !strings.Contains(sql, c.write) || fired > 0 {
							return commitKept
						}
						fired++
						return c.fault
					}
					var claim resourceAttempt
					ok, err := f.workResource(ctx, f.a, "worker", time.Minute, true, func(ctx context.Context, d ResourceDriver, a resourceAttempt) resourceAnswer {
						claim = a
						return fenceStart(ctx, d, a)
					})
					if landed := c.fault == commitUnacked || c.write == completeWrite; fired != 1 || ok != landed || landed != (err == nil) || !landed && !errors.Is(err, errFenceCommit) {
						t.Fatalf("fired=%d ok=%v err=%v", fired, ok, err)
					}
					f.want(t, c.state, c.counts)
					f.store.commit = nil
					if c.write == completeWrite {
						// The worker repeats an answer it is unsure of.
						if ok := f.complete(t, claim, fenceFind(ctx, f.backend, claim)); ok {
							t.Fatalf("repeated answer: %v", ok)
						}
						f.want(t, running, launched)
					}
				})
			}
		})

		t.Run("state, note and wake-up are one write", func(t *testing.T) {
			f := newFence(t, store)
			claim := f.begin(t, f.claim(t, f.Client))
			answer := fenceStart(ctx, f.backend, claim)
			before := f.state(t)
			refused := errors.New("refused")
			for _, write := range []string{"SET notes=$9", wakeWrite} {
				f.store.before = func(sql string) error {
					if strings.Contains(sql, write) {
						return refused
					}
					return nil
				}
				if ok, err := f.completeResourceClaim(ctx, claim, answer); ok || !errors.Is(err, refused) {
					t.Fatalf("%s: ok=%v err=%v", write, ok, err)
				}
				f.want(t, before, "starts=1 creations=1 stops=0")
			}
			f.store.before = nil
			if !f.complete(t, claim, answer) {
				t.Fatal("refused")
			}
			f.want(t, "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1", "starts=1 creations=1 stops=0")
		})

		t.Run("a canceled worker", func(t *testing.T) {
			// Stopped after recording the launch: it never called the driver
			// and says so.
			f := newFence(t, store)
			stopped, stop := context.WithCancel(ctx)
			f.store.commit = func(sql string) commitFault {
				if strings.Contains(sql, beginWrite) {
					return commitUnacked
				}
				return commitKept
			}
			f.db = &cancelOnReadStore{fenceStore: f.store, cancel: stop}
			ok, err := f.workResource(stopped, f.a, "worker", time.Minute, true, fenceStart)
			if err != nil || !ok {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/requested epoch=1 claimed=false uncertain=false handle=false due=true notes=[] wakes=0", "starts=0 creations=0 stops=0")

			// Stopped during the call: the answer is still recorded.
			f = newFence(t, store)
			stopped, stop = context.WithCancel(ctx)
			f.backend.onStart = func(ResourceKey) { stop() }
			if ok, err := f.workResource(stopped, f.a, "worker", time.Minute, true, fenceStart); err != nil || !ok {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1", "starts=1 creations=1 stops=0")
		})
	})
}

// cancelOnReadStore cancels a worker as it reads back an unacknowledged
// commit, which it does outside a transaction.
type cancelOnReadStore struct {
	*fenceStore
	cancel func()
}

func (s *cancelOnReadStore) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.cancel()
	return s.fenceStore.QueryRow(ctx, sql, args...)
}
