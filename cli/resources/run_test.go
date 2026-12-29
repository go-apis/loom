package resources_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/resources"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

const backendText = "SENTINEL"

// driver is synthetic. Its starts get no answer while lost is set.
type driver struct {
	*loomtest.FakeDriver
	lost  atomic.Bool
	lists atomic.Int64
	asked atomic.Pointer[loom.ResourceKey] // by the last start that was lost
}

func (d *driver) Start(ctx context.Context, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
	if d.lost.Load() {
		d.asked.Store(&key)
		return loom.ResourceHandle{}, errors.New(backendText + ": lost reply")
	}
	return d.FakeDriver.Start(ctx, key, spec)
}

func (d *driver) List(ctx context.Context, scope loom.ResourceScope) ([]loom.ResourceHandle, error) {
	d.lists.Add(1)
	return d.FakeDriver.List(ctx, scope)
}

type state struct{}

func (*state) Fold(string, any) error { return nil }

type take struct{ loom.CommandBase }

func (*take) LoomCommand() string { return "TakeLease" }

type taken struct{}

func (*taken) LoomEvent() string { return "LeaseTaken" }

// ample is the time for a start or a stop. It includes the store's own writes,
// which a busy machine can make slow. A test that needs one to run out says that
// it passes, or shortens it.
const ample = time.Minute

type service struct {
	t            *testing.T
	store        e2e.ResourceStore
	client       *loom.Client
	driver       *driver
	installation uuid.UUID
	lease        loom.CommandBase
	holds        atomic.Bool
	config       loom.Config
}

func newService(t *testing.T, store e2e.ResourceStore, configure ...func(*loom.Config)) *service {
	t.Helper()
	return newServiceOf(t, store, uuid.New(), uuid.New(), configure...)
}

// newServiceOf is newService for an installation and a lease that another
// process knows too.
func newServiceOf(t *testing.T, store e2e.ResourceStore, installation, lease uuid.UUID, configure ...func(*loom.Config)) *service {
	t.Helper()
	s := &service{t: t, store: store, installation: installation, lease: loom.CommandBase{Namespace: "ns", AggregateID: lease}}
	s.driver = &driver{FakeDriver: loomtest.NewFakeDriver(loomtest.FakeDriverConfig{
		Scope: loom.ResourceScope{InstallationID: s.installation.String(), Service: "lease", Driver: "fake"},
	})}
	s.holds.Store(true)
	registry := &loom.Registry{
		Service: "lease",
		Events:  []*loom.EventDef{{Name: "LeaseTaken", SchemaVersion: 1, New: func() any { return &taken{} }}},
		Aggregates: []*loom.AggregateDef{{
			Name: "Lease", NewState: func() loom.AggregateState { return &state{} },
			Resources: []loom.ResourceDef{{Name: "pod", Driver: "fake", StartTimeout: ample, StopTimeout: ample}},
			Look: func(ctx context.Context) ([]loom.Command, error) {
				loom.LookAgain(ctx, 200*time.Millisecond)
				if !s.holds.Load() {
					return nil, errors.New("the look fails, so notes go on waiting for it")
				}
				if pod, held := loom.LookingAt(ctx).Resource("pod"); held && (pod.Blocked || pod.Status != "released") {
					return nil, nil
				}
				return nil, loom.Hold(ctx, "pod", loomtest.FakeResourceSpec{Template: "job"})
			},
			Commands: []*loom.CommandDef{{
				Name: "TakeLease", New: func() loom.Command { return &take{} }, Emits: []string{"LeaseTaken"},
				Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) { return []any{&taken{}}, nil },
			}},
		}},
	}
	s.config = loom.Config{
		Registry: registry, DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		ResourceDrivers: map[string]loom.ResourceDriver{"fake": struct{ loom.ResourceDriver }{s.driver}},
		// The host is part of what an operator confirms.
		ResourceInstallationID: s.installation, ResourceHostID: "host-1", ResourceRunner: true,
	}
	for _, f := range configure {
		f(&s.config)
	}
	s.open()
	return s
}

// open has a new client of the service take over.
func (s *service) open() {
	s.t.Helper()
	var err error
	if s.client, err = loom.New(s.config); err != nil {
		s.t.Fatal(err)
	}
	if err := s.client.Migrate(s.t.Context()); err != nil {
		s.t.Fatal(err)
	}
}

// run is the command's output, which never holds the backend's text.
func (s *service) run(args ...string) (string, error) {
	s.t.Helper()
	var out bytes.Buffer
	err := resources.Run(s.t.Context(), s.client, args, &out)
	if text := fmt.Sprint(&out, err); strings.Contains(text, backendText) {
		s.t.Errorf("%q shows backend text: %s", args, text)
	}
	return out.String(), err
}

func (s *service) must(into any, args ...string) string {
	s.t.Helper()
	out, err := s.run(args...)
	if err != nil {
		s.t.Fatalf("%q: %v", args, err)
	}
	if into != nil {
		if err := json.Unmarshal([]byte(out), into); err != nil {
			s.t.Fatalf("%q: %v\n%s", args, err, out)
		}
	}
	return out
}

func (s *service) refused(want string, args ...string) {
	s.t.Helper()
	if out, err := s.run(args...); err == nil || !strings.Contains(err.Error(), want) || out != "" {
		s.t.Errorf("%q: %v, want %q\n%s", args, err, want, out)
	}
}

func (s *service) attempt(n int) (r loom.ResourceInspection, ok bool) {
	s.t.Helper()
	var list loom.ResourceList
	s.must(&list, "list", "--aggregate", "Lease", "--namespace", "ns", "--id", s.lease.AggregateID.String(), "--json")
	for _, r := range list.Items {
		if r.Attempt == n {
			return r, true
		}
	}
	return r, false
}

// until allows for work that is tried again only after LoopEvery, a minute.
func (s *service) until(what string, ok func() bool) {
	s.t.Helper()
	for deadline := time.Now().Add(2 * loom.LoopEvery); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			s.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// passed moves a time of attempt n back by d, as if it had been so long ago.
// It does nothing while the attempt is in work, or if held is set, while it is
// not: who works on it writes back what it read. It returns whether it did.
func (s *service) passed(n int, column string, d time.Duration, held bool) bool {
	s.t.Helper()
	query := fmt.Sprintf(`UPDATE loom_resources SET %[1]s=%[1]s - %[2]d WHERE aggregate_id='%[3]s' AND attempt=%[4]d AND (claim_id IS NOT NULL)=%[5]t`,
		column, d.Microseconds(), s.lease.AggregateID, n, held)
	var moved int64
	var err error
	if s.store.DB != nil {
		var tag pgconn.CommandTag
		tag, err = s.store.DB.Exec(s.t.Context(), strings.Replace(query, " WHERE", " * interval '1 microsecond' WHERE", 1))
		moved = tag.RowsAffected()
	} else {
		var db *sql.DB
		if db, err = sql.Open("sqlite", "file:"+s.store.SQLitePath+"?_pragma=busy_timeout(5000)"); err == nil {
			defer db.Close()
			var result sql.Result
			if result, err = db.ExecContext(s.t.Context(), query); err == nil {
				moved, err = result.RowsAffected()
			}
		}
	}
	if err != nil {
		s.t.Fatal(err)
	}
	return moved > 0
}

// inTime fails if more than until's limit has gone by since from, with the time
// that passed was told of.
func (s *service) inTime(what string, from time.Time, passed time.Duration) {
	s.t.Helper()
	if took := time.Since(from) + passed; took > 2*loom.LoopEvery {
		s.t.Fatalf("%s took %s, of which %s were passed over", what, took, passed)
	}
}

// overdue waits until attempt n, whose start got no answer, is unknown. Then it
// has the time for a start pass, once, after which an operator has to resolve it.
func (s *service) overdue(n int) {
	s.t.Helper()
	early, moved, from := true, false, time.Now()
	s.until("the start to need an operator", func() bool {
		r, _ := s.attempt(n)
		if r.Status != loom.ResourceUnknown {
			return false
		}
		resolve := r.NextAction == loom.ResourceActionResolve
		if resolve && early {
			s.t.Fatalf("an operator is asked before the time for the start is over: %+v", r)
		}
		if early = false; !resolve && !moved {
			moved = s.passed(n, "first_start_at", ample, false)
		}
		return resolve
	})
	s.inTime("the start to need an operator", from, ample)
}

// audited is every operator decision on record, as "action outcome".
func (s *service) audited() (all []string) {
	s.t.Helper()
	const query = `SELECT action, outcome FROM loom_resource_audit WHERE action<>'sweep' ORDER BY id`
	add := func(scan func(...any) error) {
		var action, outcome string
		if err := scan(&action, &outcome); err != nil {
			s.t.Fatal(err)
		}
		all = append(all, action+" "+outcome)
	}
	if s.store.DB != nil {
		rows, err := s.store.DB.Query(s.t.Context(), query)
		if err != nil {
			s.t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			add(rows.Scan)
		}
		return all
	}
	db, err := sql.Open("sqlite", "file:"+s.store.SQLitePath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		s.t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(s.t.Context(), query)
	if err != nil {
		s.t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		add(rows.Scan)
	}
	return all
}

// replace is args with one flag's value changed.
func replace(args []string, flag, value string) []string {
	args = slices.Clone(args)
	args[slices.Index(args, flag)+1] = value
	return args
}

// without is args less a flag and its n values.
func without(args []string, flag string, n int) []string {
	i := slices.Index(args, flag)
	return slices.Delete(slices.Clone(args), i, i+1+n)
}

func TestResourceCLI(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store)
		ctx := t.Context()
		id := s.lease.AggregateID.String()

		// Binding needs the installation and the host confirmed.
		var report loom.ResourceInventory
		if s.must(&report, "reconcile"); report.Bound || report.Trusted {
			t.Fatalf("reported %+v on a new store", report)
		}
		authority := []string{"--installation", s.installation.String(), "--host", "host-1", "--actor", "operator", "--reason", "test", "--evidence", "record-1"}
		bind := append([]string{"reconcile", "--bind"}, authority...)
		s.refused("requires --installation", "reconcile", "--bind", "--actor", "operator", "--reason", "test", "--evidence", "record-1")
		s.refused("requires --evidence", without(bind, "--evidence", 1)...)
		s.refused("refused_confirmation", replace(bind, "--installation", uuid.NewString())...)
		s.refused("refused_confirmation", replace(bind, "--host", "host-2")...)
		var bound struct {
			Outcome, Incarnation string
			Trusted              bool
		}
		if s.must(&bound, bind...); bound.Outcome != "applied" || bound.Trusted {
			t.Fatalf("bound %+v", bound)
		}
		trust := append([]string{"reconcile", "--trust", "--binding-incarnation", bound.Incarnation}, authority...)
		s.refused("refused_stale", replace(trust, "--binding-incarnation", uuid.NewString())...)
		s.refused("one of", append(trust, "--bind")...)
		if s.must(&bound, trust...); !bound.Trusted {
			t.Fatalf("trusted %+v", bound)
		}
		authority = append(authority, "--binding-incarnation", bound.Incarnation)

		// Two sweeps make a suspect, so none gets in the way here.
		if err := s.client.Start(ctx, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := s.client.Dispatch(ctx, &take{s.lease}); err != nil {
			t.Fatal(err)
		}
		s.until("the pod to run", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceRunning })
		pod, _ := s.attempt(1)

		// Without a mode reconcile reports, whatever it finds.
		digest := strings.Repeat("ab", 32)
		orphan, err := s.driver.Plant("loom-pod-" + digest)
		if err != nil {
			t.Fatal(err)
		}
		incomplete, err := s.driver.Plant(backendText + "-foreign")
		if err != nil {
			t.Fatal(err)
		}
		complete := orphan.Key
		complete.OwnerDigest, complete.SpecDigest = strings.Repeat("cd", 32), digest
		complete.Name = "loom-pod-" + complete.OwnerDigest
		if _, err := s.driver.PlantKey(complete); err != nil {
			t.Fatal(err)
		}
		before, binding := s.audited(), func() loom.ResourceBinding {
			b, _, err := s.client.ResourceBinding(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		was := binding()
		lists := s.driver.lists.Load()
		s.must(&report, "reconcile")
		if !report.Bound || !report.Trusted || report.Incarnation != bound.Incarnation || report.Listed != 4 || report.Matched != 1 ||
			len(report.Missing) != 0 || len(report.Orphaned) != 1 || report.Orphaned[0].Outside != complete.Name ||
			len(report.Conflicting) != 2 || report.Conflicting[0].Outside != loom.ResourceUnrecognized {
			t.Fatalf("reported %+v", report)
		}
		for _, key := range []loom.ResourceKey{orphan.Key, incomplete.Key, complete} {
			if n := s.driver.Counts(key); n.Stops != 0 || n.Finds != 0 || n.Probes != 0 {
				t.Errorf("a report made calls: %+v", n)
			}
		}
		if s.driver.lists.Load() == lists || !slices.Equal(s.audited(), before) || binding().Incarnation != was.Incarnation || !binding().Trusted {
			t.Fatalf("a report decided something: %q", s.audited())
		}
		s.refused("only reports", "reconcile", "--actor", "operator")

		// The attempt as list shows it is the target, and nothing else is.
		target := []string{"--aggregate", "Lease", "--namespace", "ns", "--id", id, "--resource", "pod", "--incarnation", pod.Incarnation, "--attempt", "1", "--confirm", pod.Outside}
		release := append(append([]string{"release"}, target...), "--actor", "operator", "--reason", "test")
		for _, flag := range []string{"--aggregate", "--namespace", "--id", "--resource", "--incarnation", "--attempt", "--confirm", "--actor", "--reason"} {
			s.refused("requires "+flag, without(release, flag, 1)...)
		}
		s.refused("nothing was changed", replace(release, "--confirm", complete.Name)...)
		if got := s.audited(); !slices.Equal(got, before) {
			t.Fatalf("unconfirmed commands were decided: %q", got[len(before):])
		}
		s.refused("refused_stale_target", replace(release, "--attempt", "2")...)
		s.refused("refused_stale_target", replace(release, "--incarnation", uuid.NewString())...)
		s.refused("refused_stale_target", replace(release, "--id", uuid.NewString())...)
		if r, _ := s.attempt(1); r.Status != loom.ResourceRunning || r.Blocked {
			t.Fatalf("a stale release changed %+v", r)
		}
		var done struct {
			Action, Outcome string
			Generation      uint64 `json:"barrier_generation"`
		}
		if s.must(&done, release...); done.Action != "release" || done.Outcome != "applied" || done.Generation != 1 {
			t.Fatalf("released %+v", done)
		}
		s.until("the release", func() bool { r, _ := s.attempt(1); return r.Status == "released" })

		// The barrier is cleared by its current generation and a new grant.
		s.driver.lost.Store(true)
		reauthorize := append([]string{"reauthorize", "--aggregate", "Lease", "--namespace", "ns", "--id", id, "--resource", "pod",
			"--generation", "1", "--confirm", id + "/pod"}, authority...)
		s.refused("nothing was changed", replace(reauthorize, "--confirm", id+"/egress")...)
		s.refused("refused_barrier", replace(reauthorize, "--generation", "0")...)
		s.refused("refused_barrier", replace(reauthorize, "--generation", "2")...)
		s.refused("refused_stale", replace(reauthorize, "--binding-incarnation", uuid.NewString())...)
		s.refused("refused_grant", without(reauthorize, "--evidence", 1)...)
		if out := s.must(nil, "list", "--aggregate", "Lease", "--namespace", "ns", "--id", id, "--resource", "pod"); !strings.Contains(out, "barrier barred=true generation=1 last_attempt=1") {
			t.Fatalf("listed\n%s", out)
		}
		if s.must(&done, reauthorize...); done.Generation != 2 {
			t.Fatalf("reauthorized %+v", done)
		}
		s.refused("refused_barrier", reauthorize...)

		// The next start gets no answer. Its epoch moves with every lookup.
		s.overdue(2)
		s.holds.Store(false)
		var list loom.ResourceList
		if s.must(&list, "list", "--status", "unknown", "--driver", "fake", "--namespace", "ns", "--json"); list.Total != 1 || list.Items[0].Attempt != 2 {
			t.Fatalf("listed %+v", list)
		}
		if s.must(&list, "list", "--namespace", "other", "--json"); list.Total != 0 || list.Items == nil {
			t.Fatalf("listed %+v", list)
		}
		s.refused("refused_request", "list", "--status", "released")
		lost, _ := s.attempt(2)
		resolve := func(epoch uint64) []string {
			args := append(append([]string{"resolve"}, replace(replace(target, "--attempt", "2"), "--confirm", lost.Outside)...), authority...)
			args = append(replace(args, "--evidence", "case-1"), "--epoch", fmt.Sprint(epoch), "--terminated", "--no-pending-launch")
			return replace(args, "--incarnation", lost.Incarnation)
		}
		s.refused("requires --epoch", without(resolve(lost.ClaimEpoch), "--epoch", 1)...)
		s.refused("nothing was changed", replace(resolve(lost.ClaimEpoch), "--confirm", pod.Outside)...)
		s.refused("refused_stale_target", resolve(lost.ClaimEpoch-1)...)
		s.refused("refused_stale_target", resolve(lost.ClaimEpoch+100)...)
		s.refused("refused_proof", without(resolve(lost.ClaimEpoch), "--evidence", 1)...)
		s.refused("refused_proof", without(resolve(lost.ClaimEpoch), "--terminated", 0)...)
		s.refused("refused_proof", without(resolve(lost.ClaimEpoch), "--no-pending-launch", 0)...)
		s.until("the resolution", func() bool {
			lost, _ = s.attempt(2)
			_, err := s.run(resolve(lost.ClaimEpoch)...)
			return err == nil
		})
		if r, _ := s.attempt(2); r.Status != loom.ResourceGone || r.NextAction != loom.ResourceActionDecide {
			t.Fatalf("resolved %+v", r)
		}
		s.refused("refused_settled", resolve(lost.ClaimEpoch+1)...)

		// Every one of these decisions is on record, the refused ones too.
		var got []string
		for _, line := range s.audited()[len(before):] {
			if line != "resolve refused_stale_target" && line != "resolve refused_pending" { // the epoch can move at any time
				got = append(got, line)
			}
		}
		want := []string{
			"release refused_stale_target", "release refused_stale_target", "release refused_stale_target", "release applied",
			"reauthorize refused_barrier", "reauthorize refused_barrier", "reauthorize refused_stale", "reauthorize refused_grant", "reauthorize applied", "reauthorize refused_barrier",
			"resolve refused_proof", "resolve refused_proof", "resolve refused_proof", "resolve applied", "resolve refused_settled",
		}
		if !slices.Equal(got, want) {
			t.Fatalf("audited\ngot  %q\nwant %q", got, want)
		}

		// Without the client only list works, from the running service.
		srv := httptest.NewServer(s.client.HTTPHandler())
		defer srv.Close()
		var out bytes.Buffer
		if err := resources.Run(ctx, nil, []string{"list", "--url", srv.URL + "/resources"}, &out); err != nil ||
			!strings.Contains(out.String(), `"pod" attempt=2 status="gone" next="decide" driver="fake"`) || !strings.Contains(out.String(), "note \"gone\"") {
			t.Fatalf("listed over HTTP: %v\n%s", err, &out)
		}
		for _, args := range [][]string{release, reauthorize, resolve(1), bind, {"reconcile"}, {"list"}} {
			if err := resources.Run(ctx, nil, args, io.Discard); err == nil || !strings.Contains(err.Error(), "application's client") {
				t.Errorf("%s without a client: %v", args[0], err)
			}
		}
	})
}

// The command shows an instance whose attempt was resolved as gone, and its
// release stops that instance.
func TestAnInstanceAfterResolveIsReported(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store, startWithin(time.Second))
		ctx := t.Context()
		auth := loom.ResourceAuthority{InstallationID: s.installation, HostID: "host-1", Actor: "operator", Reason: "test", Evidence: "record-1"}
		b, err := s.client.BindResources(ctx, auth)
		if err != nil {
			t.Fatal(err)
		}
		auth.Incarnation = b.Incarnation
		if _, err := s.client.TrustResources(ctx, auth); err != nil {
			t.Fatal(err)
		}
		s.driver.lost.Store(true)
		if err := s.client.Start(ctx, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := s.client.Dispatch(ctx, &take{s.lease}); err != nil {
			t.Fatal(err)
		}
		var pod loom.ResourceInspection
		var target []string
		s.until("the resolution", func() bool {
			if pod, _ = s.attempt(1); pod.NextAction != loom.ResourceActionResolve {
				return false
			}
			target = []string{"--aggregate", "Lease", "--namespace", "ns", "--id", s.lease.AggregateID.String(), "--resource", "pod",
				"--incarnation", pod.Incarnation, "--attempt", "1", "--confirm", pod.Outside, "--actor", "operator", "--reason", "test"}
			_, err := s.run(append([]string{"resolve", "--epoch", fmt.Sprint(pod.ClaimEpoch), "--terminated", "--no-pending-launch", "--evidence", "case-1",
				"--installation", s.installation.String(), "--host", "host-1", "--binding-incarnation", b.Incarnation.String()}, target...)...)
			return err == nil
		})
		key := *s.driver.asked.Load()
		if _, err := s.driver.PlantKey(key); err != nil {
			t.Fatal(err)
		}
		var report loom.ResourceInventory
		s.must(&report, "reconcile")
		want := loom.ResourceDifference{Driver: "fake", Outside: pod.Outside, Aggregate: "Lease", Namespace: "ns",
			InstanceID: s.lease.AggregateID.String(), Resource: "pod", Attempt: 1, Status: loom.ResourceGone}
		if report.Listed != 1 || report.Matched != 0 || len(report.Orphaned) != 0 || !slices.Equal(report.Conflicting, []loom.ResourceDifference{want}) {
			t.Fatalf("reported %+v", report)
		}
		if n := s.driver.Counts(key); n.Stops != 0 {
			t.Fatalf("a report stopped it: %+v", n)
		}
		s.must(nil, append([]string{"release"}, target...)...)
		s.until("the release", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceReleased })
		if s.must(&report, "reconcile"); report.Listed != 0 || len(report.Conflicting) != 0 || s.driver.Counts(key).Stops != 1 {
			t.Fatalf("reported %+v after %+v", report, s.driver.Counts(key))
		}
	})
}

// A build that has neither the resource nor its driver lists it all the same.
func TestResourceCLIListsWhatABuildDoesNotKnow(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store)
		loomtest.TrustFreshResourceStore(t, s.client, s.installation, "host-1")
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		if err := s.client.Start(ctx, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := s.client.Dispatch(ctx, &take{s.lease}); err != nil {
			t.Fatal(err)
		}
		s.until("the pod to run", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceRunning })
		stop()

		// Without its loop the list points to the release that ends it.
		lease := s.config.Registry.Aggregates[0]
		lease.Name = "Rental"
		s.open()
		if out := s.must(nil, "list"); !strings.Contains(out, "resources=1 of 1") || !strings.Contains(out, `next="operator_release" driver="fake"`) || !strings.Contains(out, `aggregate="Lease"`) {
			t.Fatalf("listed\n%s", out)
		}
		lease.Name = "Lease"

		lease.Resources = nil
		s.open() // its driver is still registered
		if out := s.must(nil, "list", "--driver", "fake"); !strings.Contains(out, "resources=1 of 1") || !strings.Contains(out, `next="observe"`) {
			t.Fatalf("listed\n%s", out)
		}
		drivers := s.config.ResourceDrivers
		s.config.ResourceDrivers, s.config.ResourceInstallationID = nil, uuid.Nil
		s.open()
		for _, args := range [][]string{{"list"}, {"list", "--driver", "fake"}} {
			if out := s.must(nil, args...); !strings.Contains(out, "resources=1 of 1") || !strings.Contains(out, `next="driver" driver="fake"`) {
				t.Fatalf("%q listed\n%s", args, out)
			}
		}
		if out := s.must(nil, "list", "--driver", "other"); !strings.Contains(out, "resources=0 of 0") {
			t.Fatalf("listed\n%s", out)
		}

		// The operator's release ends it, with a build that has the driver and
		// not the loop.
		s.config.ResourceDrivers, s.config.ResourceInstallationID = drivers, s.installation
		lease.Name = "Rental"
		s.open()
		pod, _ := s.attempt(1)
		s.must(nil, "release", "--aggregate", "Lease", "--namespace", "ns", "--id", s.lease.AggregateID.String(), "--resource", "pod",
			"--incarnation", pod.Incarnation, "--attempt", "1", "--confirm", pod.Outside, "--actor", "operator", "--reason", "its loop is gone")
		again, stopAgain := context.WithCancel(t.Context())
		defer stopAgain()
		if err := s.client.Start(again, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		s.until("the release", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceReleased })
	})
}
