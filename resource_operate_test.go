package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// inspect reads one attempt as an operator does.
func (h *releases) inspect(name string, n int) ResourceInspection {
	h.t.Helper()
	all, err := h.Resources(h.t.Context(), h.in.aggregate, h.in.namespace, h.in.id)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, r := range all {
		if r.Name == name && r.Attempt == n {
			return r
		}
	}
	h.t.Fatalf("no %s/%d in %+v", name, n, all)
	return ResourceInspection{}
}

func (h *releases) owner(name string) ResourceOwner {
	return ResourceOwner{Aggregate: h.in.aggregate, Namespace: h.in.namespace, InstanceID: h.in.id, Resource: name}
}

func (h *releases) target(name string, n int) ResourceTarget {
	h.t.Helper()
	return ResourceTarget{h.owner(name), uuid.MustParse(h.inspect(name, n).Incarnation), n}
}

func (h *releases) authority(evidence string) ResourceAuthority {
	h.t.Helper()
	b, ok, err := h.ResourceBinding(h.t.Context())
	if err != nil || !ok {
		h.t.Fatalf("binding ok=%v err=%v", ok, err)
	}
	auth := resourceTestAuthority(h.Client, b.Incarnation)
	auth.Evidence = evidence
	return auth
}

func (h *releases) revoke(name string, n int) uint64 {
	h.t.Helper()
	generation, err := h.ReleaseResource(h.t.Context(), h.target(name, n), "operator", "revoked")
	if err != nil {
		h.t.Fatal(err)
	}
	return generation
}

// audited is every decision about this loop since the last call.
func (h *releases) audited() (all []string) {
	h.t.Helper()
	rows, err := h.db.Query(h.t.Context(), `SELECT action, outcome, actor, reason, evidence, name, attempt, claim_epoch, barrier_generation
		FROM loom_resource_audit WHERE aggregate_id=$1 ORDER BY id`, h.in.id)
	if err != nil {
		h.t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var action, outcome, actor, reason, evidence, name string
		var attempt, epoch, barrier int
		if err := rows.Scan(&action, &outcome, &actor, &reason, &evidence, &name, &attempt, &epoch, &barrier); err != nil {
			h.t.Fatal(err)
		}
		if actor != "operator" || reason == "" {
			h.t.Fatalf("%s %s by %q for %q", action, outcome, actor, reason)
		}
		all = append(all, fmt.Sprintf("%s %s/%d epoch=%d barrier=%d %s %s", action, name, attempt, epoch, barrier, evidence, outcome))
	}
	return all
}

func (h *releases) wantAudited(want ...string) {
	h.t.Helper()
	if got := h.audited(); !slices.Equal(got, want) {
		h.t.Fatalf("audit\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func wantRefusal(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

// fails has the loop make one look that is refused with want.
func (h *releases) fails(want error, say func(context.Context) error) {
	h.t.Helper()
	h.say = say
	execResource(h.t, h.Client, `UPDATE loom_loop_due SET next_look=clock_timestamp(), workflow_retry_at=NULL WHERE aggregate_id=$1`, h.in.id)
	h.look()
	due, ok, err := h.LoopDue(h.t.Context(), h.in.aggregate, h.in.namespace, h.in.id)
	if err != nil || !ok || due.Failures == 0 || !strings.Contains(due.LastError, want.Error()) {
		h.t.Fatalf("the look left %+v, %v; want %v", due, err, want)
	}
}

// parks has the loop's look fail for good.
func (h *releases) parks() {
	h.t.Helper()
	broken := &WorkflowFailure{Class: FailureDependency, Code: "broken", Remedy: "fix the look"}
	h.fails(broken, func(context.Context) error { return broken })
	if !h.parked() {
		h.t.Fatal("not parked")
	}
}

func (h *releases) parked() bool {
	h.t.Helper()
	due, ok, err := h.LoopDue(h.t.Context(), h.in.aggregate, h.in.namespace, h.in.id)
	if err != nil {
		h.t.Fatal(err)
	}
	return ok && due.Parked
}

func (h *releases) restarted() {
	h.t.Helper()
	if err := inResourceTx(h.t, h.Client, func(tx Tx) error {
		return h.restartChildren(h.t.Context(), tx, ChildRef{"Node", h.in.namespace, h.parent}, []ChildRef{{h.in.aggregate, h.in.namespace, h.in.id}})
	}); err != nil {
		h.t.Fatal(err)
	}
	if h.parked() {
		h.t.Fatal("RestartChild left it parked")
	}
}

func holdPodOnly(ctx context.Context) error { return Hold(ctx, "pod", intentSpec("job")) }

func TestResourceParkedRelease(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("a revocation outlasts cleanup, RestartChild and the controller", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			h.parks()
			looks := h.looks
			if got := h.revoke("pod", 1); got != 1 {
				t.Fatalf("barrier generation %d", got)
			}
			h.work()
			h.want("egress/1 hold running, pod/1 release released", "stop pod/1")
			if h.look(); h.looks != looks || !h.parked() {
				t.Fatal("a parked loop was looked at")
			}
			if r := h.inspect("pod", 1); !r.Blocked || r.BarrierGeneration != 1 || r.Status != ResourceReleased || len(r.Notes) != 1 {
				t.Fatalf("inspected %+v", r)
			}

			h.Client = h.client() // another controller
			h.restarted()
			h.fails(errResourceBarred, holdPodOnly)
			h.fails(errResourceBarred, func(ctx context.Context) error { return Restart(ctx, "pod", intentSpec("job")) })
			h.work()
			h.want("egress/1 hold running, pod/1 release released", "")
			h.restarted()
			h.says(nothing)
			h.notes("pod/1 released")
			if pod, _ := h.told.Resource("pod"); !pod.Blocked {
				t.Fatalf("the look was told %+v", pod)
			}

			// Migrating again changes nothing either.
			if err := h.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if b, err := h.ResourceBarrier(ctx, h.owner("pod")); err != nil || b != (ResourceBarrier{true, 1, 1}) {
				t.Fatalf("barrier %+v, %v", b, err)
			}
			if got, err := h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority("grant-parked-"+h.in.id.String())); err != nil || got != 2 {
				t.Fatalf("reauthorized %d, %v", got, err)
			}
			// It permits a look to hold, and starts nothing itself.
			h.work()
			h.want("egress/1 hold running, pod/1 release released", "")
			h.says(holdPodOnly)
			h.work()
			h.want("egress/1 hold running, pod/1 release released, pod/2 hold running", "start pod/2")
		})
		t.Run("a hold said before the revocation or its clear is refused", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.says(holdPodOnly)
			h.work()
			h.says(func(ctx context.Context) error { return Release(ctx, "pod") })
			h.work()
			h.want("pod/1 release released", "start pod/1, stop pod/1")
			// The last attempt can be revoked although it is released: the
			// next hold is what has to be kept out.
			h.fails(errResourceBarred, func(look context.Context) error {
				if err := holdPodOnly(look); err != nil {
					t.Fatal(err)
				}
				h.revoke("pod", 1)
				return nil
			})
			// Set and cleared while the look is made: still another generation.
			if _, err := h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority("grant-a-"+h.in.id.String())); err != nil {
				t.Fatal(err)
			}
			h.fails(errResourceBarred, func(look context.Context) error {
				if err := holdPodOnly(look); err != nil {
					t.Fatal(err)
				}
				generation := h.revoke("pod", 1)
				_, err := h.ReauthorizeResource(ctx, h.owner("pod"), generation, h.authority("grant-b-"+h.in.id.String()))
				return err
			})
			h.work()
			h.want("pod/1 release released", "")
		})
		t.Run("in one transaction it stops the attempt and cancels its successor", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.says(restartPod("next"))
			h.parks()
			h.revoke("pod", 2)
			h.want("egress/1 hold running, pod/1 release running, pod/2 release released", "")
			h.work()
			h.want("egress/1 hold running, pod/1 release released, pod/2 release released", "stop pod/1")
		})
		t.Run("during a start", func(t *testing.T) {
			h := newReleases(t, store)
			h.backend.start = func(key ResourceKey) (ResourceHandle, error) {
				h.revoke("pod", 1)
				if a := h.attempt("pod", 1); a.claimID != nil || a.leaseUntil != nil {
					t.Fatalf("the start keeps its claim: %+v", a)
				}
				return h.backend.create(key), nil
			}
			h.says(holdPodOnly)
			h.work()
			h.want("pod/1 release released", "start pod/1, find pod/1, stop pod/1")
			if len(h.backend.live) != 0 {
				t.Fatalf("left %v", h.backend.live)
			}
		})
	})
}

func TestResourceOperator(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("a release needs the exact current attempt", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			h.says(restartPod("next"))
			h.work()
			h.want("egress/1 hold running, pod/1 release released, pod/2 hold running", "stop pod/1, start pod/2")
			good := h.target("pod", 2)
			for name, change := range map[string]func(*ResourceTarget){
				"an earlier attempt":  func(r *ResourceTarget) { r.Attempt = 1 },
				"one not opened yet":  func(r *ResourceTarget) { r.Attempt = 3 },
				"another incarnation": func(r *ResourceTarget) { r.Incarnation = uuid.New() },
				"another namespace":   func(r *ResourceTarget) { r.Namespace = "other" },
				"another instance":    func(r *ResourceTarget) { r.InstanceID = uuid.New() },
				"another aggregate":   func(r *ResourceTarget) { r.Aggregate = "Node" },
				"another resource":    func(r *ResourceTarget) { r.Resource = "disk" },
			} {
				bad := good
				change(&bad)
				if _, err := h.ReleaseResource(ctx, bad, "operator", "revoked"); !errors.Is(err, errResourceTarget) {
					t.Fatalf("%s: %v", name, err)
				}
				if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_audit WHERE action='release' AND outcome='refused_stale_target'
					AND aggregate_type=$1 AND namespace=$2 AND aggregate_id=$3 AND name=$4 AND attempt=$5`,
					bad.Aggregate, bad.Namespace, bad.InstanceID, bad.Resource, bad.Attempt); n != 1 {
					t.Fatalf("%s: %d audit records", name, n)
				}
				// A refusal leaves nothing behind but its record.
				if b, err := h.ResourceBarrier(ctx, bad.ResourceOwner); err != nil || b.Barred || b.Generation != 0 {
					t.Fatalf("%s: barrier %+v, %v", name, b, err)
				}
			}
			for name, call := range map[string]func() error{
				"no actor":  func() error { _, err := h.ReleaseResource(ctx, good, " ", "revoked"); return err },
				"no reason": func() error { _, err := h.ReleaseResource(ctx, good, "operator", ""); return err },
				"no target": func() error { _, err := h.ReleaseResource(ctx, ResourceTarget{}, "operator", "revoked"); return err },
			} {
				if call() == nil {
					t.Fatalf("%s: accepted", name)
				}
			}
			h.work()
			h.want("egress/1 hold running, pod/1 release released, pod/2 hold running", "")
		})
		t.Run("a reauthorization needs the current barrier, a trusted store and a new grant", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			pod, grant := h.owner("pod"), h.authority("grant-1-"+h.in.id.String())
			try := func(generation uint64, auth ResourceAuthority) error {
				_, err := h.ReauthorizeResource(ctx, pod, generation, auth)
				return err
			}
			wantRefusal(t, try(0, grant), errResourceBarred) // nothing to clear
			h.revoke("pod", 1)
			wantRefusal(t, try(1, grant), errResourceHeld) // not cleaned up
			h.work()
			h.revoke("pod", 1) // revoked again: the first generation is stale
			wantRefusal(t, try(1, grant), errResourceBarred)
			wantRefusal(t, try(3, grant), errResourceBarred)
			none := grant
			none.Evidence = ""
			wantRefusal(t, try(2, none), errResourceGrant)
			stale := grant
			stale.Incarnation = uuid.New()
			wantRefusal(t, try(2, stale), errResourceStale)
			other := grant
			other.InstallationID = uuid.New()
			wantRefusal(t, try(2, other), errResourceConfirmation)
			if b, err := h.ResourceBarrier(ctx, pod); err != nil || b != (ResourceBarrier{true, 2, 1}) {
				t.Fatalf("barrier %+v, %v", b, err)
			}
			if err := try(2, grant); err != nil {
				t.Fatal(err)
			}
			wantRefusal(t, try(2, grant), errResourceBarred) // replayed
			h.revoke("pod", 1)
			wantRefusal(t, try(4, grant), errResourceGrant) // the same grant again
			e := grant.Evidence
			h.wantAudited(
				"reauthorize pod/0 epoch=0 barrier=0 "+e+" refused_barrier",
				"release pod/1 epoch=0 barrier=1  applied",
				"reauthorize pod/0 epoch=0 barrier=1 "+e+" refused_held",
				"release pod/1 epoch=0 barrier=2  applied",
				"reauthorize pod/0 epoch=0 barrier=1 "+e+" refused_barrier",
				"reauthorize pod/0 epoch=0 barrier=3 "+e+" refused_barrier",
				"reauthorize pod/0 epoch=0 barrier=2  refused_grant",
				"reauthorize pod/0 epoch=0 barrier=2 "+e+" refused_stale",
				"reauthorize pod/0 epoch=0 barrier=2 "+e+" refused_confirmation",
				"reauthorize pod/0 epoch=0 barrier=3 "+e+" applied",
				"reauthorize pod/0 epoch=0 barrier=2 "+e+" refused_barrier",
				"release pod/1 epoch=0 barrier=4  applied",
				"reauthorize pod/0 epoch=0 barrier=4 "+e+" refused_grant",
			)
		})
		t.Run("an uncertain start", func(t *testing.T) { testResolveResource(t, store) })
		t.Run("held resources", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			h.says(restartPod("next"))
			held := func(driver string) (all []string) {
				t.Helper()
				got, err := h.HeldResources(ctx, driver)
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range got {
					if r.InstanceID != h.in.id.String() || r.Aggregate != "Lease" || r.Namespace != "ns" || r.Scope != h.resourceScope("fake") || r.Incarnation == "" {
						t.Fatalf("inspected %+v", r)
					}
					all = append(all, fmt.Sprintf("%s/%d %s queued=%v %s", r.Name, r.Attempt, r.Status, r.Queued, r.NextAction))
				}
				return all
			}
			want := []string{"egress/1 running queued=false observe", "pod/1 stopping queued=false release", "pod/2 requested queued=true wait"}
			for _, driver := range []string{"fake", ""} {
				if got := held(driver); !slices.Equal(got, want) {
					t.Fatalf("held %q", got)
				}
			}
			if got := held("other"); len(got) != 0 {
				t.Fatalf("another driver holds %q", got)
			}
			// A predecessor with another driver still holds its successor up.
			execResource(t, h.Client, `UPDATE loom_resources SET driver='old' WHERE aggregate_id=$1 AND name='pod' AND attempt=1`, h.in.id)
			if got := held("fake"); !slices.Equal(got, []string{want[0], want[2]}) {
				t.Fatalf("held %q", got)
			}
			execResource(t, h.Client, `UPDATE loom_resources SET driver='fake' WHERE aggregate_id=$1`, h.in.id)
			h.work()
			if got := held("fake"); !slices.Equal(got, []string{want[0], "pod/2 running queued=false observe"}) {
				t.Fatalf("held %q", got)
			}
		})
		// Last: it quarantines the store.
		t.Run("the binding", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			before := h.authority("record-2")
			wrong := before
			wrong.InstallationID = uuid.New()
			_, err := h.TrustResources(ctx, wrong)
			wantRefusal(t, err, errResourceConfirmation)
			wrong = before
			wrong.HostID = "host-9"
			_, err = h.BindResources(ctx, wrong)
			wantRefusal(t, err, errResourceConfirmation)
			if _, err := h.ResetResourceTrust(ctx, before); err != nil {
				t.Fatal(err)
			}
			// A revocation needs no trust. Clearing one does, and the
			// authority from before the reset is stale.
			h.revoke("pod", 1)
			_, err = h.ReauthorizeResource(ctx, h.owner("pod"), 1, before)
			wantRefusal(t, err, errResourceStale)
			_, err = h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority("grant-q-"+h.in.id.String()))
			wantRefusal(t, err, errResourceQuarantined)
			h.want("egress/1 hold running, pod/1 release running", "")
			for _, live := range h.backend.live {
				h.backend.handles = append(h.backend.handles, live)
			}
			_, err = h.TrustResources(ctx, before)
			wantRefusal(t, err, errResourceStale)
			if _, err := h.TrustResources(ctx, h.authority("record-3")); err != nil {
				t.Fatal(err)
			}
			h.work()
			h.want("egress/1 hold running, pod/1 release released", "stop pod/1")
		})
	})
}

// uncertain leaves pod/1 unknown, past its deadline: its start failed without
// proof, and nothing is found.
func (h *releases) uncertain() {
	h.t.Helper()
	h.backend.start = func(ResourceKey) (ResourceHandle, error) { return ResourceHandle{}, errors.New("lost reply") }
	h.says(holdPodOnly)
	h.work()
	h.advance(2 * time.Minute)
	h.work()
	h.backend.start = nil
	h.want("pod/1 hold unknown", "start pod/1, find pod/1")
	if r := h.inspect("pod", 1); r.NextAction != ResourceActionResolve || r.Deadline == nil {
		h.t.Fatalf("inspected %+v", r)
	}
}

func (h *releases) resolution() ResourceResolution {
	h.t.Helper()
	return ResourceResolution{h.target("pod", 1), h.inspect("pod", 1).ClaimEpoch, true, true}
}

func testResolveResource(t *testing.T, store e2e.ResourceStore) {
	t.Run("refusals change nothing", func(t *testing.T) {
		ctx := t.Context()
		h := newReleases(t, store)
		h.uncertain()
		good, auth := h.resolution(), h.authority("case-1")
		state := h.attempt("pod", 1)
		var outcomes []string
		for _, c := range []struct {
			name    string
			outcome string
			want    error
			change  func(*ResourceResolution, *ResourceAuthority)
		}{
			{"no evidence", "refused_proof", errResourceProof, func(_ *ResourceResolution, a *ResourceAuthority) { a.Evidence = "" }},
			{"not terminated", "refused_proof", errResourceProof, func(r *ResourceResolution, _ *ResourceAuthority) { r.Terminated = false }},
			{"a launch may be pending", "refused_proof", errResourceProof, func(r *ResourceResolution, _ *ResourceAuthority) { r.NoPendingLaunch = false }},
			{"an older epoch", "refused_stale_target", errResourceTarget, func(r *ResourceResolution, _ *ResourceAuthority) { r.ClaimEpoch-- }},
			{"a later epoch", "refused_stale_target", errResourceTarget, func(r *ResourceResolution, _ *ResourceAuthority) { r.ClaimEpoch++ }},
			{"another attempt", "refused_stale_target", errResourceTarget, func(r *ResourceResolution, _ *ResourceAuthority) { r.Attempt = 2 }},
			{"another incarnation", "refused_stale_target", errResourceTarget, func(r *ResourceResolution, _ *ResourceAuthority) { r.Incarnation = uuid.New() }},
			{"a stale authority", "refused_stale", errResourceStale, func(_ *ResourceResolution, a *ResourceAuthority) { a.Incarnation = uuid.New() }},
			{"another installation", "refused_confirmation", errResourceConfirmation, func(_ *ResourceResolution, a *ResourceAuthority) { a.InstallationID = uuid.New() }},
			{"another host", "refused_confirmation", errResourceConfirmation, func(_ *ResourceResolution, a *ResourceAuthority) { a.HostID = "host-9" }},
		} {
			r, a := good, auth
			c.change(&r, &a)
			if err := h.ResolveResource(ctx, r, a); !errors.Is(err, c.want) {
				t.Fatalf("%s: %v", c.name, err)
			}
			outcomes = append(outcomes, fmt.Sprintf("resolve pod/%d epoch=%d barrier=0 %s %s", r.Attempt, r.ClaimEpoch, a.Evidence, c.outcome))
		}
		h.wantAudited(outcomes...)
		for _, change := range []func(*ResourceAuthority){func(a *ResourceAuthority) { a.Actor = "" }, func(a *ResourceAuthority) { a.Reason = "" }} {
			a := auth
			change(&a)
			if err := h.ResolveResource(ctx, good, a); err == nil {
				t.Fatal("resolved by nobody or for no reason")
			}
		}
		if now := h.attempt("pod", 1); now.claimEpoch != state.claimEpoch || now.observationRev != state.observationRev || now.status != ResourceUnknown || !now.uncertainStart {
			t.Fatalf("a refusal changed it to %+v", now)
		}
	})
	t.Run("a known instance is not resolved", func(t *testing.T) {
		ctx := t.Context()
		h := newReleases(t, store)
		h.uncertain()
		a := h.attempt("pod", 1)
		h.backend.create(a.key("Lease")) // it arrived late, and only the driver knows
		wantRefusal(t, h.ResolveResource(ctx, h.resolution(), h.authority("case-1")), errResourceLive)
		h.backend.took()
		h.advance(LoopEvery)
		h.work()
		h.want("pod/1 hold running", "find pod/1, alive pod/1")
		wantRefusal(t, h.ResolveResource(ctx, h.resolution(), h.authority("case-1")), errResourceLive)
		h.backend.alive = func(string) error { return errors.New("no answer") }
		h.advance(LoopEvery)
		h.work()
		if got := h.state(); got != "pod/1 hold unknown" {
			t.Fatal(got)
		}
		wantRefusal(t, h.ResolveResource(ctx, h.resolution(), h.authority("case-1")), errResourceLive)
		if got := h.audited(); len(got) != 3 || !strings.HasSuffix(got[0], "refused_live") {
			t.Fatalf("audit %q", got)
		}
	})
	t.Run("one the driver cannot answer for is not resolved", func(t *testing.T) {
		h := newReleases(t, store)
		h.uncertain()
		a := h.attempt("pod", 1)
		other := a.key("Lease")
		other.OwnerDigest = strings.Repeat("0", 64)
		h.backend.live[a.outside] = ResourceHandle{Key: other, Ref: []byte(`7`)} // another owner's, by its name
		wantRefusal(t, h.ResolveResource(t.Context(), h.resolution(), h.authority("case-1")), errResourceUnverified)
		h.want("pod/1 hold unknown", "find pod/1")
	})
	t.Run("nor one still starting, claimed, settled or changed meanwhile", func(t *testing.T) {
		ctx := t.Context()
		h := newReleases(t, store)
		h.backend.start = func(ResourceKey) (ResourceHandle, error) { return ResourceHandle{}, errors.New("lost reply") }
		h.says(holdPodOnly)
		h.work()
		wantRefusal(t, h.ResolveResource(ctx, h.resolution(), h.authority("case-1")), errResourcePending) // before its deadline
		h.advance(2 * time.Minute)
		if _, ok, err := h.claimResourceAttempt(ctx, h.attempt("pod", 1), "worker", time.Minute); err != nil || !ok {
			t.Fatalf("claimed %v, %v", ok, err)
		}
		wantRefusal(t, h.ResolveResource(ctx, h.resolution(), h.authority("case-1")), errResourcePending)
		h.advance(2 * time.Minute)

		// A worker looks while the operator's own lookup is made.
		driver := &duringFind{ResourceDriver: h.backend, hook: func() {
			if _, ok, err := h.claimResourceAttempt(ctx, h.attempt("pod", 1), "worker", time.Minute); err != nil || !ok {
				t.Errorf("claimed %v, %v", ok, err)
			}
		}}
		h.resourceDrivers["fake"] = driver
		wantRefusal(t, h.ResolveResource(ctx, h.resolution(), h.authority("case-1")), errResourceTarget)
		h.resourceDrivers["fake"] = h.backend
		h.advance(2 * time.Minute)
		if err := h.ResolveResource(ctx, h.resolution(), h.authority("case-1")); err != nil {
			t.Fatal(err)
		}
		wantRefusal(t, h.ResolveResource(ctx, h.resolution(), h.authority("case-1")), errResourceSettled)
	})
	t.Run("a held attempt is gone, and the loop decides", func(t *testing.T) {
		h := newReleases(t, store)
		h.uncertain()
		epoch := h.resolution().ClaimEpoch
		h.heard = nil
		if err := h.ResolveResource(t.Context(), h.resolution(), h.authority("case-1")); err != nil {
			t.Fatal(err)
		}
		h.wantAudited(fmt.Sprintf("resolve pod/1 epoch=%d barrier=0 case-1 applied", epoch))
		h.work()
		h.want("pod/1 hold gone", "find pod/1") // nothing replaces it by itself
		h.says(holdPodOnly)
		h.notes("pod/1 unknown", "pod/1 gone")
		h.says(restartPod("next"))
		h.work()
		h.want("pod/1 release released, pod/2 hold running", "find pod/1, start pod/2")
	})
	t.Run("a trust reset does not undo it", func(t *testing.T) {
		h := newReleases(t, store)
		h.uncertain()
		if err := h.ResolveResource(t.Context(), h.resolution(), h.authority("case-1")); err != nil {
			t.Fatal(err)
		}
		if _, err := h.ResetResourceTrust(t.Context(), h.authority("restore")); err != nil {
			t.Fatal(err)
		}
		if a := h.attempt("pod", 1); a.uncertainStart || a.status != ResourceGone {
			t.Fatalf("after the reset %+v", a)
		}
		// Nor is anything resolved on a store nobody vouches for.
		wantRefusal(t, h.ResolveResource(t.Context(), h.resolution(), h.authority("case-1")), errResourceQuarantined)
		if _, err := h.TrustResources(t.Context(), h.authority("record")); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a released attempt ends its loop", func(t *testing.T) {
		h := newReleases(t, store)
		h.uncertain()
		h.says(ended)
		h.advance(LoopSoon)
		h.work()
		if got := h.state(); got != "pod/1 release unknown" || !h.live() {
			t.Fatalf("%s live=%v", got, h.live())
		}
		if err := h.ResolveResource(t.Context(), h.resolution(), h.authority("case-1")); err != nil {
			t.Fatal(err)
		}
		if got := h.state(); got != "pod/1 release released" {
			t.Fatal(got)
		}
		h.ended()
	})
}

type duringFind struct {
	ResourceDriver
	hook func()
}

func (d *duringFind) Find(ctx context.Context, key ResourceKey) (ResourceHandle, bool, error) {
	d.hook()
	return d.ResourceDriver.Find(ctx, key)
}
