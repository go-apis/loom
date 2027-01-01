package loom

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/replay"
	"github.com/go-apis/loom/mesh"
)

// TestReplayRefusesLiveCalls makes every call that Loom can make for a
// service, once each, on the configuration of a replay. Behind each is an
// interface without an implementation, so one that got through would panic.
// The test of the same name in internal/e2e gets there by replaying a fixture.
func TestReplayRefusesLiveCalls(t *testing.T) {
	i := &isolation{refused: map[replay.Call]int{}, now: time.Now}
	reached := func(hook string) { t.Errorf("%s was called", hook) }
	cfg, err := isolatedConfig(Config{
		Bus:             struct{ Bus }{},
		Mesh:            struct{ Mesh }{},
		Blobs:           struct{ BlobStore }{},
		Keys:            struct{ KeyWrapper }{},
		ArchiveStore:    new(testBlocks),
		ResourceDrivers: map[string]ResourceDriver{"d": struct{ ResourceDriver }{}},
		OnDeadLetter:    func(context.Context, DeadLetter) { reached("OnDeadLetter") },
		OnRunnerLag:     func(context.Context, RunnerLag) { reached("OnRunnerLag") },
		OnLoopActing:    func(context.Context, LoopActing) { reached("OnLoopActing") },
		OnEffectInDoubt: func(context.Context, EffectRecord) { reached("OnEffectInDoubt") },
		Reconcile: map[string]ReconcileFunc{"e": func(context.Context, string, string) (json.RawMessage, bool, error) {
			reached("Reconcile")
			return nil, true, nil
		}},
	}, i, &InstanceFixture{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ArchiveStore != nil {
		t.Error("the archive store is still there")
	}

	ctx, d := t.Context(), cfg.ResourceDrivers["d"]
	hook := func(call func()) func() error {
		return func() error { call(); return ErrLiveCallRefused } // a hook has no error to give
	}
	calls := map[string]func() error{
		"bus.publish":          func() error { return cfg.Bus.Publish(ctx, &Envelope{}) },
		"bus.subscribe":        func() error { return cfg.Bus.Subscribe(ctx, "g", nil) },
		"mesh.offer":           func() error { _, err := cfg.Mesh.OfferJob(ctx, mesh.Offer{}); return err },
		"mesh.cancel":          func() error { return cfg.Mesh.CancelJob(ctx, "j", "r") },
		"resource.start":       func() error { _, err := d.Start(ctx, ResourceKey{}, nil); return err },
		"resource.find":        func() error { _, _, err := d.Find(ctx, ResourceKey{}); return err },
		"resource.alive":       func() error { _, err := d.Alive(ctx, ResourceHandle{}); return err },
		"resource.stop":        func() error { return d.Stop(ctx, ResourceHandle{}) },
		"resource.list":        func() error { _, err := d.List(ctx, ResourceScope{}); return err },
		"resource.watch":       func() error { _, err := d.(ResourceWatcher).Watch(ctx, ResourceScope{}); return err },
		"keys.wrap":            func() error { _, err := cfg.Keys.Wrap(ctx, nil); return err },
		"keys.unwrap":          func() error { _, err := cfg.Keys.Unwrap(ctx, nil); return err },
		"blob.create_upload":   func() error { _, err := cfg.Blobs.CreateUpload(ctx, UploadInit{}); return err },
		"blob.put":             func() error { return cfg.Blobs.Put(ctx, UploadInit{}, nil) },
		"blob.stat":            func() error { _, err := cfg.Blobs.Stat(ctx, "k"); return err },
		"blob.open":            func() error { _, err := cfg.Blobs.Open(ctx, "k"); return err },
		"blob.delete":          func() error { return cfg.Blobs.Delete(ctx, "k") },
		"blob.delete_prefix":   func() error { return cfg.Blobs.DeletePrefix(ctx, "k") },
		"hook.OnDeadLetter":    hook(func() { cfg.OnDeadLetter(ctx, DeadLetter{}) }),
		"hook.OnRunnerLag":     hook(func() { cfg.OnRunnerLag(ctx, RunnerLag{}) }),
		"hook.OnLoopActing":    hook(func() { cfg.OnLoopActing(ctx, LoopActing{}) }),
		"hook.OnEffectInDoubt": hook(func() { cfg.OnEffectInDoubt(ctx, EffectRecord{}) }),
		"hook.Reconcile":       func() error { _, _, err := cfg.Reconcile["e"](ctx, "s", "k"); return err },
	}
	for kind, call := range calls {
		if err := call(); !errors.Is(err, ErrLiveCallRefused) {
			t.Errorf("%s: %v", kind, err)
		}
	}
	counted := i.calls()
	if len(counted) != len(calls) {
		t.Errorf("%d kinds counted of %d", len(counted), len(calls))
	}
	for _, c := range counted {
		if calls[c.Kind] == nil || c.Count != 1 {
			t.Errorf("counted %+v", c)
		}
	}
}

// TestFixtureHoldsArchivedPayloads: an event is captured with its payload,
// also one that retention has moved into an archive or out of the store.
func TestFixtureHoldsArchivedPayloads(t *testing.T) {
	for name, pg := range map[string]bool{"sqlite": false, "postgres": true} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			c, _ := remoteClient(t, pg, new(testBlocks))
			id, seq := startWorkflow(t, ctx, c, "ns", nowUTC().Add(-48*time.Hour))
			other, _ := startWorkflow(t, ctx, c, "ns", nowUTC().Add(-48*time.Hour))
			if _, err := c.db.Exec(ctx, `UPDATE loom_events SET data=$1::jsonb WHERE global_seq=$2`, `{"detail":"canary"}`, seq); err != nil {
				t.Fatal(err)
			}
			capture := func(also ...ChildRef) *InstanceFixture {
				t.Helper()
				f, err := c.CaptureFixture(ctx, CaptureOptions{Aggregate: "Workflow", Namespace: "ns", ID: id, Also: also, At: time.Unix(1, 0)})
				if err != nil {
					t.Fatal(err)
				}
				return f
			}
			data := func(f *InstanceFixture) string {
				t.Helper()
				if n := len(f.Tables["loom_events"]); n != 1 {
					t.Fatalf("%d events", n)
				}
				if _, ok := f.Tables["loom_events"][0]["archive_state"]; ok {
					t.Error("archive_state is captured")
				}
				return strings.ReplaceAll(fixtureText(f.Tables["loom_events"][0]["data"]), " ", "")
			}
			const want = `{"detail":"canary"}`
			if got := data(capture()); got != want {
				t.Fatalf("before: %s", got)
			}
			if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 2 {
				t.Fatalf("archived %d: %v", n, err)
			}
			if got := data(capture()); got != want {
				t.Errorf("archived: %s", got)
			}
			if n, err := c.OffloadArchives(ctx, "Workflow"); err != nil || n != 2 {
				t.Fatalf("offloaded %d: %v", n, err)
			}
			if got := data(capture()); got != want {
				t.Errorf("offloaded: %s", got)
			}

			// only what was asked for is captured
			ref := ChildRef{"Workflow", "ns", other}
			if f := capture(ref); !slices.Contains(f.Instances, ref) || len(f.Tables["loom_events"]) != 2 {
				t.Errorf("Also: %v with %d events", f.Instances, len(f.Tables["loom_events"]))
			}
			for _, opts := range []CaptureOptions{{Aggregate: "Workflow", Namespace: "ns", ID: uuid.New()}, {Aggregate: "Nothing", Namespace: "ns", ID: id}} {
				if _, err := c.CaptureFixture(ctx, opts); err == nil {
					t.Errorf("captured %+v", opts)
				}
			}
		})
	}
}
