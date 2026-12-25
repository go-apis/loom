package loomtest

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-apis/loom"
)

func TestResourceDriver(t *testing.T) {
	t.Run("scoped name faults", func(t *testing.T) {
		ctx := t.Context()
		scope := loom.ResourceScope{InstallationID: "installation", Service: "service", Driver: "fake"}
		otherScope := scope
		otherScope.InstallationID = "other"
		d := NewFakeDriver(FakeDriverConfig{Scope: scope})
		resource := startFakeResource(t, ctx, d, loom.ResourceKey{Scope: scope, Name: "pod"})
		other := startFakeResource(t, ctx, d, loom.ResourceKey{Scope: otherScope, Name: "pod"})

		d.Kill("pod", 23)
		if status, err := d.Alive(ctx, resource); err != nil || status.State != loom.ResourceExited {
			t.Errorf("configured scope should report exit: %v, %v", status, err)
		}
		if status, err := d.Alive(ctx, other); err != nil || status.State != loom.ResourceRunning {
			t.Errorf("other installation should still be running: %v, %v", status, err)
		}
		d.Wedge("pod")
		probe, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if status, err := d.Alive(probe, other); err != nil || status.State != loom.ResourceRunning {
			t.Errorf("other installation should still be observable: %v, %v", status, err)
		}
		d.Unwedge("pod")
		d.Lose("pod")
		if _, found, err := d.Find(ctx, resource.Key); err != nil || found {
			t.Errorf("configured scope should be empty: found=%t err=%v", found, err)
		}
		if _, found, err := d.Find(ctx, other.Key); err != nil || !found {
			t.Errorf("other installation should retain its resource: found=%t err=%v", found, err)
		}
	})

	t.Run("capabilities and identity", func(t *testing.T) {
		ctx := t.Context()
		for _, local := range []bool{false, true} {
			for _, replay := range []bool{false, true} {
				d := NewFakeDriver(FakeDriverConfig{Local: local, ReplaySafe: replay})
				if d.Local() != local || d.ReplaySafe() != replay {
					t.Fatal("locality and replay must be independent")
				}
				key := loom.ResourceKey{Name: "pod", OwnerDigest: "owner", SpecDigest: "spec"}
				first := startFakeResource(t, ctx, d, key)
				if err := d.Stop(ctx, first); err != nil {
					t.Fatal(err)
				}
				second := startFakeResource(t, ctx, d, key)
				if replay != bytes.Equal(first.Ref, second.Ref) {
					t.Fatal("unexpected identity after replay following removal")
				}
				if err := d.Stop(ctx, first); err != nil {
					t.Fatal(err)
				}
				status, err := d.Alive(ctx, second)
				if err != nil || replay != (status.State == loom.ResourceGone) {
					t.Fatalf("stop by old identity affected the replacement: %v, %v", status, err)
				}
				wantCreated := 2
				if replay {
					wantCreated = 1
				}
				if got := d.Counts(key); got != (FakeResourceCounts{Starts: 2, Probes: 1, Stops: 2, Creations: wantCreated}) {
					t.Fatalf("counts %+v, want %d creations", got, wantCreated)
				}
			}
		}
	})
	t.Run("late and concurrent starts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			initial := time.Unix(1800, 0).UTC()
			d := NewFakeDriver(FakeDriverConfig{ReplaySafe: true, StartAt: initial})
			key := loom.ResourceKey{Name: "pod"}
			before, after := d.BeforeCreate(key, true), d.AfterCreate(key, true)
			defer before.Release()
			defer after.Release()
			type result struct {
				handle loom.ResourceHandle
				err    error
			}
			late := make(chan result, 1)
			go func() {
				h, err := d.Start(ctx, key, nil)
				late <- result{h, err}
			}()
			<-before.Reached
			cancel()
			synctest.Wait()
			if _, found, err := d.Find(context.Background(), key); found || err != nil || d.Counts(key).Creations != 0 {
				t.Fatalf("creation before the barrier: found=%t, err=%v", found, err)
			}
			d.Advance(time.Minute)
			before.Release()
			<-after.Reached
			const competitors = 16
			results := make(chan result, competitors)
			var group sync.WaitGroup
			for range competitors {
				group.Go(func() {
					h, err := d.Start(context.Background(), key, nil)
					results <- result{h, err}
				})
			}
			group.Wait()
			close(results)
			select {
			case <-late:
				t.Fatal("late start returned before the after-create barrier")
			default:
			}
			after.Release()
			created := <-late
			if created.err != nil || len(created.handle.Ref) == 0 {
				t.Fatalf("late completion: %+v", created)
			}
			for contender := range results {
				if contender.err != nil || !bytes.Equal(contender.handle.Ref, created.handle.Ref) {
					t.Fatalf("concurrent replay returned %+v, want %s", contender, created.handle.Ref)
				}
			}
			if at, ok := d.CreatedAt(created.handle); !ok || at != initial.Add(time.Minute) || at != d.Now() {
				t.Fatalf("creation time %s, known=%t", at, ok)
			}
			if got := d.Counts(key); got != (FakeResourceCounts{Starts: competitors + 1, Finds: 1, Creations: 1}) {
				t.Fatalf("concurrent counts: %+v", got)
			}
		})
	})
	t.Run("observations and faults", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := context.Background()
			scope := loom.ResourceScope{InstallationID: "installation", Service: "service", Driver: "fake"}
			d := NewFakeDriver(FakeDriverConfig{Scope: scope})
			watchCtx, cancelWatch := context.WithCancel(ctx)
			defer cancelWatch()
			watch, err := d.Watch(watchCtx, scope)
			if err != nil {
				t.Fatal(err)
			}
			key := loom.ResourceKey{Scope: scope, Name: "pod", OwnerDigest: "owner", SpecDigest: "spec"}
			d.FailStarts(1)
			if _, err := d.Start(ctx, key, nil); err == nil {
				t.Fatal("missing start failure")
			} else if _, ok := errors.AsType[*loom.ResourceNotStarted](err); !ok || d.Counts(key).Creations != 0 {
				t.Fatalf("failed start was not definitely rejected: %v", err)
			}
			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			barrier := d.AfterCreate(key, false)
			defer barrier.Release()
			failed := make(chan error, 1)
			d.FaultWatch(FakeWatchDropNext)
			go func() {
				_, err := d.Start(callCtx, key, nil)
				failed <- err
			}()
			<-barrier.Reached
			cancel()
			if err := <-failed; !errors.Is(err, context.Canceled) {
				t.Fatalf("lost reply: %v", err)
			}
			assertNoResourceHint(t, watch)
			handle, found, err := d.Find(ctx, key)
			if err != nil || !found {
				t.Fatalf("creation after the lost reply: %v, %v", found, err)
			}
			mismatch := key
			mismatch.SpecDigest = "other"
			if _, found, err := d.Find(ctx, mismatch); found || err == nil {
				t.Fatalf("mismatched ownership: found=%t, err=%v", found, err)
			}
			forged := loom.ResourceHandle{Key: mismatch, Ref: handle.Ref}
			if err := d.Stop(ctx, forged); err == nil {
				t.Fatal("stopped a resource using mismatched metadata")
			}
			d.FaultWatch(FakeWatchDuplicateNext)
			d.Kill(key.Name, 23)
			first, second := <-watch, <-watch
			first.Ref[0] = 'x'
			if first.Key != key || second.Key != key || !bytes.Equal(second.Ref, handle.Ref) {
				t.Fatal("duplicate hints shared identity bytes or used a different key")
			}
			if status, err := d.Alive(ctx, handle); err != nil || status.State != loom.ResourceExited || status.ExitCode == nil || *status.ExitCode != 23 {
				t.Fatalf("exit observation: %v, %v", status, err)
			}
			d.FaultWatch(FakeWatchReorderNextPair)
			d.Kill(key.Name, 24)
			assertNoResourceHint(t, watch)
			orphan, err := d.Plant("orphan")
			if err != nil {
				t.Fatal(err)
			}
			if newer, older := <-watch, <-watch; newer.Key != orphan.Key || older.Key != key {
				t.Fatalf("watch order %v then %v", newer.Key, older.Key)
			}
			otherScope := scope
			otherScope.InstallationID = "other"
			startFakeResource(t, ctx, d, loom.ResourceKey{Scope: otherScope, Name: key.Name})
			assertNoResourceHint(t, watch)
			d.PartialInventory(true)
			if items, err := d.List(ctx, scope); err == nil || len(items) != 1 {
				t.Fatalf("incomplete inventory: %v, %v", items, err)
			}
			d.PartialInventory(false)
			if items, err := d.List(ctx, scope); err != nil || len(items) != 2 || items[0].Key != key || items[1].Key != orphan.Key {
				t.Fatalf("complete scoped inventory: %v, %v", items, err)
			}
			d.Wedge(orphan.Key.Name)
			timeout, timeoutCancel := context.WithTimeout(ctx, time.Second)
			defer timeoutCancel()
			if _, err := d.Alive(timeout, orphan); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("wedged observation: %v", err)
			}
			timeout, stopTimeoutCancel := context.WithTimeout(ctx, time.Second)
			defer stopTimeoutCancel()
			if err := d.Stop(timeout, orphan); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("wedged stop: %v", err)
			}
			d.Unwedge(orphan.Key.Name)
			d.Lose(orphan.Key.Name)
			if status, err := d.Alive(ctx, orphan); err != nil || status.State != loom.ResourceGone {
				t.Fatalf("lost resource: %v, %v", status, err)
			}
			if hint := <-watch; hint.Key != orphan.Key {
				t.Fatalf("loss hint: %v", hint.Key)
			}
			d.DisconnectWatchers()
			if _, open := <-watch; open {
				t.Fatal("subscription survived disconnect")
			}
			reconnected, err := d.Watch(watchCtx, scope)
			if err != nil {
				t.Fatal(err)
			}
			cancelWatch()
			if _, open := <-reconnected; open {
				t.Fatal("subscription survived cancellation")
			}
		})
	})
}

func startFakeResource(t *testing.T, ctx context.Context, d *FakeDriver, key loom.ResourceKey) loom.ResourceHandle {
	t.Helper()
	handle, err := d.Start(ctx, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

func assertNoResourceHint(t *testing.T, watch <-chan loom.ResourceHandle) {
	t.Helper()
	select {
	case hint := <-watch:
		t.Fatalf("unexpected watch hint: %v", hint.Key)
	default:
	}
}
