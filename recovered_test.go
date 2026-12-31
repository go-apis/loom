package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// What a service can panic with. The methods of the first three panic with the value itself: fmt catches one panic, and
// that of the value it then prints comes out of fmt.
type (
	selfishError    struct{}
	selfishStringer struct{}
	selfishFormat   struct{}
	brokenError     struct{}
)

func (e *selfishError) Error() string           { panic(e) }
func (s *selfishStringer) String() string       { panic(s) }
func (f *selfishFormat) Format(fmt.State, rune) { panic(f) }
func (*brokenError) Error() string              { panic("no text") }

// panickingDriver panics in each call.
type panickingDriver struct {
	ResourceDriver
	with any
}

func (d panickingDriver) Find(context.Context, ResourceKey) (ResourceHandle, bool, error) {
	panic(d.with)
}
func (d panickingDriver) Alive(context.Context, ResourceHandle) (ResourceStatus, error) {
	panic(d.with)
}
func (d panickingDriver) Stop(context.Context, ResourceHandle) error { panic(d.with) }
func (d panickingDriver) List(context.Context, ResourceScope) ([]ResourceHandle, error) {
	panic(d.with)
}
func (d panickingDriver) Watch(context.Context, ResourceScope) (<-chan ResourceHandle, error) {
	panic(d.with)
}

// TestWhatAPanicHoldsIsAskedInAGuard has the service's code panic in each place where Loom recovers that and says with what. If
// the value panics too when it is asked for its text, the failure is recorded all the same, with the type of the value.
func TestWhatAPanicHoldsIsAskedInAGuard(t *testing.T) {
	first, both := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2, carries: []int{1}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newVersionRig(t, store, first)
		ctx := t.Context()
		ok := func(t *testing.T, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		const texts, types = true, false // what a place says: the text if there is one, or the type alone
		places := map[string]struct {
			says bool
			fail func(t *testing.T, with any) string // what is recorded
		}{
			"a guarded call": {types, func(_ *testing.T, with any) string {
				_, err := guarded(func() (any, error) { panic(with) })
				if !errors.Is(err, errPanicked) {
					return "no panic"
				}
				return err.Error()
			}},
			"a timer": {texts, func(t *testing.T, with any) string {
				r.deploy(first)
				// While it is read, since a dispatch that fails is tried again after a pause.
				r.reg.Aggregates[0].Commands[0].New = func() Command { panic(with) }
				ok(t, r.Schedule(ctx, At(&g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}, r.clock.Now().Add(-time.Hour))))
				if n, err := (&replayRun{c: r.Client}).fireTimer(ctx); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				letters, err := r.DeadLetters(ctx, 0)
				if err != nil || len(letters) != 1 {
					t.Fatal(letters, err)
				}
				execResource(t, r.Client, `DELETE FROM loom_dead_letters`)
				return letters[0].Error
			}},
			"a timer beside @pii fields": {types, func(_ *testing.T, with any) string {
				c := &Client{log: slog.New(slog.NewTextHandler(io.Discard, nil)), reg: &Registry{Events: []*EventDef{{Name: "Told", PII: []string{"tin"}}}}}
				err := func() (err error) {
					defer c.caught(ctx, "the command of a timer", &err)
					panic(with)
				}()
				return err.Error()
			}},
			"a schedule": {texts, func(_ *testing.T, with any) string {
				return r.runTick(ctx, &ScheduleDef{Run: func(context.Context) error { panic(with) }}).Error()
			}},
			"a hook": {texts, func(_ *testing.T, with any) string {
				r.logs.Reset()
				r.callHook(ctx, "OnRunnerLag", func() { panic(with) })
				return r.logs.String()
			}},
			"a look": {texts, func(t *testing.T, with any) string {
				r.deploy(first)
				r.say = func(context.Context, int) ([]Command, error) { panic(with) }
				ref := r.begin("Item")
				r.pollsTo(1, "Item@1")
				r.say = nil
				due := r.due(ref)
				if due.Failures != 1 {
					t.Errorf("%d failures", due.Failures)
				}
				execResource(t, r.Client, `DELETE FROM loom_loop_due`)
				return due.LastError
			}},
			"a migration": {texts, func(t *testing.T, with any) string {
				r.deploy(first)
				ref := r.begin("Item")
				r.pollsTo(1, "Item@1")
				r.moves(both, 1, 2, func(context.Context) ([]Command, error) { panic(with) })
				before := kept(t, r.Client)
				_, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: r.inspected(ref).Token})
				record := refusedMigration(t, r.Client, ref, before, 0, err)
				execResource(t, r.Client, `DELETE FROM loom_loop_due`)
				return record.Error
			}},
		}
		// What a driver panics with may hold text of its backend, so only the log has something of it: the type.
		scope := ResourceScope{Driver: "fake"}
		handle := ResourceHandle{Key: ResourceKey{Scope: scope}}
		for name, call := range map[string]func(d panickingDriver) error{
			"a list":  func(d panickingDriver) error { _, err := r.listResources(ctx, d, scope); return err },
			"a find":  func(d panickingDriver) error { _, _, err := r.findResource(ctx, d, handle.Key); return err },
			"a probe": func(d panickingDriver) error { _, err := r.resourceAlive(ctx, d, handle); return err },
			"a stop":  func(d panickingDriver) error { return r.stopInstance(ctx, d, handle) },
			"a watch": func(d panickingDriver) error {
				err := r.followResources(ctx, "fake", d)
				r.log.Error("watch", "error", err)
				return err
			},
			"a piece of work": func(d panickingDriver) error {
				if r.workDueResource(ctx, resourceAttempt{}, func(context.Context, resourceAttempt) (bool, error) { panic(d.with) }) {
					return nil
				}
				return errors.New("not accepted")
			},
		} {
			places["a driver: "+name] = struct {
				says bool
				fail func(t *testing.T, with any) string
			}{types, func(t *testing.T, with any) string {
				r.logs.Reset()
				if call(panickingDriver{with: with}) == nil {
					t.Error("it did not fail")
				}
				return r.logs.String()
			}}
		}

		for name, place := range places {
			t.Run(name, func(t *testing.T) {
				for _, with := range []any{&selfishError{}, &selfishStringer{}, &selfishFormat{}, fmt.Errorf("wrapped: %w", &brokenError{}),
					struct{ Err error }{&selfishError{}}, &brokenError{}, (*selfishError)(nil), json.Number("7"), errors.New("the kiln cracked"), "the kiln cracked"} {
					var text string
					func() {
						defer func() {
							if recover() != nil {
								t.Errorf("a %T came out", with)
							}
						}()
						text = place.fail(t, with)
						if text == "" {
							t.Errorf("a %T left no text", with)
						}
					}()
					plain := fmt.Sprintf("%T", with) == "string" || fmt.Sprintf("%T", with) == "*errors.errorString"
					_, selfish := with.(*selfishError)
					switch {
					case plain && strings.Contains(text, "the kiln cracked") != (place.says == texts):
						t.Errorf("a %T is told as %q", with, text)
					case selfish && with != any((*selfishError)(nil)) || place.says == types:
						if !strings.Contains(text, fmt.Sprintf("%T", with)) {
							t.Errorf("a %T is told as %q, without its type", with, text)
						}
					}
				}
			})
		}
	})
}

// TestAnErrorThatPanicsWithItselfIsRecorded has a look, a migration and a schedule answer such an error, where the test above has them panic.
func TestAnErrorThatPanicsWithItselfIsRecorded(t *testing.T) {
	first, both := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2, carries: []int{1}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newVersionRig(t, store, first)
		for _, mood := range append(moods(), moodyError{panics: unguarded}) {
			err := &mood
			r.deploy(first)
			ref := r.begin("Item")
			r.say = func(context.Context, int) ([]Command, error) { return nil, err }
			r.pollsTo(1, "Item@1")
			if due := r.due(ref); due.Failures != 1 || due.LastError == "" {
				t.Errorf("a look whose error panics in %q: %+v", mood.panics, due)
			}
			r.say = nil
			r.moves(both, 1, 2, func(context.Context) ([]Command, error) { return nil, err })
			before := kept(t, r.Client)
			_, refused := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: r.inspected(ref).Token})
			if record := refusedMigration(t, r.Client, ref, before, 0, refused); record.Error == "" {
				t.Errorf("a migration whose error panics in %q has no reason", mood.panics)
			}
			execResource(t, r.Client, `DELETE FROM loom_loop_due`)
			r.reg.Schedules = []*ScheduleDef{{Name: "tick", Every: time.Hour, Run: func(context.Context) error { return err }}}
			if err := r.ensureSchedules(t.Context()); err != nil {
				t.Fatal(err)
			}
			r.logs.Reset()
			if n, err := (&replayRun{c: r.Client}).fireTimer(t.Context()); err != nil || n != 1 || !strings.Contains(r.logs.String(), "scheduled work failed") {
				t.Errorf("a schedule whose error panics in %q: %d, %v, %s", mood.panics, n, err, r.logs.String())
			}
			var next time.Time // Every is on, and the lease of the claim is less
			if err := r.db.QueryRow(t.Context(), `SELECT fire_at FROM loom_timers`).Scan(&next); err != nil || next.Before(r.clock.Now().Add(30*time.Minute)) {
				t.Errorf("a schedule whose error panics in %q has its next tick at %v (now %v), %v", mood.panics, next, r.clock.Now(), err)
			}
			execResource(t, r.Client, `DELETE FROM loom_timers`)
		}
	})
}
