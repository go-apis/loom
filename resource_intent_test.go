package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// intentTestDriver validates specs. A look or its settlement must call
// nothing else on it, so every other call is recorded.
type intentTestDriver struct {
	inventoryTestDriver
	acted []string
}

func (*intentTestDriver) ValidateSpec(raw json.RawMessage) error {
	return (&resourceTestDriver{}).ValidateSpec(raw)
}

func (d *intentTestDriver) act(call string) error {
	d.acted = append(d.acted, call)
	return errors.New("unexpected driver call")
}

func (d *intentTestDriver) ReplaySafe() bool { return false }
func (d *intentTestDriver) Start(context.Context, ResourceKey, json.RawMessage) (ResourceHandle, error) {
	return ResourceHandle{}, d.act("start")
}
func (d *intentTestDriver) Find(context.Context, ResourceKey) (ResourceHandle, bool, error) {
	return ResourceHandle{}, false, d.act("find")
}
func (d *intentTestDriver) Alive(context.Context, ResourceHandle) (ResourceStatus, error) {
	return ResourceStatus{}, d.act("alive")
}
func (d *intentTestDriver) Stop(context.Context, ResourceHandle) error { return d.act("stop") }

type intentState struct{}

func (*intentState) Fold(string, any) error { return nil }

type intentCommand struct {
	CommandBase
	Refuse bool
}

func (*intentCommand) LoomCommand() string { return "NoteLease" }

type intentEvent struct{}

func (*intentEvent) LoomEvent() string { return "LeaseNoted" }

var errIntentCommand = errors.New("command refused")

// intentTurns makes looks through the runner's own claim and settlement,
// with a command among them or without one.
type intentTurns struct {
	*Client
	driver  *intentTestDriver
	def     *AggregateDef
	command bool
}

// forIntentTurns runs test on each store for each settlement path.
func forIntentTurns(t *testing.T, test func(*testing.T, *intentTurns)) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newIntentTurns(t, store)
		for name, command := range map[string]bool{"command": true, "no command": false} {
			t.Run(name, func(t *testing.T) {
				h.command = command
				test(t, h)
			})
		}
		if len(h.driver.acted) != 0 {
			t.Fatalf("a turn called the driver: %v", h.driver.acted)
		}
	})
}

func newIntentTurns(t *testing.T, store e2e.ResourceStore) *intentTurns {
	t.Helper()
	h := &intentTurns{driver: &intentTestDriver{}}
	cfg := resourceTestConfig(store, h.driver)
	cfg.Logger = slog.New(slog.DiscardHandler)
	h.def = cfg.Registry.Aggregates[0]
	h.def.NewState = func() AggregateState { return &intentState{} }
	h.def.Look = func(context.Context) ([]Command, error) { return nil, nil }
	h.def.Commands = []*CommandDef{{
		Name: "NoteLease", New: func() Command { return &intentCommand{} }, Emits: []string{"LeaseNoted"},
		Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
			if cmd.(*intentCommand).Refuse {
				return nil, errIntentCommand
			}
			return []any{&intentEvent{}}, nil
		},
	}}
	cfg.Registry.Events = []*EventDef{{Name: "LeaseNoted", SchemaVersion: 1, New: func() any { return &intentEvent{} }}}
	h.Client = openResourceTest(t, cfg)
	provisionResources(t, h.Client)
	return h
}

// run makes one look and answers why the runner counted it as failed.
func (h *intentTurns) run(t *testing.T, in loopInstance, look func(context.Context) ([]Command, error)) string {
	t.Helper()
	execResource(t, h.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE
		SET next_look=EXCLUDED.next_look, leased_until=NULL, failures=0, last_error='', parked=false, waits='[]'`,
		"Lease", in.aggregate, in.namespace, in.id, time.Now().Add(-time.Hour))
	h.def.Look = look
	if n, err := h.lookDue(t.Context(), 1); err != nil || n != 1 {
		t.Fatalf("claimed %d looks: %v", n, err)
	}
	due, ok, err := h.LoopDue(t.Context(), in.aggregate, in.namespace, in.id)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return ""
	}
	return due.LastError
}

func (h *intentTurns) commands(in loopInstance, refuse bool) []Command {
	if !h.command {
		return nil
	}
	return []Command{&intentCommand{CommandBase: CommandBase{Namespace: in.namespace, AggregateID: in.id}, Refuse: refuse}}
}

// turn makes a look that must succeed, and answers what it was told.
func (h *intentTurns) turn(t *testing.T, in loopInstance, say func(context.Context) error) (told Looking) {
	t.Helper()
	before := h.events(t, in)
	if failed := h.run(t, in, func(ctx context.Context) ([]Command, error) {
		told = LookingAt(ctx)
		return h.commands(in, false), say(ctx)
	}); failed != "" {
		t.Fatalf("look failed: %s", failed)
	}
	if n := h.events(t, in) - before; h.command != (n == 1) {
		t.Fatalf("%d events", n)
	}
	return told
}

// refused makes a look that must fail for want and leave the store alone.
func (h *intentTurns) refused(t *testing.T, in loopInstance, want error, say func(context.Context) error) {
	t.Helper()
	before := h.stored(t, in)
	failed := h.run(t, in, func(ctx context.Context) ([]Command, error) { return h.commands(in, false), say(ctx) })
	if !strings.Contains(failed, want.Error()) {
		t.Fatalf("look failed with %q, want %q", failed, want)
	}
	if after := h.stored(t, in); after != before {
		t.Fatalf("a refused look wrote\nbefore %s\nafter  %s", before, after)
	}
}

func (h *intentTurns) events(t *testing.T, in loopInstance) int {
	t.Helper()
	return countResource(t, h.Client, `SELECT count(*) FROM loom_events WHERE aggregate_id=$1`, in.id)
}

// stored is everything durable a turn may write about resources, and its
// events.
func (h *intentTurns) stored(t *testing.T, in loopInstance) string {
	t.Helper()
	var b strings.Builder
	for _, a := range h.attempts(t, in) {
		var epoch, rev = a.claimEpoch, a.observationRev
		fmt.Fprintf(&b, "%s/%d seq=%d %s %s %s epoch=%d rev=%d claimed=%v notes=%v; ", a.name, a.attempt, a.seq, a.status, a.desired, a.spec, epoch, rev, a.claimID != nil, a.notes)
	}
	fmt.Fprintf(&b, "attempts numbered=%d seq=%d events=%d",
		countResource(t, h.Client, `SELECT coalesce(sum(last_attempt),0) FROM loom_resource_owners WHERE aggregate_id=$1`, in.id),
		countResource(t, h.Client, `SELECT coalesce(sum(last_seq),0) FROM loom_resource_instances WHERE aggregate_id=$1`, in.id), h.events(t, in))
	return b.String()
}

func (h *intentTurns) attempts(t *testing.T, in loopInstance) []resourceAttempt {
	t.Helper()
	all, err := h.resourceAttempts(t.Context(), h.db, in)
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// observe puts an attempt in a state a worker would have, claimed once.
func (h *intentTurns) observe(t *testing.T, a resourceAttempt, status string) {
	t.Helper()
	execResource(t, h.Client, `UPDATE loom_resources SET status=$2, claim_epoch=1 WHERE outside=$1`, a.outside, status)
}

func (h *intentTurns) note(t *testing.T, a resourceAttempt, what string) (note ResourceNote) {
	t.Helper()
	if err := inResourceTx(t, h.Client, func(tx Tx) (err error) {
		note, err = h.addResourceNote(t.Context(), tx, a, ResourceNote{What: what})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return note
}

func (h *intentTurns) barrier(t *testing.T, in loopInstance, change func(Tx) (int64, error)) (generation int64) {
	t.Helper()
	if err := inResourceTx(t, h.Client, func(tx Tx) (err error) { generation, err = change(tx); return err }); err != nil {
		t.Fatal(err)
	}
	return generation
}

func noteIDs(notes []ResourceNote) (ids []string) {
	for _, n := range notes {
		ids = append(ids, n.ID)
	}
	return ids
}

func intentSpec(template string) json.RawMessage {
	return json.RawMessage(`{"template":"` + template + `"}`)
}

func holdPod(template string) func(context.Context) error {
	return func(ctx context.Context) error { return Hold(ctx, "pod", intentSpec(template)) }
}

func restartPod(template string) func(context.Context) error {
	return func(ctx context.Context) error { return Restart(ctx, "pod", intentSpec(template)) }
}

func releasePod(ctx context.Context) error { return Release(ctx, "pod") }

func ended(ctx context.Context) error { LookDone(ctx); return nil }

// loseLeaseStore expires the loop's lease in the settling transaction, right
// after it has written an attempt.
type loseLeaseStore struct {
	Storage
	id    uuid.UUID
	fired bool
}

type loseLeaseTx struct {
	Tx
	store *loseLeaseStore
}

func (s *loseLeaseStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &loseLeaseTx{tx, s}, nil
}

func (tx *loseLeaseTx) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	tag, err := tx.Tx.Exec(ctx, q, args...)
	if err == nil && strings.Contains(q, "INSERT INTO loom_resources ") {
		tx.store.fired = true
		_, err = tx.Tx.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, time.Now().Add(-time.Hour), tx.store.id)
	}
	return tag, err
}

func TestResourceRollback(t *testing.T) {
	forIntentTurns(t, func(t *testing.T, h *intentTurns) {
		// Every turn below restarts one resource, opens another and has two
		// notes to acknowledge.
		seed := func(t *testing.T) (loopInstance, resourceAttempt, []ResourceNote) {
			in := newResourceTestInstance()
			a := openResource(t, h.Client, in, "pod")
			h.observe(t, a, ResourceExited)
			return in, a, []ResourceNote{h.note(t, a, "started"), h.note(t, a, ResourceExited)}
		}
		say := func(ctx context.Context) error {
			return errors.Join(Restart(ctx, "pod", intentSpec("next")), Hold(ctx, "egress", intentSpec("proxy")))
		}
		// lost makes a look that must leave everything as it was.
		lost := func(t *testing.T, in loopInstance, notes []ResourceNote, wantFailure string, during func(context.Context) ([]Command, error)) {
			t.Helper()
			before := h.stored(t, in)
			failed := h.run(t, in, func(ctx context.Context) ([]Command, error) {
				if got := noteIDs(LookingAt(ctx).ResourceNotes); !slices.Equal(got, noteIDs(notes)) {
					t.Errorf("told %v, want %v", got, noteIDs(notes))
				}
				if err := say(ctx); err != nil {
					t.Error(err)
				}
				return during(ctx)
			})
			if wantFailure == "" && failed != "" || !strings.Contains(failed, wantFailure) {
				t.Fatalf("failure %q, want %q", failed, wantFailure)
			}
			if after := h.stored(t, in); after != before {
				t.Fatalf("survived the rollback\nbefore %s\nafter  %s", before, after)
			}
		}
		// recovers checks that the next look has the same notes and settles.
		recovers := func(t *testing.T, in loopInstance, notes []ResourceNote) {
			t.Helper()
			if told := h.turn(t, in, say); !slices.Equal(noteIDs(told.ResourceNotes), noteIDs(notes)) {
				t.Fatalf("next look told %v, want %v", told.ResourceNotes, notes)
			}
			all := h.attempts(t, in)
			if len(all) != 3 || len(all[0].notes) != 0 || all[0].desired != resourceRelease || all[1].name != "pod" || all[1].attempt != 2 || all[2].name != "egress" {
				t.Fatalf("after recovery %+v", all)
			}
		}

		t.Run("failed turn", func(t *testing.T) {
			in, _, notes := seed(t)
			lost(t, in, notes, errIntentCommand.Error(), func(context.Context) ([]Command, error) {
				if h.command {
					return h.commands(in, true), nil // the unit's command is refused
				}
				return nil, errIntentCommand
			})
			recovers(t, in, notes)
		})

		t.Run("later command refused", func(t *testing.T) {
			if !h.command {
				return
			}
			in, _, notes := seed(t)
			lost(t, in, notes, errIntentCommand.Error(), func(context.Context) ([]Command, error) {
				return append(h.commands(in, false), h.commands(in, true)...), nil
			})
			recovers(t, in, notes)
		})

		t.Run("lease taken over during the look", func(t *testing.T) {
			in, _, notes := seed(t)
			lost(t, in, notes, "", func(context.Context) ([]Command, error) {
				execResource(t, h.Client, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, time.Now().Add(time.Hour), in.id)
				return h.commands(in, false), nil
			})
			recovers(t, in, notes)
		})

		t.Run("lease lost after the intent was written", func(t *testing.T) {
			in, _, notes := seed(t)
			store := &loseLeaseStore{Storage: h.db, id: in.id}
			g02SetStorage(t, h.Client, store)
			defer g02SetStorage(t, h.Client, store.Storage)
			lost(t, in, notes, "", func(context.Context) ([]Command, error) { return h.commands(in, false), nil })
			if !store.fired {
				t.Fatal("no intent had been written")
			}
			g02SetStorage(t, h.Client, store.Storage)
			recovers(t, in, notes)
		})

		t.Run("only delivered notes are acknowledged", func(t *testing.T) {
			in, a, notes := seed(t)
			var late ResourceNote
			told := h.turn(t, in, func(ctx context.Context) error {
				// What the look does to its copy changes nothing.
				given := LookingAt(ctx).ResourceNotes
				late = h.note(t, a, ResourceGone)
				given[0].ID = late.ID
				return nil
			})
			if len(told.ResourceNotes) != 2 || told.ResourceNotes[1].ID != notes[1].ID {
				t.Fatalf("told %+v", told.ResourceNotes)
			}
			if left := h.attempts(t, in)[0].notes; !slices.Equal(noteIDs(left), []string{late.ID}) {
				t.Fatalf("left %+v, want %s", left, late.ID)
			}
			if told := h.turn(t, in, holdPod("job")); !slices.Equal(noteIDs(told.ResourceNotes), []string{late.ID}) {
				t.Fatalf("second look told %+v", told.ResourceNotes)
			}
			if told := h.turn(t, in, holdPod("job")); len(told.ResourceNotes) != 0 {
				t.Fatalf("told again %+v", told.ResourceNotes)
			}
		})
	})
}

func TestResourceIntent(t *testing.T) {
	outside := []func(context.Context) error{holdPod("job"), restartPod("job"), releasePod}
	for _, say := range outside {
		if err := say(t.Context()); err == nil || !strings.Contains(err.Error(), "outside a look") {
			t.Fatalf("outside a look: %v", err)
		}
	}

	forIntentTurns(t, func(t *testing.T, h *intentTurns) {
		// held opens the first attempt by a look and puts it in status.
		held := func(t *testing.T, status string) (loopInstance, resourceAttempt) {
			t.Helper()
			in := newResourceTestInstance()
			h.turn(t, in, holdPod("job"))
			a := h.attempts(t, in)[0]
			if status != ResourceRequested {
				h.observe(t, a, status)
			}
			return in, a
		}

		t.Run("refused calls stage nothing", func(t *testing.T) {
			in := newResourceTestInstance()
			h.turn(t, in, func(ctx context.Context) error {
				for name, err := range map[string]error{
					"undeclared hold":    Hold(ctx, "disk", intentSpec("job")),
					"undeclared restart": Restart(ctx, "disk", intentSpec("job")),
					"undeclared release": Release(ctx, "disk"),
					"unknown field":      Hold(ctx, "pod", json.RawMessage(`{"image":"x"}`)),
					"not JSON":           Restart(ctx, "pod", json.RawMessage(`{`)),
					"not an object":      Hold(ctx, "pod", 7),
					"oversized":          Hold(ctx, "pod", map[string]string{"template": strings.Repeat("x", 65<<10)}),
					"unlisted secret":    Hold(ctx, "pod", json.RawMessage(`{"template":"job","refs":[{"secret_ref":"token"}]}`)),
				} {
					if err == nil {
						t.Errorf("%s: accepted", name)
					}
				}
				return nil // a look may carry on after a refusal
			})
			if all := h.attempts(t, in); len(all) != 0 {
				t.Fatalf("wrote %+v", all)
			}
		})

		t.Run("equal intents coalesce", func(t *testing.T) {
			in := newResourceTestInstance()
			h.turn(t, in, func(ctx context.Context) error {
				return errors.Join(
					Hold(ctx, "pod", json.RawMessage(`{"template":"job","refs":[]}`)),
					Hold(ctx, "pod", json.RawMessage(` {"refs": [], "template": "\u006aob"}`)),
					Release(ctx, "egress"), Release(ctx, "egress"))
			})
			all := h.attempts(t, in)
			if len(all) != 1 || all[0].name != "pod" || all[0].attempt != 1 || all[0].status != ResourceRequested {
				t.Fatalf("wrote %+v", all)
			}
			h.observe(t, all[0], ResourceRunning)
			h.turn(t, in, func(ctx context.Context) error {
				return errors.Join(restartPod("next")(ctx), restartPod("next")(ctx))
			})
			if all := h.attempts(t, in); len(all) != 2 {
				t.Fatalf("two equal restarts opened %+v", all)
			}
		})

		t.Run("conflicting intents fail the look", func(t *testing.T) {
			for name, pair := range map[string][2]func(context.Context) error{
				"hold and release":  {holdPod("job"), releasePod},
				"release and hold":  {releasePod, holdPod("job")},
				"hold and restart":  {holdPod("job"), restartPod("job")},
				"two specs to hold": {holdPod("job"), holdPod("other")},
				"two specs to open": {restartPod("job"), restartPod("other")},
			} {
				t.Run(name, func(t *testing.T) {
					h.refused(t, newResourceTestInstance(), errResourceConflict, func(ctx context.Context) error {
						if err := errors.Join(Hold(ctx, "egress", intentSpec("proxy")), pair[0](ctx)); err != nil {
							t.Error(err)
						}
						if err := pair[1](ctx); !errors.Is(err, errResourceConflict) {
							t.Errorf("second intent: %v", err)
						}
						return nil // the look ignores the error; the turn does not
					})
				})
			}
		})

		t.Run("LookDone refuses new work", func(t *testing.T) {
			want := errors.New("a completed look cannot hold or restart a resource")
			for _, say := range []func(context.Context) error{holdPod("job"), restartPod("job")} {
				h.refused(t, newResourceTestInstance(), want, func(ctx context.Context) error { return errors.Join(say(ctx), ended(ctx)) })
				h.refused(t, newResourceTestInstance(), want, func(ctx context.Context) error { return errors.Join(ended(ctx), say(ctx)) })
			}
			in, _ := held(t, ResourceRunning)
			h.refused(t, in, want, func(ctx context.Context) error { return errors.Join(holdPod("job")(ctx), ended(ctx)) })
		})

		t.Run("hold keeps an unreleased attempt and its spec", func(t *testing.T) {
			in, a := held(t, ResourceRequested)
			for _, status := range []string{ResourceRequested, ResourceStarting, ResourceRunning, ResourceUnknown, ResourceExited, ResourceGone, ResourceStartFailed, ResourceStopping} {
				h.observe(t, a, status)
				before := h.attempts(t, in)[0]
				told := h.turn(t, in, holdPod("changed"))
				if r, ok := told.Resource("pod"); !ok || r.Status != status || r.Attempt != 1 || r.Outside != a.outside || r.Queued || r.Blocked || len(told.Resources) != 1 {
					t.Fatalf("%s: told %+v", status, told.Resources)
				}
				if all := h.attempts(t, in); len(all) != 1 || fmt.Sprint(all[0].spec, all[0].specDigest, all[0].status, all[0].desired, all[0].claimEpoch) !=
					fmt.Sprint(before.spec, before.specDigest, before.status, before.desired, before.claimEpoch) {
					t.Fatalf("%s: hold changed the attempt to %+v", status, all)
				}
			}
			h.observe(t, a, ResourceReleased)
			told := h.turn(t, in, holdPod("changed"))
			if r, ok := told.Resource("pod"); !ok || r.Status != ResourceReleased || r.Attempt != 1 {
				t.Fatalf("last released: %+v", told.Resources)
			}
			all := h.attempts(t, in)
			if len(all) != 2 || all[1].attempt != 2 || all[1].status != ResourceRequested || !strings.Contains(string(all[1].spec), "changed") || !strings.Contains(string(all[0].spec), "job") {
				t.Fatalf("after release: %+v", all)
			}
			// The released attempt no longer stands beside its successor.
			told = h.turn(t, in, holdPod("changed"))
			if len(told.Resources) != 1 || told.Resources[0].Attempt != 2 || told.Resources[0].Queued {
				t.Fatalf("told %+v", told.Resources)
			}
			if _, ok := told.Resource("egress"); ok {
				t.Fatal("a resource never held was reported")
			}
		})

		t.Run("restart queues one successor", func(t *testing.T) {
			for _, status := range []string{ResourceRunning, ResourceExited, ResourceGone, ResourceStartFailed} {
				t.Run(status, func(t *testing.T) {
					in, a := held(t, status)
					h.turn(t, in, restartPod("next"))
					all := h.attempts(t, in)
					if len(all) != 2 || all[0].status != status || all[0].desired != resourceRelease || !strings.Contains(string(all[0].spec), "job") ||
						all[1].status != ResourceRequested || all[1].desired != resourceHold || all[1].attempt != 2 || all[1].outside == a.outside {
						t.Fatalf("restarted %+v", all)
					}
					next := all[1]
					told := h.turn(t, in, func(context.Context) error { return nil })
					if len(told.Resources) != 2 || told.Resources[0].Status != ResourceStopping || told.Resources[0].Queued ||
						told.Resources[1].Attempt != 2 || !told.Resources[1].Queued || told.Resources[1].Status != ResourceRequested {
						t.Fatalf("told %+v", told.Resources)
					}
					if r, _ := told.Resource("pod"); r.Attempt != 1 {
						t.Fatalf("the retiring attempt is hidden by %+v", r)
					}
					h.refused(t, in, errResourceUnresolved, restartPod("third"))

					claim := func() bool {
						t.Helper()
						_, ok, err := h.claimResourceAttempt(t.Context(), reloadResource(t, h.Client, next), "worker", time.Minute)
						if err != nil {
							t.Fatal(err)
						}
						return ok
					}
					for _, s := range []string{ResourceStarting, ResourceRunning, ResourceUnknown, ResourceExited, ResourceGone, ResourceStartFailed, ResourceStopping} {
						h.observe(t, a, s)
						if claim() {
							t.Fatalf("the successor could start beside a %s predecessor", s)
						}
					}
					h.observe(t, a, ResourceReleased)
					told = h.turn(t, in, holdPod("job"))
					if len(told.Resources) != 1 || told.Resources[0].Attempt != 2 || told.Resources[0].Queued {
						t.Fatalf("after release told %+v", told.Resources)
					}
					if !claim() {
						t.Fatal("the successor stays blocked with no predecessor")
					}
				})
			}

			t.Run("nothing held", func(t *testing.T) {
				in := newResourceTestInstance()
				h.turn(t, in, restartPod("job"))
				if all := h.attempts(t, in); len(all) != 1 || all[0].status != ResourceRequested {
					t.Fatalf("opened %+v", all)
				}
			})
			t.Run("never claimed", func(t *testing.T) {
				in, _ := held(t, ResourceRequested)
				h.turn(t, in, restartPod("next"))
				told := h.turn(t, in, func(context.Context) error { return nil })
				if len(told.Resources) != 1 || told.Resources[0].Attempt != 2 || told.Resources[0].Queued ||
					len(told.ResourceNotes) != 1 || told.ResourceNotes[0].What != "released" || told.ResourceNotes[0].Attempt != 1 {
					t.Fatalf("told %+v %+v", told.Resources, told.ResourceNotes)
				}
			})
		})

		t.Run("restart refuses an unresolved attempt", func(t *testing.T) {
			for _, status := range []string{ResourceStarting, ResourceUnknown, ResourceStopping} {
				in, a := held(t, status)
				h.refused(t, in, errResourceUnresolved, func(ctx context.Context) error {
					if err := restartPod("next")(ctx); !errors.Is(err, errResourceUnresolved) {
						t.Errorf("%s: %v", status, err)
					}
					return restartPod("next")(ctx)
				})
				// The settlement decides again: the state moved after the look
				// was told.
				h.observe(t, a, ResourceRunning)
				if failed := h.run(t, in, func(ctx context.Context) ([]Command, error) {
					err := restartPod("next")(ctx)
					h.observe(t, a, status)
					return h.commands(in, false), err
				}); !strings.Contains(failed, errResourceUnresolved.Error()) || len(h.attempts(t, in)) != 1 {
					t.Fatalf("%s at settlement: %q, %+v", status, failed, h.attempts(t, in))
				}
			}
			in, a := held(t, ResourceRequested)
			execResource(t, h.Client, `UPDATE loom_resources SET claim_epoch=1 WHERE outside=$1`, a.outside)
			h.refused(t, in, errResourceUnresolved, restartPod("next")) // a worker may be starting it
			in, a = held(t, ResourceRunning)
			execResource(t, h.Client, `UPDATE loom_resources SET uncertain_start=true WHERE outside=$1`, a.outside)
			h.refused(t, in, errResourceUnresolved, restartPod("next"))
		})

		t.Run("release", func(t *testing.T) {
			in, _ := held(t, ResourceRequested)
			h.turn(t, in, releasePod)
			told := h.turn(t, in, releasePod)
			if r, _ := told.Resource("pod"); r.Status != ResourceReleased || r.EndedAt == nil || len(told.ResourceNotes) != 1 || told.ResourceNotes[0].What != "released" {
				t.Fatalf("an unclaimed request: %+v %+v", told.Resources, told.ResourceNotes)
			}
			h.turn(t, newResourceTestInstance(), releasePod) // not held

			// A live claim loses its right to answer.
			in, _ = held(t, ResourceRequested)
			claimed, ok, err := h.claimResourceAttempt(t.Context(), h.attempts(t, in)[0], "worker", time.Minute)
			if err != nil || !ok {
				t.Fatal(ok, err)
			}
			h.turn(t, in, releasePod)
			a := h.attempts(t, in)[0]
			if a.desired != resourceRelease || a.status != ResourceRequested || a.claimID != nil || a.claimEpoch != 1 {
				t.Fatalf("claimed request: %+v", a)
			}
			if err := inResourceTx(t, h.Client, func(tx Tx) error {
				claimed.status = ResourceRunning
				if ok, err := h.saveResourceAttempt(t.Context(), tx, claimed, true); err != nil || ok {
					return fmt.Errorf("a superseded start published: ok=%v err=%v", ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// A repeat leaves the backoff of a failing stop alone.
			execResource(t, h.Client, `UPDATE loom_resources SET retry_at=$2 WHERE outside=$1`, a.outside, time.Now().Add(time.Hour))
			h.turn(t, in, releasePod)
			if h.attempts(t, in)[0].retryAt == nil {
				t.Fatal("a repeated release reset the retry time")
			}

			// It cancels the successor and leaves the predecessor retiring.
			in, _ = held(t, ResourceRunning)
			h.turn(t, in, restartPod("next"))
			h.turn(t, in, releasePod)
			all := h.attempts(t, in)
			if len(all) != 2 || all[0].status != ResourceRunning || all[0].desired != resourceRelease || all[1].status != ResourceReleased {
				t.Fatalf("released %+v", all)
			}
			if told := h.turn(t, in, holdPod("job")); len(told.Resources) != 1 || told.Resources[0].Attempt != 1 || told.Resources[0].Status != ResourceStopping {
				t.Fatalf("told %+v", told.Resources)
			}
			if all := h.attempts(t, in); len(all) != 2 {
				t.Fatalf("a hold opened work beside a retiring attempt: %+v", all)
			}
		})

		t.Run("barriers", func(t *testing.T) {
			ctx := t.Context()
			for _, say := range []func(context.Context) error{holdPod("next"), restartPod("next")} {
				in, _ := held(t, ResourceRunning)
				bar := func(tx Tx) (int64, error) { return h.barResource(ctx, tx, in, "pod") }
				clear := func(g int64) func(Tx) (int64, error) {
					return func(tx Tx) (int64, error) { return h.clearResourceBarrier(ctx, tx, in, "pod", g) }
				}
				// Set while the look ran, then set and cleared while it ran:
				// barred the first time, stale the second.
				h.refused(t, in, errResourceBarred, func(ctx context.Context) error {
					err := say(ctx)
					h.barrier(t, in, bar)
					return err
				})
				h.refused(t, in, errResourceBarred, say)
				told := h.turn(t, in, func(ctx context.Context) error {
					if err := say(ctx); !errors.Is(err, errResourceBarred) {
						t.Errorf("a look saw no barrier: %v", err)
					}
					return nil
				})
				if r, _ := told.Resource("pod"); !r.Blocked {
					t.Fatalf("not blocked: %+v", r)
				}
				h.barrier(t, in, clear(1))
				h.refused(t, in, errResourceBarred, func(ctx context.Context) error {
					err := say(ctx)
					h.barrier(t, in, clear(h.barrier(t, in, bar)))
					return err
				})
				h.turn(t, in, say) // decided on the current generation
				h.barrier(t, in, bar)
				h.turn(t, in, releasePod) // a barrier only withholds
				if a := h.attempts(t, in)[0]; a.desired != resourceRelease {
					t.Fatalf("release under a barrier: %+v", a)
				}
			}
			// With no attempt to show, the look still learns of it.
			in := newResourceTestInstance()
			h.barrier(t, in, func(tx Tx) (int64, error) { return h.barResource(ctx, tx, in, "pod") })
			h.refused(t, in, errResourceBarred, holdPod("job"))
		})

		t.Run("LookDone releases everything first", func(t *testing.T) {
			live := func(in loopInstance) bool {
				_, ok, err := h.LoopDue(t.Context(), in.aggregate, in.namespace, in.id)
				if err != nil {
					t.Fatal(err)
				}
				return ok
			}
			in, a := held(t, ResourceRunning)
			h.turn(t, in, func(ctx context.Context) error { return Hold(ctx, "egress", intentSpec("proxy")) })
			h.turn(t, in, ended)
			all := h.attempts(t, in)
			if len(all) != 2 || all[0].status != ResourceRunning || all[0].desired != resourceRelease || all[1].status != ResourceReleased || !live(in) {
				t.Fatalf("ending: live=%v %+v", live(in), all)
			}
			// It is ending: no look is made until the last release, and that
			// needs none. The look's own event is no reason for another.
			notLooked := func(context.Context) ([]Command, error) {
				t.Error("looked at while ending")
				return nil, nil
			}
			if h.run(t, in, notLooked); !live(in) {
				t.Fatal("ended with a resource held")
			}
			h.observe(t, a, ResourceReleased)
			if h.run(t, in, notLooked); live(in) {
				t.Fatal("live after the last release")
			}
		})
	})
}

// A supervised loop hears of its child's end only once nothing is held.
func TestResourceIntentSupervised(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newIntentTurns(t, store)
		pid := uuid.New()
		h.def.Parent = &ParentDef{Aggregate: "Node", ID: func(AggregateState) any { return pid }}
		h.reg.Aggregates = append(h.reg.Aggregates, &AggregateDef{Name: "Node", Look: func(context.Context) ([]Command, error) { return nil, nil }})
		in := newResourceTestInstance()
		h.turn(t, in, holdPod("job"))
		a := h.attempts(t, in)[0]
		h.observe(t, a, ResourceRunning)
		told := func() int {
			return countResource(t, h.Client, `SELECT count(*) FROM loom_loop_due WHERE aggregate_id=$1`, pid)
		}
		if h.turn(t, in, ended); told() != 0 {
			t.Fatal("the parent was told of an end with a resource still held")
		}
		h.observe(t, a, ResourceReleased)
		h.run(t, in, func(context.Context) ([]Command, error) {
			t.Error("looked at while ending")
			return nil, nil
		})
		if told() != 1 {
			t.Fatal("the parent was not told")
		}
	})
}

func TestResourceIntentQuarantine(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newIntentTurns(t, store)
		in := newResourceTestInstance()
		h.turn(t, in, holdPod("job"))
		b, _, err := h.ResourceBinding(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.ResetResourceTrust(t.Context(), resourceTestAuthority(h.Client, b.Incarnation)); err != nil {
			t.Fatal(err)
		}
		h.refused(t, in, errResourceQuarantined, func(ctx context.Context) error { return Hold(ctx, "egress", intentSpec("proxy")) })
		// The restored request may have been launched since the backup: it is
		// neither replaced nor called released without a look at the backend.
		h.refused(t, in, errResourceUnresolved, restartPod("next"))
		h.turn(t, in, releasePod)
		if a := h.attempts(t, in)[0]; a.status == ResourceReleased || a.desired != resourceRelease {
			t.Fatalf("released unseen: %+v", a)
		}
	})
}
