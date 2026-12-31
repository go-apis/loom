package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/replay"
)

// TestReplayNeverCallsOut: whatever the journal says of an effect, and whatever it is changed to
// before any of the statements that ask it, a replay does not call the outside, and leaves the
// journal as it is. A reaction is given a recorded result or none.
//
// Effects are all that a replay decides by what is in the store. Everything else that can be called is
// not there at all: TestReplayReplacesWhatCallsOut and TestReplayRefusesLiveCalls.
func TestReplayNeverCallsOut(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, r, id := t.Context(), newDeliveryRig(t, store), uuid.New()
		r.deploy()
		if err := r.Dispatch(ctx, &recordPaid{CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
			t.Fatal(err)
		}
		called := ""
		r.reconcile = map[string]ReconcileFunc{"audit": func(_ context.Context, _, key string) (json.RawMessage, bool, error) {
			called = "Reconcile " + key
			return json.RawMessage(`"live"`), true, nil
		}}
		p := r.process(r.reaction(1, "Paid"))
		p.Effects, p.IdempotentEffects = []string{"charge", "remind", "audit", "submit"}, []string{"remind"}
		c, d := r.opens(id, p)

		// put makes the journal say state of an effect.
		const scope = "process:notify/shop:1"
		put := func(key, state string) {
			t.Helper()
			for _, sql := range []string{`DELETE FROM loom_effects WHERE scope=$1 AND key=$2`, map[string]string{
				"none":    "",
				"running": `INSERT INTO loom_effects (service, scope, key, status) VALUES ('shop',$1,$2,'running')`,
				"failed":  `INSERT INTO loom_effects (service, scope, key, status) VALUES ('shop',$1,$2,'failed')`,
				"done":    `INSERT INTO loom_effects (service, scope, key, status, result) VALUES ('shop',$1,$2,'done','"recorded"')`,
				// those of OnceReconciled
				"submitted": `INSERT INTO loom_effects (service, scope, key, status, provider_key, intent, submit_until) VALUES ('shop',$1,$2,'running','k',$3,now() + make_interval(secs => 20))`,
				"lapsed":    `INSERT INTO loom_effects (service, scope, key, status, provider_key, intent, submit_until) VALUES ('shop',$1,$2,'running','k',$3,now() - make_interval(secs => 20))`,
				"uncertain": `INSERT INTO loom_effects (service, scope, key, status, provider_key, intent) VALUES ('shop',$1,$2,'running','k',$3)`,
				"declined":  `INSERT INTO loom_effects (service, scope, key, status, provider_key, intent) VALUES ('shop',$1,$2,'failed','k',$3)`,
			}[state]} {
				if sql == "" {
					continue
				}
				args := []any{scope, key}
				if strings.Contains(sql, "$3") {
					raw, err := json.Marshal(EffectIntent{Namespace: "ns", AggregateType: "Order", AggregateID: id, Payload: json.RawMessage(`{}`)})
					if err != nil {
						t.Fatal(err)
					}
					args = append(args, string(raw))
				}
				execResource(t, c, sql, args...)
			}
		}
		status := func(key string) (status string, attempts int) {
			t.Helper()
			err := c.db.QueryRow(ctx, `SELECT status, attempts FROM loom_effects WHERE scope=$1 AND key=$2`, scope, key).Scan(&status, &attempts)
			if err != nil && !errors.Is(err, ErrNoRows) {
				t.Fatal(err)
			}
			return status, attempts
		}
		change, before := func() {}, 0 // change is made before that many statements on the journal from now
		interpose(c, func(sql string, _ []any) error {
			if strings.Contains(sql, "loom_effects") && before > 0 {
				if before--; before == 0 {
					change()
				}
			}
			return nil
		})

		type call func(ctx context.Context, key string) (string, error)
		once := func(ctx context.Context, key string) (string, error) {
			return Once(ctx, key, func(context.Context) (string, error) { called = "Once " + key; return "live", nil })
		}
		apis := []struct {
			effect string
			call   call
			states []string
		}{
			{"charge", once, []string{"none", "running", "failed", "done"}},
			{"remind", once, []string{"none", "running", "failed", "done"}},
			{"audit", once, []string{"none", "running", "failed", "done"}},
			{"submit", func(ctx context.Context, key string) (string, error) {
				return OnceReconciled(ctx, key, json.RawMessage(`{}`),
					func(context.Context, EffectIntent) (string, error) { called = "submit " + key; return "live", nil },
					func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
						called = "lookup " + key
						return "live", EffectAbsent, nil
					})
			}, []string{"none", "submitted", "lapsed", "uncertain", "declined", "done"}},
		}
		// What a reaction is told of an effect that nobody changes: nil is a recorded result. All others are refused.
		told := func(effect, state string) error {
			switch {
			case state == "done":
				return nil
			case state == "submitted":
				return ErrEffectInProgress
			case state == "running" && effect == "charge":
				return &EffectInDoubtError{}
			}
			return ErrLiveCallRefused
		}
		calls := 0
		r.say = func(ctx context.Context, _ int, _ *Event) error {
			for _, api := range apis {
				for _, first := range api.states {
					for _, then := range api.states {
						for at := range 5 { // 0 for no change
							key := fmt.Sprintf("%s/%s, %s before statement %d", api.effect, first, then, at)
							before = 0
							put(key, first)
							change, before = func() { put(key, then) }, at
							got, err := api.call(ctx, key)
							last := first
							if at > 0 && before == 0 {
								last = then
							}
							before = 0
							calls++
							if want, doubt := told(api.effect, first), new(EffectInDoubtError); at == 0 && !errors.Is(err, want) &&
								(!errors.As(want, &doubt) || !errors.As(err, &doubt)) {
								t.Errorf("%s: %v, want %v", key, err, want)
							}
							if called != "" {
								t.Errorf("the replay called %s", called)
								called = ""
							} else if err == nil && got != "recorded" {
								t.Errorf("%s: the reaction was given %q", key, got)
							}
							wantStatus, wantAttempts := status(key)
							put(key, last)
							if is, attempts := status(key); is != wantStatus || attempts != wantAttempts {
								t.Errorf("%s: the replay left it %q with %d attempts, not %q with %d", key, wantStatus, wantAttempts, is, attempts)
							}
						}
					}
				}
			}
			// refused, and then settled by an operator of the replay
			put("charge/twice", "none")
			if _, err := once(ctx, "charge/twice"); !errors.Is(err, ErrLiveCallRefused) {
				t.Errorf("a new effect: %v", err)
			}
			put("charge/twice", "done")
			if got, err := once(ctx, "charge/twice"); err != nil || got != "recorded" {
				t.Errorf("an effect settled since: %q, %v", got, err)
			}
			return nil
		}
		r.replays(d, 0)
		rec, err := d.Record(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if i := slices.IndexFunc(rec.Effects, func(e replay.Effect) bool { return e.Key == "charge/twice" }); i < 0 || !rec.Effects[i].Refused || !rec.Effects[i].Replayed {
			t.Error("the record does not say that an effect was refused, and then replayed")
		}
		if r.ran("Paid@1"); calls != 3*4*4*5+6*6*5 {
			t.Errorf("%d calls", calls)
		}
	})
}

// TestReplayRefusesParallelEffects: a reaction may make its calls side by side. Each is refused and
// counted, and the reaction ends with all of them, whatever it answers. Run it with -race.
func TestReplayRefusesParallelEffects(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, r, id := t.Context(), newDeliveryRig(t, store), uuid.New()
		r.deploy()
		base := CommandBase{Namespace: "ns", AggregateID: id}
		if err := r.Dispatch(ctx, &recordPaid{base}); err != nil {
			t.Fatal(err)
		}
		const calls = 12
		p := r.process(r.reaction(1, "Paid"))
		p.React = func(ctx context.Context, _ *Event) ([]Command, error) {
			var group sync.WaitGroup
			for i := range calls {
				group.Go(func() {
					_ = Do(ctx, fmt.Sprintf("charge/%02d", i), func(context.Context) error { t.Error("called"); return nil })
				})
			}
			group.Wait()
			return []Command{&recordClose{base}}, nil
		}
		c, d := r.opens(id, p)
		r.replays(d, 0)
		rec, err := d.Record(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(rec.Refused) != calls || len(rec.Effects) != calls {
			t.Errorf("%d refused calls and %d effects in the record, want %d", len(rec.Refused), len(rec.Effects), calls)
		}
		if len(rec.Commands) != 0 {
			t.Errorf("the reaction went on without its results: %+v", rec.Commands)
		}

		events, err := c.readEvents(ctx, c.db, 0, 1)
		if err != nil || len(events) != 1 {
			t.Fatal(len(events), err)
		}
		err = c.react(ctx, p, events[0])
		for i := range calls {
			if key := fmt.Sprintf("charge/%02d", i); err == nil || !strings.Contains(err.Error(), key) {
				t.Errorf("the refusal of %s is lost: %v", key, err)
			}
		}
	})
}

// TestPlanNotesParallelCalls: a plan notes each call that a reaction reaches side by side.
func TestPlanNotesParallelCalls(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newDeliveryRig(t, store)
		const calls = 12
		p := r.process(r.reaction(1, "Paid"))
		p.React = func(ctx context.Context, _ *Event) ([]Command, error) {
			var group sync.WaitGroup
			for i := range calls {
				group.Go(func() { _ = Do(ctx, fmt.Sprintf("charge/%02d", i), func(context.Context) error { return nil }) })
			}
			group.Wait()
			return nil, nil
		}
		r.deploy(p)
		plan, err := r.Plan(t.Context(), &recordPaid{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}, 0)
		if err != nil || len(plan.Events) != 1 || len(plan.Events[0].Reactions) != 1 {
			t.Fatalf("%+v, %v", plan, err)
		}
		if got := plan.Events[0].Reactions[0].Calls; len(got) != calls {
			t.Errorf("the plan noted %d calls, want %d: %v", len(got), calls, got)
		}
	})
}

// TestReplayReplacesWhatCallsOut goes through the fields of Config, so that a new one that Loom can
// call something through cannot be forgotten. TestReplayRefusesLiveCalls calls what replaces them.
func TestReplayReplacesWhatCallsOut(t *testing.T) {
	kept := map[string]string{
		"DB":                  "the replay's own store",
		"Registry":            "the build that is tried: docs/notes/instance-replay.md says what Loom cannot refuse",
		"Logger":              "the log of whoever replays",
		"OperationMigrations": "code of the build, as in Registry",
	}
	calls := func(typ reflect.Type) bool {
		for typ.Kind() == reflect.Map || typ.Kind() == reflect.Slice {
			typ = typ.Elem()
		}
		switch typ.Kind() {
		case reflect.Func, reflect.Interface, reflect.Pointer:
			return true
		case reflect.Struct:
			return typ == reflect.TypeFor[OperationMigration]()
		}
		return false
	}
	outside := Config{
		Bus: struct{ Bus }{}, Mesh: struct{ Mesh }{}, Blobs: struct{ BlobStore }{}, Keys: struct{ KeyWrapper }{}, ArchiveStore: new(testBlocks),
		ResourceDrivers: map[string]ResourceDriver{"d": struct{ ResourceDriver }{}},
		OnDeadLetter:    func(context.Context, DeadLetter) {},
		OnRunnerLag:     func(context.Context, RunnerLag) {},
		OnLoopActing:    func(context.Context, LoopActing) {},
		OnEffectInDoubt: func(context.Context, EffectRecord) {},
		Reconcile:       map[string]ReconcileFunc{"e": func(context.Context, string, string) (json.RawMessage, bool, error) { return nil, false, nil }},
	}
	cfg, err := isolatedConfig(outside, &isolation{}, &InstanceFixture{})
	if err != nil {
		t.Fatal(err)
	}
	was, is := reflect.ValueOf(outside), reflect.ValueOf(cfg)
	for i := range was.NumField() {
		field := was.Type().Field(i)
		if !calls(field.Type) || kept[field.Name] != "" {
			continue
		}
		if was.Field(i).IsZero() {
			t.Errorf("Config.%s can call something. Have a replay refuse it (isolatedConfig), or say in kept why not", field.Name)
			continue
		}
		same := false
		switch field.Type.Kind() {
		case reflect.Interface:
			same = !is.Field(i).IsNil() && is.Field(i).Elem().Type() == was.Field(i).Elem().Type()
		default: // a function, or a map
			same = is.Field(i).Pointer() == was.Field(i).Pointer()
		}
		if same {
			t.Errorf("a replay has the live Config.%s", field.Name)
		}
	}
}
