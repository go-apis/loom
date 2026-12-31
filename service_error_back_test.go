package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/go-apis/loom/internal/e2e"
)

// refusalError says one thing to the service and another to whoever prints it.
type refusalError struct{}

func (*refusalError) Error() string              { return "internal detail" }
func (*refusalError) Format(s fmt.State, _ rune) { _, _ = io.WriteString(s, "public refusal") }

// lateError is a deadline of the business, and no net.Error.
type lateError struct{}

func (*lateError) Error() string        { return "too late" }
func (*lateError) Is(target error) bool { return target == context.DeadlineExceeded }

// lineError is a net.Error.
type lineError struct{ lateError }

func (*lineError) Timeout() bool   { return true }
func (*lineError) Temporary() bool { return true }

// countingError says how often it was asked for its text. It counts too how often it was asked what it is, and for its cause.
type countingError struct{ asked, is, unwrapped int }

func (e *countingError) Error() string { e.asked++; return fmt.Sprintf("asked %d times", e.asked) }
func (e *countingError) Is(error) bool { e.is++; return false }
func (e *countingError) Unwrap() error { e.unwrapped++; return nil }

// ordinaryErrors are errors of a service that do not panic when a caller asks them. The last two do so when they are
// asked for something that v0.223.0 did not ask an error for on its way to the caller.
func ordinaryErrors() map[string]error {
	return map[string]error{
		"a text":                   errors.New("refused"),
		"a formatter":              &refusalError{},
		"a wrapped formatter":      fmt.Errorf("because: %w", &refusalError{}),
		"a join":                   errors.Join(&refusalError{}, errors.New("second")),
		"a deadline":               &lateError{},
		"a net.Error":              &lineError{},
		"a persistent one":         Persistent(&lineError{}),
		"one that is hard to ask":  &pickyError{is: errKeyReplaced},
		"one that is hard to cast": &pickyError{as: reflect.TypeFor[**hiddenError]()},
	}
}

// errorsAlike compares what a caller got with what it should be.
func errorsAlike(t *testing.T, got, want, cause error) {
	t.Helper()
	if got == nil {
		t.Fatal("no error")
	}
	for _, verb := range []string{"%v", "%s", "%+v"} {
		if g, w := fmt.Sprintf(verb, got), fmt.Sprintf(verb, want); g != w {
			t.Errorf("%s gives %q, want %q", verb, g, w)
		}
	}
	for _, target := range []error{cause, context.DeadlineExceeded, context.Canceled, io.EOF} {
		if g, w := errors.Is(got, target), errors.Is(want, target); g != w {
			t.Errorf("errors.Is for %T: %t, want %t", target, g, w)
		}
	}
	same := func(what string, g, w any) {
		t.Helper()
		if g != w {
			t.Errorf("errors.As for %s finds %T, want %T", what, g, w)
		}
	}
	var gotOwn, wantOwn *refusalError
	same("its own type", errors.As(got, &gotOwn), errors.As(want, &wantOwn))
	same("its own type", gotOwn, wantOwn)
	var gotNet, wantNet net.Error
	same("net.Error", errors.As(got, &gotNet), errors.As(want, &wantNet))
	same("net.Error", gotNet, wantNet)
	var gotFormat, wantFormat fmt.Formatter
	same("fmt.Formatter", errors.As(got, &gotFormat), errors.As(want, &wantFormat))
	same("fmt.Formatter", gotFormat, wantFormat)
	// What wraps the cause is as deep, and each layer says the same.
	for g, w := got, want; g != nil || w != nil; g, w = errors.Unwrap(g), errors.Unwrap(w) {
		if g == nil || w == nil || fmt.Sprint(g) != fmt.Sprint(w) {
			t.Errorf("a layer is %v, want %v", g, w)
			break
		}
		if g == cause && w == cause {
			break
		}
	}
	var gotGroup, wantGroup interface{ Unwrap() []error }
	if same("a group", errors.As(got, &gotGroup), errors.As(want, &wantGroup)); gotGroup != nil && wantGroup != nil && !slices.Equal(gotGroup.Unwrap(), wantGroup.Unwrap()) {
		t.Errorf("the group has %v, want %v", gotGroup.Unwrap(), wantGroup.Unwrap())
	}
}

// TestAServiceErrorComesBackAsItIs has the service's code answer an error in each way in. What the caller gets says and leads to the same as
// what fmt.Errorf makes of the error with %w, as in v0.223.0.
func TestAServiceErrorComesBackAsItIs(t *testing.T) {
	type wayIn struct {
		call func(s replacedStore, cmd tinCmd, err error) error
		want func(err error) error
	}
	wrapped := func(format string) func(error) error {
		return func(err error) error { return fmt.Errorf(format, err) }
	}
	asIs := func(err error) error { return err }
	stream := uuid.MustParse("6f1ed002-ab59-4f3c-8d5c-0d5d3f0a2f11") // which some texts name
	unwrapped := wrapped("loom: unwrap data key for default/" + stream.String() + ": %w")
	undecodable := func(s replacedStore, err error) { s.reg.Events[0].New = func() any { return &unreadTold{err: err} } }
	stale := func(s replacedStore, err error) {
		s.reg.Events[0].SchemaVersion, s.reg.Events[0].Upcasts = 2, refusedUpcast(err)
	}
	unupcast := func(err error) error { return &UpcastError{Type: "Told", Stored: 1, At: 1, To: 2, Err: err} }
	parked := func(s replacedStore, cmd tinCmd) int64 {
		s.ok(s.park(t.Context(), "process:react", s.told(cmd.AggregateID, "123-45-6789"), errors.New("x")))
		return openLetters(s.t, s.Client)[0]
	}
	encoded := func(err error) error { // as encoding/json tells it
		_, err = json.Marshal(&unwrittenCmd{err: err})
		return err
	}
	person := func(s replacedStore) *AggregateDef { return s.reg.Aggregates[0] }
	oldSnapshot := func(s replacedStore, cmd tinCmd) { // as v0.223.0 leaves one
		person(s).SnapshotEvery = 1
		s.tell(cmd.AggregateID, "123-45-6789")
		pagingExec(s.t, s.db, `UPDATE loom_snapshots SET shape=NULL, shape_version=NULL WHERE service=$1`, s.reg.Service)
	}
	handles := func(s replacedStore, err error) {
		person(s).Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, err }
	}
	answers := func(err error) func(context.Context, *Event) ([]Command, error) {
		return func(context.Context, *Event) ([]Command, error) { return nil, err }
	}
	ways := map[string]wayIn{
		"validate": {func(s replacedStore, cmd tinCmd, err error) error {
			return s.Dispatch(t.Context(), &invalidCmd{cmd, err})
		}, wrapped("loom: Tell: %w")},
		"validate a plan": {func(s replacedStore, cmd tinCmd, err error) error {
			_, err = s.Plan(t.Context(), &invalidCmd{cmd, err}, 0)
			return err
		}, wrapped("loom: Tell: %w")},
		"handler": {func(s replacedStore, cmd tinCmd, err error) error {
			handles(s, err)
			return s.Dispatch(t.Context(), &cmd)
		}, wrapped("Tell: %w")},
		"handler of a plan": {func(s replacedStore, cmd tinCmd, err error) error {
			handles(s, err)
			_, err = s.Plan(t.Context(), &cmd, 0)
			return err
		}, wrapped("Tell: %w")},
		"handler of a record": {func(s replacedStore, cmd tinCmd, err error) error {
			s.reg.Records[0].Commands[0].Handle = func(context.Context, any, Command) ([]any, error) { return nil, err }
			return s.Dispatch(t.Context(), &cardCmd{cmd})
		}, wrapped("SetCard: %w")},
		"fold": {func(s replacedStore, cmd tinCmd, err error) error {
			person(s).NewState = func() AggregateState { return &unfoldedState{err: err} }
			return s.Dispatch(t.Context(), &cmd)
		}, wrapped("fold Told at version 1: %w")},
		"fold of a load": {func(s replacedStore, cmd tinCmd, err error) error {
			person(s).NewState = func() AggregateState { return &unfoldedState{err: err} }
			_, _, err = s.Load(t.Context(), "Person", cmd.Namespace, cmd.AggregateID)
			return err
		}, wrapped("fold Told at version 1: %w")},
		"policy": {func(s replacedStore, cmd tinCmd, err error) error {
			s.reg.Policies = []*ReactorDef{{Name: "refuses", Events: []string{"Told"}, React: answers(err)}}
			return s.Dispatch(t.Context(), &cmd)
		}, wrapped("policy refuses on Told: %w")},
		"reaction": {func(s replacedStore, cmd tinCmd, err error) error {
			letter := parked(s, cmd)
			s.reg.Processes[0].React = answers(err)
			return s.RedriveDeadLetter(t.Context(), letter)
		}, asIs},
		"decoder of a parked event": {func(s replacedStore, cmd tinCmd, err error) error {
			letter := parked(s, cmd)
			undecodable(s, err)
			return s.RedriveDeadLetter(t.Context(), letter)
		}, wrapped("decode Told: %w")},
		"upcast of a parked event": {func(s replacedStore, cmd tinCmd, err error) error {
			letter := parked(s, cmd)
			stale(s, err)
			return s.RedriveDeadLetter(t.Context(), letter)
		}, unupcast},
		"decoder of a past event": {func(s replacedStore, cmd tinCmd, err error) error {
			undecodable(s, err)
			return s.Dispatch(t.Context(), &cmd)
		}, wrapped("decode Told: %w")},
		"decoder of a past event without @pii": {func(s replacedStore, cmd tinCmd, err error) error {
			undecodable(s, err)
			s.reg.Events[0].PII = nil
			return s.Dispatch(t.Context(), &cmd)
		}, wrapped("decode Told: %w")},
		"decoder of a load": {func(s replacedStore, cmd tinCmd, err error) error {
			undecodable(s, err)
			_, _, err = s.Load(t.Context(), "Person", cmd.Namespace, cmd.AggregateID)
			return err
		}, wrapped("decode Told: %w")},
		"upcast of a past event": {func(s replacedStore, cmd tinCmd, err error) error {
			stale(s, err)
			return s.Dispatch(t.Context(), &cmd)
		}, unupcast},
		"encoder of an event": {func(s replacedStore, cmd tinCmd, err error) error {
			person(s).Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
				return []any{&unwrittenOne{err: err}}, nil
			}
			person(s).NewState = func() AggregateState { return &unfoldedState{} } // which folds any event
			return s.Dispatch(t.Context(), &cmd)
		}, func(err error) error {
			_, err = json.Marshal(&unwrittenOne{err: err})
			return fmt.Errorf("marshal Told: %w", err)
		}},
		"decoder of a snapshot": {func(s replacedStore, cmd tinCmd, err error) error {
			person(s).SnapshotEvery, person(s).StateShape = 1, "as it was"
			s.tell(cmd.AggregateID, "123-45-6789")
			person(s).NewState = func() AggregateState { return &unreadState{err: err} }
			return s.Dispatch(t.Context(), &cmd)
		}, wrapped("snapshot Person/" + stream.String() + ": %w")},
		"decoder of a record": {func(s replacedStore, cmd tinCmd, err error) error {
			s.card(cmd.AggregateID, "123-45-6789")
			s.reg.Records[0].NewState = func() any { return &unreadState{err: err} }
			return s.Dispatch(t.Context(), &cardCmd{cmd})
		}, wrapped("record Card/" + stream.String() + ": %w")},
		"encoder of a record": {func(s replacedStore, cmd tinCmd, err error) error {
			s.reg.Records[0].NewState = func() any { return &unwrittenState{err: err} }
			s.reg.Records[0].Commands[0].Handle = func(context.Context, any, Command) ([]any, error) { return nil, nil }
			return s.Dispatch(t.Context(), &cardCmd{cmd})
		}, func(err error) error {
			_, err = json.Marshal(&unwrittenState{err: err})
			return err
		}},
		"redrive of a timer": {func(s replacedStore, cmd tinCmd, err error) error {
			handles(s, errors.New("x"))
			s.ok(s.Schedule(t.Context(), At(&cmd, nowUTC().Add(-time.Hour))))
			if n, err := (&replayRun{c: s.Client}).fireTimer(t.Context()); err != nil || n != 1 {
				s.t.Fatal(n, err)
			}
			handles(s, err)
			return s.RedriveDeadLetter(t.Context(), openLetters(s.t, s.Client)[0])
		}, wrapped("Tell: %w")},
		"batch": {func(s replacedStore, cmd tinCmd, err error) error {
			_, err = s.EnqueueBatch(t.Context(), "default", []Command{&unwrittenCmd{cmd, err}})
			return err
		}, func(err error) error { return fmt.Errorf("batch item 0 (Tell): %w", encoded(err)) }},
		"schedule": {func(s replacedStore, cmd tinCmd, err error) error {
			return s.Schedule(t.Context(), At(&unwrittenCmd{cmd, err}, nowUTC()))
		}, encoded},
		"schedule of a function": {func(s replacedStore, _ tinCmd, err error) error {
			return s.runTick(t.Context(), &ScheduleDef{Run: func(context.Context) error { return err }})
		}, asIs},
		"KeyWrapper": {func(s replacedStore, cmd tinCmd, err error) error {
			s.keys.down = err
			s.fresh()
			_, _, err = s.Load(t.Context(), "Person", cmd.Namespace, cmd.AggregateID)
			return err
		}, unwrapped},
		"KeyWrapper of an old snapshot": {func(s replacedStore, cmd tinCmd, err error) error {
			oldSnapshot(s, cmd)
			s.keys.down = err
			_, _, err = s.fresh().Load(t.Context(), "Person", cmd.Namespace, cmd.AggregateID)
			return err
		}, func(err error) error { return fmt.Errorf("snapshot Person/"+stream.String()+": %w", unwrapped(err)) }},
		"KeyWrapper of an old snapshot, in a dispatch": {func(s replacedStore, cmd tinCmd, err error) error {
			oldSnapshot(s, cmd)
			s.keys.down = err
			return s.fresh().Dispatch(t.Context(), &cmd)
		}, func(err error) error { return fmt.Errorf("snapshot Person/"+stream.String()+": %w", unwrapped(err)) }},
		"KeyWrapper of a replay": {func(s replacedStore, _ tinCmd, err error) error {
			s.keys.down = err
			s.fresh()
			_, err = s.ReplayProcess(t.Context(), "react", ReplayOptions{})
			return err
		}, unwrapped},
		"KeyWrapper of a rebuild": {func(s replacedStore, _ tinCmd, err error) error {
			s.project(0)
			s.keys.down = err
			s.fresh()
			return s.RebuildOnline(t.Context(), "people", nil)
		}, unwrapped},
		"KeyWrapper of a skip": {func(s replacedStore, _ tinCmd, err error) error {
			pagingExec(s.t, s.db, `INSERT INTO loom_checkpoints (service, runner, global_seq, failing_seq, attempts, last_error, updated_at)
				SELECT service, 'projection:people', global_seq-1, global_seq, 5, 'x', now() FROM loom_events WHERE service=$1`, s.reg.Service)
			s.keys.down = err
			s.fresh()
			_, err = s.SkipStalled(t.Context(), "projection:people")
			return err
		}, unwrapped},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// A SQLite file has one writer at a time, and who waits for it for 5 seconds gets SQLITE_BUSY: each file is lent to one case at a time.
		files := make(chan e2e.ResourceStore, 4)
		if store.Postgres() {
			replacedClient(t, store, 100)
		} else {
			for range cap(files) {
				file := store.Another(t)
				replacedClient(t, file, 100)
				files <- file
			}
		}
		lent := func(t *testing.T) e2e.ResourceStore {
			if store.Postgres() {
				return store
			}
			file := <-files
			t.Cleanup(func() { files <- file }) // after the client of the case is closed
			return file
		}
		n := 0
		for name, way := range ways {
			for what, err := range ordinaryErrors() {
				n++
				service := fmt.Sprint("back", n)
				t.Run(name+"/"+what, func(t *testing.T) {
					t.Parallel()
					s := replacedService(t, lent(t), 100, service)
					cmd := tinCmd{CommandBase{AggregateID: stream, Namespace: "default"}, "123-45-6789", "Ada"}
					s.tell(cmd.AggregateID, "987-65-4321") // the past
					errorsAlike(t, way.call(s, cmd, err), way.want(err), err)
				})
			}
			n++
			service := fmt.Sprint("back", n)
			t.Run(name+"/one that counts", func(t *testing.T) { // no text is asked for on the way that the caller does not see
				t.Parallel()
				s := replacedService(t, lent(t), 100, service)
				s.tel.tracer = noop.NewTracerProvider().Tracer("") // one that records asks once more, in v0.223.0 too
				cmd := tinCmd{CommandBase{AggregateID: stream, Namespace: "default"}, "123-45-6789", "Ada"}
				s.tell(cmd.AggregateID, "987-65-4321")
				want := way.want(new(countingError)).Error()
				switch name { // v0.223.0 says these too
				case "redrive of a timer":
					want = "Tell: asked 3 times" // as often as a stored command is tried
				case "upcast of a past event", "encoder of a record":
					want = strings.Replace(want, "asked 1 times", "asked 2 times", 1) // the trace of a dispatch has it first
				}
				err := new(countingError)
				back := way.call(s, cmd, err)
				// v0.223.0 looks for two errors of its own in that of a dispatch, and for one in that of a plan or a rebuild.
				is, unwrapped := 0, 0
				switch name {
				case "KeyWrapper of a rebuild":
					is, unwrapped = 1, 1
				case "handler of a plan":
					unwrapped = 1
				case "redrive of a timer":
					unwrapped = 6 // it is tried three times
				case "validate", "validate a plan", "fold of a load", "decoder of a load", "reaction", "decoder of a parked event", "upcast of a parked event",
					"batch", "schedule", "schedule of a function", "KeyWrapper", "KeyWrapper of an old snapshot", "KeyWrapper of a replay", "KeyWrapper of a skip":
				default: // a dispatch
					unwrapped = 2
				}
				if err.is != is || err.unwrapped != unwrapped {
					t.Errorf("it was asked %d times what it is and %d times for its cause, want %d and %d", err.is, err.unwrapped, is, unwrapped)
				}
				if got := back.Error(); got != want {
					t.Errorf("the first text is %q, want %q", got, want)
				}
			})
		}
	})
}

// refusingSigner and refusingBlobs are what a service hands to Loom.
type (
	refusingSigner struct {
		Signer
		err error
	}
	refusingBlobs struct {
		BlobStore
		err error
	}
)

func (s refusingSigner) Sign(context.Context, []byte) ([]byte, error) { return nil, s.err }
func (b refusingBlobs) DeletePrefix(context.Context, string) error    { return b.err }

// TestAServiceErrorIsLeftToItsCaller has each public method that gives an error of the service back meet one that gives its cause only once. Loom asks it as
// often as v0.223.0 did, which for most is never, so that the caller is the first.
func TestAServiceErrorIsLeftToItsCaller(t *testing.T) {
	type call struct {
		asked int // by Loom, in v0.223.0 too: 2 in a dispatch, 1 in a plan and an online rebuild, for errors of its own
		run   func(s replacedStore, cmd *tinCmd, err error) error
	}
	handles := func(s replacedStore, err error) {
		s.reg.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, err }
	}
	planned := func(s replacedStore, cmd *tinCmd) uuid.UUID {
		plan, err := s.Plan(s.t.Context(), cmd, 0)
		s.ok(err)
		return plan.ID
	}
	// parked has the reaction to a dead letter do what does says.
	parked := func(s replacedStore, cmd *tinCmd, does func(ctx context.Context) error) int64 {
		s.ok(s.park(s.t.Context(), "process:react", s.told(cmd.AggregateID, "123-45-6789"), errors.New("x")))
		s.reg.Processes[0].React = func(ctx context.Context, _ *Event) ([]Command, error) { return nil, does(ctx) }
		return openLetters(s.t, s.Client)[0]
	}
	calls := map[string]call{
		"Dispatch": {2, func(s replacedStore, cmd *tinCmd, err error) error {
			handles(s, err)
			return s.Dispatch(s.t.Context(), cmd)
		}},
		"Plan": {1, func(s replacedStore, cmd *tinCmd, err error) error {
			handles(s, err)
			_, err = s.Plan(s.t.Context(), cmd, 0)
			return err
		}},
		"RunPlan": {2, func(s replacedStore, cmd *tinCmd, err error) error {
			id := planned(s, cmd)
			handles(s, err)
			return s.RunPlan(s.t.Context(), cmd.Namespace, id)
		}},
		"PlannedCommand": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			id := planned(s, cmd)
			s.reg.Aggregates[0].Commands[0].New = func() Command { return &unreadCmd{err: err} }
			_, err = s.PlannedCommand(s.t.Context(), cmd.Namespace, id)
			return err
		}},
		"Schedule": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			return s.Schedule(s.t.Context(), At(&unwrittenCmd{*cmd, err}, nowUTC()))
		}},
		"EnqueueBatch": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			_, err = s.EnqueueBatch(s.t.Context(), cmd.Namespace, []Command{&unwrittenCmd{*cmd, err}})
			return err
		}},
		"Load": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			s.reg.Aggregates[0].NewState = func() AggregateState { return &unfoldedState{err: err} }
			_, _, err = s.Load(s.t.Context(), "Person", cmd.Namespace, cmd.AggregateID)
			return err
		}},
		"Record": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			s.card(cmd.AggregateID, "123-45-6789")
			s.reg.Records[0].NewState = func() any { return &unreadState{err: err} }
			_, err = s.Record(s.t.Context(), "Card", cmd.Namespace, cmd.AggregateID)
			return err
		}},
		"Entity": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			s.project(0)
			s.reg.Projections[0].NewState = func() EntityState { return &unreadState{err: err} }
			_, err = s.Entity(s.t.Context(), "PersonView", cmd.Namespace, cmd.AggregateID)
			return err
		}},
		"Entities": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			s.project(0)
			s.reg.Projections[0].NewState = func() EntityState { return &unreadState{err: err} }
			_, err = s.Entities(s.t.Context(), "PersonView", cmd.Namespace, []uuid.UUID{cmd.AggregateID})
			return err
		}},
		"InspectHistory": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			at := s.headOrZero(s.t.Context())
			s.reg.Aggregates[0].NewState = func() AggregateState { return &unfoldedState{err: err} }
			_, err = s.InspectHistory(s.t.Context(), HistoryRequest{Aggregate: "Person", Namespace: cmd.Namespace, ID: cmd.AggregateID, Sequence: at})
			return err
		}},
		"ReplayProcess": {0, func(s replacedStore, _ *tinCmd, err error) error {
			s.reg.Events[0].New = func() any { return &unreadTold{err: err} }
			_, err = s.ReplayProcess(s.t.Context(), "react", ReplayOptions{})
			return err
		}},
		"RebuildOnline": {1, func(s replacedStore, _ *tinCmd, err error) error {
			s.project(0)
			s.reg.Projections[0].NewState = func() EntityState { return &unfoldedState{err: err} }
			return s.RebuildOnline(s.t.Context(), "people", nil)
		}},
		"RedriveDeadLetter": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			return s.RedriveDeadLetter(s.t.Context(), parked(s, cmd, func(context.Context) error { return err }))
		}},
		"Once": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			s.reg.Processes[0].Effects = []string{"call"}
			return s.RedriveDeadLetter(s.t.Context(), parked(s, cmd, func(ctx context.Context) error {
				return Do(ctx, "call", func(context.Context) error { return err })
			}))
		}},
		"OnceReconciled": {1, func(s replacedStore, cmd *tinCmd, err error) error { // whether it says that nothing was done
			s.reg.Processes[0].Effects = []string{"call"}
			return s.RedriveDeadLetter(s.t.Context(), parked(s, cmd, func(ctx context.Context) error {
				_, err := OnceReconciled(ctx, "call", json.RawMessage(`{}`), func(context.Context, EffectIntent) (int, error) { return 0, err },
					func(context.Context, EffectIntent) (int, EffectAcceptance, error) { return 0, EffectUnknown, nil })
				return err
			}))
		}},
		"RedriveDeadLetter that lost its claim": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			err = s.RedriveDeadLetter(s.t.Context(), parked(s, cmd, func(context.Context) error {
				pagingExec(s.t, s.db, `UPDATE loom_dead_letters SET redrive_claim='another' WHERE service=$1`, s.reg.Service)
				return err
			}))
			if err == nil || !strings.HasPrefix(err.Error(), errRedriveLost.Error()) {
				s.t.Errorf("it does not say that the claim was lost: %v", err)
			}
			return err
		}},
		"RedriveDeadLetterAs": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			id := parked(s, cmd, func(context.Context) error { return errors.New("not at this version") })
			p := s.reg.Processes[0]
			p.Carried = []ReactionDef{{Version: 1, Events: p.Events, React: p.React}}
			p.Version, p.React = 2, func(context.Context, *Event) ([]Command, error) { return nil, err }
			_, err = s.RedriveDeadLetterAs(WithMeta(s.t.Context(), Metadata{Actor: "ana"}), id, WorkflowRedrive{To: 2, Reason: "fixed"})
			return err
		}},
		"WatchReplay": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			return s.WatchReplay(s.t.Context(), ReplaySampleOptions{Namespace: cmd.Namespace, Aggregate: "Person", Limit: 1, MaxEvents: 10}, time.Hour,
				func(ReplaySample) error { return err })
		}},
		"ExportEvents": {0, func(s replacedStore, _ *tinCmd, err error) error {
			_, err = s.ExportEvents(s.t.Context(), io.Discard, ExportOptions{Signer: refusingSigner{err: err}})
			return err
		}},
		"Shred": {0, func(s replacedStore, cmd *tinCmd, err error) error {
			s.blobs = refusingBlobs{err: err}
			return s.Shred(s.t.Context(), cmd.Namespace, cmd.AggregateID)
		}},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		replacedClient(t, store, 100)
		n := 0
		each := func(name string, do func(s replacedStore, cmd *tinCmd, err *onceError)) {
			n++
			t.Run(name, func(t *testing.T) {
				s := replacedService(t, store, 100, fmt.Sprint("left", n))
				s.tel.tracer = noop.NewTracerProvider().Tracer("") // one that records asks for the text once more, and an earlier test can have left one
				cmd := &tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, "123-45-6789", "Ada"}
				s.tell(cmd.AggregateID, "987-65-4321") // the past
				do(s, cmd, &onceError{cause: errors.New("the cause")})
			})
		}
		for name, call := range calls {
			each(name, func(s replacedStore, cmd *tinCmd, err *onceError) {
				back := call.run(s, cmd, err)
				if err.asked != call.asked {
					s.t.Errorf("Loom asked it %d times, want %d", err.asked, call.asked)
				}
				said := 0
				switch name { // in v0.223.0 too
				case "EnqueueBatch": // by encoding/json
					said = 1
				case "Once", "OnceReconciled": // for the record of the effect and for its span
					said = 2
				}
				if err.said != said {
					s.t.Errorf("Loom asked for its text %d times, want %d", err.said, said)
				}
				if !errors.Is(back, err) {
					s.t.Errorf("the caller got %v, which is not the service's", back)
				}
				err.asked = 0
				if !errors.Is(back, err.cause) {
					s.t.Errorf("%v does not lead to its cause", back)
				}
			})
		}
		each("a redrive of what another has settled", func(s replacedStore, cmd *tinCmd, err *onceError) {
			id := parked(s, cmd, func(ctx context.Context) error {
				pagingExec(s.t, s.db, `DELETE FROM loom_delivery_versions WHERE service=$1`, s.reg.Service)
				if lost := s.Dispatch(ctx, cmd); !errors.Is(lost, ErrDeliveryLost) {
					s.t.Errorf("the reaction was told %v", lost)
				}
				return err // which says nothing of it
			})
			s.ok(s.RedriveDeadLetter(s.t.Context(), id))
			if left := openLetters(s.t, s.Client); len(left) != 0 || err.asked != 0 {
				s.t.Errorf("letters %v, and the error was asked %d times", left, err.asked)
			}
		})
	})
}

// loggedErrors has a client's log keep the errors that it is given.
type loggedErrors struct {
	slog.Handler
	mu   *sync.Mutex
	said map[string][]error
}

func (h loggedErrors) Handle(ctx context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Resolve().Any().(error); ok {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.said[r.Message] = append(h.said[r.Message], err)
		}
		return true
	})
	return h.Handler.Handle(ctx, r)
}

// TestTheLogHasAServiceErrorAsItIs: what Loom records is a text, but its log gets the error of the service itself, as in v0.223.0. A handler can look for
// its type or print its stack.
func TestTheLogHasAServiceErrorAsItIs(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := t.Context()
		logs := loggedErrors{slog.NewTextHandler(io.Discard, nil), new(sync.Mutex), map[string][]error{}}
		s.log = slog.New(serviceLog{logs}) // as New does
		var err error = &refusalError{}
		s.reg.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, err }
		s.reg.Schedules = []*ScheduleDef{{Name: "tick", Every: time.Hour, Run: func(context.Context) error { return err }}}
		evt := &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: 9, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &tinTold{Name: "Ada"}}
		s.ok(s.Schedule(ctx, At(&tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, "123-45-6789", "Ada"}, nowUTC().Add(-time.Hour))))
		if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		s.ok(s.fireSchedule(ctx, dueTimer{key: scheduleKeyPrefix + "tick"}))
		p := s.process("react")
		s.ok(s.exhausted(ctx, "process:react", p, evt, err, 3))
		p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
		s.ok(s.exhausted(ctx, "process:react", p, evt, err, 3))
		for _, message := range []string{"timer dispatch failed; parking", "scheduled work failed; the next tick tries again", "parking event to dead letters", "reaction failed; retrying durably"} {
			said := logs.said[message]
			if own := (*refusalError)(nil); len(said) != 1 || !errors.As(said[0], &own) || own != err || errors.As(said[0], new(*askedError)) {
				t.Errorf("%s: the log got %#v", message, said)
			}
		}
	})
}

// moodyLog answers an error, which a caller of slog never sees.
type moodyLog struct {
	slog.Handler
	err error
}

func (h moodyLog) Handle(ctx context.Context, r slog.Record) error {
	_ = h.Handler.Handle(ctx, r)
	return h.err
}
func (h moodyLog) WithAttrs(a []slog.Attr) slog.Handler {
	return moodyLog{h.Handler.WithAttrs(a), h.err}
}

// TestAnErrorOfTheLogIsNotAsked: a log handler can answer an error that panics when it is asked. Loom does not ask it, and records the failure that it logs.
func TestAnErrorOfTheLogIsNotAsked(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		replacedClient(t, store, 100)
		for i, mood := range append(moods(), moodyError{panics: "Is", itself: true}, moodyError{panics: unguarded}) {
			t.Run(mood.name(), func(t *testing.T) {
				s := replacedService(t, store, 100, fmt.Sprint("log", i))
				ctx := t.Context()
				s.log = slog.New(serviceLog{moodyLog{slog.NewTextHandler(io.Discard, nil), &mood}}).With("service", "x")
				s.reg.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, errors.New("refused") }
				s.reg.Schedules = []*ScheduleDef{{Name: "tick", Every: time.Hour, Run: func(context.Context) error { return errors.New("refused") }}}
				s.ok(s.ensureSchedules(ctx))
				if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				var next time.Time
				s.ok(s.db.QueryRow(ctx, `SELECT fire_at FROM loom_timers WHERE service=$1`, s.reg.Service).Scan(&next))
				if next.Before(nowUTC().Add(30 * time.Minute)) {
					t.Errorf("the next tick is at %v", next)
				}
				pagingExec(t, s.db, `DELETE FROM loom_timers`)
				s.ok(s.Schedule(ctx, At(&tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, "123-45-6789", "Ada"}, nowUTC().Add(-time.Hour))))
				if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				if letters := openLetters(t, s.Client); len(letters) != 1 {
					t.Errorf("letters %v", letters)
				}
			})
		}
	})
}

// TestARedriveKeepsWhatToHide: what is stored of a redrive's error is without the values, also if the claim was lost, and a caller gets the error alone.
func TestARedriveKeepsWhatToHide(t *testing.T) {
	hidden := &hiddenError{&refusalError{}, func(string) string { return "hidden" }}
	lost := lostRedrive(hidden)
	if keptText(lost) != "hidden" || !errors.Is(lost, errRedriveLost) {
		t.Errorf("stored as %q, %v", keptText(lost), lost)
	}
	for _, err := range []error{hidden, lost} {
		if errors.As(bare(err), new(*hiddenError)) || !errors.As(bare(err), new(*refusalError)) {
			t.Errorf("a caller gets %#v", bare(err))
		}
	}
}

// TestWhatIsKeptOfAnUndecodableEvent: whatever is around the error, what Loom stores has not what the decoder said.
func TestWhatIsKeptOfAnUndecodableEvent(t *testing.T) {
	def := &EventDef{Name: "Told", PII: []string{"tin"}, New: func() any { return new(tinTold) }}
	err := undecoded(t.Context(), "Told", def, errors.New(`no <time> "123-45-6789"`))
	const kept = "decode Told: its data is refused (*errors.errorString)"
	inJSON, _ := json.Marshal(err.Error())
	for name, around := range map[string]error{
		"alone":                  err,
		"wrapped":                fmt.Errorf("because: %w", err),
		"joined":                 errors.Join(errors.New("x"), err, errors.Join(err)),
		"quoted":                 fmt.Errorf("because %q%.0w", err.Error(), err),
		"in JSON":                fmt.Errorf("because %s%.0w", inJSON, err),
		"beside one that panics": errors.Join(&moodyError{panics: "As"}, &moodyError{panics: "Unwrap"}, err),
		"asked":                  asked(fmt.Errorf("because: %w", err)),
	} {
		if text := keptText(around); !strings.Contains(text, kept) || strings.Contains(text, "123-45-6789") {
			t.Errorf("%s: %q", name, text)
		}
	}
	other := undecoded(t.Context(), "Moved", def, errors.New("no 123-45-6789"))
	if text := keptText(errors.Join(err, other)); text != "its data is refused\nits data is refused" {
		t.Errorf("of two types of event, %q is stored", text)
	}
}

// TestWhatIsKeptOfAnEffect: the record of an effect has no more of an undecodable event than any other, however the service passes the error on, and also if the
// event was of a reaction inside this one.
func TestWhatIsKeptOfAnEffect(t *testing.T) {
	c := &Client{}
	outer := withEffectScope(t.Context(), c, &ReactorDef{Name: "a"}, &Event{})
	inner := withEffectScope(outer, c, &ReactorDef{Name: "b"}, &Event{})
	es := outer.Value(effectScopeKey{}).(*effectScope)
	def := &EventDef{Name: "Told", PII: []string{"tin"}, New: func() any { return new(tinTold) }}
	err := undecoded(inner, "Told", def, errors.New("no 123-45-6789"))
	longer := undecoded(outer, "Told", def, errors.New("no 123-45-6789-0"))
	for _, around := range []error{err, longer, fmt.Errorf("because: %w", err), fmt.Errorf("because %q%.0w", err.Error(), err), errors.Join(longer, err)} {
		if text := es.errorText(around); text != keptText(around) || strings.Contains(text, "123-45-6789") {
			t.Errorf("stored as %q, want %q", text, keptText(around))
		}
	}
	// Whoever makes a scope need not think of this.
	for _, bare := range []*effectScope{{}, {outer: &effectScope{}}} {
		err := undecoded(context.WithValue(t.Context(), effectScopeKey{}, bare), "Told", def, errors.New("no 123-45-6789"))
		if text := bare.errorText(err); text != keptText(err) {
			t.Errorf("a scope that only has its zero value stores %q", text)
		}
	}
	if text := es.errorText(errors.New("x: " + err.Error())); text != "x: decode Told: its data is refused (*errors.errorString)" {
		t.Errorf("of the text alone, %q is stored", text)
	}
}

// TestATextThatTheStoreRefusesIsStored: PostgreSQL takes neither a zero byte nor invalid UTF-8 in a text, and the error of a service, or what one of its methods
// panics with, can have both. The failure is recorded without them.
func TestATextThatTheStoreRefusesIsStored(t *testing.T) {
	const odd = "no \x00 good \xff"
	failure := &WorkflowFailure{Class: FailureWork, Code: "c\x00", Remedy: odd, Owner: "o\x00", Cause: errors.New(odd)}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		replacedClient(t, store, 100)
		n := 0
		for what, err := range map[string]error{"a text": errors.New(odd), "a panic": oddError{odd}, "a classified one": failure, "a panic of the work": nil} {
			for _, pii := range []bool{true, false} {
				n++
				service := fmt.Sprint("odd", n)
				t.Run(fmt.Sprint(what, ", @pii ", pii), func(t *testing.T) {
					s := replacedService(t, store, 100, service)
					ctx := operator(t.Context(), "ada")
					tell := s.reg.Aggregates[0].Commands[0]
					if !pii {
						s.reg.Events[0].PII, tell.PII = nil, nil
						s.reg.Aggregates[0].StatePII, s.reg.Records, s.reg.Projections = nil, nil, nil
					}
					fails := func() error {
						if err == nil {
							panic(odd)
						}
						return err
					}
					tell.Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, fails() }
					cmd := &tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, "123-45-6789", "Ada"}
					fires := func() {
						t.Helper()
						pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1 WHERE service=$2`, nowUTC().Add(-time.Hour), service)
						if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
							t.Fatal(n, err)
						}
					}
					recorded := func(what, text string) {
						t.Helper()
						if text == "" || strings.Contains(text, "\x00") || !utf8.ValidString(text) {
							t.Errorf("%s says %q", what, text)
						}
					}
					id, enqueued := s.EnqueueBatch(ctx, "default", []Command{cmd})
					s.ok(enqueued)
					if n, err := s.batchStep(ctx); err != nil || n != 1 {
						t.Fatal(n, err)
					}
					failed, listed := s.BatchFailures(ctx, id)
					if listed != nil || len(failed) != 1 {
						t.Fatal(failed, listed)
					}
					recorded("the batch", failed[0].Error)

					s.ok(s.Schedule(ctx, At(cmd, nowUTC().Add(-time.Hour))))
					fires()
					s.reg.Schedules = []*ScheduleDef{{Name: "tick", Every: time.Hour, Run: func(context.Context) error { return fails() }}}
					s.ok(s.ensureSchedules(ctx))
					fires()
					pagingExec(t, s.db, `DELETE FROM loom_timers WHERE service=$1`, service)

					p := s.process("react")
					p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
					p.React = func(context.Context, *Event) ([]Command, error) { return nil, fails() }
					evt := &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: 9, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &tinTold{Name: "Ada"}}
					first := errors.New(odd)
					if err != nil {
						first = err
					}
					s.ok(s.park(ctx, "process:react", evt, first))
					evt.GlobalSeq++
					s.ok(s.exhausted(ctx, "process:react", p, evt, first, 3))
					if s.count(`SELECT count(*) FROM loom_timers WHERE service=$1`, service) == 1 { // a classified one is not tried again
						fires()
					}
					letters, listed := s.DeadLetters(ctx, 0)
					if listed != nil || len(letters) != 3 {
						t.Fatal(letters, listed)
					}
					for _, letter := range letters {
						recorded("the letter of "+letter.Runner, letter.Error)
						out, err := s.DismissDeadLetter(ctx, letter.ID, "x")
						s.ok(err)
						recorded("the dismissal", out.Error)
					}
				})
			}
		}
	})
}

type oddError struct{ text string }

func (e oddError) Error() string { panic(e.text) }
