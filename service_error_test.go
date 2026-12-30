package loom

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// moodyError is an error of a service of which one method panics, or none.
type moodyError struct {
	panics string
	from   int // the call of that method from which it panics, 0 as 1
	calls  int
	itself bool // it panics with itself: then fmt, which catches one panic and prints what it held, panics too
}

func (e moodyError) name() string {
	name := cmp.Or(e.panics, "answers")
	if e.itself {
		name += " with itself"
	}
	if e.from > 0 {
		name += fmt.Sprint(" from call ", e.from)
	}
	return name
}

// unguarded is no method: each of them panics where nothing would catch it.
const unguarded = "unguarded"

var errOfTheService = errors.New("what it is")

func (e *moodyError) in(method string) {
	if e.panics == method {
		e.calls++
	}
	if e.panics == unguarded && !caughtHere() || e.panics == method && e.calls >= e.from && e.itself {
		panic(e)
	}
	if e.panics == method && e.calls >= e.from {
		panic(method + " of an error of the service")
	}
}

// caughtHere reports whether a panic here is caught before it comes to the code that has the error: by guarded. That fmt catches one is not enough.
func caughtHere() bool {
	at := make([]uintptr, 100)
	frames := runtime.CallersFrames(at[:runtime.Callers(2, at)])
	for {
		frame, more := frames.Next()
		if strings.Contains(frame.Function, "loom.guarded[") {
			return true
		}
		if !more {
			return false
		}
	}
}

func (e *moodyError) Error() string        { e.in("Error"); return "refused by the service" }
func (e *moodyError) Is(target error) bool { e.in("Is"); return target == errOfTheService }
func (e *moodyError) As(any) bool          { e.in("As"); return false }
func (e *moodyError) Unwrap() error        { e.in("Unwrap"); return nil }

// What a service declares, which refuses with an error where its name says.
type (
	unreadTold   struct{ err error }
	unwrittenOne struct {
		tinTold
		err error
	}
	unreadCmd struct {
		tinCmd
		err error
	}
	invalidCmd struct {
		tinCmd
		err error
	}
	unwrittenCmd struct {
		tinCmd
		err error
	}
	unfoldedState struct {
		tinState
		err error
	}
	unreadState struct {
		tinState
		err error
	}
	unwrittenState struct {
		tinState
		err error
	}
)

func (e *unreadTold) UnmarshalJSON([]byte) error       { return e.err }
func (e *unwrittenOne) MarshalJSON() ([]byte, error)   { return nil, e.err }
func (c *unreadCmd) UnmarshalJSON([]byte) error        { return c.err }
func (c *invalidCmd) Validate() error                  { return c.err }
func (c *unwrittenCmd) MarshalJSON() ([]byte, error)   { return nil, c.err }
func (s *unfoldedState) Fold(string, any) error        { return s.err }
func (s *unreadState) UnmarshalJSON([]byte) error      { return s.err }
func (s *unwrittenState) MarshalJSON() ([]byte, error) { return nil, s.err }

// entrance is a place where an error of the service comes into the work of a timer, a batch or a dead letter.
type entrance struct {
	refuse func(s replacedStore, err error)
	letter bool // it takes an event that is parked, and no command
	card   bool // it takes the command of the record
	panics bool // it can only panic: then a batch ends the process, as in v0.223.0
	direct bool // a dispatch comes to it too
	snap   bool // the past has a snapshot
	says   string
}

func refusedUpcast(err error) map[int]UpcastFunc {
	return map[int]UpcastFunc{1: func([]byte) ([]byte, error) { return nil, err }}
}

// beforeDispatch are the entrances before a command is dispatched, and those of a parked event.
var beforeDispatch = map[string]entrance{
	"the decoder of a command": {refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].Commands[0].New = func() Command { return &unreadCmd{err: err} }
	}},
	"the upcast of a command": {refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].Commands[0].SchemaVersion, s.reg.Aggregates[0].Commands[0].Upcasts = 2, refusedUpcast(err)
	}},
	"the constructor of a command": {panics: true, says: withheldError, refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].Commands[0].New = func() Command { panic(err) }
	}},
	"the key of a command": {refuse: func(s replacedStore, err error) { s.keys.down = err }},
	"the decoder of a parked event": {letter: true, says: "decode Told", refuse: func(s replacedStore, err error) {
		s.reg.Events[0].New = func() any { return &unreadTold{err} }
	}},
	"the upcast of a parked event": {letter: true, refuse: func(s replacedStore, err error) {
		s.reg.Events[0].SchemaVersion, s.reg.Events[0].Upcasts = 2, refusedUpcast(err)
	}},
	"the reaction of a redrive": {letter: true, refuse: func(s replacedStore, err error) {
		s.reg.Processes[0].React = func(context.Context, *Event) ([]Command, error) { return nil, err }
	}},
}

// inDispatch are those in the dispatch of the command.
var inDispatch = map[string]entrance{
	"the check of a command": {refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].Commands[0].New = func() Command { return &invalidCmd{err: err} }
	}},
	"a handler": {direct: true, refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, err }
	}},
	"a policy": {direct: true, refuse: func(s replacedStore, err error) {
		s.reg.Policies = []*ReactorDef{{Name: "refuses", Events: []string{"Told"}, React: func(context.Context, *Event) ([]Command, error) { return nil, err }}}
	}},
	"the encoder of a batch that a policy makes": {direct: true, refuse: func(s replacedStore, err error) {
		s.reg.Policies = []*ReactorDef{{Name: "batches", Events: []string{"Told"}, React: func(_ context.Context, evt *Event) ([]Command, error) {
			return []Command{AsBatch(&unwrittenCmd{tinCmd{CommandBase: CommandBase{AggregateID: evt.AggregateID, Namespace: evt.Namespace}}, err})}, nil
		}}}
	}},
	"the decoder of a snapshot": {direct: true, snap: true, refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].NewState = func() AggregateState { return &unreadState{err: err} }
	}},
	"the decoder of an event of the past": {direct: true, says: "decode Told", refuse: func(s replacedStore, err error) {
		s.reg.Events[0].New = func() any { return &unreadTold{err} }
	}},
	"the upcast of an event of the past": {direct: true, refuse: func(s replacedStore, err error) {
		s.reg.Events[0].SchemaVersion, s.reg.Events[0].Upcasts = 2, refusedUpcast(err)
	}},
	"the fold of an event of the past": {direct: true, refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].NewState = func() AggregateState { return &unfoldedState{err: err} }
	}},
	"the encoder of an event": {direct: true, refuse: func(s replacedStore, err error) {
		s.reg.Aggregates[0].NewState = func() AggregateState { return &unfoldedState{} } // which folds any event
		s.reg.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
			return []any{&unwrittenOne{err: err}}, nil
		}
	}},
	"the decoder of a state": {direct: true, card: true, refuse: func(s replacedStore, err error) {
		s.reg.Records[0].NewState = func() any { return &unreadState{err: err} }
	}},
	"the encoder of a state": {direct: true, card: true, refuse: func(s replacedStore, err error) {
		s.reg.Records[0].NewState = func() any { return &unwrittenState{err: err} }
		s.reg.Records[0].Commands[0].Handle = func(context.Context, any, Command) ([]any, error) { return nil, nil }
	}},
}

// moods are an error of which no method panics, one for each method, and one that panics with itself.
func moods() []moodyError {
	return []moodyError{{}, {panics: "Error"}, {panics: "Error", itself: true}, {panics: "Is"}, {panics: "As"}, {panics: "Unwrap"}}
}

func TestAnErrorOfTheServiceIsAskedWhereItComesIn(t *testing.T) {
	testEntrances(t, beforeDispatch, moods()...)
}

func TestAnErrorOfTheServiceIsAskedInADispatch(t *testing.T) {
	testEntrances(t, inDispatch, moods()...)
}

// An error can answer when it comes in, and panic later. So Loom never calls a method of it where nothing catches that.
func TestAnErrorOfTheServiceIsNotTrustedLater(t *testing.T) {
	testEntrances(t, allEntrances(), moodyError{panics: unguarded}, moodyError{panics: "Error", from: 3})
}

func TestAnErrorThatPanicsWithItselfLaterIsNotTrusted(t *testing.T) {
	testEntrances(t, allEntrances(), moodyError{panics: "Error", from: 3, itself: true})
}

func allEntrances() map[string]entrance {
	entrances := maps.Clone(beforeDispatch)
	maps.Copy(entrances, inDispatch)
	return entrances
}

// testEntrances takes each entrance with each of the errors. The failure is recorded all the same, and so is that of the
// automatic redrive. An error that answers is still found in what a dispatch returns.
//
// Loom tries a stored command three times, with a pause of 0.3 s in all, and here it does so for the timer and for the
// redrive. So the errors of an entrance go side by side, each in a service of its own on the store of the entrance.
func testEntrances(t *testing.T, entrances map[string]entrance, moods ...moodyError) {
	t.Helper()
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, at := range entrances {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				own := store.Own(t)
				replacedClient(t, own, 100) // which migrates it
				var all sync.WaitGroup
				defer all.Wait()
				for i, mood := range moods {
					all.Go(func() {
						t.Run(mood.name(), func(t *testing.T) { testEntrance(t, replacedService(t, own, 100, fmt.Sprint("moody", i)), at, mood) })
					})
				}
			})
		}
	})
}

func testEntrance(t *testing.T, s replacedStore, at entrance, mood moodyError) {
	s.ladder = []time.Duration{time.Hour, time.Hour}
	ctx, service := t.Context(), s.reg.Service
	err, method := &mood, mood.panics
	answers := method == "" || method == unguarded
	base := tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, "123-45-6789", "Ada"}
	var cmd Command = &base
	if at.card {
		cmd = &cardCmd{base}
	}
	recorded := func(what, text string) {
		t.Helper()
		says := at.says
		if says == "" {
			says = "refused by the service"
		}
		if text == "" || method != "Error" && !strings.Contains(text, says) {
			t.Errorf("%s: %s says %q", method, what, text)
		}
	}

	letter := func() (text string) {
		t.Helper()
		s.ok(s.db.QueryRow(ctx, `SELECT error FROM loom_dead_letters WHERE service=$1`, service).Scan(&text))
		return text
	}

	var batch uuid.UUID
	if at.letter {
		s.ok(s.park(ctx, "process:react", s.told(base.AggregateID, base.Tin), errors.New("x")))
	} else {
		if at.snap {
			s.reg.Aggregates[0].SnapshotEvery, s.reg.Aggregates[0].StateShape = 1, "as it was"
		}
		s.ok(s.Dispatch(ctx, cmd)) // the past
		s.ok(s.Schedule(ctx, At(cmd, nowUTC().Add(-time.Hour))))
		if !at.panics {
			id, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
			s.ok(err)
			batch = id
		}
	}
	at.refuse(s, err)
	s.fresh()

	if at.direct {
		got := s.Dispatch(ctx, cmd)
		if got == nil || got.Error() == "" || mood.from == 0 && errors.Is(got, errOfTheService) != answers {
			t.Errorf("%s: the dispatch answers %v", method, got)
		}
		if moody := (*moodyError)(nil); mood.from == 0 && errors.As(got, &moody) != answers {
			t.Errorf("%s: the dispatch leads to %v", method, moody)
		}
	}
	if batch != uuid.Nil {
		if n, err := s.batchStep(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		failed, err := s.BatchFailures(ctx, batch)
		if err != nil || len(failed) != 1 {
			t.Fatalf("%s: the batch failed with %+v, %v", method, failed, err)
		}
		recorded("the batch", failed[0].Error)
	}
	if !at.letter {
		if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		recorded("the letter", letter())
	}
	if n := s.count(`SELECT count(*) FROM loom_dead_letters WHERE service=$1 AND redrive_at IS NOT NULL`, service); n != 1 {
		t.Fatalf("%s: the ladder takes %d letters", method, n)
	}
	pagingExec(t, s.db, `UPDATE loom_dead_letters SET error='', redrive_at=$1 WHERE service=$2`, nowUTC().Add(-time.Second), service)
	s.ok(s.redriveDue(ctx))
	if n := s.count(`SELECT count(*) FROM loom_dead_letters WHERE service=$2 AND redrives=1 AND redrive_at > $1`, nowUTC(), service); n != 1 {
		t.Errorf("%s: %d letters have taken a step of the ladder", method, n)
	}
	recorded("the redrive", letter())
}

// What an error is besides, Loom still knows after a method of it has panicked: whether and when to try again hangs on it.
func TestAskedErrorKeepsItsClass(t *testing.T) {
	until := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	doubt := &EffectInDoubtError{Scope: "s", Key: "k"}
	pending := &effectSubmissionPending{doubt: doubt, until: until}
	for _, method := range []string{"", "Error", "Is", "As", "Unwrap", unguarded} {
		moody := &moodyError{panics: method}
		with := func(err error) error { return asked(errors.Join(err, moody)) }
		for _, own := range ownErrors {
			if err := with(own); !errors.Is(err, own) || errors.Is(err, errors.New("another")) {
				t.Errorf("%s: %v is %v no more", method, err, own)
			}
		}
		for what, holds := range map[string]bool{
			"Persistent": IsPersistent(with(Persistent(errors.New("x")))) && IsPersistent(asked(Persistent(moody))),
			"NotYet":     IsNotYet(with(NotYet("later"))),
			"no class":   !IsPersistent(asked(moody)) && !IsNotYet(asked(moody)) && reactionWorkflowFailure(asked(moody)) == nil,
			"a doubt":    reactionWorkflowFailure(with(&EffectInDoubtError{Reconcile: moody})).Code == "effect_acceptance_unknown",
			"a lost delivery": func() bool {
				lost := settledDelivery(with(&lostDelivery{settled: true}))
				return lost != nil && lost.settled
			}(),
			"a hidden error": keptText(asked(&hiddenError{moody, func(string) string { return "hidden" }})) == "hidden",
		} {
			if !holds {
				t.Errorf("%s: %s is lost", method, what)
			}
		}
		failure := reactionWorkflowFailure(asked(&WorkflowFailure{Class: FailureWork, Code: "c", RetryAt: until, Cause: moody}))
		if failure == nil || failure.Code != "c" || !failure.RetryAt.Equal(until) {
			t.Errorf("%s: the failure is %+v", method, failure)
		}
		if at, ok := submissionRetryAt(with(pending)); !ok || !at.Equal(until) {
			t.Errorf("%s: the submission is pending until %v, %t", method, at, ok)
		}
		err := with(doubt)
		if leads := errors.Is(err, errOfTheService); leads != (method == "" || method == unguarded) {
			t.Errorf("%s: it leads to the error of the service: %t", method, leads)
		}
		if kept := new(askedError); errors.As(err, &kept) && slices.Contains(kept.is, error(moody)) {
			t.Errorf("%s: it holds the error of the service", method)
		}
	}
	if asked(nil) != nil {
		t.Error("nothing became an error")
	}
}

// Whatever the call from which a method panics, asked or what uses its answer never does.
func TestAskedErrorAnswersForGood(t *testing.T) {
	for _, method := range []string{"Error", "Is", "As", "Unwrap"} {
		for from := 1; from <= 60; from++ {
			err := asked(Persistent(&moodyError{panics: method, from: from}))
			text := err.Error()
			for range 60 {
				if errors.Is(err, errOfTheService); !IsPersistent(err) || errors.Is(err, errKeyReplaced) || keptText(err) != text || reactionWorkflowFailure(err) != nil {
					t.Fatalf("%s from call %d: it is another error now: %v", method, from, err)
				}
			}
		}
	}
	var none *moodyError
	if err := asked(none); err.Error() == "" {
		t.Error("an error that is a nil pointer has no text")
	}
}

// An error that has no code of the service is given back as it is.
func TestAskedLeavesAnErrorOfNoService(t *testing.T) {
	plain := errors.New("x")
	for _, err := range []error{plain, fmt.Errorf("a: %w", plain), errors.Join(plain, context.Canceled), fmt.Errorf("%w, %w", plain, plain), Persistent(plain),
		&ConflictError{}, &UpcastError{Err: plain}, &WorkflowFailure{Cause: plain}, context.DeadlineExceeded} {
		if asked(err) != err {
			t.Errorf("%T became %T", err, asked(err))
		}
	}
	for _, err := range []error{fmt.Errorf("a: %w", &moodyError{}), &WorkflowFailure{Cause: &moodyError{}}, errors.Join(plain, &moodyError{}), (*ConflictError)(nil)} {
		if asked(err) == err {
			t.Errorf("%T is trusted", err)
		}
	}
}

// foldsOnce has a projection fold one event, as its runner does.
func (s replacedStore) foldsOnce(ctx context.Context, p *ProjectionDef, evt *Event) error {
	tx, err := s.db.Begin(ctx)
	s.ok(err)
	defer tx.Rollback(ctx)
	if _, err := s.foldEvents(ctx, tx, p, []*Event{evt}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// What a fold says is stored with the projection that stalls. So its error is asked too, before Loom says more about it.
func TestAnErrorOfAReadModelIsAsked(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := t.Context()
		told := *s.reg.Projections[0]
		evt := s.told(uuid.New(), "123-45-6789")
		s.ok(s.foldsOnce(ctx, &told, evt))
		for _, mood := range append(moods(), moodyError{panics: unguarded}) {
			err := &mood
			for what, change := range map[string]func(p *ProjectionDef){
				"its fold":    func(p *ProjectionDef) { p.Fold = func(EntityState, *Event) error { return err } },
				"its decoder": func(p *ProjectionDef) { p.NewState = func() EntityState { return &unreadState{err: err} } },
			} {
				p := told
				change(&p)
				got := s.foldsOnce(ctx, &p, evt)
				if got == nil || !strings.Contains(got.Error(), "projection people") {
					t.Errorf("%s, which panics in %q: %v", what, mood.panics, got)
				}
			}
			for _, fields := range [][]string{nil, {"tin"}} {
				reg := &Registry{Events: []*EventDef{{Name: "Told", SchemaVersion: 1, PII: fields, New: func() any { return &unreadTold{err} }}}}
				_, got := (&Client{reg: reg}).decode("Told", 1, []byte(`{"tin":"x"}`))
				if got == nil || !strings.Contains(got.Error(), "decode Told") || fields != nil && !strings.Contains(got.Error(), "(*loom.moodyError)") {
					t.Errorf("an event with the fields %v, whose decoder's error panics in %q: %v", fields, mood.panics, got)
				}
			}
			column, ok := JSONValue(&unwrittenOne{err: err}).(error)
			if !ok || !strings.Contains(asked(column).Error(), "JSONValue") {
				t.Errorf("a column that panics in %q: %v", mood.panics, ok)
			}
		}
	})
}

// brokenArchive is an ArchiveStore that cannot be read.
type brokenArchive struct {
	ArchiveStore
	err error
}

func (a brokenArchive) Open(context.Context, string) (io.ReadCloser, error) { return nil, a.err }

func TestAnErrorOfAnArchiveIsAsked(t *testing.T) {
	for _, mood := range append(moods(), moodyError{panics: unguarded}) {
		c := &Client{archiveStore: brokenArchive{err: &mood}}
		if _, err := c.readBlock(t.Context(), [32]byte{}); err == nil || !strings.Contains(err.Error(), "read archive block") {
			t.Errorf("an archive whose error panics in %q: %v", mood.panics, err)
		}
	}
}

// pickyError panics when it is asked for one thing only, which v0.223.0 never asked an error of a reaction for.
type pickyError struct {
	as reflect.Type
	is error
}

func (e *pickyError) Error() string { return "refused by the service" }

func (e *pickyError) As(target any) bool {
	if reflect.TypeOf(target) == e.as {
		panic("As of an error of the service")
	}
	return false
}

func (e *pickyError) Is(target error) bool {
	if e.is != nil && target == e.is {
		panic("Is of an error of the service")
	}
	return false
}

// TestAnErrorOfAReactionIsAskedWhereItComesIn has a reaction answer each error, to an event of the log and to one from the bus. The durable retry is
// recorded, and after it the dead letter.
func TestAnErrorOfAReactionIsAskedWhereItComesIn(t *testing.T) {
	answers := map[string]func() error{ // one for each delivery
		"As for what hides a text":      func() error { return &pickyError{as: reflect.TypeFor[**hiddenError]()} },
		"As for a lost delivery":        func() error { return &pickyError{as: reflect.TypeFor[**lostDelivery]()} },
		"Is for a lost delivery":        func() error { return &pickyError{is: ErrDeliveryLost} },
		"Is for a process that is gone": func() error { return &pickyError{is: errProcessGone} },
		"Is for a panic":                func() error { return &pickyError{is: errPanicked} },
		"trusted nowhere":               func() error { return &moodyError{panics: unguarded} },
	}
	for _, mood := range moods() {
		answers[fmt.Sprintf("%q, with itself %t", mood.panics, mood.itself)] = func() error { return &moodyError{panics: mood.panics, itself: mood.itself} }
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, refusal := range answers {
			for _, typ := range []string{"Billed", "Paid"} { // from the bus, and from the log
				for _, version := range []int{0, 1} {
					t.Run(fmt.Sprintf("%s/%s@%d", name, typ, version), func(t *testing.T) {
						t.Parallel()
						r, answer := newDeliveryRig(t, store), refusal()
						r.retry = &RetryPolicy{Max: 1, Min: time.Minute, MaxBackoff: time.Minute}
						r.deploy(r.process(r.reaction(version, typ)))
						r.say = func(context.Context, int, *Event) error { return answer }
						ran := fmt.Sprintf("%s@%d", typ, version)
						if typ == "Paid" {
							r.pay()
							r.step(ran, ran, ran)
						} else {
							if err := r.deliver(7, typ); err != nil {
								t.Fatal(err)
							}
							r.ran(ran, ran, ran)
						}
						waiting, err := r.Retries(t.Context(), RetryFilter{})
						if err != nil || len(waiting.Items) != 1 || waiting.Items[0].Reason == "" {
							t.Fatalf("the retry is %+v, %v", waiting, err)
						}
						r.fires(2*time.Minute, ran)
						if letter := r.letters(1)[0]; letter.Error == "" {
							t.Error("the letter has no error")
						}
					})
				}
			}
		}
	})
}
