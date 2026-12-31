package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// TestARetryWithoutASourceService delivers events whose envelopes lack a field, and has
// the reaction answer NotYet, so that a durable retry goes on with what was stored of them. The bus
// codecs ask for the type alone. An event without data cannot be decoded, and is parked with
// that. Any other one is handled once.
func TestARetryWithoutASourceService(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, version := range []int{0, 1} {
			for lacks, without := range map[string]func(*Envelope){
				"nothing":        func(*Envelope) {},
				"service":        func(e *Envelope) { e.Service = "" },
				"namespace":      func(e *Envelope) { e.Namespace = "" },
				"aggregate_type": func(e *Envelope) { e.AggregateType = "" },
				"aggregate_id":   func(e *Envelope) { e.AggregateID = "" },
				"version":        func(e *Envelope) { e.Version = 0 },
				"global_seq":     func(e *Envelope) { e.GlobalSeq = 0 },
				"schema_version": func(e *Envelope) { e.SchemaVersion = 0 },
				"at":             func(e *Envelope) { e.At = "" },
				"data":           func(e *Envelope) { e.Data = nil },
				"all but the type": func(e *Envelope) {
					*e = Envelope{Type: e.Type, Data: e.Data}
				},
			} {
				t.Run(fmt.Sprintf("version %d without %s", version, lacks), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
					r.deploy(r.process(r.reaction(version, "Billed")))
					r.say = func(context.Context, int, *Event) error { return NotYet("later") }
					env := Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.NewString(), Version: 1, GlobalSeq: 7,
						Type: "Billed", SchemaVersion: 1, At: deliveryNow().Format(time.RFC3339Nano), Data: json.RawMessage(`{"n":7}`)}
					without(&env)
					deliver := func(env Envelope) {
						t.Helper()
						if err := r.bus.handler(t.Context(), &env); err != nil {
							t.Fatal(err)
						}
					}
					deliver(env)
					ran := fmt.Sprintf("Billed@%d", version)
					if lacks == "data" {
						r.ran()
						letters, err := r.DeadLetters(t.Context(), 0)
						if err != nil || len(letters) != 1 || !strings.Contains(letters[0].Error, "decode Billed") {
							t.Fatalf("%+v, %v", letters, err)
						}
						// Nor does a redrive have the reaction see an event that is empty.
						if err := r.RedriveDeadLetter(t.Context(), letters[0].ID); err == nil || !strings.Contains(err.Error(), "decode Billed") {
							t.Errorf("the redrive answers %v", err)
						}
						r.ran()
						r.letters(1)
						return
					}
					r.ran(ran)
					// It waits once more, so the row is written again by the retry itself.
					r.fires(2*time.Minute, ran)
					r.say = nil
					r.fires(2*time.Minute, ran)
					deliver(env) // handled by now
					r.ran()
					for _, table := range []string{"loom_timers", "loom_dead_letters", "loom_delivery_versions"} {
						if n := countResource(t, r.Client, `SELECT count(*) FROM `+table); n != 0 {
							t.Errorf("%d rows in %s", n, table)
						}
					}
					// The service and the number are the name of an event. Without the number all of a service have one name.
					env.AggregateID = uuid.NewString()
					deliver(env)
					r.ran()
					env.GlobalSeq += 8
					deliver(env)
					r.ran(ran)
				})
			}
		}
	})
}

// An event that this build cannot decode is parked with its data, so a build that can redrives it as it was sent.
func TestAnUndecodableEventKeepsItsData(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newDeliveryRig(t, store)
		r.deploy(r.process(r.reaction(0, "Billed")))
		def := r.reg.eventDef("Billed")
		fits := def.New
		def.New = func() any { return new(int) }
		if err := r.deliver(7, "Billed"); err != nil {
			t.Fatal(err)
		}
		id := r.letters(1)[0].ID
		if err := r.RedriveDeadLetter(t.Context(), id); err == nil {
			t.Error("a redrive has decoded it")
		}
		r.ran()
		def.New = fits
		var got any
		r.say = func(_ context.Context, _ int, evt *Event) error { got = evt.Data; return nil }
		if err := r.RedriveDeadLetter(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		r.ran("Billed@0")
		r.letters(0)
		if raw, err := json.Marshal(got); err != nil || string(raw) == "null" {
			t.Errorf("the reaction got %s, %v", raw, err)
		}
	})
}

// TestAnUndecodableEventKeepsItsEnvelope parks an event of schema version 2 whose upcast to 3 fails. Once that is
// repaired, a redrive takes the same upcast, and the reaction gets the event as if it had been decoded at once. What a letter
// cannot hold is not lost in silence: the letter has the rest, and a redrive is refused with what is missing.
func TestAnUndecodableEventKeepsItsEnvelope(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for what, is := range map[string]struct {
			change  func(*Envelope)
			refused string // of a redrive, or empty if the reaction gets the event
			onlyPG  bool   // SQLite can hold it
			keeps   []string
		}{
			"whole":                    {change: func(*Envelope) {}},
			"no version":               {change: func(e *Envelope) { e.SchemaVersion = 0 }}, // it is 1 then
			"no id and time":           {change: func(e *Envelope) { e.AggregateID, e.At = "", "" }},
			"an id that is no UUID":    {change: func(e *Envelope) { e.AggregateID = "bill-17" }, refused: `aggregate_id "bill-17"`, keeps: []string{"namespace", "meta", "data"}},
			"a time that is none":      {change: func(e *Envelope) { e.At = "yesterday" }, refused: `at "yesterday"`, keeps: []string{"namespace", "meta", "data"}},
			"data that is not JSON":    {change: func(e *Envelope) { e.Data = json.RawMessage(`n=7`) }, refused: "data", keeps: []string{"namespace", "meta"}},
			"data with a zero byte":    {change: func(e *Envelope) { e.Data = json.RawMessage(`{"n":"\u0000"}`) }, refused: "data", onlyPG: true, keeps: []string{"namespace", "meta"}},
			"data with half a letter":  {change: func(e *Envelope) { e.Data = json.RawMessage(`{"n":"\ud800"}`) }, refused: "data", onlyPG: true, keeps: []string{"namespace", "meta"}},
			"an actor with a zero one": {change: func(e *Envelope) { e.Meta.Actor = "a\x00" }, refused: "namespace", onlyPG: true},
		} {
			t.Run(what, func(t *testing.T) {
				t.Parallel()
				r := newDeliveryRig(t, store)
				r.deploy(r.process(r.reaction(0, "Billed")))
				broken, took := true, []int{}
				upcast := func(from int) func([]byte) ([]byte, error) {
					return func(data []byte) ([]byte, error) {
						if broken {
							return nil, errors.New("not written yet")
						}
						took = append(took, from)
						return data, nil
					}
				}
				def := r.reg.eventDef("Billed")
				def.SchemaVersion, def.Upcasts = 3, map[int]UpcastFunc{1: upcast(1), 2: upcast(2)}
				def.New = func() any { return &map[string]any{} }
				env := Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.NewString(), Version: 4, GlobalSeq: 7, Type: "Billed", SchemaVersion: 2,
					At: deliveryNow().Format(time.RFC3339Nano), Meta: Metadata{CorrelationID: "co", CausationID: "ca", Actor: "ada"}, Data: json.RawMessage(`{"n":7}`)}
				is.change(&env)
				if err := r.bus.handler(t.Context(), &env); err != nil {
					t.Fatal(err)
				}
				r.ran()
				letter := r.letters(1)[0]
				if !strings.Contains(letter.Error, "not written yet") {
					t.Errorf("parked with %s", letter.Error)
				}
				var kept map[string]json.RawMessage
				if err := json.Unmarshal(letter.Envelope, &kept); err != nil {
					t.Fatal(err)
				}
				if got := string(kept["schema_version"]); got != fmt.Sprint(env.SchemaVersion) {
					t.Errorf("the letter has schema version %s", got)
				}
				broken = false
				var got *Event
				r.say = func(_ context.Context, _ int, evt *Event) error { got = evt; return nil }
				err := r.RedriveDeadLetter(t.Context(), letter.ID)
				if is.refused != "" && (store.Postgres() || !is.onlyPG) {
					if err == nil || !strings.Contains(err.Error(), "cannot be redriven") || !strings.Contains(err.Error(), is.refused) {
						t.Errorf("the redrive answers %v", err)
					}
					for _, field := range is.keeps {
						if len(kept[field]) == 0 {
							t.Errorf("the letter lacks %s: %s", field, letter.Envelope)
						}
					}
					r.ran()
					r.letters(1)
					if _, err := r.DismissDeadLetter(WithMeta(t.Context(), Metadata{Actor: "operator"}), letter.ID, "seen"); err != nil {
						t.Error(err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				r.ran("Billed@0")
				r.letters(0)
				redrove := took
				took = nil
				want, err := r.eventFromEnvelope(t.Context(), &env)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(redrove, took) {
					t.Errorf("the redrive took the upcasts of %v, want %v", redrove, took)
				}
				was, _ := json.Marshal(want)
				if now, _ := json.Marshal(got); string(now) != string(was) {
					t.Errorf("the reaction got %s, want %s", now, was)
				}
			})
		}
	})
}

// TestAnUpcastNeedsData delivers an event without data. It is parked, and never comes to an upcast: that could
// make up an event of defaults, or panic. A redrive leaves it there.
func TestAnUpcastNeedsData(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for what, upcast := range map[string]UpcastFunc{
			"defaults": func([]byte) ([]byte, error) { return []byte(`{"n":1}`), nil },
			"a panic":  func(data []byte) ([]byte, error) { return []byte{data[0]}, nil },
		} {
			t.Run(what, func(t *testing.T) {
				t.Parallel()
				r := newDeliveryRig(t, store)
				r.ladder = []time.Duration{time.Minute}
				r.deploy(r.process(r.reaction(0, "Billed")))
				def := r.reg.eventDef("Billed")
				def.SchemaVersion, def.Upcasts = 2, map[int]UpcastFunc{1: upcast}
				env := Envelope{Service: "billing", Namespace: "ns", AggregateID: uuid.NewString(), GlobalSeq: 7, Type: "Billed", SchemaVersion: 1}
				if err := r.bus.handler(t.Context(), &env); err != nil {
					t.Fatal(err)
				}
				letter := r.letters(1)[0]
				if !strings.Contains(letter.Error, "the event has no data") {
					t.Errorf("parked with %q", letter.Error)
				}
				if err := r.RedriveDeadLetter(t.Context(), letter.ID); err == nil || !strings.Contains(err.Error(), "the event has no data") {
					t.Errorf("the redrive answers %v", err)
				}
				r.ran()
				r.letters(1)
			})
		}
	})
}

// TestAnEventIsUpcastOnce has a reaction fail, so that its event is stored in the shape that the upcast gave it: for a
// durable retry, and then as a dead letter. Each attempt gets the same data as the first one.
func TestAnEventIsUpcastOnce(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, typ := range []string{"Billed", "Paid"} { // from the bus, and from the log
			for _, sent := range []int{0, 1, 2} {
				t.Run(fmt.Sprintf("%s at version %d", typ, sent), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
					r.deploy(r.process(r.reaction(0, typ)))
					def := r.reg.eventDef(typ)
					type counted struct{ N int }
					times10 := func(data []byte) ([]byte, error) {
						var v counted
						if err := json.Unmarshal(data, &v); err != nil {
							return nil, err
						}
						v.N *= 10
						return json.Marshal(v)
					}
					def.New = func() any { return &counted{} }
					var got []int
					r.say = func(_ context.Context, _ int, evt *Event) error {
						got = append(got, evt.Data.(*counted).N)
						return NotYet("later")
					}
					ran := typ + "@0"
					if typ == "Paid" {
						r.pay()
						execResource(t, r.Client, `UPDATE loom_events SET schema_version = $1, data = '{"N":7}'`, sent)
						def.SchemaVersion, def.Upcasts = 3, map[int]UpcastFunc{1: times10, 2: times10}
						r.step(ran)
					} else {
						def.SchemaVersion, def.Upcasts = 3, map[int]UpcastFunc{1: times10, 2: times10}
						env := Envelope{Service: "billing", Namespace: "ns", AggregateID: uuid.NewString(), GlobalSeq: 7, Type: typ, SchemaVersion: sent, Data: json.RawMessage(`{"N":7}`)}
						if err := r.bus.handler(t.Context(), &env); err != nil {
							t.Fatal(err)
						}
						r.ran(ran)
					}
					r.fires(2*time.Minute, ran)
					r.fires(2*time.Minute, ran)
					letter := r.letters(1)[0]
					r.say = func(_ context.Context, _ int, evt *Event) error {
						got = append(got, evt.Data.(*counted).N)
						return nil
					}
					if err := r.RedriveDeadLetter(t.Context(), letter.ID); err != nil {
						t.Fatal(err)
					}
					r.ran(ran)
					want := 700
					if sent == 2 {
						want = 70
					}
					if !slices.Equal(got, []int{want, want, want, want}) {
						t.Errorf("the reactions got %v, want %d each time", got, want)
					}
				})
			}
		}
	})
}

type (
	panicsIn   struct{ CommandBase } // its handler
	unreadable struct{ CommandBase }
)

func (*panicsIn) LoomCommand() string          { return "Panics" }
func (*unreadable) LoomCommand() string        { return "Unreadable" }
func (*unreadable) UnmarshalJSON([]byte) error { panic("no way to read it") }

// TestAPanicInATimerIsAFailure lets the service's code panic in all that a timer does. The
// process goes on, and what panicked is a dead letter with the reason.
func TestAPanicInATimerIsAFailure(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		evt := func(typ string) *Event {
			return &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: uuid.New(), GlobalSeq: 1000, Version: 1, Type: typ, SchemaVersion: 1, Data: &settleAsked{}}
		}
		cfg := closeConfig(store)
		reg := cfg.Registry
		reg.Events = append(reg.Events,
			&EventDef{Name: "Reacted", SchemaVersion: 1, New: func() any { return &settleAsked{} }},
			&EventDef{Name: "Undecodable", SchemaVersion: 1, New: func() any { panic("no event of this type") }})
		panics := func(context.Context, AggregateState, Command) ([]any, error) { panic("the command broke") }
		reg.Aggregates[0].Commands = append(reg.Aggregates[0].Commands,
			&CommandDef{Name: "Panics", New: func() Command { return &panicsIn{} }, Handle: panics},
			&CommandDef{Name: "Unreadable", New: func() Command { return &unreadable{} }, Handle: panics})
		var mu sync.Mutex
		reactions := 0
		reacts := &ReactorDef{Name: "reacts", Events: []string{"Reacted", "Undecodable"}, Retry: &RetryPolicy{Max: 2, Min: time.Millisecond, MaxBackoff: time.Millisecond},
			React: func(context.Context, *Event) ([]Command, error) {
				mu.Lock()
				defer mu.Unlock()
				reactions++
				var none map[string]int
				none["the reaction"]++
				return nil, nil
			}}
		reg.Processes = []*ReactorDef{reacts}
		cfg.RedriveLadder = []time.Duration{time.Hour}
		c := openCloseTest(t, cfg)
		id := uuid.New()
		for _, cmd := range []Command{&panicsIn{CommandBase{Namespace: "ns", AggregateID: id}}, &unreadable{CommandBase{Namespace: "ns", AggregateID: id}}} {
			if err := c.Schedule(t.Context(), At(cmd, nowUTC().Add(-time.Hour))); err != nil {
				t.Fatal(err)
			}
		}
		for i, typ := range []string{"Reacted", "Undecodable"} {
			e := evt(typ)
			e.GlobalSeq += int64(i)
			if err := c.exhausted(t.Context(), "process:reacts", reacts, e, errors.New("not now"), 1); err != nil {
				t.Fatal(err)
			}
		}
		startCloseTest(t, c)
		defer func() {
			if err := c.Close(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		var letters []DeadLetter
		eventually(t, "the timers to be parked", func() bool {
			var err error
			if letters, err = c.DeadLetters(t.Context(), 0); err != nil {
				t.Fatal(err)
			}
			return len(letters) == 4
		})
		var reasons []string
		for _, l := range letters {
			reasons = append(reasons, l.Runner+": "+l.Error)
		}
		slices.Sort(reasons)
		for i, want := range []string{
			"process:reacts: loom: a reaction panicked: assignment to entry in nil map",
			"retry: loom: decoding the event of a retry panicked: no event of this type",
			"timer: loom: reading the command of a timer panicked: no way to read it",
			"timer: loom: the command of a timer panicked: the command broke",
		} {
			if reasons[i] != want {
				t.Errorf("dead letter %q, want %q", reasons[i], want)
			}
		}
		// Nothing catches a panic of the reaction in a redrive, so the ladder must not take it. A command is caught there too.
		if n := countResource(t, c, `SELECT count(*) FROM loom_dead_letters WHERE redrive_at IS NOT NULL AND runner = 'timer'`); n != 2 {
			t.Errorf("the ladder takes %d commands, want 2", n)
		}
		if n := countResource(t, c, `SELECT count(*) FROM loom_dead_letters WHERE redrive_at IS NOT NULL`); n != 2 {
			t.Errorf("the ladder takes %d letters, want the 2 commands", n)
		}
		mu.Lock()
		if reactions != 2 {
			t.Errorf("%d reactions, want the 2 that its policy allows", reactions)
		}
		mu.Unlock()
		eventually(t, "no timer to be left", func() bool { return countResource(t, c, `SELECT count(*) FROM loom_timers`) == 0 })
		if len(c.shares.timers) != 0 {
			t.Errorf("%d shares are still taken", len(c.shares.timers))
		}
	})
}

// brokenStore panics in one statement, as Loom's own code would with a mistake in it.
type brokenStore struct {
	Storage
	at string
}

func (s *brokenStore) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if strings.Contains(sql, s.at) {
		panic("a mistake")
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

// A panic between the claim of a timer and its reaction would come again each time, so it parks the
// retry. One in the claim itself leaves the row as it is, and the next poll tries again.
func TestAPanicOfLoomsOwnInATimer(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		deployed := func(t *testing.T) *deliveryRig {
			r := newDeliveryRig(t, store)
			r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
			r.deploy(r.process(r.reaction(0, "Billed")))
			r.say = func(context.Context, int, *Event) error { return NotYet("later") }
			if err := r.deliver(7, "Billed"); err != nil {
				t.Fatal(err)
			}
			r.ran("Billed@0")
			return r
		}
		t.Run("before the reaction", func(t *testing.T) {
			r := deployed(t)
			whole := r.db
			r.db = &brokenStore{whole, "loom_dedup_blocks"} // what became of the delivery
			r.fires(2 * time.Minute)
			r.db = whole
			letters, err := r.DeadLetters(t.Context(), 0)
			if err != nil || len(letters) != 1 || letters[0].Error != "loom: a durable retry panicked: a mistake" || !strings.Contains(string(letters[0].Envelope), "Billed") {
				t.Fatalf("%+v, %v", letters, err)
			}
			if n := countResource(t, r.Client, `SELECT count(*) FROM loom_timers`); n != 0 {
				t.Fatalf("%d timers", n)
			}
		})
		t.Run("in the claim", func(t *testing.T) {
			r := deployed(t)
			r.say = nil
			whole := r.db
			r.db = &brokenStore{whole, "UPDATE loom_timers"}
			r.clock.Jump(2 * time.Minute)
			fire := func() (failed error) {
				t.Helper()
				runner := r.newTimerRunner(2)
				if err := runner.fillAll(t.Context()); err != nil {
					t.Fatal(err)
				}
				if len(runner.firing) != 1 {
					t.Fatalf("%d timers fire", len(runner.firing))
				}
				return (<-runner.done).err
			}
			if err := fire(); err == nil || !strings.HasSuffix(err.Error(), "panicked: a mistake") {
				t.Fatalf("the fire ended with %v", err)
			}
			r.ran()
			r.db = whole
			if err := fire(); err != nil {
				t.Fatal(err)
			}
			r.ran("Billed@0")
		})
	})
}

// TestTheLastReleaseReadsALetterWithoutData parks events that cannot be decoded and of which the letter has no data, and then
// reads each letter as v0.223.0 does, whose watchdog may take it after a rollback. An upcast that looks at the first byte gets the null that
// v0.223.0 writes itself, and answers an error. Without it the upcast panics, and takes the process with it each time. This
// release still knows that there is no data.
func TestTheLastReleaseReadsALetterWithoutData(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for what, is := range map[string]struct {
			data    string
			refused string // the redrive of this release
			onlyPG  bool   // SQLite holds the data
		}{
			"broken JSON":           {data: `{`, refused: "could not hold its data"},
			"no data":               {refused: "the event has no data"},
			"data with a zero byte": {data: `{"n":"\u0000"}`, refused: "could not hold its data", onlyPG: true},
		} {
			t.Run(what, func(t *testing.T) {
				t.Parallel()
				r := newDeliveryRig(t, store)
				r.ladder = []time.Duration{time.Minute}
				r.deploy(r.process(r.reaction(0, "Billed")))
				def := r.reg.eventDef("Billed")
				upcast := func(data []byte) ([]byte, error) {
					if data[0] != '{' || is.onlyPG {
						return nil, errors.New("an object was expected")
					}
					return data, nil
				}
				def.SchemaVersion, def.Upcasts = 2, map[int]UpcastFunc{1: upcast}
				if err := r.bus.handler(t.Context(), &Envelope{Service: "billing", Namespace: "ns", AggregateID: uuid.NewString(), GlobalSeq: 7, Type: "Billed", SchemaVersion: 1,
					Data: json.RawMessage(is.data)}); err != nil {
					t.Fatal(err)
				}
				letter := r.letters(1)[0]
				if n := countResource(t, r.Client, `SELECT count(*) FROM loom_dead_letters WHERE redrive_at IS NOT NULL`); n != 1 {
					t.Fatal("the ladder does not take the letter")
				}

				// openEnvelope and decode of v0.223.0, for an event without @pii fields
				var parked struct {
					Event
					Data json.RawMessage `json:"data"`
				}
				if err := json.Unmarshal(letter.Envelope, &parked); err != nil {
					t.Fatal(err)
				}
				if parked.Type != "Billed" || parked.Service != "billing" || parked.GlobalSeq != 7 || parked.SchemaVersion != 1 {
					t.Errorf("v0.223.0 reads %+v", parked.Event)
				}
				if !is.onlyPG || store.Postgres() {
					if string(parked.Data) != "null" {
						t.Fatalf("v0.223.0 reads the data %q in %s", parked.Data, letter.Envelope)
					}
				}
				if _, err := upcast(parked.Data); err == nil {
					t.Error("v0.223.0 upcasts it")
				}

				if err := r.RedriveDeadLetter(t.Context(), letter.ID); err == nil || (!is.onlyPG || store.Postgres()) && !strings.Contains(err.Error(), is.refused) {
					t.Errorf("the redrive answers %v", err)
				}
				r.ran()
				r.letters(1)
			})
		}
	})
}
