package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// eventTypes are the types of the events in the letters.
func eventTypes(letters []DeadLetter) (types []string) {
	for _, l := range letters {
		types = append(types, envelopeType(l.Envelope))
	}
	return types
}

// TestAHeldRetryKeepsItsOwnRecord: a delivery that is held is a dead letter of its own, also if another event with the same
// service and number has one. An event has one letter all the same.
func TestAHeldRetryKeepsItsOwnRecord(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := func(t *testing.T) *deliveryRig {
			r := newDeliveryRig(t, store)
			r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
			r.deployBoth(r.process(r.reaction(0, "Paid", "Billed", "Voided")))
			return r
		}
		// heldRetry fires the one retry on a build that does not know its event.
		heldRetry := func(t *testing.T, r *deliveryRig, typ string, want ...string) {
			t.Helper()
			oneRetry(t, r.Client, RetryFilter{})
			other := r.without(typ, r.process(r.reaction(0, "Paid")))
			r.clock.Jump(time.Hour)
			n, err := (&replayRun{c: other}).fireTimer(t.Context())
			r.ok(err)
			if left := r.count("loom_timers"); n != 1 || left != 0 {
				t.Fatalf("fired %d, %d left", n, left)
			}
			r.ran()
			if got := eventTypes(r.letters(len(want))); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("letters of %v, want %v", got, want)
			}
		}

		t.Run("beside the letter of the log's event with that number", func(t *testing.T) {
			r := start(t)
			seq := r.pay()
			r.say = persistent
			r.step("Paid@0")
			r.say = notYet
			r.ok(r.deliverFrom("shop", seq, "Billed"))
			r.ran("Billed@0")
			heldRetry(t, r, "Billed", "Paid", "Billed")
			// Each of the two runs, once.
			r.say = nil
			r.deployBoth(r.process(r.reaction(0, "Paid", "Billed")))
			for _, l := range r.letters(2) {
				r.ok(r.RedriveDeadLetter(t.Context(), l.ID))
			}
			r.ran("Paid@0", "Billed@0")
			r.letters(0)
		})

		t.Run("beside the letter of another publisher's event with the same name and number", func(t *testing.T) {
			r := start(t)
			r.say = persistent
			r.ok(r.deliver(7, "Billed"))
			r.say = notYet
			r.ok(r.deliver(7, "Voided"))
			r.ran("Billed@0", "Voided@0")
			heldRetry(t, r, "Voided", "Billed", "Voided")
			r.say = nil
			r.deployBoth(r.process(r.reaction(0, "Paid", "Billed", "Voided")))
			for _, l := range r.letters(2) {
				r.ok(r.RedriveDeadLetter(t.Context(), l.ID))
			}
			r.ran("Billed@0", "Voided@0")
			r.letters(0)
		})

		t.Run("but not beside its own letter", func(t *testing.T) {
			r := start(t)
			r.say = persistent
			r.ok(r.deliver(7, "Billed"))
			r.say = notYet
			r.ok(r.deliver(7, "Billed"))
			r.ran("Billed@0", "Billed@0")
			heldRetry(t, r, "Billed", "Billed")
		})

		// Not a retry, but the leader that comes to what the one before had begun.
		t.Run("of the log, beside the letter of the bus's event with that number", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deployBoth(r.process(r.reaction(1, "Paid", "Billed")))
			seq := r.pay()
			r.say = persistent
			r.ok(r.deliverFrom("shop", seq, "Billed"))
			r.ran("Billed@1")
			r.say = killed
			r.stepDies("Paid@1")
			r.say = nil
			r.deploy(r.process(r.reaction(1, "Closed")))
			r.step()
			r.closes()
			r.step("Closed@1")
			r.passed(seq)
			if got := eventTypes(r.letters(2)); fmt.Sprint(got) != "[Billed Paid]" {
				t.Fatalf("letters of %v", got)
			}
		})

		// The log keeps microseconds, and an envelope that was made before it can say more.
		for _, how := range []string{"a leader", "a retry"} {
			t.Run("of the log, held by "+how+", but not beside its own letter with a longer time", func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
				r.deployBoth(r.process(r.reaction(1, "Paid")))
				seq := r.pay()
				if how == "a leader" {
					r.say = killed
					r.stepDies("Paid@1")
				} else {
					r.say = notYet
					r.step("Paid@1")
				}
				r.say = nil
				evt, err := r.loggedEvent(t.Context(), delivery{process: "notify", service: "shop", seq: seq})
				r.ok(err)
				evt.At = evt.At.Add(789)
				r.ok(r.park(t.Context(), "process:notify", evt, errClosed))
				r.deploy(r.process(r.reaction(1, "Closed")))
				if how == "a retry" {
					r.fires(time.Hour)
				}
				r.closes()
				r.step("Closed@1")
				r.passed(seq)
				if r.dismisses(r.Client, r.letters(1)[0].ID).Handled {
					t.Error("its letter was taken for one of an event from the bus")
				}
				if n := r.count("loom_timers"); n != 0 {
					t.Errorf("%d retries are left", n)
				}
			})
		}
	})
}

// respelled are spellings of a member's name that Go takes for it.
var respelled = map[string]func(name string) string{
	"a long s":    func(name string) string { return strings.ReplaceAll(name, "s", "\u017f") },
	"capitals":    strings.ToUpper,
	"one capital": func(name string) string { return strings.ToUpper(name[:1]) + name[1:] },
	"a Kelvin":    func(name string) string { return strings.ReplaceAll(name, "k", "\u212a") },
}

// The event of a retry can have the names of its members as Go reads them, and not as Loom writes them. Its letter has those of Loom, since the statements look for them:
// so it is known for its own event, and for its own delivery at its own version.
func TestTheLetterOfARetryHasTheNamesThatLoomWrites(t *testing.T) {
	names := []string{"namespace", "service", "delivery_version", "unkept"} // the last one alone has a k
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, how := range []string{"a long s", "capitals", "a Kelvin"} {
			spell := respelled[how]
			for _, of := range append(names, "all") {
				if of != "all" && spell(of) == of {
					continue
				}
				change := func(evt map[string]any) {
					for _, name := range slices.Collect(maps.Keys(evt)) {
						if to := spell(name); to != name && (of == name || of == "all") {
							evt[to] = evt[name]
							delete(evt, name)
						}
					}
				}
				// holds arms a retry of the bus's event, and fires it where no reaction fits it.
				holds := func(t *testing.T, r *deliveryRig, letters int, more func(evt map[string]any)) {
					t.Helper()
					r.deployBoth(r.process(r.reaction(1, "Paid", "Voided")))
					r.say = notYet
					r.ok(r.deliver(7, "Voided"))
					r.ran("Voided@1")
					r.say = nil
					r.rewrites(func(_, evt map[string]any) {
						evt["delivery_version"] = 2 // the letter says another one
						more(evt)
						change(evt)
					})
					r.deploy(r.process(r.reaction(2, "Paid", "Voided")))
					r.fires(2 * time.Minute)
					for _, l := range r.letters(letters) {
						if l.Runner != "process:notify" || storedLetterKey(l.Envelope) != "billing:7" || storedMember(l.Envelope, "delivery_version") != "1" {
							t.Errorf("the letter of %s: %s", l.Runner, l.Envelope)
						}
						if _, once := memberNames(l.Envelope); !once {
							t.Errorf("a member comes twice: %s", l.Envelope)
						}
					}
				}
				asItIs := func(map[string]any) {}
				run := func(name string, f func(t *testing.T, r *deliveryRig)) {
					t.Run(fmt.Sprintf("%s, %s in %s", name, how, of), func(t *testing.T) {
						t.Parallel()
						r := newDeliveryRig(t, store)
						r.retry = busPolicy
						f(t, r)
					})
				}
				run("it is redriven at its version", func(t *testing.T, r *deliveryRig) {
					holds(t, r, 1, asItIs)
					r.deploy(r.process(r.reaction(2, "Paid", "Voided"), r.reaction(1, "Paid", "Voided")))
					r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
					r.ran("Voided@1")
					r.letters(0)
					r.open()
				})
				run("it is dismissed", func(t *testing.T, r *deliveryRig) {
					holds(t, r, 1, asItIs)
					if out := r.dismisses(r.Client, r.letters(1)[0].ID); !out.Handled {
						t.Error("the dismissal does not count as one of the delivery")
					}
					r.open()
					r.deployBoth(r.process(r.reaction(2, "Paid", "Voided")))
					r.ok(r.deliver(7, "Voided"))
					r.ran()
				})
				run("another event is held beside it", func(t *testing.T, r *deliveryRig) {
					holds(t, r, 1, asItIs)
					holds(t, r, 2, func(evt map[string]any) { evt["namespace"] = "" })
				})
				run("the same event is held beside it, since that letter cannot be redriven", func(t *testing.T, r *deliveryRig) {
					holds(t, r, 1, func(evt map[string]any) { evt["unkept"] = "its data" })
					holds(t, r, 2, asItIs)
				})
				run("it cannot be decoded, and a leader finds its letter", func(t *testing.T, r *deliveryRig) {
					r.deployBoth(r.process(r.reaction(1, "Paid", "Voided")))
					seq := r.pay()
					r.say = notYet
					r.step("Paid@1")
					r.rewrites(func(_, evt map[string]any) { evt["data"] = "none"; change(evt) })
					r.fires(2 * time.Minute)
					key := fmt.Sprintf("notify/shop:%d", seq)
					parked, err := r.parkedDeliveries(t.Context(), map[string]bool{key: true})
					if l := r.letters(1)[0]; err != nil || l.Runner != "retry" || !parked[key] {
						t.Errorf("a leader finds %v, %v; the letter of %s: %s", parked, err, l.Runner, l.Envelope)
					}
				})
			}
		}
	})
}

// The names change and the values do not, and no two members become one: if a name comes in two spellings the retry is refused, and its event stays as it is.
func TestNamesAreRestoredAndNoTwoMembersJoined(t *testing.T) {
	evt := map[string]string{"service": `"a<b>\u00e9&"`, "global_seq": "7", "namespace": `"ns"`, "aggregate_type": `"Bill"`, "aggregate_id": `"6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a"`, "version": "1",
		"type": `"Paid"`, "schema_version": "1", "at": `"2026-12-01T10:00:00.123456789Z"`, "meta": `{"Actor":"ada"}`, "data": `{"N":1e400,"Service":"x","service":9007199254740993}`, "command": `"Pay"`,
		"no_data": "true", "unkept": `"its data"`, "unkept_event": `"x"`, "delivery_version": "2", "sealed_at": `"2026-12-01T10:00:00Z"`, "sealed_seq": "7"}
	for _, name := range envelopeNames {
		if evt[name] == "" {
			t.Errorf("the event has no %s", name)
		}
	}
	text := func(change func(name string) string, more string) []byte {
		var members []string
		for name, value := range evt {
			members = append(members, strconv.Quote(change(name))+":"+value)
		}
		return []byte(`{` + strings.Join(members, ",") + `,"Else":[1]` + more + `}`)
	}
	for how, spell := range respelled {
		got := map[string]json.RawMessage{}
		if err := json.Unmarshal(namedAsWritten(text(spell, "")), &got); err != nil || len(got) != len(evt)+1 || string(got["Else"]) != "[1]" {
			t.Fatalf("%s: %d members, %v", how, len(got), err)
		}
		for name, value := range evt {
			var is, want bytes.Buffer
			if err := errors.Join(json.Compact(&is, got[name]), json.Compact(&want, []byte(value))); err != nil {
				t.Fatalf("%s: %s: %v", how, name, err)
			}
			json.HTMLEscape(&want, bytes.Clone(want.Next(want.Len())))
			if is.String() != want.String() {
				t.Errorf("%s: %s is %s, want %s", how, name, &is, &want)
			}
		}
		if marked := markDelivery(text(spell, ""), 3); storedMember(marked, "delivery_version") != "3" {
			t.Errorf("%s: a letter that is moved to version 3 says %s", how, marked)
		} else if _, once := memberNames(marked); !once {
			t.Errorf("%s: a letter that is moved has a member twice: %s", how, marked)
		}
		for name, value := range evt {
			if spell(name) == name {
				continue
			}
			twice := text(func(name string) string { return name }, `,`+strconv.Quote(spell(name))+`:`+value)
			if out := namedAsWritten(twice); !bytes.Equal(out, twice) {
				t.Errorf("%s: two of %s become %s", how, name, out)
			}
			record := fmt.Appendf(nil, `{"process":"notify","event":%s}`, twice)
			if _, _, err := decodeRetry(record); err == nil || storedRetryDelivery("loom:retry:process:notify/a<b>\u00e9&:7", record) != nil {
				t.Errorf("%s: a retry with two of %s is taken: %v", how, name, err)
			}
		}
	}
}

// TestEveryMemberTellsTwoEventsApart: two events from the bus have one source and one number, and differ in one member of their envelopes. If it is one that says which event it is, each
// has a letter, a turn and a receipt of its own. All members of an envelope are here, so that a new one cannot be forgotten.
func TestEveryMemberTellsTwoEventsApart(t *testing.T) {
	id := uuid.MustParse("6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a")
	event := func(change func(*Envelope)) Envelope {
		env := Envelope{Namespace: "ns", AggregateType: "Bill", AggregateID: id.String(), Version: 3, Type: "Billed", SchemaVersion: 1,
			At: "2026-12-01T10:00:00.123456100Z", Meta: Metadata{Actor: "ada"}, Data: json.RawMessage(`{}`)}
		change(&env)
		return env
	}
	rows := []struct {
		member, how string
		change      func(*Envelope)
		one         bool // it is the same event all the same
	}{
		{"type", "", func(e *Envelope) { e.Type = "Voided" }, false},
		{"namespace", "", func(e *Envelope) { e.Namespace = "other" }, false},
		{"namespace", "none", func(e *Envelope) { e.Namespace = "" }, false},
		{"aggregate_type", "", func(e *Envelope) { e.AggregateType = "Order" }, false},
		{"aggregate_type", "none", func(e *Envelope) { e.AggregateType = "" }, false},
		{"aggregate_id", "", func(e *Envelope) { e.AggregateID = "7" + e.AggregateID[1:] }, false},
		{"aggregate_id", "in capitals", func(e *Envelope) { e.AggregateID = strings.ToUpper(e.AggregateID) }, true},
		{"version", "", func(e *Envelope) { e.Version++ }, false},
		{"version", "none", func(e *Envelope) { e.Version = 0 }, false},
		{"at", "in the same microsecond", func(e *Envelope) { e.At = "2026-12-01T10:00:00.123456900Z" }, false},
		{"at", "a second later", func(e *Envelope) { e.At = "2026-12-01T10:00:01.123456100Z" }, false},
		{"at", "in another time zone", func(e *Envelope) { e.At = "2026-12-01T12:00:00.123456100+02:00" }, true},
		{"meta", "", func(e *Envelope) { e.Meta.Actor = "bob" }, true},
		{"trace", "", func(e *Envelope) { e.Trace = map[string]string{"traceparent": "x"} }, true},
		{"data", "", func(e *Envelope) { e.Data = json.RawMessage(`{"n":2}`) }, true},
	}
	says, tried := map[string]bool{}, map[string]bool{"service": true, "global_seq": true, // they are what the two events share
		"schema_version": true} // a letter has that of the build that wrote it
	for _, row := range rows {
		tried[row.member] = true
		says[row.member] = says[row.member] || !row.one
	}
	names := func(typ reflect.Type) (names []string) {
		for i := range typ.NumField() {
			name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			names = append(names, name)
		}
		return names
	}
	for _, name := range names(reflect.TypeFor[Envelope]()) {
		if !tried[name] {
			t.Errorf("does %q say which event an envelope has? Say so here, and in eventMembers", name)
		}
	}
	for _, name := range names(reflect.TypeFor[eventMembers]()) {
		if !says[name] {
			t.Errorf("%q is compared, and no row changes it", name)
		}
	}

	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, source := range []string{"billing", "shop"} { // another service, and one that says it is the receiver
			t.Run(source, func(t *testing.T) {
				t.Parallel()
				r, seq := newDeliveryRig(t, store), int64(100)
				r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
				both := r.process(r.reaction(0, "Billed", "Voided"))
				deploy := func(p *ReactorDef) { // for all rows, since a build ends with the test that deploys it
					row := r.t
					r.t = t
					r.deployBoth(p)
					r.t = row
				}
				deploy(both)
				for _, row := range rows {
					ok := t.Run(strings.TrimSpace(row.member+" "+row.how), func(t *testing.T) {
						r.t = t
						brings := func(change func(*Envelope)) {
							t.Helper()
							env := event(change)
							env.Service, env.GlobalSeq = source, seq
							r.ok(r.bus.handler(t.Context(), &env))
						}
						first := func(*Envelope) {}
						other := event(row.change).Type + "@0"

						// A retry of the other is held beside the letter of the first.
						seq++
						r.say = persistent
						brings(first)
						r.say = notYet
						brings(row.change)
						r.runs, r.say = nil, nil
						deploy(r.process(r.reaction(0, "Paid")))
						r.fires(2 * time.Minute)
						want := []string{"Billed@0", other}
						if row.one {
							want = want[:1]
						}
						letters := r.letters(len(want))
						deploy(both)
						for _, l := range letters {
							r.ok(r.RedriveDeadLetter(t.Context(), l.ID))
						}
						r.ran(want...)
						r.letters(0)

						// The first is settled, and the other dismissed. Then nothing is left of either.
						for _, dismissed := range []bool{false, true} {
							seq++
							r.say = persistent
							for _, change := range []func(*Envelope){first, row.change, first, row.change} {
								brings(change)
							}
							r.runs, r.say = nil, nil
							l := r.letters(4)
							r.ok(r.RedriveDeadLetter(t.Context(), l[0].ID))
							r.ran("Billed@0")
							if dismissed {
								r.dismisses(r.Client, l[1].ID)
							} else {
								r.ok(r.RedriveDeadLetter(t.Context(), l[1].ID))
								r.ran(want[1:]...)
							}
							r.ok(r.RedriveDeadLetter(t.Context(), l[2].ID))
							r.ok(r.RedriveDeadLetter(t.Context(), l[3].ID))
							r.ran()
							r.letters(0)
						}
						r.open()
					})
					if r.t = t; !ok {
						t.FailNow() // what it left would be in the way of the next
					}
				}
			})
		}

		// The log has the same members, and says of a letter whose envelope names this service which of the two it is.
		t.Run("the event of the log", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deployBoth(r.process(r.reaction(1, "Paid", "Billed", "Voided")))
			for _, row := range rows {
				env := event(row.change)
				env.Service = "shop"
				at, err := time.Parse(time.RFC3339Nano, event(func(*Envelope) {}).At)
				r.ok(err)
				_, err = r.db.Exec(t.Context(), `DELETE FROM loom_events WHERE service='shop'`)
				r.ok(err)
				r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, at, data) VALUES ('shop','ns','Bill',$1,3,'Billed',$2,'{}') RETURNING global_seq`,
					id, at.Truncate(time.Microsecond)).Scan(&env.GlobalSeq))
				raw, err := json.Marshal(env)
				r.ok(err)
				var letter int64
				r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop','process:notify',$1,'x',3) RETURNING id`, raw).Scan(&letter))
				one := row.one || row.how == "in the same microsecond" // the log does not keep more
				key := fmt.Sprintf("shop:%d", env.GlobalSeq)
				parked, err := r.parkedDeliveries(t.Context(), map[string]bool{"notify/" + key: true})
				r.ok(err)
				if parked["notify/"+key] != one {
					t.Errorf("%s %s: a new leader takes the letter for one of the log's event: %v", row.member, row.how, !one)
				}
				if out := r.dismisses(r.Client, letter); out.Handled == one {
					t.Errorf("%s %s: a dismissal takes the letter for one of the bus's event: %v", row.member, row.how, one)
				}
			}
		})
	})
}

// TestAReceiptEndsOnlyItsOwnEvent: two events from the bus can have one source and one number. What settles or dismisses one of them
// ends no dead letter and no retry of the other, and still ends those of its own.
func TestAReceiptEndsOnlyItsOwnEvent(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, source := range []string{"billing", "shop"} { // another service, and one that says it is the receiver
			// start leaves two letters of Billed and, unless other is false, one of Voided, which has the same number.
			start := func(t *testing.T, other bool) (r *deliveryRig, billed, again, voided int64) {
				r = newDeliveryRig(t, store)
				r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
				r.deployBoth(r.process(r.reaction(0, "Billed", "Voided")))
				r.say = persistent
				n := 2
				r.ok(r.deliverFrom(source, 7, "Billed"))
				r.ok(r.deliverFrom(source, 7, "Billed"))
				if other {
					n++
					r.ok(r.deliverFrom(source, 7, "Voided"))
				}
				r.runs, r.say = nil, nil
				l := r.letters(n)
				return r, l[0].ID, l[1].ID, l[n-1].ID
			}
			// ends checks that both letters of Billed are still redriven as one delivery.
			ends := func(t *testing.T, r *deliveryRig, billed, again int64) {
				t.Helper()
				r.ok(r.RedriveDeadLetter(t.Context(), billed))
				r.ran("Billed@0")
				r.ok(r.RedriveDeadLetter(t.Context(), again))
				r.ran()
				r.letters(0)
				r.open()
			}
			run := func(name string, f func(t *testing.T)) {
				t.Run(source+", "+name, func(t *testing.T) { t.Parallel(); f(t) })
			}

			run("a redrive settles the other", func(t *testing.T) {
				r, billed, again, voided := start(t, true)
				r.ok(r.RedriveDeadLetter(t.Context(), voided))
				r.ran("Voided@0")
				ends(t, r, billed, again)
			})
			run("the bus settles the other", func(t *testing.T) {
				r, billed, again, _ := start(t, false)
				r.ok(r.deliverFrom(source, 7, "Voided"))
				r.ran("Voided@0")
				ends(t, r, billed, again)
				r.ok(r.deliverFrom(source, 7, "Billed")) // which goes by the number
				r.ran()
			})
			run("the other is dismissed", func(t *testing.T) {
				r, billed, again, voided := start(t, true)
				r.dismisses(r.Client, voided)
				ends(t, r, billed, again)
			})
			run("it is dismissed after the other was settled", func(t *testing.T) {
				r, billed, again, voided := start(t, true)
				r.ok(r.RedriveDeadLetter(t.Context(), voided))
				r.ran("Voided@0")
				r.dismisses(r.Client, billed)
				r.ok(r.RedriveDeadLetter(t.Context(), again))
				r.ran()
				r.letters(0)
			})
			run("the receipts are compacted", func(t *testing.T) {
				r, billed, again, voided := start(t, true)
				r.ok(r.RedriveDeadLetter(t.Context(), voided))
				r.ran("Voided@0")
				if n, err := r.CompactDedup(t.Context(), "notify", source, 100); err != nil || n != 0 {
					t.Fatalf("compacted %d receipts that a letter names, %v", n, err)
				}
				ends(t, r, billed, again)
				want := int64(1)
				if source == "shop" {
					want = 0 // as in v0.223.0 a redrive leaves none with the number alone (writeReceiptOf)
				}
				if n, err := r.CompactDedup(t.Context(), "notify", source, 100); err != nil || n != want {
					t.Fatalf("compacted %d receipts, want %d, %v", n, want, err)
				}
			})
			run("the receipts are compacted while only a retry of it waits", func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
				r.deployBoth(r.process(r.reaction(0, "Billed", "Voided")))
				r.say = persistent
				r.ok(r.deliverFrom(source, 7, "Voided"))
				r.say = notYet
				r.ok(r.deliverFrom(source, 7, "Billed"))
				r.ran("Voided@0", "Billed@0")
				r.say = nil
				r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
				r.ran("Voided@0")
				if n, err := r.CompactDedup(t.Context(), "notify", source, 100); err != nil || n != 0 {
					t.Fatalf("compacted %d receipts that a retry names, %v", n, err)
				}
				r.fires(2*time.Minute, "Billed@0")
				r.open()
			})
			// v0.223.0 has no column for the key, and wrote it into the letter. That names nothing, since nothing is left there that says the same as the key
			// (storedRetryDelivery). So that letter keeps no receipt: it cannot be redriven, and its dismissal ends nothing.
			for how, raw := range map[string]string{"this release": `{}`, "v0.223.0": `{"retry_key":"` + retryTimerType + `:process:notify/` + source + `:7"}`} {
				run("the receipts are compacted while a letter of its unreadable retry is there, by "+how, func(t *testing.T) {
					r := newDeliveryRig(t, store)
					r.deployBoth(r.process(r.reaction(0, "Billed", "Voided")))
					r.ok(r.deliverFrom(source, 7, "Voided"))
					r.ran("Voided@0")
					var key any
					if how == "this release" {
						key = retryTimerType + ":process:notify/" + source + ":7"
					}
					_, err := r.db.Exec(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, retry_key) VALUES ('shop','retry',$1,'unreadable retry record: x',0,$2)`, raw, key)
					r.ok(err)
					before, after := int64(0), int64(1)
					if how == "v0.223.0" {
						before, after = 1, 0
					}
					if n, err := r.CompactDedup(t.Context(), "notify", source, 100); err != nil || n != before {
						t.Fatalf("compacted %d receipts while the letter is there, want %d, %v", n, before, err)
					}
					r.dismisses(r.Client, r.letters(1)[0].ID)
					if n, err := r.CompactDedup(t.Context(), "notify", source, 100); err != nil || n != after {
						t.Fatalf("compacted %d receipts, want %d, %v", n, after, err)
					}
				})
			}
			run("a retry of it waits", func(t *testing.T) {
				r, _, _, voided := start(t, true)
				r.say = notYet
				r.ok(r.deliverFrom(source, 7, "Billed"))
				r.ran("Billed@0")
				r.say = nil
				r.ok(r.RedriveDeadLetter(t.Context(), voided))
				r.ran("Voided@0")
				if n, err := r.CompactDedup(t.Context(), "notify", source, 100); err != nil || n != 0 {
					t.Fatalf("compacted %d receipts, %v", n, err)
				}
				r.fires(2*time.Minute, "Billed@0")
				for _, l := range r.letters(2) {
					r.ok(r.RedriveDeadLetter(t.Context(), l.ID))
				}
				r.ran()
				r.letters(0)
			})
			// The two attempts share a row then, and the first to end takes it along. The other goes on without.
			meanwhile := func(r *deliveryRig, voided int64, then func(ctx context.Context) error) {
				r.say = func(ctx context.Context, _ int, evt *Event) error {
					if evt.Type != "Billed" {
						return nil
					}
					r.mu.Lock()
					r.say = nil
					r.mu.Unlock()
					r.ok(r.RedriveDeadLetter(r.t.Context(), voided))
					return then(ctx)
				}
			}
			calls := func(ctx context.Context) error {
				return Do(ctx, "charge", func(context.Context) error { return nil })
			}
			run("both are redriven at once", func(t *testing.T) {
				r, billed, again, voided := start(t, true)
				meanwhile(r, voided, calls)
				r.ok(r.RedriveDeadLetter(t.Context(), billed))
				r.ran("Billed@0", "Voided@0")
				r.ok(r.RedriveDeadLetter(t.Context(), again))
				r.ran()
				r.letters(0)
				r.open()
			})
			run("the other is redriven while a retry of it runs", func(t *testing.T) {
				r, _, _, voided := start(t, true)
				r.say = notYet
				r.ok(r.deliverFrom(source, 7, "Billed"))
				r.ran("Billed@0")
				meanwhile(r, voided, calls)
				r.fires(2*time.Minute, "Billed@0", "Voided@0")
				if n := r.count("loom_timers"); n != 0 {
					t.Errorf("%d retries are left", n)
				}
				for _, l := range r.letters(2) {
					r.ok(r.RedriveDeadLetter(t.Context(), l.ID))
				}
				r.ran()
				r.open()
			})
			run("the other is redriven while a retry of it fails", func(t *testing.T) {
				r, _, _, voided := start(t, true)
				r.say = notYet
				r.ok(r.deliverFrom(source, 7, "Billed"))
				r.ran("Billed@0")
				meanwhile(r, voided, func(context.Context) error { return Persistent(errClosed) })
				r.fires(2*time.Minute, "Billed@0", "Voided@0")
				if got := eventTypes(r.letters(3)); fmt.Sprint(got) != "[Billed Billed Billed]" || r.count("loom_timers") != 0 {
					t.Errorf("letters of %v, %d retries", got, r.count("loom_timers"))
				}
			})
			// The build has no reaction to Billed any more, and finds that out just before another one settles Voided.
			run("the other is redriven while a retry of it is held", func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
				both := r.process(r.reaction(0, "Billed", "Voided"))
				r.deployBoth(both)
				r.say = persistent
				r.ok(r.deliverFrom(source, 7, "Voided"))
				r.say = notYet
				r.ok(r.deliverFrom(source, 7, "Billed"))
				r.fires(2*time.Minute, "Voided@0", "Billed@0", "Billed@0") // which leaves a row
				r.say = nil
				voided, other := r.letters(1)[0].ID, r.another(both)
				r.deployBoth(r.process(r.reaction(0, "Voided")))
				read := &afterRead{Storage: r.db, match: "SELECT (SELECT version FROM loom_delivery_versions", run: func() { r.ok(other.RedriveDeadLetter(t.Context(), voided)) }}
				r.through(read)
				r.fires(2*time.Minute, "Voided@0")
				if read.run != nil {
					t.Fatal("the store was not asked for the delivery")
				}
				l := r.letters(1)[0]
				if got := eventTypes([]DeadLetter{l}); got[0] != "Billed" || l.Failure == nil || l.Failure.Code != NoWorkflowHandler || r.count("loom_timers") != 0 {
					t.Fatalf("the letter is %s: %+v, and %d retries", l.Envelope, l.Failure, r.count("loom_timers"))
				}
				r.deployBoth(both)
				r.ok(r.RedriveDeadLetter(t.Context(), l.ID))
				r.ran("Billed@0")
				r.letters(0)
				r.open()
			})
			// v0.223.0 does not write which event a receipt is of, and a bit never says it. It ran each letter and each retry.
			for _, how := range []string{"a receipt", "a bit"} {
				received := func(r *deliveryRig) {
					if how == "a receipt" {
						r.ok(r.markProcessed(r.t.Context(), "notify", source+":7"))
						return
					}
					from, block, mask := receiptBit(source + ":7")
					_, err := r.db.Exec(r.t.Context(), `INSERT INTO loom_dedup_blocks (service, process, source, block, mask) VALUES ('shop','notify',$1,$2,$3)`, from, block, mask)
					r.ok(err)
				}
				run("the number has "+how+" that names no event", func(t *testing.T) {
					r, billed, again, _ := start(t, false)
					r.say = notYet
					r.ok(r.deliverFrom(source, 7, "Billed"))
					r.ran("Billed@0")
					r.say = nil
					received(r)
					r.fires(2*time.Minute, "Billed@0")
					r.ok(r.RedriveDeadLetter(t.Context(), billed)) // the retry has settled it, and says so
					r.ok(r.RedriveDeadLetter(t.Context(), again))
					r.ran()
					r.letters(0)
					r.open()
				})
				run("a letter is redriven, and the number has "+how+" that names no event", func(t *testing.T) {
					r, billed, again, _ := start(t, false)
					received(r)
					ends(t, r, billed, again)
				})
			}
		}

	})
}

// TestALetterWithoutATimeEndsNoOther: a publisher that is no Loom need not say when its event was, or of which instance it is. Then
// nothing tells two events with one number apart for certain, and each letter and each retry has its own turn, as in v0.223.0.
func TestALetterWithoutATimeEndsNoOther(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		first, second := uuid.New().String(), uuid.New().String()
		for _, c := range []struct {
			name          string
			billed, other Envelope
		}{
			{"no time", Envelope{Type: "Billed", AggregateID: first}, Envelope{Type: "Voided", AggregateID: first}},
			{"no time, one type", Envelope{Type: "Billed", AggregateID: first}, Envelope{Type: "Billed", AggregateID: second}},
			{"no time and no instance", Envelope{Type: "Billed"}, Envelope{Type: "Voided"}},
			{"no time and no instance, one type", Envelope{Type: "Billed", Data: json.RawMessage(`{"n":1}`)}, Envelope{Type: "Billed", Data: json.RawMessage(`{"n":2}`)}},
			{"no instance, one type", Envelope{Type: "Billed", At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`{"n":1}`)}, Envelope{Type: "Billed", At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`{"n":2}`)}},
		} {
			for _, source := range []string{"billing", "shop"} {
				t.Run(c.name+", "+source, func(t *testing.T) {
					t.Parallel()
					// One store for all that follows. Each has a number of its own, and leaves nothing open.
					r, seq := newDeliveryRig(t, store), int64(0)
					r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
					r.deployBoth(r.process(r.reaction(0, "Billed", "Voided")))
					run := func(name string, f func(t *testing.T, r *deliveryRig, brings func(Envelope))) {
						seq++
						ok := t.Run(name, func(t *testing.T) {
							r.t = t
							f(t, r, func(env Envelope) {
								t.Helper()
								env.Service, env.GlobalSeq, env.SchemaVersion = source, seq, 1
								if env.Data == nil {
									env.Data = json.RawMessage(`{}`)
								}
								r.ok(r.bus.handler(t.Context(), &env))
							})
						})
						if r.t = t; !ok {
							t.FailNow() // what it left would be in the way of the next
						}
					}
					billed, other := c.billed.Type+"@0", c.other.Type+"@0"

					run("both are redriven", func(t *testing.T, r *deliveryRig, brings func(Envelope)) {
						r.say = persistent
						brings(c.billed)
						brings(c.other)
						r.runs, r.say = nil, nil
						l := r.letters(2)
						r.ok(r.RedriveDeadLetter(t.Context(), l[0].ID))
						r.ran(billed)
						r.ok(r.RedriveDeadLetter(t.Context(), l[1].ID))
						r.ran(other)
						r.letters(0)
						brings(c.billed) // the bus goes by the number
						brings(c.other)
						r.ran()
						r.open()
					})
					run("one is dismissed", func(t *testing.T, r *deliveryRig, brings func(Envelope)) {
						r.say = persistent
						brings(c.billed)
						brings(c.other)
						r.runs, r.say = nil, nil
						l := r.letters(2)
						r.dismisses(r.Client, l[0].ID)
						brings(c.billed)
						r.ran()
						r.ok(r.RedriveDeadLetter(t.Context(), l[1].ID))
						r.ran(other)
						r.letters(0)
						r.open()
					})
					run("both are dismissed", func(t *testing.T, r *deliveryRig, brings func(Envelope)) {
						r.say = persistent
						brings(c.billed)
						brings(c.other)
						r.runs = nil
						for _, l := range r.letters(2) {
							r.dismisses(r.Client, l.ID)
						}
						brings(c.other)
						r.ran()
						r.open()
					})
					run("a retry of one waits", func(t *testing.T, r *deliveryRig, brings func(Envelope)) {
						r.say = persistent
						brings(c.other)
						r.say = notYet
						brings(c.billed)
						r.runs, r.say = nil, nil
						r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
						r.ran(other)
						r.fires(2*time.Minute, billed)
						r.letters(0)
						r.open()
					})
					run("one is settled while the bus's attempt at the other fails", func(t *testing.T, r *deliveryRig, brings func(Envelope)) {
						r.say = persistent
						brings(c.other)
						r.runs = nil
						id := r.letters(1)[0].ID
						r.say = func(context.Context, int, *Event) error {
							r.mu.Lock()
							r.say = nil
							r.mu.Unlock()
							r.ok(r.RedriveDeadLetter(t.Context(), id))
							return Persistent(errClosed)
						}
						brings(c.billed)
						r.ran(billed, other)
						r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
						r.ran(billed)
						r.letters(0)
						r.open()
					})
					// The last one, since what it deploys ends with it.
					run("a retry of one is held", func(t *testing.T, r *deliveryRig, brings func(Envelope)) {
						r.say = persistent
						brings(c.other)
						r.say = notYet
						brings(c.billed)
						r.runs, r.say = nil, nil
						both := r.process(r.reaction(0, "Billed", "Voided"))
						r.deployBoth(r.process(r.reaction(0, "Paid")))
						r.fires(2 * time.Minute)
						l := r.letters(2)
						r.deployBoth(both)
						for _, l := range l {
							r.ok(r.RedriveDeadLetter(t.Context(), l.ID))
						}
						r.ran(other, billed)
						r.letters(0)
						r.open()
					})
				})
			}
		}
		// The price of that: two letters of one such event are two turns.
		t.Run("the same event twice", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deployBoth(r.process(r.reaction(0, "Billed", "Voided")))
			r.say = persistent
			for _, typ := range []string{"Voided", "Billed", "Billed", "Billed"} {
				r.ok(r.bus.handler(t.Context(), &Envelope{Service: "billing", GlobalSeq: 7, Type: typ, SchemaVersion: 1, Data: json.RawMessage(`{}`)}))
			}
			r.runs, r.say = nil, nil
			l := r.letters(4)
			r.ok(r.RedriveDeadLetter(t.Context(), l[0].ID))
			r.dismisses(r.Client, l[1].ID)
			r.ok(r.RedriveDeadLetter(t.Context(), l[2].ID))
			r.ok(r.RedriveDeadLetter(t.Context(), l[3].ID))
			r.ran("Voided@0", "Billed@0", "Billed@0")
			r.letters(0)
			r.open()
			if n := r.count("loom_dedup"); n != 2 {
				t.Errorf("%d receipts, want one for each event", n)
			}
		})
		t.Run("a dismissal ends the attempt that runs", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deployBoth(r.process(r.reaction(0, "Billed")))
			env := &Envelope{Service: "billing", GlobalSeq: 7, Type: "Billed", SchemaVersion: 1, Data: json.RawMessage(`{}`)}
			r.say = persistent
			r.ok(r.bus.handler(t.Context(), env))
			id := r.letters(1)[0].ID
			r.say = func(ctx context.Context, _ int, _ *Event) error {
				r.dismisses(r.Client, id)
				err := Do(ctx, "charge", func(context.Context) error { t.Error("it made its call"); return nil })
				if !errors.Is(err, ErrDeliveryLost) {
					t.Errorf("the call answered %v", err)
				}
				return err
			}
			r.ok(r.bus.handler(t.Context(), env))
			r.ran("Billed@0", "Billed@0")
			r.letters(0)
			r.open()
		})
	})
}

// TestAnAttemptOutlivesTheRowOfAnotherEvent: the bus brings an event, and the row that it finds is that of another one with its number, which
// is just being settled. It waits for that, and goes on without the row. SQLite has one writer at a time.
func TestAnAttemptOutlivesTheRowOfAnotherEvent(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			t.Skip("nothing can wait there for a row that goes")
		}
		for _, how := range []string{"it succeeds", "it fails", "it waits for a retry", "it dispatches"} {
			for _, of := range []struct {
				version int
				anew    bool // a redrive of the other event writes the row again, before this attempt looks why it has none
			}{{0, false}, {0, true}, {1, false}, {1, true}} {
				t.Run(fmt.Sprintf("%s, version %d, written anew %v", how, of.version, of.anew), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
					r.deployBoth(r.process(r.reaction(of.version, "Billed")))
					ran := fmt.Sprintf("Billed@%d", of.version)
					var anew *rowAnew
					if of.anew {
						anew = &rowAnew{Storage: r.db}
						anew.write = func() bool {
							tag, err := anew.Storage.Exec(t.Context(), writesRowAnew, "shop", 1)
							r.ok(err)
							return tag.RowsAffected() > 0
						}
						r.through(anew)
					}
					ctx := t.Context()
					other := r.another(r.process(r.reaction(1, "Voided")))
					settles := make(chan Tx, 1)
					r.say = func(own context.Context, n int, _ *Event) error {
						r.mu.Lock()
						r.say = nil
						r.mu.Unlock()
						_, a, err := other.beginDelivery(ctx, other.reg.Processes[0], delivery{process: "notify", service: "billing", seq: 7, event: "that of Voided"}, "Voided", 1, nil)
						r.ok(err)
						tx, err := other.db.Begin(ctx)
						r.ok(err)
						r.ok(a.settle(ctx, tx))
						settles <- tx
						switch how {
						case "it fails":
							return Persistent(errClosed)
						case "it waits for a retry":
							return NotYet("the bank is closed")
						case "it dispatches":
							return r.Dispatch(own, WithKey(CancelTimer(&recordClose{CommandBase{Namespace: "acts", AggregateID: uuid.New()}}), "none"))
						}
						return nil
					}
					delivered := make(chan error, 1)
					go func() { delivered <- r.deliver(7, "Billed") }()
					tx := within(t, settles)
					var pid int
					r.ok(tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid))
					waitUntil(t, "it waits for the settlement", 10*time.Second, func() (waits bool) {
						r.ok(other.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1::int = ANY(pg_blocking_pids(pid)))`, pid).Scan(&waits))
						return waits
					})
					r.ok(tx.Commit(ctx))
					r.ok(within(t, delivered))
					if of.anew && !anew.wrote.Load() {
						t.Fatal("the row was not written anew")
					}
					switch how {
					case "it succeeds":
						r.ran(ran)
					case "it fails":
						r.ran(ran)
						r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
						r.ran(ran)
					case "it waits for a retry":
						r.ran(ran)
						r.fires(2*time.Minute, ran)
					case "it dispatches": // if it is told to try again, it does
						r.mu.Lock()
						n := len(r.runs)
						r.mu.Unlock()
						if n == 0 || n > 2 {
							t.Errorf("it ran %d times", n)
						}
						r.runs = nil
					}
					r.ok(r.dropDeliveryNow(ctx, delivery{process: "notify", service: "billing", seq: 7})) // as the end of that redrive does
					r.letters(0)
					if n := r.count("loom_dedup"); n != 2 {
						t.Errorf("%d receipts, want one for each event", n)
					}
					r.open()
				})
			}
		}
	})
}

// rowAnew has the row of a delivery written again right after the first statement that found it gone.
type rowAnew struct {
	Storage
	write func() bool
	wrote atomic.Bool
}

func (s *rowAnew) after(sql string) {
	if strings.Contains(sql, "loom_delivery_versions") && !s.wrote.Load() && s.write() {
		s.wrote.Store(true)
	}
}

func (s *rowAnew) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return rowAnewTx{tx, s}, err
}

func (s *rowAnew) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	defer s.after(sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *rowAnew) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	return scanThen{s.Storage.QueryRow(ctx, sql, args...), func() { s.after(sql) }}
}

type rowAnewTx struct {
	Tx
	s *rowAnew
}

func (tx rowAnewTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	defer tx.s.after(sql)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx rowAnewTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	return scanThen{tx.Tx.QueryRow(ctx, sql, args...), func() { tx.s.after(sql) }}
}

// TestAReceiptThatNamesNoEventEndsNoAttempt: while the bus's attempt at an event runs, its number gets a receipt that does not say which event it is of. That proves nothing about this one:
// the attempt goes on, and what it leaves is there, as in v0.223.0. What the bus brings after that is a duplicate, as there.
func TestAReceiptThatNamesNoEventEndsNoAttempt(t *testing.T) {
	// How the receipt comes, and whether that runs the reaction to Voided.
	receipts := map[string]struct {
		comes func(r *deliveryRig, source string)
		runs  bool
	}{
		"compacted to a bit": {func(r *deliveryRig, source string) {
			r.ok(r.deliverFrom(source, 7, "Voided"))
			if n, err := r.CompactDedup(r.t.Context(), "notify", source, 100); err != nil || n != 1 {
				r.t.Errorf("compacted %d receipts, want 1, %v", n, err)
			}
		}, true},
		"of v0.223.0": {func(r *deliveryRig, source string) {
			r.ok(r.markProcessed(r.t.Context(), "notify", source+":7")) // the statement of v0.223.0
		}, false},
		"of a dismissed letter without a type": {func(r *deliveryRig, source string) {
			var id int64
			r.ok(r.db.QueryRow(r.t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop','process:notify',$1,'x',3) RETURNING id`,
				fmt.Appendf(nil, `{"service":%q,"global_seq":7}`, source)).Scan(&id))
			r.dismisses(r.Client, id)
			want := 1
			if source == "shop" {
				want = 0 // see writeReceiptOf
			}
			if n := r.count("loom_dedup", "AND event IS NULL"); n != want {
				r.t.Errorf("%d receipts name no event, want %d", n, want)
			}
		}, false},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, source := range []string{"billing", "shop"} {
			for _, version := range []int{0, 1} {
				for receipt, left := range receipts {
					for ends, reacts := range map[string]func(ctx context.Context, r *deliveryRig) error{
						"it calls": func(ctx context.Context, _ *deliveryRig) error {
							return Do(ctx, "charge", func(context.Context) error { return nil })
						},
						"it succeeds":   func(context.Context, *deliveryRig) error { return nil },
						"it fails":      func(context.Context, *deliveryRig) error { return Persistent(errClosed) },
						"it is retried": func(context.Context, *deliveryRig) error { return NotYet("the bank is closed") },
						"it dispatches": func(ctx context.Context, r *deliveryRig) error {
							return r.Dispatch(ctx, WithKey(CancelTimer(&recordClose{CommandBase{Namespace: "acts", AggregateID: uuid.New()}}), "none"))
						},
					} {
						t.Run(fmt.Sprintf("%s, %s, version %d, %s", receipt, source, version, ends), func(t *testing.T) {
							t.Parallel()
							r := newDeliveryRig(t, store)
							r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
							r.deployBoth(r.process(r.reaction(version, "Billed", "Voided")))
							var answered error
							r.say = func(ctx context.Context, _ int, evt *Event) error {
								if evt.Type == "Voided" {
									return nil
								}
								r.mu.Lock()
								r.say = nil
								r.mu.Unlock()
								left.comes(r, source)
								answered = reacts(ctx, r)
								return answered
							}
							r.ok(r.deliverFrom(source, 7, "Billed"))
							billed := fmt.Sprintf("Billed@%d", version)
							if left.runs {
								r.ran(billed, fmt.Sprintf("Voided@%d", version))
							} else {
								r.ran(billed)
							}
							switch ends {
							case "it fails":
								r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
								r.ran(billed)
							case "it is retried":
								r.fires(2*time.Minute, billed)
							default:
								r.ok(answered)
							}
							r.letters(0)
							if n := r.count("loom_dedup", "AND event IS NOT NULL"); n != 1 {
								t.Errorf("%d receipts say of which event they are, want that of Billed", n)
							}
							r.ok(r.deliverFrom(source, 7, "Billed")) // the bus goes by the number
							r.ran()
							r.letters(0)
							r.open()
						})
					}
				}
			}
		}
	})
}

// TestAnEventThatCannotBeDecodedIsParkedWhateverHasItsNumber: v0.223.0 parks an event from the bus that it cannot decode before it asks for a receipt. So only the receipt
// of that very event, as its dismissal leaves, keeps it from a dead letter, also if the letter could not hold all of the event.
func TestAnEventThatCannotBeDecodedIsParkedWhateverHasItsNumber(t *testing.T) {
	shapes := map[string]func(env *Envelope){
		"whole":                 func(*Envelope) {},
		"with an ID of its own": func(env *Envelope) { env.AggregateID = "bill 7" },
		"without a time":        func(env *Envelope) { env.At = "yesterday" },
		"with a zero byte":      func(env *Envelope) { env.Namespace = "n\x00s" }, // PostgreSQL refuses it in a letter
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// The limit of that: a bit does not say which event was dismissed.
		t.Run("again after its receipt was compacted", func(t *testing.T) {
			t.Parallel()
			r := newDeliveryRig(t, store)
			r.deployBoth(r.process(r.reaction(1, "Billed", "Voided")))
			env := &Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.New().String(), Version: 1, GlobalSeq: 7,
				Type: "Billed", SchemaVersion: 1, At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`"no object"`)}
			r.ok(r.bus.handler(t.Context(), env))
			r.dismisses(r.Client, r.letters(1)[0].ID)
			// The receipt of a dismissal stays, until something with the number is settled.
			if n, err := r.CompactDedup(t.Context(), "notify", "billing", 100); err != nil || n != 0 {
				t.Fatalf("compacted %d receipts, want 0, %v", n, err)
			}
			r.ok(r.bus.handler(t.Context(), env))
			r.letters(0)
			r.ok(r.deliver(7, "Voided"))
			r.ran("Voided@1")
			if n, err := r.CompactDedup(t.Context(), "notify", "billing", 100); err != nil || n != 1 {
				t.Fatalf("compacted %d receipts, want 1, %v", n, err)
			}
			r.ok(r.bus.handler(t.Context(), env))
			r.dismisses(r.Client, r.letters(1)[0].ID)
			r.ran()
			r.open()
		})
		for _, source := range []string{"billing", "shop"} {
			for _, version := range []int{0, 1} {
				for receipt, comes := range map[string]func(r *deliveryRig){
					"none":             func(*deliveryRig) {},
					"of v0.223.0":      func(r *deliveryRig) { r.ok(r.markProcessed(r.t.Context(), "notify", source+":7")) },
					"of another event": func(r *deliveryRig) { r.ok(r.deliverFrom(source, 7, "Voided")) },
					"compacted to a bit": func(r *deliveryRig) {
						r.ok(r.deliverFrom(source, 7, "Voided"))
						if n, err := r.CompactDedup(r.t.Context(), "notify", source, 100); err != nil || n != 1 {
							r.t.Fatalf("compacted %d receipts, want 1, %v", n, err)
						}
					},
				} {
					for shape, change := range shapes {
						t.Run(fmt.Sprintf("%s, receipt %s, %s, version %d", shape, receipt, source, version), func(t *testing.T) {
							t.Parallel()
							r := newDeliveryRig(t, store)
							r.deployBoth(r.process(r.reaction(version, "Billed", "Voided")))
							comes(r)
							r.runs = nil
							env := &Envelope{Service: source, Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.New().String(), Version: 1, GlobalSeq: 7,
								Type: "Billed", SchemaVersion: 1, At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`"no object"`)}
							change(env)
							r.ok(r.bus.handler(t.Context(), env))
							r.dismisses(r.Client, r.letters(1)[0].ID)
							r.ok(r.bus.handler(t.Context(), env))
							r.letters(0)
							r.ran()
							r.open()
						})
					}
				}
			}
		}
	})
}

// TestAnUndecodableEventIsParkedBesideOneThatIsAlmostTheSame: a letter has no place for an aggregate ID that is no UUID or a time that is none, and not for all that PostgreSQL refuses.
// Two events that differ in just that, or, without an ID or a time, in their data alone, are two all the same: the dismissal of one keeps the other neither from its dead letter nor from its turn.
func TestAnUndecodableEventIsParkedBesideOneThatIsAlmostTheSame(t *testing.T) {
	pairs := map[string][2]func(*Envelope){
		"IDs that are no UUID":    {func(e *Envelope) { e.AggregateID = "bill-17" }, func(e *Envelope) { e.AggregateID = "bill-18" }},
		"IDs in other letters":    {func(e *Envelope) { e.AggregateID = "bill-a" }, func(e *Envelope) { e.AggregateID = "bill-A" }},
		"an ID of zeros, or none": {func(e *Envelope) { e.AggregateID = "" }, func(e *Envelope) { e.AggregateID = uuid.Nil.String() }},
		"times that are none":     {func(e *Envelope) { e.At = "yesterday" }, func(e *Envelope) { e.At = "today" }},
		"no ID, other data":       {func(e *Envelope) { e.AggregateID = "" }, func(e *Envelope) { e.AggregateID, e.Data = "", json.RawMessage(`"nor this"`) }},
		"namespaces with a zero":  {func(e *Envelope) { e.Namespace = "a\x00" }, func(e *Envelope) { e.Namespace = "b\x00" }},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, source := range []string{"billing", "shop"} {
			for _, version := range []int{0, 1} {
				for name, pair := range pairs {
					for _, decodes := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s, %s, version %d, decodes %v", name, source, version, decodes), func(t *testing.T) {
							if decodes && name == "namespaces with a zero" {
								return // what a reaction to such an event leaves cannot be stored on PostgreSQL, as in v0.223.0
							}
							t.Parallel()
							r := newDeliveryRig(t, store)
							r.deployBoth(r.process(r.reaction(version, "Billed")))
							event := func(i int) *Envelope {
								env := &Envelope{Service: source, Namespace: "ns", AggregateType: "Bill", AggregateID: "6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a", Version: 1, GlobalSeq: 7,
									Type: "Billed", SchemaVersion: 1, At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`"no object"`)}
								if pair[i](env); decodes {
									env.Data = json.RawMessage(fmt.Sprintf(`{"n":%d}`, len(env.Data)))
								}
								return env
							}
							billed := fmt.Sprintf("Billed@%d", version)
							if !decodes {
								r.ok(r.bus.handler(t.Context(), event(0)))
								r.dismisses(r.Client, r.letters(1)[0].ID)
								r.ok(r.bus.handler(t.Context(), event(1)))
								r.dismisses(r.Client, r.letters(1)[0].ID)
								for i := range pair { // each has its own receipt now
									r.ok(r.bus.handler(t.Context(), event(i)))
								}
								r.ran()
								r.letters(0)
								r.open()
								return
							}
							// The first is dismissed while the bus's attempt at the other runs, and fails.
							r.say = persistent
							r.ok(r.bus.handler(t.Context(), event(0)))
							id := r.letters(1)[0].ID
							r.say = func(context.Context, int, *Event) error {
								r.dismisses(r.Client, id)
								return Persistent(errClosed)
							}
							r.ok(r.bus.handler(t.Context(), event(1)))
							r.ran(billed, billed)
							r.say = nil
							r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
							r.ran(billed)
							r.letters(0)
							r.open()
						})
					}
				}
			}
		}
	})
}

// TestALetterThatCouldNotHoldItsEventStandsForNoOther: what PostgreSQL refuses of an event that cannot be decoded is left out of its letter. What is left can be all that another event with
// the number says. A retry of that one is held as a dead letter of its own, which a redrive runs, and a new leader does not take the letter for it.
func TestALetterThatCouldNotHoldItsEventStandsForNoOther(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, source := range []string{"billing", "shop"} {
			for _, version := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s, version %d", source, version), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
					both := r.process(r.reaction(version, "Billed"))
					r.deployBoth(both)
					plain := Envelope{Service: source, AggregateID: uuid.New().String(), Version: 1, GlobalSeq: 7, Type: "Billed", SchemaVersion: 1,
						At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`{}`)}
					r.say = notYet
					r.ok(r.bus.handler(t.Context(), &plain))
					billed := fmt.Sprintf("Billed@%d", version)
					r.ran(billed)
					refused := plain
					refused.Namespace, refused.AggregateType, refused.Data = "n\x00s", "Bill", json.RawMessage(`"no object"`)
					r.ok(r.bus.handler(t.Context(), &refused))
					id := r.letters(1)[0].ID
					r.say = nil
					r.deployBoth(r.process(r.reaction(version, "Paid")))
					r.fires(2 * time.Minute)
					l := r.letters(2)
					r.deployBoth(both)
					r.dismisses(r.Client, id)
					r.ok(r.RedriveDeadLetter(t.Context(), l[1].ID))
					r.ran(billed)
					r.letters(0)
					r.open()
				})
			}
		}
	})
}

// TestAnEventThatCannotBeDecodedIsParkedWhileARetryOfAnotherWaits: the name of a retry has the number of its event alone. v0.223.0 parks an event that it cannot decode before it
// asks for a retry, so one of another event does not have the bus done with it. Each of the two then has its own turn, whichever ends first.
func TestAnEventThatCannotBeDecodedIsParkedWhileARetryOfAnotherWaits(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, source := range []string{"billing", "shop"} {
			for _, version := range []int{0, 1} {
				for _, first := range []string{"the retry", "the dismissal"} {
					t.Run(fmt.Sprintf("%s, version %d, %s first", source, version, first), func(t *testing.T) {
						t.Parallel()
						r := newDeliveryRig(t, store)
						r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
						r.deployBoth(r.process(r.reaction(version, "Billed", "Voided")))
						voided := fmt.Sprintf("Voided@%d", version)
						r.say = notYet
						r.ok(r.deliverFrom(source, 7, "Voided"))
						r.ran(voided)
						r.say = nil
						billed := &Envelope{Service: source, Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.New().String(), Version: 1, GlobalSeq: 7,
							Type: "Billed", SchemaVersion: 1, At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`"no object"`)}
						r.ok(r.bus.handler(t.Context(), billed))
						l := r.letters(1)
						if got := eventTypes(l); got[0] != "Billed" {
							t.Fatalf("the letter is of %v", got)
						}
						if first == "the retry" {
							r.fires(2*time.Minute, voided)
							r.dismisses(r.Client, l[0].ID)
						} else {
							r.dismisses(r.Client, l[0].ID)
							r.fires(2*time.Minute, voided)
						}
						r.ok(r.bus.handler(t.Context(), billed))
						r.ok(r.deliverFrom(source, 7, "Voided"))
						r.ran()
						r.letters(0)
						if n := r.count("loom_timers"); n != 0 {
							t.Errorf("%d retries are left", n)
						}
						r.open()
					})
				}
			}
		}
		// Others' events share the bus. That one of them has the number of a retry makes it none of this process.
		t.Run("one that the process does not react to", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
			r.deployBoth(r.process(r.reaction(0, "Voided")))
			r.say = notYet
			r.ok(r.deliver(7, "Voided"))
			r.say = nil
			r.fires(2*time.Minute, "Voided@0", "Voided@0")
			r.say = notYet
			r.ok(r.deliver(8, "Voided"))
			r.ran("Voided@0")
			r.ok(r.bus.handler(t.Context(), &Envelope{Service: "billing", GlobalSeq: 8, Type: "Unknown", Data: json.RawMessage(`{}`)}))
			r.ok(r.bus.handler(t.Context(), &Envelope{Service: "billing", GlobalSeq: 7, Type: "Unknown", Data: json.RawMessage(`{}`)}))
			r.letters(0)
		})
	})
}

// eachInsert runs something after each statement that would write a delivery's row.
type eachInsert struct {
	Storage
	run func()
}

func (s *eachInsert) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	row := s.Storage.QueryRow(ctx, sql, args...)
	if !strings.Contains(sql, "INSERT INTO loom_delivery_versions") {
		return row
	}
	return scanThen{row, s.run}
}

// TestARowThatOthersTakeSettlesNothing: the bus brings another event with the number again and again, which is settled, and each time takes the row along that a redrive or
// a retry has just written. That is no settlement of the event of that one: its letter or its retry stays, and runs once the row stays.
func TestARowThatOthersTakeSettlesNothing(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, how := range []string{"a redrive", "the ladder", "a retry"} {
			t.Run(how, func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
				r.ladder = []time.Duration{time.Minute}
				r.deployBoth(r.process(r.reaction(1, "Billed", "Voided")))
				ctx := t.Context()
				r.ok(r.deliver(7, "Voided"))
				r.ran("Voided@1")
				r.exec(`UPDATE loom_dedup SET event_key='billing:8' WHERE service=$1`) // as if the bus had brought it later
				r.say = persistent
				if how == "a retry" {
					r.say = notYet
				}
				r.ok(r.deliver(7, "Billed"))
				r.ran("Billed@1")
				r.exec(`UPDATE loom_dedup SET event_key='billing:7' WHERE service=$1`)
				r.exec(`DELETE FROM loom_delivery_versions WHERE service=$1`)
				r.say = nil

				taken := 0
				whole := r.through(&eachInsert{Storage: r.db, run: func() {
					taken++
					r.ok(r.dropDeliveryNow(ctx, delivery{process: "notify", service: "billing", seq: 7}))
				}})
				switch how {
				case "a redrive":
					if err := r.RedriveDeadLetter(ctx, r.letters(1)[0].ID); !errors.Is(err, ErrDeliveryLost) {
						t.Errorf("the redrive answered %v", err)
					}
				case "the ladder":
					r.exec(`UPDATE loom_dead_letters SET redrive_at=now() WHERE service=$1`)
					r.ok(r.redriveDue(ctx))
					if l := r.letters(1)[0]; l.Redrives != 0 {
						t.Errorf("%d turns are counted, and none was taken", l.Redrives)
					}
				case "a retry":
					r.clock.Jump(2 * time.Minute)
					_, _ = (&replayRun{c: r.Client}).fireTimer(ctx) // it may answer the error, or log it
				}
				r.through(whole)
				if taken < 3 {
					t.Fatalf("its row was taken %d times", taken)
				}
				r.ran()
				switch how {
				case "a redrive":
					r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
					r.ran("Billed@1")
				case "the ladder":
					r.clock.Jump(2 * time.Minute)
					r.ok(r.redriveDue(ctx))
					r.ran("Billed@1")
				case "a retry":
					r.fires(time.Hour, "Billed@1")
				}
				r.letters(0)
				if n := r.count("loom_timers"); n != 0 {
					t.Errorf("%d retries are left", n)
				}
				r.open()
			})
		}
	})
}

// refusesInserts has the first statements that would write into a table find that their condition does not hold, as if others took the delivery's row just then.
type refusesInserts struct {
	Storage
	table string
	left  int
	anew  int // the version of a row that another redrive writes just then, or 0 for none
}

func (s *refusesInserts) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return refusesInsertsTx{tx, s}, err
}

func (s *refusesInserts) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	return s.Storage.Exec(ctx, s.refused(sql), args...)
}

func (s *refusesInserts) refused(sql string) string {
	if s.left > 0 && strings.Contains(sql, "INSERT INTO "+s.table) {
		s.left--
		return strings.Replace(sql, " WHERE ", " WHERE false AND ", 1)
	}
	return sql
}

type refusesInsertsTx struct {
	Tx
	s *refusesInserts
}

func (tx refusesInsertsTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	refused := tx.s.refused(sql)
	tag, err := tx.Tx.Exec(ctx, refused, args...)
	if err == nil && refused != sql && tx.s.anew > 0 {
		_, err = tx.Tx.Exec(ctx, writesRowAnew, args[0], tx.s.anew)
	}
	return tag, err
}

// writesRowAnew is what a redrive of the other event leaves first, as after that had its receipt and lost its row.
const writesRowAnew = `INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at)
	SELECT $1::text, 'notify', 'billing:7', $2::int, now() WHERE EXISTS (SELECT 1 FROM loom_dedup WHERE service=$1::text AND event_key='billing:7') ON CONFLICT DO NOTHING`

// TestAFailureIsRecordedHoweverOftenOthersAreInTheWay: another event with the number has its receipt, so the bus would not bring this one again. If its attempt fails, there is a letter
// or a retry of it, however often others take the row that the two share, or write it anew, or a timer of the key comes and goes.
func TestAFailureIsRecordedHoweverOftenOthersAreInTheWay(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for table, fails := range map[string]error{"loom_dead_letters": Persistent(errClosed), "loom_timers": NotYet("the bank is closed")} {
			for _, of := range []struct{ version, anew int }{{0, 0}, {0, 1}, {1, 0}, {1, 1}} {
				version := of.version
				t.Run(fmt.Sprintf("%s, version %d, written anew %v", table, version, of.anew > 0), func(t *testing.T) {
					r := newDeliveryRig(t, store)
					r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
					r.deployBoth(r.process(r.reaction(version, "Billed", "Voided")))
					r.say = func(_ context.Context, _ int, evt *Event) error {
						if evt.Type == "Voided" {
							return nil
						}
						r.mu.Lock()
						r.say = nil
						r.mu.Unlock()
						r.ok(r.deliver(7, "Voided"))
						return fails
					}
					s := &refusesInserts{Storage: r.db, table: table, left: 5, anew: of.anew}
					whole := r.through(s)
					r.ok(r.deliver(7, "Billed"))
					r.through(whole)
					r.runs = nil
					if table == "loom_dead_letters" && s.left != 0 {
						t.Errorf("%d statements were not refused", s.left)
					}
					r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
					r.ran(fmt.Sprintf("Billed@%d", version))
					r.letters(0)
					r.open()
				})
			}
		}
	})
}

const ladderPage = 50 // as stepLadder takes

// fullLadder is a rig with more than a page of letters of one event, stuck, and then one of another. All
// have their turn on the ladder in a minute.
func fullLadder(t *testing.T, store e2e.ResourceStore) (r *deliveryRig, stuck int64) {
	r = newDeliveryRig(t, store)
	r.ladder = []time.Duration{time.Minute}
	r.deploy(r.process(r.reaction(0, "Paid")))
	parks := func(seq int64, n int) {
		evt, err := r.loggedEvent(t.Context(), delivery{process: "notify", service: "shop", seq: seq})
		r.ok(err)
		evt, err = r.decodeEvent(t.Context(), evt)
		r.ok(err)
		r.ok(r.park(t.Context(), "process:notify", evt, errClosed))
		for range n - 1 {
			r.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, redrive_at)
				SELECT service, runner, envelope, error, attempts, redrive_at FROM loom_dead_letters WHERE service=$1 ORDER BY id LIMIT 1`)
		}
		r.ok(saveCheckpoint(t.Context(), r.db, "shop", "process:notify", seq))
	}
	stuck = r.pay()
	parks(stuck, ladderPage+1)
	parks(r.pay(), 1)
	return r, stuck
}

// sweepsTwice has the turn of all letters come, and checks how many are on the ladder after two sweeps.
func (r *deliveryRig) sweepsTwice(left int) {
	r.t.Helper()
	r.clock.Jump(2 * time.Minute)
	r.sweepsTwiceNow(left)
}

func (r *deliveryRig) sweepsTwiceNow(left int) {
	r.t.Helper()
	for range 2 {
		r.ok(r.redriveDue(r.t.Context()))
	}
	if n := r.count("loom_dead_letters", "AND redrive_at IS NOT NULL"); n != left {
		r.t.Errorf("%d letters are on the ladder after two sweeps, want %d", n, left)
	}
}

// TestDismissedLettersStopNoRedrive: a page of letters that no redrive runs, since their delivery was dismissed
// or the build has no reaction to it, keeps no other letter from its turn on the ladder.
func TestDismissedLettersStopNoRedrive(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("dismissed", func(t *testing.T) {
			r, _ := fullLadder(t, store)
			r.Client.ladder = []time.Duration{time.Minute, time.Hour, time.Hour} // and they do not go on to its next steps
			var told []int64
			r.onDeadLetter = func(_ context.Context, l DeadLetter) { told = append(told, l.ID) }
			r.dismisses(r.Client, r.letters(ladderPage + 2)[0].ID)
			r.sweepsTwice(0)
			r.ran("Paid@0")
			r.letters(ladderPage)
			r.ok(r.notifyDeadLetters(t.Context()))
			if len(told) != ladderPage {
				t.Errorf("OnDeadLetter was told of %d letters, want %d", len(told), ladderPage)
			}
		})
		// An event of another service has a receipt then: the other letters go, as those of a delivery that is settled.
		t.Run("dismissed, and of another service", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.ladder = []time.Duration{time.Minute}
			r.deploy(r.process(r.reaction(0, "Billed")))
			r.onDeadLetter = func(_ context.Context, l DeadLetter) { t.Errorf("OnDeadLetter was told of %d", l.ID) }
			evt := &Event{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.New(), GlobalSeq: 7, Type: "Billed", SchemaVersion: 1, At: deliveryNow()}
			r.ok(r.park(t.Context(), "process:notify", evt, errClosed))
			r.ok(r.park(t.Context(), "process:notify", evt, errClosed))
			r.dismisses(r.Client, r.letters(2)[0].ID)
			r.sweepsTwice(0)
			r.ok(r.notifyDeadLetters(t.Context()))
			r.ran()
			r.letters(0)
		})
		t.Run("the build has no reaction", func(t *testing.T) {
			r, _ := fullLadder(t, store)
			r.deploy(r.process(r.reaction(0, "Closed")))
			r.sweepsTwice(0)
			r.ran()
			r.letters(ladderPage + 2)
		})
	})
}

// TestNoAnswerOfARedriveStopsTheLadder is that for whatever else a redrive can answer.
func TestNoAnswerOfARedriveStopsTheLadder(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, c := range map[string]struct {
			answer error
			stay   int // on the ladder, since no step was taken
		}{
			"another redrive has it":           {ErrDeadLetterRedriving, ladderPage + 1},
			"the delivery was moved meanwhile": {fmt.Errorf("moved: %w", ErrDeliveryLost), ladderPage + 1},
			"the claim was lost":               {fmt.Errorf("lost: %w", errRedriveLost), ladderPage + 1},
			"no such letter":                   {ErrNoDeadLetter, 0},
			"it fails":                         {errClosed, 0},
			"it fails for good":                {Persistent(errClosed), 0},
			"it is not ready":                  {NotYet("the bank is closed"), 0},
			// what cannot be stored as it is
			"a time that JSON does not have": {&WorkflowFailure{Class: FailureWork, Code: "closed", Remedy: "wait", RetryAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}, 0},
			"a text with a zero byte":        {errors.New("the bank said \x00"), 0},
			"a failure with a zero byte":     {&WorkflowFailure{Class: FailureWork, Code: "closed", Remedy: "wait \x00"}, 0},
			"a text that is not UTF-8":       {errors.New("the bank said \xff"), 0},
		} {
			for _, late := range []bool{true, false} { // or the turn of all is at this very instant, and the clock does not move between the sweeps
				t.Run(fmt.Sprintf("%s, late %v", name, late), func(t *testing.T) {
					t.Parallel()
					r, stuck := fullLadder(t, store)
					var others int
					r.say = func(_ context.Context, _ int, evt *Event) error {
						if evt.GlobalSeq == stuck {
							return c.answer
						}
						others++
						return nil
					}
					if late {
						r.sweepsTwice(c.stay)
					} else {
						r.clock.Jump(2 * time.Minute)
						r.exec(`UPDATE loom_dead_letters SET redrive_at=now() WHERE service=$1`)
						r.sweepsTwiceNow(c.stay)
					}
					if others != 1 {
						t.Errorf("the other letter was redriven %d times, want once", others)
					}
					r.letters(ladderPage + 1)
				})
			}
		}
	})
}

// TestAHeldLetterIsOffTheLadder: once a redrive has put a letter on hold, only an operator redrives it, also if the
// process died right after.
func TestAHeldLetterIsOffTheLadder(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// dropped parks an event, and then deploys a build that does not subscribe to it.
		dropped := func(t *testing.T) (r *deliveryRig, id int64) {
			r = newDeliveryRig(t, store)
			r.ladder = []time.Duration{time.Minute, time.Minute}
			r.deploy(r.process(r.reaction(0, "Paid")))
			evt, err := r.loggedEvent(t.Context(), delivery{process: "notify", service: "shop", seq: r.pay()})
			r.ok(err)
			evt, err = r.decodeEvent(t.Context(), evt)
			r.ok(err)
			r.ok(r.park(t.Context(), "process:notify", evt, errClosed))
			r.ok(saveCheckpoint(t.Context(), r.db, "shop", "process:notify", evt.GlobalSeq))
			r.deploy(r.process(r.reaction(0, "Closed")))
			return r, r.letters(1)[0].ID
		}
		// back deploys the subscription again. Only an operator redrives the letter.
		back := func(t *testing.T, r *deliveryRig, id int64) {
			t.Helper()
			r.unheard(1, "Paid")
			r.deploy(r.process(r.reaction(0, "Paid")))
			for range 3 {
				r.clock.Jump(redriveLease + time.Minute)
				r.ok(r.redriveDue(t.Context()))
			}
			r.ran()
			r.unheard(1, "Paid")
			r.ok(r.RedriveDeadLetter(t.Context(), id))
			r.ran("Paid@0")
			r.letters(0)
		}
		refused := func(t *testing.T, r *deliveryRig, id int64) {
			t.Helper()
			if err := r.RedriveDeadLetter(t.Context(), id); err == nil {
				t.Fatal("it was redriven without a subscription")
			}
		}

		t.Run("an operator's redrive", func(t *testing.T) {
			r, id := dropped(t)
			refused(t, r, id)
			back(t, r, id)
		})
		t.Run("the ladder's own", func(t *testing.T) {
			r, id := dropped(t)
			r.clock.Jump(2 * time.Minute)
			r.ok(r.redriveDue(t.Context()))
			if l := r.letters(1)[0]; l.Redrives != 1 {
				t.Errorf("%d turns on the ladder are counted, want 1", l.Redrives)
			}
			back(t, r, id)
		})
		t.Run("one that said so and was still on the ladder", func(t *testing.T) {
			r, id := dropped(t)
			refused(t, r, id)
			r.exec(`UPDATE loom_dead_letters SET redrive_at=now() WHERE service=$1`)
			refused(t, r, id)
			back(t, r, id)
		})
		// The leader still has the build that subscribes, and has read the page before the operator redrives.
		t.Run("an operator's redrive after the ladder has read the letter", func(t *testing.T) {
			r, id := dropped(t)
			other := r.Client
			r.deploy(r.process(r.reaction(0, "Paid")))
			r.clock.Jump(2 * time.Minute)
			claims := func(sql string) bool { return strings.Contains(sql, "SET redrive_claim=$3") }
			whole := r.through(&beforeSQL{Storage: r.db, match: claims, run: func() {
				if err := other.RedriveDeadLetter(t.Context(), id); err == nil {
					t.Error("it was redriven without a subscription")
				}
			}})
			r.ok(r.redriveDue(t.Context()))
			r.through(whole)
			r.ran()
			back(t, r, id)
		})
		// A known limit (ADR 0022), as in v0.223.0: nothing says at which version the delivery began.
		t.Run("but one of a process that is gone, without a version, keeps its turns", func(t *testing.T) {
			r, _ := dropped(t)
			r.exec(`DELETE FROM loom_delivery_versions WHERE service=$1`)
			other := r.process(r.reaction(0, "Paid"))
			other.Name = "another"
			r.deploy(other)
			r.clock.Jump(2 * time.Minute)
			r.ok(r.redriveDue(t.Context()))
			if l := r.letters(1)[0]; l.Failure != nil || !strings.Contains(l.Error, "unknown process") {
				t.Errorf("the letter says %q, %+v", l.Error, l.Failure)
			}
			r.deploy(r.process(r.reaction(0, "Paid")))
			r.clock.Jump(2 * time.Minute)
			r.ok(r.redriveDue(t.Context()))
			r.ran("Paid@0")
			r.letters(0)
		})
		for name, before := range map[string]string{"gives the claim back": "SET redrive_claim=NULL", "counts the turn": "SET redrives="} {
			t.Run("the process dies before it "+name, func(t *testing.T) {
				r, id := dropped(t)
				r.clock.Jump(2 * time.Minute)
				whole := r.through(&beforeSQL{Storage: r.db, match: func(sql string) bool { return strings.Contains(sql, before) }, run: func() { panic("killed") }})
				r.dies(func() { _ = r.redriveDue(t.Context()) })
				r.through(whole)
				back(t, r, id)
			})
		}
	})
}

// TestRetriesFindsAnEventWithManyLevels: SQLite cannot parse such an event, and Go can. A filter finds
// its retry all the same.
func TestRetriesFindsAnEventWithManyLevels(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newDeliveryRig(t, store)
		r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
		r.deploy(r.process(r.reaction(0, "Billed")))
		r.reg.eventDef("Billed").New = func() any { return new(json.RawMessage) }
		r.say = notYet
		raw := json.RawMessage(`{"nested":` + strings.Repeat("[", 1001) + "0" + strings.Repeat("]", 1001) + "}")
		r.ok(r.bus.handler(t.Context(), &Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: "6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a",
			Type: "Billed", GlobalSeq: 7, Data: raw, SchemaVersion: 1, At: "2026-12-01T10:00:00Z"}))
		got := oneRetry(t, r.Client, RetryFilter{})
		if got.Process != "notify" || got.Position != 7 {
			t.Fatalf("listed %+v", got)
		}
		for _, f := range []RetryFilter{{Process: got.Process}, {Aggregate: "Bill"}, {ID: got.ID}, {Namespace: "ns", Aggregate: "Bill", ID: got.ID, Process: "notify"}} {
			oneRetry(t, r.Client, f)
		}
		for _, f := range []RetryFilter{{Process: "other"}, {Aggregate: "Order"}} {
			if items := listRetries(t, r.Client, f); len(items) != 0 {
				t.Errorf("%+v finds %+v", f, items)
			}
		}
	})
}

// busRow is a case of TestTheBusEndsNoEventForARetry and TestTheBusEndsNoEventForAReceipt. They have a row for each place where a delivery from the bus ends without its
// reaction (ADR 0022, "Where a delivery from the bus ends"), with two events of one number. v0.223.0 asks for a receipt with the number, and then for a retry with it if the
// process has a policy or effects. What it passes by for neither, runs here too.
type busRow struct {
	source  string
	version int
}

func (b busRow) at(typ string) string { return fmt.Sprintf("%s@%d", typ, b.version) }

// build deploys the process with a policy, effects, both or neither.
func (b busRow) build(r *deliveryRig, retry *RetryPolicy, effects bool) {
	r.t.Helper()
	p := r.process(r.reaction(b.version, "Billed", "Voided"))
	if p.Retry = retry; !effects {
		p.Effects = nil
	}
	r.deployBoth(p)
}

// brings has the bus deliver the event, and says what runs.
func (b busRow) brings(r *deliveryRig, typ string, want ...string) {
	r.t.Helper()
	r.ok(r.deliverFrom(b.source, 7, typ))
	r.ran(want...)
}

// waits leaves a retry of Voided, armed by a build with a policy.
func (b busRow) waits(r *deliveryRig) {
	r.t.Helper()
	b.build(r, busPolicy, true)
	r.say = notYet
	b.brings(r, "Voided", b.at("Voided"))
	r.say = nil
}

// otherRetries are records that a retry can have under the key of an event though it would not run that event as it fires: it goes by its record and not
// by its key. Loom writes none of them.
var otherRetries = map[string]func(rec, evt map[string]any){
	"of another process":                       func(rec, _ map[string]any) { rec["process"] = "other" },
	"of another service":                       func(_, evt map[string]any) { evt["service"] = "elsewhere" },
	"of another number":                        func(_, evt map[string]any) { evt["global_seq"] = 8 },
	"whose event names no service":             func(_, evt map[string]any) { delete(evt, "service") },
	"that cannot be read as it is due":         func(rec, _ map[string]any) { rec["attempts"] = "two" },
	"whose event cannot be read":               func(_, evt map[string]any) { evt["schema_version"] = "one" },
	"whose event says as no text which it was": func(_, evt map[string]any) { evt["unkept_event"] = map[string]any{} },
	"whose event has two services":             func(_, evt map[string]any) { evt["Service"] = "elsewhere" },
	"of another process, with more levels than Go reads": func(rec, evt map[string]any) {
		deep := []any{}
		for range 10001 {
			deep = []any{deep}
		}
		rec["process"], evt["data"] = "other", deep
	},
}

// rewrites changes the record of the one retry that waits.
func (r *deliveryRig) rewrites(change func(rec, evt map[string]any)) {
	r.t.Helper()
	var raw []byte
	r.ok(r.db.QueryRow(r.t.Context(), `SELECT command FROM loom_timers WHERE service=$1 AND `+isRetry, "shop").Scan(&raw))
	var rec map[string]any
	r.ok(json.Unmarshal(raw, &rec))
	change(rec, rec["event"].(map[string]any))
	raw, err := json.Marshal(rec)
	r.ok(err)
	_, err = r.db.Exec(r.t.Context(), `UPDATE loom_timers SET command=$2 WHERE service=$1 AND `+isRetry, "shop", raw)
	r.ok(err)
}

// passes brings an event with whose number a retry or a redrive has settled another one. v0.223.0 leaves a receipt of that, unless the event names
// this service as its source: then the other one runs.
func (b busRow) passes(r *deliveryRig, typ string) {
	r.t.Helper()
	if b.source == "shop" {
		b.brings(r, typ, b.at(typ))
	} else {
		b.brings(r, typ)
	}
}

// ends checks that both events are over, and nothing is left of them.
func (b busRow) ends(r *deliveryRig) {
	r.t.Helper()
	r.letters(0)
	if n := r.count("loom_timers"); n != 0 {
		r.t.Errorf("%d retries are left", n)
	}
	b.brings(r, "Billed")
	b.brings(r, "Voided")
	r.open()
}

var busPolicy = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}

// busRows calls rows for each source and version.
func busRows(t *testing.T, store e2e.ResourceStore, rows func(b busRow, run func(name string, f func(t *testing.T, r *deliveryRig)))) {
	for _, source := range []string{"billing", "shop"} {
		for _, version := range []int{0, 1} {
			rows(busRow{source, version}, func(name string, f func(t *testing.T, r *deliveryRig)) {
				t.Run(fmt.Sprintf("%s, %s, version %d", name, source, version), func(t *testing.T) {
					t.Parallel()
					f(t, newDeliveryRig(t, store))
				})
			})
		}
	}
}

// TestTheBusEndsNoEventForARetry: see busRow.
func TestTheBusEndsNoEventForARetry(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		busRows(t, store, func(b busRow, run func(name string, f func(t *testing.T, r *deliveryRig))) {
			run("a retry of another waits, and the process has neither", func(t *testing.T, r *deliveryRig) {
				b.waits(r)
				b.build(r, nil, false)
				b.brings(r, "Voided") // the retry is its own
				b.brings(r, "Billed", b.at("Billed"))
				b.brings(r, "Billed")
				r.fires(2*time.Minute, b.at("Voided"))
				b.ends(r)
			})
			run("a retry of another waits, the process has neither, and the reaction fails", func(t *testing.T, r *deliveryRig) {
				b.waits(r)
				b.build(r, nil, false)
				r.say = persistent
				b.brings(r, "Billed", b.at("Billed"))
				r.say = nil
				if got := eventTypes(r.letters(1)); got[0] != "Billed" {
					t.Fatalf("the letter is of %v", got)
				}
				r.fires(2*time.Minute, b.at("Voided"))
				r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
				r.ran(b.at("Billed"))
				b.ends(r)
			})
			for has, of := range map[string]struct {
				retry   *RetryPolicy
				effects bool
			}{"a policy": {busPolicy, false}, "effects": {nil, true}} {
				run("a retry of another waits, and the process has "+has+": v0.223.0 passes it by too", func(t *testing.T, r *deliveryRig) {
					b.waits(r)
					b.build(r, of.retry, of.effects)
					b.brings(r, "Billed")
					r.fires(2*time.Minute, b.at("Voided"))
					b.passes(r, "Billed")
					b.ends(r)
				})
			}
			run("a retry waits that does not say of which event it is", func(t *testing.T, r *deliveryRig) {
				b.waits(r)
				evt, err := json.Marshal(map[string]any{"type": "Voided", "service": b.source, "global_seq": 7, "schema_version": 1, "data": map[string]any{}})
				r.ok(err)
				rec, err := json.Marshal(retryRecord{Process: "notify", LastError: "x", Event: evt})
				r.ok(err)
				_, err = r.db.Exec(t.Context(), `UPDATE loom_timers SET command=$2 WHERE service=$1`, "shop", rec)
				r.ok(err)
				b.build(r, nil, false)
				b.brings(r, "Billed", b.at("Billed"))
				r.fires(2*time.Minute, b.at("Voided"))
				b.ends(r)
			})
			run("a retry of another was armed while the reaction ran, and it is to be retried", func(t *testing.T, r *deliveryRig) {
				b.build(r, busPolicy, true)
				r.say = func(_ context.Context, _ int, evt *Event) error {
					if evt.Type == "Billed" {
						r.ok(r.deliverFrom(b.source, 7, "Voided"))
					}
					return NotYet("the bank is closed")
				}
				b.brings(r, "Billed", b.at("Billed"), b.at("Voided"))
				r.say = nil
				l := r.letters(1)
				if got := eventTypes(l); got[0] != "Billed" || !strings.Contains(l[0].Error, "another event") {
					t.Fatalf("the letter is of %v: %s", got, l[0].Error)
				}
				r.fires(2*time.Minute, b.at("Voided"))
				r.ok(r.RedriveDeadLetter(t.Context(), l[0].ID))
				r.ran(b.at("Billed"))
				b.ends(r)
			})
			run("the same event is brought twice at a time, and both are to be retried", func(t *testing.T, r *deliveryRig) {
				b.build(r, busPolicy, true)
				first := true
				r.say = func(context.Context, int, *Event) error {
					if again := first; again {
						first = false
						r.ok(r.deliverFrom(b.source, 7, "Billed"))
					}
					return NotYet("the bank is closed")
				}
				b.brings(r, "Billed", b.at("Billed"), b.at("Billed"))
				r.say = nil
				r.letters(0)
				r.fires(2*time.Minute, b.at("Billed"))
				b.passes(r, "Voided")
				b.ends(r)
			})
		})

		// The log's event is no delivery from the bus, and asks for a retry with the same name.
		for _, version := range []int{0, 1} {
			for _, retry := range []*RetryPolicy{nil, busPolicy} {
				t.Run(fmt.Sprintf("the log's event, while a retry of the bus's event waits, version %d, policy %v", version, retry != nil), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					r.retry = busPolicy
					r.deployBoth(r.process(r.reaction(version, "Paid", "Billed")))
					seq := r.pay()
					r.say = notYet
					r.ok(r.deliverFrom("shop", seq, "Billed"))
					r.ran(fmt.Sprintf("Billed@%d", version))
					r.say = nil
					p := r.process(r.reaction(version, "Paid", "Billed"))
					p.Retry, p.Effects = retry, nil
					r.deployBoth(p)
					if retry == nil {
						r.step(fmt.Sprintf("Paid@%d", version))
					} else {
						r.step() // as with v0.223.0
					}
					r.passed(seq)
					r.fires(2*time.Minute, fmt.Sprintf("Billed@%d", version))
					r.letters(0)
				})
			}
		}
	})
}

// TestARetryStandsOnlyForWhatItRuns: a retry that would not run the event as it fires keeps nobody from it, also if it has the event's key and all else that tells the
// event from others.
func TestARetryStandsOnlyForWhatItRuns(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		busRows(t, store, func(b busRow, run func(name string, f func(t *testing.T, r *deliveryRig))) {
			for name, change := range otherRetries {
				run("a retry waits under the key of the event, "+name, func(t *testing.T, r *deliveryRig) {
					b.waits(r)
					r.rewrites(change)
					b.build(r, nil, false)
					b.brings(r, "Voided", b.at("Voided")) // v0.223.0 does not ask for the retry
					b.brings(r, "Voided")
				})
				run("a retry was armed under the key of the event while the reaction ran, "+name, func(t *testing.T, r *deliveryRig) {
					b.build(r, busPolicy, true)
					first := true
					r.say = func(context.Context, int, *Event) error {
						if again := first; again {
							first = false
							r.ok(r.deliverFrom(b.source, 7, "Voided"))
							r.rewrites(change)
						}
						return NotYet("the bank is closed")
					}
					b.brings(r, "Voided", b.at("Voided"), b.at("Voided"))
					r.say = nil
					l := r.letters(1)
					if got := eventTypes(l); got[0] != "Voided" || !strings.Contains(l[0].Error, "another") {
						t.Fatalf("the letter is of %v: %s", got, l[0].Error)
					}
					r.ok(r.RedriveDeadLetter(t.Context(), l[0].ID))
					r.ran(b.at("Voided"))
				})
			}
		})

		// The log looks for a retry of an event that may have been tried before.
		for _, version := range []int{0, 1} {
			for _, name := range []string{"of another process", "of another process, with more levels than Go reads"} {
				t.Run(fmt.Sprintf("the log's event, %s, version %d", name, version), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					r.retry = busPolicy
					r.deploy(r.process(r.reaction(version, "Paid")))
					r.pay()
					r.say = notYet
					paid := fmt.Sprintf("Paid@%d", version)
					r.step(paid)
					r.say = nil
					again := func() {
						t.Helper()
						r.exec(`UPDATE loom_checkpoints SET global_seq=0 WHERE service=$1`)
						p := r.process(r.reaction(version, "Paid"))
						p.Retry, p.Effects = nil, nil
						r.deploy(p)
					}
					again()
					r.step() // the retry is its own
					r.rewrites(otherRetries[name])
					again()
					r.say = persistent
					r.step(paid)
					own := r.letters(1)[0].ID
					r.fires(2 * time.Minute) // nothing has that process
					r.say = nil
					r.dismisses(r.Client, r.letters(2)[1].ID)
					r.ok(r.RedriveDeadLetter(t.Context(), own))
					r.ran(paid)
				})
			}
		}
	})
}

// The rule for a record reads an event as the retry does that fires, so what one takes the other does.
func TestARetryStandsForWhatItCanRun(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := func(t *testing.T, data string) (r *deliveryRig, brings func(want ...string)) {
			r = newDeliveryRig(t, store)
			build := func(retry *RetryPolicy) {
				p := r.process(r.reaction(0, "Billed"))
				p.Retry, p.Effects = retry, nil
				r.deploy(p)
				r.reg.eventDef("Billed").New = func() any { return new(json.RawMessage) }
			}
			brings = func(want ...string) {
				t.Helper()
				r.ok(r.bus.handler(t.Context(), &Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: "6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a",
					Type: "Billed", GlobalSeq: 7, Data: json.RawMessage(data), SchemaVersion: 1, At: "2026-12-01T10:00:00Z"}))
				r.ran(want...)
			}
			build(busPolicy)
			r.say = notYet
			brings("Billed@0")
			r.say = nil
			build(nil)
			return r, brings
		}
		t.Run("a number in its data that no float64 holds", func(t *testing.T) {
			r, brings := start(t, `{"n":1e400}`)
			brings() // the retry is its own
			r.fires(2*time.Minute, "Billed@0")
			r.letters(0)
			brings()
		})
		t.Run("but not for an event that it could not hold", func(t *testing.T) {
			r, brings := start(t, `{"n":7}`)
			r.rewrites(func(_, evt map[string]any) { evt["unkept"] = "its data" })
			brings("Billed@0") // as in v0.223.0
			r.fires(2 * time.Minute)
			r.letters(0)
			brings()
		})
	})
}

// TestWhatIsLeftOfAnotherRetryEndsNothing: nor does the dead letter or the cancellation of such a retry end anything of the event whose key it has.
func TestWhatIsLeftOfAnotherRetryEndsNothing(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		busRows(t, store, func(b busRow, run func(name string, f func(t *testing.T, r *deliveryRig))) {
			for name, change := range otherRetries {
				run("what is left of such a retry is dismissed, and the event has a dead letter of its own, "+name, func(t *testing.T, r *deliveryRig) {
					b.waits(r)
					r.rewrites(change)
					b.build(r, nil, false)
					r.say = persistent
					b.brings(r, "Voided", b.at("Voided"))
					own := r.letters(1)[0].ID
					r.clock.Jump(2 * time.Minute)
					if n, err := (&replayRun{c: r.Client}).fireTimer(t.Context()); err != nil || n != 1 {
						t.Fatalf("fired %d, %v", n, err)
					}
					r.runs, r.say = nil, nil
					for _, l := range r.letters(2) {
						if l.ID != own {
							r.dismisses(r.Client, l.ID)
						}
					}
					r.ok(r.RedriveDeadLetter(t.Context(), own))
					r.ran(b.at("Voided"))
					r.letters(0)
				})
				run("such a retry is canceled while the reaction to the event runs, "+name, func(t *testing.T, r *deliveryRig) {
					b.waits(r)
					r.rewrites(change)
					b.build(r, nil, false)
					r.say = func(context.Context, int, *Event) error {
						r.cancels(&Event{Service: b.source, GlobalSeq: 7})
						return nil
					}
					b.brings(r, "Voided", b.at("Voided"))
					if n := r.count("loom_timers"); n != 0 {
						t.Fatalf("%d retries are left", n)
					}
					b.brings(r, "Voided")
					r.letters(0)
					r.open()
				})
			}
		})
	})
}

// A member whose name Go does not take for "service" says no service, also if it is another letter in upper case only: "serv\u0131ce", with a dotless i. So the record of
// such a retry does not say the delivery of its key, notify/:7, which is of a publisher that names none.
func TestARetryWithADotlessISaysNoService(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, version := range []int{0, 1} {
			b := busRow{"", version}
			// The retry is of another service until spoil, so that the event itself runs before that.
			run := func(name string, f func(t *testing.T, r *deliveryRig, spoil func())) {
				t.Run(fmt.Sprintf("%s, version %d", name, version), func(t *testing.T) {
					t.Parallel()
					r := newDeliveryRig(t, store)
					b.waits(r)
					r.rewrites(func(_, evt map[string]any) { evt["service"] = "elsewhere" })
					b.build(r, nil, false)
					f(t, r, func() {
						r.rewrites(func(_, evt map[string]any) {
							delete(evt, "service")
							evt["serv\u0131ce"] = "elsewhere"
						})
					})
				})
			}
			run("it waits and fires", func(t *testing.T, r *deliveryRig, spoil func()) {
				spoil()
				b.brings(r, "Voided", b.at("Voided"))
				r.clock.Jump(2 * time.Minute)
				if n, err := (&replayRun{c: r.Client}).fireTimer(t.Context()); err != nil || n != 1 {
					t.Fatalf("fired %d, %v", n, err)
				}
				r.runs = nil // it runs what its record says, as v0.223.0 does
				b.ends(r)
			})
			run("it fires where nothing can run it, and its letter is dismissed", func(t *testing.T, r *deliveryRig, spoil func()) {
				r.say = persistent
				b.brings(r, "Voided", b.at("Voided"))
				own := r.letters(1)[0].ID
				r.say = nil
				spoil()
				gone := r.process(r.reaction(version, "Billed"))
				gone.Name = "another"
				r.deployBoth(gone)
				r.fires(2 * time.Minute)
				for _, l := range r.letters(2) {
					if l.ID == own {
						continue
					}
					if open, _, err := r.letter(t.Context(), r.db, l.ID, ""); err != nil || l.Runner != "retry" || open.retryKey != "" {
						t.Errorf("the letter of %s names the delivery %q, %v", l.Runner, open.retryKey, err)
					}
					if out := r.dismisses(r.Client, l.ID); out.Handled {
						t.Error("its dismissal counts as one of the delivery")
					}
				}
				b.build(r, nil, false)
				r.ok(r.RedriveDeadLetter(t.Context(), own))
				r.ran(b.at("Voided"))
				b.ends(r)
			})
			run("it is canceled while the reaction to the event runs", func(t *testing.T, r *deliveryRig, spoil func()) {
				r.say = func(context.Context, int, *Event) error {
					spoil()
					r.cancels(&Event{GlobalSeq: 7})
					return nil
				}
				b.brings(r, "Voided", b.at("Voided"))
				b.ends(r)
			})
		}
	})
}

// spoiledRecord is a retry's record as a text, so that it can be what no JSON encoder writes. Its key is of notify/<service>:<seq>.
type spoiledRecord struct {
	whole                    string // the text itself, if it is none of the below
	process, service, seq    string // the members as they are written, or "" for none
	data, beside             string // more of the event, and of the record
	eventFirst, dataFirst    bool
	cut                      string // the text ends before this
	typ, aggregate, instance string
}

func (s spoiledRecord) text() string {
	if s.whole != "" {
		return s.whole
	}
	object := func(members ...string) string {
		return `{` + strings.Join(slices.DeleteFunc(members, func(m string) bool { return m == "" }), ",") + `}`
	}
	member := func(name, value string) string {
		if value == "" {
			return ""
		}
		return `"` + name + `":` + value
	}
	head := []string{member("service", s.service), member("global_seq", s.seq)}
	rest := []string{member("type", `"`+s.typ+`"`), member("namespace", `"ns"`), member("aggregate_type", `"`+s.aggregate+`"`), member("aggregate_id", `"`+s.instance+`"`), `"version":1`, `"schema_version":1`,
		`"at":"2026-12-01T10:00:00Z"`, `"meta":{}`, member("data", s.data)}
	if s.dataFirst {
		head, rest = rest, head
	}
	record := []string{member("process", s.process), `"attempts":0`, `"last_error":"x"`, s.beside, member("event", object(append(head, rest...)...))}
	if s.eventFirst {
		slices.Reverse(record)
	}
	text := object(record...)
	if s.cut != "" {
		text = text[:strings.LastIndex(text, s.cut)]
	}
	return text
}

// spoiledRecords calls do with each way in which a record can name another delivery than its key, notify/<service>:<seq>, times each way in which it can be stored. PostgreSQL
// refuses what is no JSON.
func spoiledRecords(service string, seq int64, do func(name string, s spoiledRecord, refused bool)) {
	own := spoiledRecord{process: `"notify"`, service: strconv.Quote(service), seq: fmt.Sprint(seq), data: `{"n":7}`, typ: "Billed", aggregate: "Bill", instance: "6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a"}
	for contradicts, change := range map[string]func(s *spoiledRecord){
		"the process":                     func(s *spoiledRecord) { s.process = `"other"` },
		"the service":                     func(s *spoiledRecord) { s.service = `"elsewhere"` },
		"the number":                      func(s *spoiledRecord) { s.seq = fmt.Sprint(seq + 1) },
		"the event, by saying no service": func(s *spoiledRecord) { s.service = "" },
		"the event, by saying no number":  func(s *spoiledRecord) { s.seq = "" },
	} {
		for stored, spoil := range map[string]struct {
			how     func(s *spoiledRecord)
			refused bool
		}{
			"readable":                        {func(*spoiledRecord) {}, false},
			"too deep in the event's data":    {func(s *spoiledRecord) { s.data = `{"p":` + levels(10001) + `}` }, false},
			"too deep beside the event":       {func(s *spoiledRecord) { s.beside = `"more":` + levels(10001) }, false},
			"cut off after it":                {func(s *spoiledRecord) { s.cut = `7}` }, true},
			"cut off before it":               {func(s *spoiledRecord) { s.eventFirst, s.dataFirst, s.cut = true, true, `7}` }, true},
			"cut off just before the process": {func(s *spoiledRecord) { s.eventFirst, s.cut = true, `"process"` }, true},
			"not UTF-8":                       {func(s *spoiledRecord) { s.data = "{\"p\":\"\xff\"}" }, true},
		} {
			s := own
			change(&s)
			if s.service == "" || s.seq == "" || contradicts != "the process" {
				if stored == "cut off just before the process" {
					continue // the event says it before
				}
			}
			spoil.how(&s)
			do(fmt.Sprintf("it contradicts %s, %s", contradicts, stored), s, spoil.refused)
		}
	}
	// What says nothing where Loom always says something, and what says a thing twice. PostgreSQL keeps only the last of two members with one name.
	event := func(service string, seq int64) string {
		return strings.TrimSuffix(strings.SplitAfter(own.with(service, seq).text(), `"event":`)[1], "}")
	}
	mine, others := event(service, seq), event("elsewhere", seq+1)
	for name, record := range map[string]struct {
		text    string
		refused bool
	}{
		"its event is empty":                     {`{"process":"notify","event":{},"attempts":"two"}`, false},
		"its event is null":                      {`{"process":"notify","event":null,"attempts":"two"}`, false},
		"it has no event":                        {`{"process":"notify","attempts":"two"}`, false},
		"it has no process":                      {`{"event":` + mine + `,"attempts":"two"}`, false},
		"it is empty but for a broken member":    {`{"attempts":"two"}`, false},
		"its event has a type that is none":      {`{"process":"notify","event":{"type":["Paid"]},"attempts":"two"}`, false},
		"it has two events":                      {`{"process":"notify","event":` + mine + `,"attempts":"two","Event":` + others + `}`, false},
		"it has two processes":                   {`{"process":"notify","Process":"other","attempts":"two","event":` + mine + `}`, false},
		"its event has two numbers":              {`{"process":"notify","attempts":"two","event":` + strings.TrimSuffix(mine, "}") + `,"Global_seq":99}}`, false},
		"its event has another service too":      {`{"process":"notify","attempts":0,"event":` + strings.Replace(mine, `"service":`+strconv.Quote(service), `"service":`+strconv.Quote(service)+`,"Service":"elsewhere"`, 1) + `}`, false},
		"its event has another service first":    {`{"process":"notify","attempts":0,"event":` + strings.Replace(mine, `"service":`, `"Service":"elsewhere","service":`, 1) + `}`, false},
		"its event says as no text which it was": {`{"process":"notify","attempts":0,"event":` + strings.TrimSuffix(mine, "}") + `,"unkept_event":{}}}`, false},
		"its event has a member of another type": {`{"process":"notify","attempts":0,"event":` + strings.Replace(mine, `"schema_version":1`, `"schema_version":"one"`, 1) + `}`, false},
		"a null and another event, cut off":      {`{"process":"notify","event":null,"event":` + strings.TrimSuffix(others, "}"), true},
		"its event and another one, cut off":     {`{"process":"notify","event":` + mine + `,"event":` + strings.TrimSuffix(others, "}"), true},
		"another event in what is no JSON":       {`{"process":"notify","event":` + mine + `,"more":[},"event":` + others + `]}`, true},
	} {
		do(name, spoiledRecord{whole: record.text}, record.refused)
	}
}

func (s spoiledRecord) with(service string, seq int64) spoiledRecord {
	s.service, s.seq = strconv.Quote(service), fmt.Sprint(seq)
	return s
}

// differs runs f for each of spoiledRecords, with a process that has a policy.
func differs(t *testing.T, service string, seq int64, f func(r *deliveryRig, spoil func())) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		var none []byte
		spoiledRecords(service, seq, func(name string, s spoiledRecord, refused bool) {
			if refused && store.Postgres() {
				if err := store.DB.QueryRow(t.Context(), `SELECT $1::text::jsonb`, s.text()).Scan(&none); err == nil {
					t.Errorf("%s: PostgreSQL takes what is no JSON", name)
				}
				return
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				r := newDeliveryRig(t, store)
				r.retry = busPolicy
				f(r, func() { r.spoils(s) })
			})
		})
	})
}

// spoils changes the record of the one retry that waits.
func (r *deliveryRig) spoils(s spoiledRecord) {
	r.t.Helper()
	tag, err := r.db.Exec(r.t.Context(), `UPDATE loom_timers SET command=$2 WHERE service=$1 AND `+isRetry, "shop", []byte(s.text()))
	if r.ok(err); tag.RowsAffected() != 1 {
		r.t.Fatalf("%d retries wait, want 1", tag.RowsAffected())
	}
}

// firesAnother has such a retry fire under the key of the log's event 1, which has a dead letter of its own: it answers that, and what the retry left.
// The build that it fires in reacts to these events.
func (r *deliveryRig) firesAnother(version int, spoil func(), events ...string) (own int64, left DeadLetter) {
	r.t.Helper()
	paid := fmt.Sprintf("Paid@%d", version)
	r.deploy(r.process(r.reaction(version, "Paid", "Billed")))
	if seq := r.pay(); seq != 1 {
		r.t.Fatalf("the event has the number %d", seq)
	}
	r.say = notYet
	r.step(paid)
	spoil()
	r.exec(`UPDATE loom_checkpoints SET global_seq=0 WHERE service=$1`)
	p := r.process(r.reaction(version, events...))
	p.Retry, p.Effects = nil, nil
	r.deploy(p)
	r.say = persistent
	r.step(paid)
	own = r.letters(1)[0].ID
	r.clock.Jump(2 * time.Minute)
	if n, err := (&replayRun{c: r.Client}).fireTimer(r.t.Context()); err != nil || n != 1 {
		r.t.Fatalf("fired %d, %v", n, err)
	}
	r.runs, r.say = nil, nil
	for _, l := range r.letters(2) {
		if l.ID != own {
			left = l
		}
	}
	return own, left
}

// Whatever keeps Loom from reading a record, a member of it that was not read is not taken for one that is not there. So a retry that Loom did not write for the
// delivery of its key does nothing to that: not as it fires, not as its dead letter is dismissed, and not as it is canceled.
func TestARetryWhoseRecordDiffersFiresForNoOther(t *testing.T) {
	differs(t, "shop", 1, func(r *deliveryRig, spoil func()) {
		own, left := r.firesAnother(0, spoil, "Paid", "Billed")
		open, _, err := r.letter(r.t.Context(), r.db, left.ID, "")
		r.ok(err)
		if of := r.letterDelivery(left.Runner, open.retryKey, left.Envelope); of != nil && of.scope() == "process:notify/shop:1" {
			r.t.Errorf("the letter of %s, %q, names the delivery of the key", left.Runner, left.Error)
		}
		r.ok(r.RedriveDeadLetter(r.t.Context(), own))
		r.ran("Paid@0")
	})
}

func dismissesAnother(t *testing.T, version int) {
	differs(t, "shop", 1, func(r *deliveryRig, spoil func()) {
		own, left := r.firesAnother(version, spoil, "Paid", "Billed")
		r.dismisses(r.Client, left.ID)
		r.ok(r.RedriveDeadLetter(r.t.Context(), own))
		r.ran(fmt.Sprintf("Paid@%d", version))
		r.letters(0)
	})
}

func TestTheLetterOfARetryWhoseRecordDiffersEndsNoOther(t *testing.T)        { dismissesAnother(t, 0) }
func TestTheLetterOfARetryWhoseRecordDiffersEndsNoOtherVersion(t *testing.T) { dismissesAnother(t, 1) }

// Nothing reacts to the event of the retry in the build that it fires in. A retry of Loom's is held then, as a letter of its process. This one is not.
func TestARetryWhoseRecordDiffersIsNotHeldForAnother(t *testing.T) {
	differs(t, "shop", 1, func(r *deliveryRig, spoil func()) {
		own, left := r.firesAnother(0, spoil, "Paid")
		open, _, err := r.letter(r.t.Context(), r.db, left.ID, "")
		if r.ok(err); left.Runner != "retry" || open.retryKey != "" {
			r.t.Errorf("the letter of %s, %q, names the delivery %q", left.Runner, left.Error, open.retryKey)
		}
		r.dismisses(r.Client, left.ID)
		r.ok(r.RedriveDeadLetter(r.t.Context(), own))
		r.ran("Paid@0")
		r.letters(0)
	})
}

// The key is that of an event from the bus, whose reaction runs.
func TestACanceledRetryWhoseRecordDiffersEndsNoOther(t *testing.T) {
	differs(t, "billing", 7, func(r *deliveryRig, spoil func()) {
		r.deploy(r.process(r.reaction(1, "Billed")))
		r.say = notYet
		r.ok(r.deliver(7, "Billed"))
		r.ran("Billed@1")
		spoil()
		p := r.process(r.reaction(1, "Billed"))
		p.Retry, p.Effects = nil, nil
		r.deploy(p)
		r.say = func(context.Context, int, *Event) error {
			r.cancels(&Event{Service: "billing", GlobalSeq: 7})
			return nil
		}
		r.ok(r.deliver(7, "Billed"))
		r.ran("Billed@1")
		if n := r.count("loom_timers"); n != 0 {
			r.t.Fatalf("%d retries are left", n)
		}
		r.ok(r.deliver(7, "Billed")) // it is over
		r.ran()
		r.letters(0)
		r.open()
	})
}

// A retry of an event from the bus that names this service as its source has the key of the log's event with that number. If its letter cannot say which of
// the two it was, it names neither.
func TestALetterThatLosesItsEventIsNotOfTheLogs(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, spoil := range map[string]func(s *spoiledRecord){
			"too deep in the event's data": func(s *spoiledRecord) { s.data = `{"p":` + levels(10001) + `}` },
			"too deep beside the event":    func(s *spoiledRecord) { s.beside = `"more":` + levels(10001) },
			"with a member of no use":      func(s *spoiledRecord) { s.beside = `"total_attempts":"two"` },
		} {
			t.Run(name, func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.retry = busPolicy
				r.deployBoth(r.process(r.reaction(0, "Paid", "Billed")))
				r.say = notYet
				r.ok(r.deliverFrom("shop", 1, "Billed"))
				r.ran("Billed@0")
				s := spoiledRecord{process: `"notify"`, service: `"shop"`, seq: "1", typ: "Billed", aggregate: "Bill", instance: "6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a"}
				spoil(&s)
				_, err := r.db.Exec(t.Context(), `UPDATE loom_timers SET command=$2 WHERE service=$1 AND `+isRetry, "shop", []byte(s.text()))
				r.ok(err)
				if seq := r.pay(); seq != 1 {
					t.Fatalf("the log's event has the number %d", seq)
				}
				r.fires(2 * time.Minute)
				if out := r.dismisses(r.Client, r.letters(1)[0].ID); out.Handled {
					t.Error("the letter counts as one of a delivery")
				}
				r.say = nil
				r.step("Paid@0")
			})
		}
	})
}

// A record or a letter that is cut off anywhere names no delivery: what is gone may have said another one.
func TestWhatIsCutOffNamesNoOtherDelivery(t *testing.T) {
	// ends has each beginning of the text, and all of it.
	ends := func(text string, do func(text string)) {
		for n := range len(text) + 1 {
			do(text[:n])
		}
	}
	key := retryKey("notify", &Event{Service: "shop", GlobalSeq: 7})
	spoiledRecords("shop", 7, func(name string, s spoiledRecord, _ bool) {
		if len(s.text()) > 5000 { // ends quickly enough
			if storedRetryDelivery(key, []byte(s.text())) != nil {
				t.Errorf("%s: it names the delivery of the key", name)
			}
			return
		}
		if s.cut = ""; s.whole != "" {
			ends(s.whole, func(text string) {
				if storedRetryDelivery(key, []byte(text)) != nil {
					t.Fatalf("%s: %q names the delivery of the key", name, text)
				}
			})
			return
		}
		for _, order := range []bool{false, true} {
			s.eventFirst, s.dataFirst = order, order
			ends(s.text(), func(text string) {
				if storedRetryDelivery(key, []byte(text)) != nil {
					t.Fatalf("%s: %q names the delivery of the key", name, text)
				}
			})
		}
	})
	own := spoiledRecord{process: `"notify"`, service: `"shop"`, seq: "7", typ: "Paid", aggregate: "Order", instance: "6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a", data: `{"n":7}`}
	// The data is for the service to read, and a retry fires with these as well.
	for name, data := range map[string]string{"as Loom writes it": own.data, "a number that no float64 holds": `{"n":1e400}`, "no UTF-8": "\"\xff\"", "sealed at no time": `{},"sealed_at":"noon"`} {
		for _, last := range []bool{false, true} {
			s := own
			s.data, s.eventFirst, s.dataFirst = data, last, last
			if of := storedRetryDelivery(key, []byte(s.text())); of == nil || of.scope() != "process:notify/shop:7" {
				t.Errorf("%s: a record of the delivery names %+v", name, of)
			}
		}
	}
	// What cannot be read may be of the delivery, and names it no more: only what says the same does.
	for name, change := range map[string]func(s *spoiledRecord){
		"deep in the event":                       func(s *spoiledRecord) { s.data = levels(10001) },
		"deep beside it":                          func(s *spoiledRecord) { s.beside = `"more":` + levels(10001) },
		"another member is of another type":       func(s *spoiledRecord) { s.beside = `"total_attempts":"two"` },
		"the event has one of another type":       func(s *spoiledRecord) { s.data = `{},"schema_version":"one"` },
		"the event says as no text which it was":  func(s *spoiledRecord) { s.data = `{},"unkept_event":{}` },
		"the event says as no text what it lacks": func(s *spoiledRecord) { s.data = `{},"unkept":[]` },
		"any member twice":                        func(s *spoiledRecord) { s.beside = `"attempts":0` },
		"any member of the event twice":           func(s *spoiledRecord) { s.data = `{},"version":1` },
		"a process that is no text":               func(s *spoiledRecord) { s.process = `["notify"]` },
		"a process that is no UTF-8":              func(s *spoiledRecord) { s.process = "\"notify\xff\"" },
		"a service that is no text":               func(s *spoiledRecord) { s.service = `{"a":"shop"}` },
		"a service that is no text, and deep":     func(s *spoiledRecord) { s.service = levels(10001) },
		"a number that is a text":                 func(s *spoiledRecord) { s.seq = `"7"` },
		"a number that is a list, and deep":       func(s *spoiledRecord) { s.seq = levels(10001) },
		"a number that is none that Loom writes":  func(s *spoiledRecord) { s.seq = `7.0` },
	} {
		s := own
		change(&s)
		if of := storedRetryDelivery(key, []byte(s.text())); of != nil {
			t.Errorf("%s: it names %+v", name, of)
		}
	}
	for record, names := range map[string]bool{
		`{"process":"notify","event":{"type":"Paid"}}`: true, // all that v0.223.0 wrote of an event that is no JSON
		`{"process":"notify","event":{"type":"Paid"`:   false, `{"process":"notify","event":{"type":null}}`: false, `{"process":"notify","event":{"type":"Paid","type":"Paid"}}`: false,
		`{"process":"notify","event":{"type":"Paid","service":null}}`: false, `{"process":"notify","event":{"Type":"Paid"}}`: false, `{"process":"notify","event":{"type":""}}`: true,
		`{}`: false, `{"process":"notify"}`: false, `{"process":"notify","event":null}`: false, `{"process":"notify","event":{}}`: false,
		`{"process":"notify","event":{"type":"Paid","version":1}}`: false, `{"process":"notify","event":[]}`: false, `{"process":"notify","event":"Paid"}`: false,
		`{"Process":"other"}`: false, `{"process":null}`: false, ``: false, `[]`: false, `null`: false, `no JSON`: false, `{"process":"notify"`: false, `{} and more`: false, `{"process\x":1}`: false,
	} {
		if of := storedRetryDelivery(key, []byte(record)); (of != nil) != names {
			t.Errorf("the record %s names %+v", record, of)
		}
	}

	// The same for the letter of a process, of which a statement asks too.
	c := &Client{}
	for name, letter := range map[string]string{
		"the service first": `{"service":"shop","global_seq":7,"type":"Paid","data":{"n":7}}`,
		"the service last":  `{"type":"Paid","data":{"n":7},"global_seq":7,"service":"shop"}`,
		"the number last":   `{"service":"shop","type":"Paid","data":{"n":7},"global_seq":7}`,
		"an escaped name":   `{"service":"shop","\u0067lobal_seq":7}`,
	} {
		ends(letter, func(text string) {
			of, key := c.letterDelivery("process:notify", "", []byte(text)), storedLetterKey([]byte(text))
			if (of != nil) != (text == letter) || of != nil && of.key() != "shop:7" || of == nil && key != nil || of != nil && key != of.key() {
				t.Errorf("%s: %q names %+v, and %v in a statement", name, text, of, key)
			}
		})
	}
	for _, text := range []string{`{"service":"shop","global_seq":8,"global_seq":7}`, `{"service":"shop","Service":"billing","global_seq":7}`, `{"service":"shop","Global_seq":7}`, `{"Service":"shop","global_seq":7}`} {
		if of, key := c.letterDelivery("process:notify", "", []byte(text)), storedLetterKey([]byte(text)); of != nil || key != nil {
			t.Errorf("the letter %s names %+v, and %v in a statement", text, of, key)
		}
	}
	for _, member := range []string{`"global_seq":[7]`, `"global_seq":{"a":7}`, `"global_seq":` + levels(10001), `"global_seq":7,"service":["shop"]`} {
		text := []byte(`{"service":"shop",` + member + `,"data":` + levels(10001) + `}`)
		if of, key := c.letterDelivery("process:notify", "", text), storedLetterKey(text); of != nil || key != nil {
			t.Errorf("a letter with %.40s names %+v, and %v in a statement", member, of, key)
		}
	}
}

// A letter that is acted on names its delivery only if its event can be decoded as a redrive does it. If it is no JSON for Go, as with too many levels, nothing is
// read of what is in an object or a list, and it says the rest all the same.
func TestALetterNamesItsDeliveryAsItIsDecoded(t *testing.T) {
	c := &Client{reg: &Registry{Service: "shop"}}
	shapes := map[string]bool{
		`"data":{"n":1e400}`: true, `"data":` + levels(10001): true, `"unkept":"its data"`: true, `"sealed_at":"noon"`: true, `"delivery_version":"x"`: true,
		`"schema_version":"one"`: false, `"meta":[]`: false, `"unkept_event":{}`: false, `"unkept":[]`: false, `"aggregate_id":"x"`: false, `"at":"noon"`: false, `"version":"1"`: false,
		`"schema_version":"one","data":` + levels(10001): false, `"type":{},"data":` + levels(10001): false,
		`"meta":{"actor":[]}`: false, `"meta":{"actor":` + levels(10001) + `}`: true, `"meta":{"actor":[]},"data":` + levels(10001): true, `"meta":` + levels(10001): false,
		`"data":[1,]`: true, `"data":{"n":}`: true, `"meta":{"actor":[1,]}`: true, `"meta":[1,]`: false, `"data":nul`: false, `"data":[1`: false, `"data":[1,],"type":{}`: false, // no JSON
	}
	for more, names := range shapes {
		d, err := c.openLetterDelivery(t.Context(), nil, "process:notify", "", []byte(`{"service":"billing","global_seq":7,`+more+`}`))
		if err != nil || (d != nil) != names || d != nil && d.key() != "billing:7" {
			t.Errorf("a letter with %.60s names %+v, %v", more, d, err)
		}
	}

	// A dismissal tells of the calls of that delivery, and says the same if it is asked again.
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newDeliveryRig(t, store)
		r.deploy(r.process(r.reaction(0, "Billed")))
		seq := 0
		for more, names := range shapes {
			if noJSON := strings.Contains(more, ",]") || strings.Contains(more, ":}") || strings.HasSuffix(more, "nul") || strings.HasSuffix(more, "[1"); noJSON && r.pool != nil {
				continue // PostgreSQL stores no such text
			}
			seq++
			r.exec(`INSERT INTO loom_effects (service, scope, key, status) VALUES ($1,'` + fmt.Sprintf("process:notify/billing:%d", seq) + `','charge','running')`)
			var id int64
			r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop','process:notify',$1,'x',3) RETURNING id`,
				fmt.Appendf(nil, `{"service":"billing","global_seq":%d,%s}`, seq, more)).Scan(&id))
			first := r.dismisses(r.Client, id)
			if (len(first.EffectsInDoubt) == 1) != names || (first.Note != "") != names || first.Handled != names {
				t.Errorf("a letter with %.60s: handled %v, in doubt %+v, note %q", more, first.Handled, first.EffectsInDoubt, first.Note)
			}
			second, err := r.DismissDeadLetter(operator(t.Context(), "bob"), id, "once more")
			r.ok(err)
			if !second.AlreadyDismissed {
				t.Errorf("a letter with %.60s was not dismissed before", more)
			}
			second.AlreadyDismissed = false
			if !reflect.DeepEqual(second, first) {
				t.Errorf("a letter with %.60s: the second answer has %+v and the note %q, the first one %+v and %q", more, second.EffectsInDoubt, second.Note, first.EffectsInDoubt, first.Note)
			}
		}
	})
}

// TestTheBusEndsNoEventForAReceipt: see busRow.
func TestTheBusEndsNoEventForAReceipt(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		busRows(t, store, func(b busRow, run func(name string, f func(t *testing.T, r *deliveryRig))) {
			// v0.223.0 has no dismissal: the letter stays, and no receipt says that anything of the number is over.
			for _, compacted := range []bool{false, true} {
				run(fmt.Sprintf("a letter of another was dismissed, compacted %v", compacted), func(t *testing.T, r *deliveryRig) {
					b.build(r, nil, true)
					r.say = persistent
					b.brings(r, "Voided", b.at("Voided"))
					r.say = nil
					r.dismisses(r.Client, r.letters(1)[0].ID)
					if compacted {
						if n, err := r.CompactDedup(t.Context(), "notify", b.source, 100); err != nil || n != 0 {
							t.Fatalf("compacted %d receipts, want that of the dismissal to stay, %v", n, err)
						}
					}
					b.brings(r, "Voided") // it is handled
					b.brings(r, "Billed", b.at("Billed"))
					if compacted { // now something is settled with that number
						if n, err := r.CompactDedup(t.Context(), "notify", b.source, 100); err != nil || n != 1 {
							t.Fatalf("compacted %d receipts, want 1, %v", n, err)
						}
					}
					b.ends(r)
				})
			}
			run("letters of both were dismissed", func(t *testing.T, r *deliveryRig) {
				b.build(r, nil, true)
				r.say = persistent
				b.brings(r, "Voided", b.at("Voided"))
				r.dismisses(r.Client, r.letters(1)[0].ID)
				b.brings(r, "Billed", b.at("Billed"))
				r.dismisses(r.Client, r.letters(1)[0].ID)
				r.say = nil
				b.ends(r)
			})
			run("a letter was dismissed that does not say of which event it is", func(t *testing.T, r *deliveryRig) {
				b.build(r, nil, true)
				letter := func() (id int64) {
					r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop','process:notify',$1,'x',3) RETURNING id`,
						fmt.Appendf(nil, `{"type":"Voided","service":%q,"global_seq":7,"schema_version":1,"data":{}}`, b.source)).Scan(&id))
					return id
				}
				r.dismisses(r.Client, letter())
				b.brings(r, "Billed", b.at("Billed"))
				b.ends(r)
			})
			run("the letter of a retry that could not be read was dismissed", func(t *testing.T, r *deliveryRig) {
				b.waits(r)
				r.rewrites(otherRetries["that cannot be read as it is due"])
				r.fires(2 * time.Minute)
				r.dismisses(r.Client, r.letters(1)[0].ID)
				b.brings(r, "Voided", b.at("Voided")) // as in v0.223.0: the letter does not say that it was this event
				b.ends(r)
			})
			run("a letter was dismissed that could be of this event, and does not say so", func(t *testing.T, r *deliveryRig) {
				b.build(r, nil, true)
				r.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ($1,'process:notify','{"type":"Billed","service":"` + b.source + `","global_seq":7}','x',3)`)
				r.dismisses(r.Client, r.letters(1)[0].ID)
				if n, err := r.CompactDedup(t.Context(), "notify", b.source, 100); err != nil || n != 0 {
					t.Fatalf("compacted %d receipts, want that of the dismissal to stay, %v", n, err)
				}
				b.brings(r, "Billed", b.at("Billed"))
				b.ends(r)
			})
			run("a letter was dismissed that says of which instance its event is, but not when it was", func(t *testing.T, r *deliveryRig) {
				b.build(r, nil, true)
				r.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ($1,'process:notify','{"type":"Billed","aggregate_id":"6f1b4a52-3c0e-4a7e-9a55-0c6d1f2e3b4a","service":"` + b.source + `","global_seq":7}','x',3)`)
				r.dismisses(r.Client, r.letters(1)[0].ID)
				b.brings(r, "Billed", b.at("Billed")) // of another instance
				b.ends(r)
			})
			run("one such letter was dismissed, and another one redriven", func(t *testing.T, r *deliveryRig) {
				b.build(r, nil, true)
				for range 2 {
					r.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ($1,'process:notify','{"type":"Voided","service":"` + b.source + `","global_seq":7,"schema_version":1,"data":{}}','x',3)`)
				}
				l := r.letters(2)
				r.dismisses(r.Client, l[0].ID)
				r.ok(r.RedriveDeadLetter(t.Context(), l[1].ID))
				r.ran(b.at("Voided"))
				b.passes(r, "Billed")
				b.ends(r)
			})
			for _, by := range []string{"a retry", "a redrive"} {
				run("another was settled by "+by, func(t *testing.T, r *deliveryRig) {
					b.build(r, busPolicy, true)
					if r.say = persistent; by == "a retry" {
						r.say = notYet
					}
					b.brings(r, "Voided", b.at("Voided"))
					if r.say = nil; by == "a retry" {
						r.fires(2*time.Minute, b.at("Voided"))
					} else {
						r.ok(r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID))
						r.ran(b.at("Voided"))
					}
					b.brings(r, "Voided") // it is over itself, also where v0.223.0 runs it again
					b.passes(r, "Billed")
					b.ends(r)
				})
			}
			run("another was settled by the bus: v0.223.0 passes it by too", func(t *testing.T, r *deliveryRig) {
				b.build(r, nil, false)
				b.brings(r, "Voided", b.at("Voided"))
				b.ends(r)
			})
		})
	})
}
