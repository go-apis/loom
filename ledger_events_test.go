package loom

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// TestLedgerEventsAreDelivered: an event of a ledger that a process fails on is a dead letter or a durable retry like any other. Whoever
// reads it back has the event of the log, with its amount, and knows it from another one.
func TestLedgerEventsAreDelivered(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		clock, ctx := faultschedule.NewClock(timerTestStart), operator(t.Context(), "ada")
		var says error
		var got []*Event
		cfg := timerConfig(store.Own(t))
		books := lawRegistry("", &ledgerlaws.Rules{})
		cfg.Registry.Ledgers, cfg.Registry.Events = books.Ledgers, append(cfg.Registry.Events, books.Events...)
		watch := &ReactorDef{Name: "watch", From: FromOrigin, Events: []string{"CashPending", "CashSettled", "CashReturned", "CashFailed"}, React: func(_ context.Context, evt *Event) ([]Command, error) {
			got = append(got, evt)
			return nil, says
		}}
		cfg.Registry.Processes = []*ReactorDef{watch}
		c := openTimerTest(t, cfg, clock)
		step := w05Step(c, watch)
		// delivers does one thing, and has the reactions that it made.
		delivers := func(what string, answer error, work func() error) []*Event {
			t.Helper()
			says, got = answer, nil
			if err := work(); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			return got
		}
		runs := func() error { _, err := step(ctx); return err }
		logged := func() *Event {
			t.Helper()
			log, err := c.readLog(ctx, c.db, 0, 100)
			if err != nil || len(log) == 0 {
				t.Fatalf("the log has %d events, %v", len(log), err)
			}
			evt, err := c.decodeEvent(ctx, log[len(log)-1])
			if err != nil {
				t.Fatal(err)
			}
			return evt
		}
		same := func(what string, has, want *Event) {
			t.Helper()
			if !reflect.DeepEqual(has.Data, want.Data) || has.Type != want.Type || has.GlobalSeq != want.GlobalSeq || has.Version != want.Version || !has.At.Equal(want.At) ||
				has.Namespace != want.Namespace || has.AggregateType != want.AggregateType || has.AggregateID != want.AggregateID {
				t.Errorf("%s: it has %+v with %+v, and the log %+v with %+v", what, has, has.Data, want, want.Data)
			}
		}
		letter := func(evt *Event) DeadLetter {
			t.Helper()
			found, err := c.DeadLetters(ctx, 0)
			if err != nil || len(found) != 1 || found[0].Runner != "process:watch" {
				t.Fatalf("%d letters, %v", len(found), err)
			}
			of, err := decodeEnvelope(found[0].Envelope)
			if err != nil || of.Type != evt.Type || of.AggregateType != "Cash" || of.AggregateID != evt.AggregateID || of.Version != evt.Version {
				t.Errorf("the letter says %s, %v", found[0].Envelope, err)
			}
			return found[0]
		}

		id, hand := uuid.New(), uuid.New()
		posts := func(cmd Command) *Event {
			t.Helper()
			if err := c.Dispatch(ctx, cmd); err != nil {
				t.Fatal(err)
			}
			return logged()
		}
		refused := errors.New("refused")
		like := piiPrefix + "R01" // no field of a ledger is protected, so this is a text like any other

		evt := posts(&lawGive[lawCash]{Namespace: "ns", TransferID: id, Maker: uuid.New(), Hand: hand, Amount: 7, Unit: "EUR", Note: "x"})
		if n := delivers("the first delivery", refused, runs); len(n) == 0 {
			t.Fatal("the process has not seen the transfer")
		} else if data, ok := n[0].Data.(*lawPending[lawCash]); !ok || data.Amount != 7 {
			t.Errorf("the process was given %T: %+v", n[0].Data, n[0].Data)
		}
		held := letter(evt)
		if n := delivers("a redrive", nil, func() error { return c.RedriveDeadLetter(ctx, held.ID) }); len(n) != 1 {
			t.Errorf("the redrive made %d reactions", len(n))
		} else {
			same("the redrive", n[0], evt)
		}

		evt = posts(&lawSettle[lawCash]{Namespace: "ns", TransferID: id})
		watch.Retry = &RetryPolicy{Max: 1, Min: time.Minute, MaxBackoff: time.Minute}
		delivers("a delivery that has to wait", NotYet("the bank is closed"), runs)
		clock.Jump(24 * time.Hour)
		if n := delivers("the durable retry", nil, func() error { _, err := c.fireDueTimers(ctx, 1); return err }); len(n) != 1 {
			t.Errorf("the retry made %d reactions", len(n))
		} else {
			same("the retry", n[0], evt)
		}

		watch.Retry = nil
		evt = posts(&lawReturn[lawCash]{Namespace: "ns", TransferID: id, ReturnID: uuid.New(), Amount: 3, Reason: like})
		delivers("the return", refused, runs)
		gone, err := c.DismissDeadLetter(ctx, letter(evt).ID, "told by phone")
		if err != nil || !strings.Contains(string(gone.Envelope), `"CashReturned"`) || !strings.Contains(string(gone.Envelope), like) || !strings.Contains(gone.Error, "refused") {
			t.Errorf("the record of the dismissal is %q, %s, %v", gone.Error, gone.Envelope, err)
		}
		if left, err := c.DeadLetters(ctx, 0); err != nil || len(left) != 0 {
			t.Errorf("left after the dismissal: %+v, %v", left, err)
		}

		// The same step again, at the same time: only its version tells the event from the one before.
		posts(&lawReturn[lawCash]{Namespace: "ns", TransferID: id, ReturnID: uuid.New(), Amount: 3, Reason: like})

		// No schema can publish these events. If a bus brings one all the same, what reads an envelope makes the same event of it.
		log, err := c.readLog(ctx, c.db, 0, 100)
		if err != nil || len(log) != 4 {
			t.Fatalf("the log has %d events, %v", len(log), err)
		}
		ids := map[string]bool{}
		for _, stored := range log {
			want, err := c.decodeEvent(ctx, stored)
			if err != nil {
				t.Fatal(err)
			}
			// SkipStalled asks this before it keeps the error of a projection.
			if known, fields, found, err := c.loggedValues(ctx, c.db, want.GlobalSeq, want.Type, want.AggregateID); err != nil || !found || known == nil || len(fields) != 0 {
				t.Errorf("the log has %s, %t, with the protected fields %q, and can read them: %t, %v", want.Type, found, fields, known != nil, err)
			}
			data, err := json.Marshal(want.Data)
			if err != nil {
				t.Fatal(err)
			}
			env := &Envelope{Service: want.Service, Namespace: want.Namespace, AggregateType: want.AggregateType, AggregateID: want.AggregateID.String(), Version: want.Version,
				GlobalSeq: want.GlobalSeq, Type: want.Type, SchemaVersion: want.SchemaVersion, At: want.At.Format(time.RFC3339Nano), Meta: want.Meta, Data: data}
			came, err := c.eventFromEnvelope(ctx, env)
			if err != nil {
				t.Fatal(err)
			}
			same("the event of an envelope", came, want)
			is, unsure := eventID(came)
			if own, _ := eventID(want); unsure || is != own || ids[is] {
				t.Errorf("%s has the id %q, unsure %t, and in the log %q", want.Type, is, unsure, own)
			}
			ids[is] = true
			// Go reads a member in another spelling, and a letter has it in Loom's.
			sealed, err := c.sealedEnvelope(ctx, c.db, came)
			if err != nil {
				t.Fatal(err)
			}
			// An older release did not say in a retry whether its answer was "not yet". Such a reason is withheld if the event may have a sealed field.
			waits, err := json.Marshal(retryRecord{Process: "watch", Event: sealed, LastError: "refused"})
			if err != nil {
				t.Fatal(err)
			}
			if r := c.waitingRetry(waits, true); r.Reason != "refused" || r.Aggregate != "Cash" {
				t.Errorf("the list of retries says %+v", r)
			}
			spelled := strings.Replace(string(sealed), `"aggregate_type"`, `"Aggregate_Type"`, 1)
			named := namedAsWritten([]byte(spelled))
			back, err := c.openEnvelope(ctx, c.db, named, sealedWhen{})
			if err != nil || spelled == string(sealed) || storedMember(named, "aggregate_type") != "Cash" {
				t.Fatalf("the letter is %s, %v", named, err)
			}
			same("the event of a letter", back, want)
			// What keeps an event without decoding it names it the same.
			raw, err := c.undecodedEnvelope(ctx, stored)
			if err != nil {
				t.Fatal(err)
			}
			raw = markDelivery(raw, 2)
			if of := envelopeInstance(raw); envelopeType(raw) != want.Type || of != (ChildRef{"Cash", "ns", id}) {
				t.Errorf("the undecoded letter is of a %q of %+v: %s", envelopeType(raw), of, raw)
			}
			if back, err = c.openEnvelope(ctx, c.db, raw, sealedWhen{}); err != nil {
				t.Fatalf("the undecoded letter is %s, %v", raw, err)
			}
			same("the event of an undecoded letter", back, want)
		}
	})
}
