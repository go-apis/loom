package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// payBack is a command of an aggregate with a protected field, for which a policy posts a transfer: Person is the hand
// that pays.
type payBack struct {
	CommandBase
	Person string `json:"person"`
}

type paidBack struct {
	Person string `json:"person"`
}

func (*payBack) LoomCommand() string { return "PayBack" }
func (*paidBack) LoomEvent() string  { return "PaidBack" }

// lettersTest is a service in which no hand may owe anything, with a failed command on the ladder after a minute.
func lettersTest(t *testing.T, store e2e.ResourceStore, clock *faultschedule.Clock) *Client {
	t.Helper()
	cfg, books := timerConfig(store), lawRegistry("", &ledgerlaws.Rules{Min: map[string]int64{"Cash hand": 0}})
	keys, err := LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Keys, cfg.RedriveLadder = keys, []time.Duration{time.Minute, time.Minute}
	person := []string{"person"}
	reg := cfg.Registry
	reg.Ledgers = books.Ledgers
	reg.Events = append(append(reg.Events, books.Events...), &EventDef{Name: "PaidBack", SchemaVersion: 1, PII: person, New: func() any { return &paidBack{} }})
	reg.Aggregates[0].Commands = append(reg.Aggregates[0].Commands, &CommandDef{
		Name: "PayBack", PII: person, New: func() Command { return &payBack{} }, Emits: []string{"PaidBack"},
		Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
			return []any{&paidBack{Person: cmd.(*payBack).Person}}, nil
		},
	})
	reg.Policies = append(reg.Policies, &ReactorDef{Name: "pay", Events: []string{"PaidBack"}, React: func(_ context.Context, evt *Event) ([]Command, error) {
		return []Command{&lawPut[lawCash]{Namespace: "ns", TransferID: evt.AggregateID, Hand: uuid.MustParse(evt.Data.(*paidBack).Person), Amount: 5, Unit: "EUR", Note: "x"}}, nil
	}})
	return openTimerTest(t, cfg, clock)
}

// TestLedgerLettersAreSettled: a command that a ledger refuses in a timer or in a batch is a dead letter or a failed item like any
// other. It has the code of the refusal, and says no protected value.
func TestLedgerLettersAreSettled(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// The hand that has nothing, and one that is a protected value.
		hand, person := uuid.New(), uuid.New()
		direct := func() *lawPut[lawCash] {
			return &lawPut[lawCash]{Namespace: "ns", TransferID: uuid.New(), Hand: hand, Amount: 5, Unit: "EUR", Note: "x"}
		}
		led := func() *payBack {
			return &payBack{CommandBase: CommandBase{Namespace: "ns", AggregateID: uuid.New()}, Person: person.String()}
		}
		give := func(t *testing.T, c *Client, to uuid.UUID) {
			t.Helper()
			id := uuid.New()
			if err := errors.Join(
				c.Dispatch(t.Context(), &lawGive[lawCash]{Namespace: "ns", TransferID: id, Maker: uuid.New(), Hand: to, Amount: 5, Unit: "EUR", Note: "x"}),
				c.Dispatch(t.Context(), &lawSettle[lawCash]{Namespace: "ns", TransferID: id})); err != nil {
				t.Fatal(err)
			}
		}
		// says fails if what is stored or answered has the protected value.
		says := func(t *testing.T, what string, v any) string {
			t.Helper()
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), person.String()) {
				t.Errorf("%s says the protected value: %s", what, raw)
			}
			return string(raw)
		}
		refused := func(t *testing.T, what string, l DeadLetter) {
			t.Helper()
			says(t, what, l)
			if l.Failure == nil || l.Failure.Code != CodeInsufficient || !strings.Contains(l.Error, "EUR") {
				t.Errorf("%s: %q with the failure %+v, want the code %s", what, l.Error, l.Failure, CodeInsufficient)
			}
		}
		letters := func(t *testing.T, c *Client) []DeadLetter {
			t.Helper()
			found, err := c.DeadLetters(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			return found
		}

		t.Run("timer", func(t *testing.T) {
			t.Parallel()
			clock := faultschedule.NewClock(timerTestStart)
			c, ctx := lettersTest(t, store.Own(t), clock), operator(t.Context(), "ada")
			one, two := direct(), led()
			timerSchedule(t, c, one, timerTestStart.Add(-2*time.Second), "direct")
			timerSchedule(t, c, two, timerTestStart.Add(-time.Second), "led")
			r := timersOf(t, c, 1)
			for r.step(); len(r.firing) > 0; {
				r.ends()
			}
			found := letters(t, c)
			if len(found) != 2 {
				t.Fatalf("%d letters: %+v", len(found), found)
			}
			for _, l := range found {
				refused(t, "a letter", l)
			}
			rec := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, "GET", "/dead_letters", nil))
			if body := rec.Body.String(); rec.Code != 200 || strings.Count(body, `"code":"`+CodeInsufficient+`"`) != 2 || strings.Contains(body, person.String()) ||
				!strings.Contains(body, `"amount":"5"`) {
				t.Errorf("GET /dead_letters: %d %s", rec.Code, body)
			}

			// Neither a redrive by hand nor one of the ladder changes what is wrong.
			for _, l := range found {
				var short *InsufficientError
				if err := c.RedriveDeadLetter(ctx, l.ID); !errors.As(err, &short) {
					t.Errorf("redriven while the hand has nothing: %v", err)
				}
			}
			clock.Jump(2 * time.Minute)
			if err := c.redriveDue(ctx); err != nil {
				t.Fatal(err)
			}
			for _, l := range letters(t, c) {
				refused(t, "a letter after the ladder", l)
				if l.Redrives != 1 {
					t.Errorf("the ladder has redriven it %d times", l.Redrives)
				}
			}

			gone, err := c.DismissDeadLetter(ctx, found[1].ID, "paid in another way")
			if err != nil {
				t.Fatal(err)
			}
			refused(t, "the record", gone.DeadLetter)
			if err := c.RedriveDeadLetter(ctx, found[1].ID); !errors.Is(err, ErrDeadLetterDismissed) {
				t.Errorf("a dismissed letter is redriven: %v", err)
			}
			give(t, c, hand)
			if err := c.RedriveDeadLetter(ctx, found[0].ID); err != nil {
				t.Fatalf("redriven once the hand has enough: %v", err)
			}
			if left := letters(t, c); len(left) != 0 {
				t.Errorf("left: %+v", left)
			}
			if got := stepsNow(t, c, "Cash", one.TransferID); !slices.Equal(got, []string{"CashPending"}) {
				t.Errorf("the redriven transfer has the steps %q", got)
			}
			if got := stepsNow(t, c, "Cash", two.AggregateID); len(got) != 0 {
				t.Errorf("the dismissed one has the steps %q", got)
			}
		})

		// No field of a ledger is protected, so a text that begins like a sealed one is what its author wrote: with or without keys the
		// record of a dismissal keeps the error, its code and the text.
		for _, keyed := range []bool{true, false} {
			t.Run(map[bool]string{true: "a text like a sealed one", false: "a text like a sealed one, without keys"}[keyed], func(t *testing.T) {
				t.Parallel()
				clock, cfg := faultschedule.NewClock(timerTestStart), timerConfig(store.Own(t))
				books := lawRegistry("", &ledgerlaws.Rules{Min: map[string]int64{"Cash hand": 0}})
				cfg.Registry.Ledgers, cfg.Registry.Events = books.Ledgers, append(cfg.Registry.Events, books.Events...)
				if keyed {
					keys, err := LocalKeys(bytes.Repeat([]byte("k"), 32))
					if err != nil {
						t.Fatal(err)
					}
					cfg.Keys = keys
				}
				c, ctx := openTimerTest(t, cfg, clock), operator(t.Context(), "ada")
				cmd := direct()
				cmd.Note = piiPrefix + "x"
				timerSchedule(t, c, cmd, timerTestStart.Add(-time.Second), "like")
				r := timersOf(t, c, 1)
				for r.step(); len(r.firing) > 0; {
					r.ends()
				}
				found := letters(t, c)
				if len(found) != 1 {
					t.Fatalf("%d letters: %+v", len(found), found)
				}
				refused(t, "the letter", found[0])
				gone, err := c.DismissDeadLetter(ctx, found[0].ID, "paid in another way")
				if err != nil {
					t.Fatal(err)
				}
				refused(t, "the record", gone.DeadLetter)
				if gone.Error != found[0].Error || !reflect.DeepEqual(gone.Failure, found[0].Failure) || !strings.Contains(string(gone.Envelope), cmd.Note) {
					t.Errorf("the record is %q, %+v, %s, and the letter was %q, %+v", gone.Error, gone.Failure, gone.Envelope, found[0].Error, found[0].Failure)
				}
				// A name alone makes no ledger: before this one an aggregate may have had a command or an event of that name, with a field that was protected.
				for runner, envelope := range map[string]string{
					"timer":         `{"command_type":"PostPutCash","command":{"namespace":"ns","aggregate_id":"` + uuid.NewString() + `","name":"` + piiPrefix + `x"}}`,
					"process:watch": `{"type":"CashReturned","service":"Lease","namespace":"ns","aggregate_type":"Purse","aggregate_id":"` + uuid.NewString() + `","data":{"name":"` + piiPrefix + `x"}}`,
				} {
					old, err := c.protectLetter(ctx, DeadLetter{Runner: runner, Envelope: json.RawMessage(envelope), Error: "no such person: Ada"}, sealedWhen{})
					if err != nil || old.Error != withheldError {
						t.Errorf("a letter of %s from before the ledger says %q, %v", runner, old.Error, err)
					}
				}
			})
		}

		t.Run("batch", func(t *testing.T) {
			t.Parallel()
			own, clock, ctx := store.Own(t), faultschedule.NewClock(timerTestStart), t.Context()
			c := lettersTest(t, own, clock)
			one, two := direct(), led()
			var batch uuid.UUID
			run := func(cmds ...Command) []BatchFailure {
				t.Helper()
				id, err := c.EnqueueBatch(ctx, "ns", cmds)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.batchStep(ctx); err != nil {
					t.Fatal(err)
				}
				batch = id
				failed, err := c.BatchFailures(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				return failed
			}
			failed := run(one, two)
			if len(failed) != 2 {
				t.Fatalf("%d items failed: %+v", len(failed), failed)
			}
			for i, f := range failed {
				says(t, "a failed item", f)
				if f.Code != CodeInsufficient || f.Details["asked"] != "5" || !strings.Contains(f.Error, "EUR") {
					t.Errorf("item %d: %+v", i, f)
				}
			}
			if got := failed[0].Details["account_id"]; got != hand.String() {
				t.Errorf("the account that has nothing is %q, want %q: nothing of it is protected", got, hand)
			}
			// A build without the ledger, as after a rollback, gives them with their codes too.
			without := openTimerTest(t, timerConfig(own), clock)
			if got, err := without.BatchFailures(ctx, batch); err != nil || !reflect.DeepEqual(got, failed) {
				t.Errorf("a build without the ledger lists %+v, %v, want %+v", got, err, failed)
			}
			var kept string
			if err := c.db.QueryRow(ctx, `SELECT refusal FROM loom_ledger_batch_refusals WHERE seq=$1`, failed[1].Seq).Scan(&kept); err != nil {
				t.Fatal(err)
			}
			says(t, "the stored refusal", kept)
			// It can be sent again as it is.
			give(t, c, hand)
			again, err := c.decodeCommand(failed[0].CommandType, failed[0].Command)
			if err != nil {
				t.Fatal(err)
			}
			if failed := run(again); len(failed) != 0 {
				t.Errorf("sent again: %+v", failed)
			}
			if got := stepsNow(t, c, "Cash", one.TransferID); !slices.Equal(got, []string{"CashPending"}) {
				t.Errorf("it has the steps %q", got)
			}
		})
	})
}
