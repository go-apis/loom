package e2e_test

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// olderPostPay and olderPending are what loom generate wrote before the transfer
// Pay was given its field method.
type olderPostPay struct {
	Namespace  string                `json:"namespace"`
	TransferID uuid.UUID             `json:"transfer_id"`
	Org        booksgen.PayoutsOrg   `json:"org"`
	Payee      booksgen.PayoutsPayee `json:"payee"`
	Amount     int64                 `json:"amount"`
	Unit       string                `json:"unit"`
	PaymentID  uuid.UUID             `json:"payment_id"`
	At         time.Time             `json:"at,omitzero"`
	Replaces   uuid.UUID             `json:"replaces,omitzero"`
}

func (*olderPostPay) LoomCommand() string                 { return "PostPay" }
func (c olderPostPay) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }

type olderPending struct {
	Amount     int64      `json:"amount"`
	At         time.Time  `json:"at"`
	CountsFrom time.Time  `json:"counts_from"`
	From       string     `json:"from"`
	FromId     uuid.UUID  `json:"from_id"`
	PaymentId  *uuid.UUID `json:"payment_id"`
	Replaces   *uuid.UUID `json:"replaces"`
	To         string     `json:"to"`
	ToId       uuid.UUID  `json:"to_id"`
	Transfer   string     `json:"transfer"`
	Unit       string     `json:"unit"`
}

func (*olderPending) LoomEvent() string { return "PayoutsPending" }

type olderStockPending struct{ olderPending }

func (*olderStockPending) LoomEvent() string { return "StockPending" }

// olderReceive is the command of a build from before Receive was given any field.
type olderReceive struct {
	Namespace  string              `json:"namespace"`
	TransferID uuid.UUID           `json:"transfer_id"`
	Shelf      booksgen.StockShelf `json:"shelf"`
	Amount     int64               `json:"amount"`
	At         time.Time           `json:"at,omitzero"`
	Replaces   uuid.UUID           `json:"replaces,omitzero"`
}

func (*olderReceive) LoomCommand() string                 { return "PostReceive" }
func (c olderReceive) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }

// olderBooks is the build from before the fields, on the same store.
func (b *ledgerBooks) olderBooks() *loom.Client {
	b.t.Helper()
	reg := books.NewRegistry()
	for i, tr := range reg.Ledgers[1].Transfers {
		if tr.Name == "Pay" {
			reg.Ledgers[1].Transfers[i].New = func() loom.Command { return &olderPostPay{} }
		}
	}
	reg.Ledgers[2].Transfers[0].New = func() loom.Command { return &olderReceive{} }
	for _, e := range reg.Events {
		switch e.Name {
		case "PayoutsPending":
			e.New = func() any { return &olderPending{} }
		case "PayoutsSettled":
			e.New = func() any { return &olderSettled{} }
		case "StockPending":
			e.New = func() any { return &olderStockPending{} }
		}
	}
	// what reads the event by its new type is not in this test
	reg.Projections, reg.Processes = nil, nil
	c, err := loom.New(loom.Config{DB: b.store.DB, SQLitePath: b.store.SQLitePath, Registry: reg, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			b.t.Error(err)
		}
	})
	return c
}

// testPostOlderBuild: a build that lacks a field of a stored command does not run it
// without the field. It is left for one that has it. A field that is not set stops
// no build, and both builds then take a repeat for the same transfer.
func testPostOlderBuild(t *testing.T, b *ledgerBooks) {
	older := b.olderBooks()
	ctx := t.Context()
	by := func(method booksgen.PayMethod) *booksgen.PostPay {
		cmd := pay(uuid.New(), uuid.New(), 5)
		cmd.Method = method
		return cmd
	}
	said := func(cmd *booksgen.PostPay) *olderPostPay {
		return &olderPostPay{Namespace: cmd.Namespace, TransferID: cmd.TransferID, Org: cmd.Org, Payee: cmd.Payee, Amount: cmd.Amount, Unit: cmd.Unit, PaymentID: cmd.PaymentID, At: cmd.At}
	}
	repeated := func(what string, cmd *booksgen.PostPay) {
		t.Helper()
		after := b.everything()
		if !strings.Contains(after, cmd.TransferID.String()) {
			t.Fatalf("%s: it is not posted", what)
		}
		if err := b.Dispatch(ctx, cmd); err != nil {
			t.Errorf("%s, then the same: %v", what, err)
		}
		err := older.Dispatch(ctx, said(cmd))
		var mismatch *loom.TransferMismatchError
		if cmd.Method == "" && err != nil || cmd.Method != "" && (!errors.As(err, &mismatch) || !slices.Equal(mismatch.Fields, []string{"method"})) {
			t.Errorf("%s, then by the older build: got %v", what, err)
		}
		other := *cmd
		other.Method = booksgen.PayMethodWire
		if err := b.refused("another transfer", &other); !errors.As(err, &mismatch) || !slices.Equal(mismatch.Fields, []string{"method"}) {
			t.Errorf("%s, then by another method: got %v", what, err)
		}
		if got := b.everything(); got != after {
			t.Errorf("%s: a repeat wrote\n%s", what, got)
		}
	}
	refusal := func(what, got string) {
		t.Helper()
		if !strings.Contains(got, "PostPay") || !strings.Contains(got, `"method"`) || !strings.Contains(got, "this build") {
			t.Errorf("%s: got %q, want what the build lacks", what, got)
		}
	}

	// a plan stays, and the newer build runs it
	set := by(booksgen.PayMethodAch)
	plan, err := b.Plan(ctx, set, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := older.RunPlan(ctx, "eu", plan.ID); err == nil {
		t.Error("the older build ran a plan without its method")
	} else {
		refusal("a plan", err.Error())
	}
	if got := b.everything(); got != "" {
		t.Fatalf("the refused plan wrote\n%s", got)
	}
	if err := b.RunPlan(ctx, "eu", plan.ID); err != nil {
		t.Fatal(err)
	}
	repeated("a plan", set)

	unset := by("")
	if plan, err = b.Plan(ctx, unset, 0); err != nil {
		t.Fatal(err)
	}
	if err := older.RunPlan(ctx, "eu", plan.ID); err != nil {
		t.Fatalf("a plan without a method: %v", err)
	}
	repeated("a plan without a method", unset)

	// the newer build posts at once
	set, unset = by(booksgen.PayMethodAch), by("")
	b.must(set, unset)
	repeated("at once", set)
	repeated("at once without a method", unset)

	// the older build is given the newer command itself: its event has no method, so it
	// posts nothing rather than a transfer that has lost it
	set, unset = by(booksgen.PayMethodAch), by("")
	before := b.everything()
	if err := older.Dispatch(ctx, set); err == nil {
		t.Error("the older build posted a transfer without its method")
	} else {
		refusal("at once by the older build", err.Error())
	}
	if _, err := older.Plan(ctx, set, 0); err == nil {
		t.Error("the older build planned a transfer without its method")
	}
	if got := b.everything(); got != before {
		t.Errorf("the refused transfer wrote\n%s", got)
	}
	b.must(set)
	if err := errors.Join(older.Dispatch(ctx, set), older.Dispatch(ctx, unset), older.Dispatch(ctx, unset)); err != nil {
		t.Errorf("the same by the older build, and one without a method: %v", err)
	}
	repeated("at once, asked of the older build first", set)
	repeated("at once by the older build without a method", unset)

	// only the older build runs timers and batches
	if err := older.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	set, unset = by(booksgen.PayMethodAch), by("")
	inBatch, inBatchUnset := by(booksgen.PayMethodAch), by("")
	for _, cmd := range []loom.Command{set, unset} {
		if err := b.Schedule(ctx, loom.After(cmd, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if failed := b.runStored("batch", []loom.Command{inBatch, inBatchUnset}); len(failed) != 1 {
		t.Errorf("of the batch failed: %v, want the one with a method", failed)
	} else {
		refusal("a batch", failed[0])
	}
	waitFor(t, ctx, "the timers to fire", func() bool {
		return b.lines(`SELECT COUNT(*) FROM loom_timers WHERE command_type='PostPay'`)[0] == "0"
	})
	letters, err := b.DeadLetters(ctx, 0)
	if err != nil || len(letters) != 1 {
		t.Fatalf("the dead letters are %+v, %v, want the timer with a method", letters, err)
	}
	refusal("a timer", letters[0].Error)
	if err := older.RedriveDeadLetter(ctx, letters[0].ID); err == nil {
		t.Error("the older build ran the timer again without its method")
	}
	if err := b.RedriveDeadLetter(ctx, letters[0].ID); err != nil {
		t.Fatal(err)
	}
	b.must(inBatch) // whoever sent the batch reads why it failed, and asks again
	repeated("a timer", set)
	repeated("a timer without a method", unset)
	repeated("a batch", inBatch)
	repeated("a batch without a method", inBatchUnset)
	b.sound()
}

// testPostFieldsOfAnother: one build posts a transfer and another, which has more or
// fewer fields, repeats it. That is the same transfer only if the caller of the
// one with the fields set none: a zero that was given is not one that was left.
func testPostFieldsOfAnother(t *testing.T, b *ledgerBooks) {
	older := b.olderBooks()
	type ask struct {
		what, field string
		set         bool
		cmd         *booksgen.PostReceive
	}
	var asks []ask
	add := func(what, field string, change func(*booksgen.PostReceive)) {
		cmd := &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 5}
		if change != nil {
			change(cmd)
		}
		// the Go value of the field says whether its caller set it
		set, v := false, reflect.ValueOf(*cmd)
		for i := range v.NumField() {
			if v.Type().Field(i).Tag.Get("json") == field {
				at, date := v.Field(i).Interface().(time.Time)
				set = !v.Field(i).IsZero() && !(date && at.IsZero())
			}
		}
		asks = append(asks, ask{what, field, set, cmd})
	}
	for what, tc := range contentCases() {
		if tc.field != "at" { // which both builds have
			add(what, tc.field, tc.set)
			add(what+", the other", tc.field, tc.other)
		}
	}
	said := func(cmd *booksgen.PostReceive) *olderReceive {
		return &olderReceive{Namespace: cmd.Namespace, TransferID: cmd.TransferID, Shelf: cmd.Shelf, Amount: cmd.Amount}
	}
	check := func(a ask, way string, err error) {
		t.Helper()
		var mismatch *loom.TransferMismatchError
		if !a.set && err != nil || a.set && (!errors.As(err, &mismatch) || !slices.Equal(mismatch.Fields, []string{a.field})) {
			t.Errorf("%s, %s: got %v, and the caller set the field: %v", a.what, way, err, a.set)
		}
	}
	var newerFirst, olderFirst []loom.Command
	for i := range asks {
		newerFirst = append(newerFirst, asks[i].cmd)
	}
	b.must(newerFirst...)
	for _, a := range asks {
		check(a, "then by the older build", older.Dispatch(t.Context(), said(a.cmd)))
	}
	for i := range asks {
		again := *asks[i].cmd
		again.TransferID = uuid.New()
		asks[i].cmd = &again
		olderFirst = append(olderFirst, said(&again))
	}
	if err := older.Dispatch(t.Context(), olderFirst...); err != nil {
		t.Fatal(err)
	}
	for _, a := range asks {
		check(a, "first by the older build", b.Dispatch(t.Context(), a.cmd))
	}
	if got, want := strings.Count(b.everything(), "StockPending"), 2*len(asks); got != want {
		t.Errorf("%d transfers are posted, want %d", got, want)
	}
	b.sound()
}
