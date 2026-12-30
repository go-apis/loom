package e2e_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// payouts is an organisation that pays one payee, through one provider of several.
type payouts struct {
	*ledgerBooks
	org, payee, provider uuid.UUID
}

const (
	hundred = 100_00000000 // at scale 8
	feeOf   = 1_23456789   // a fee that is not rounded to cents
)

// asks is a payment of a hundred and its fee, not posted yet.
func (p *payouts) asks() (*booksgen.PostPay, *booksgen.PostFee) {
	return pay(p.org, p.payee, hundred), p.fee()
}

func (p *payouts) fee() *booksgen.PostFee {
	return &booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(p.org), Amount: feeOf, Unit: "USD"}
}

// processed is a payment that was processed: it is owed to the payee, and the fee is taken.
func (p *payouts) processed() (*booksgen.PostPay, *booksgen.PostFee) {
	p.t.Helper()
	paid, fee := p.asks()
	p.must(paid, fee)
	return paid, fee
}

// sent is a payment that went to the provider with its batch.
func (p *payouts) sent() (*booksgen.PostPay, *booksgen.PostFee, *booksgen.PostPayOut) {
	p.t.Helper()
	paid, fee := p.processed()
	out := payOut(p.payee, p.provider, hundred)
	p.must(settle(paid.TransferID), out)
	return paid, fee, out
}

// is checks the balance of each side. What the payee has available is what is ready to be sent.
func (p *payouts) is(when string, org, payeeAvailable, payee, providerAvailable, provider int64) {
	p.t.Helper()
	p.has(when, booksgen.PayoutsOrg(p.org), "USD", org, org)
	p.has(when, booksgen.PayoutsPayee(p.payee), "USD", payeeAvailable, payee)
	p.has(when, booksgen.PayoutsProvider(p.provider), "USD", providerAvailable, provider)
}

func (p *payouts) states(want map[uuid.UUID]string) {
	p.t.Helper()
	for id, state := range want {
		if got := p.stateOf(id); got != state {
			p.t.Errorf("transfer %s is %q, want %q", id, got, state)
		}
	}
}

// testExamplePayouts: a service that pays people out through providers says each thing that
// happens to a payment with the steps of a ledger. A subtest is a line of the table in
// docs/notes/ledgers.md. What belongs together is one dispatch.
func testExamplePayouts(t *testing.T, store e2e.ResourceStore) {
	b := openBooks(t, store)
	line := func(name string, test func(t *testing.T, p *payouts)) {
		t.Run(name, func(t *testing.T) {
			own := *b
			own.t = t
			test(t, &payouts{ledgerBooks: &own, org: uuid.New(), payee: uuid.New(), provider: uuid.New()})
		})
	}

	line("processed", func(t *testing.T, p *payouts) {
		// the payment is approved in its aggregate, and a policy posts Pay with it
		payment := loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}
		p.must(&booksgen.Approve{CommandBase: payment, Org: p.org, Payee: p.payee, Amount: hundred}, p.fee())
		p.is("processed", -hundred-feeOf, 0, hundred, 0, 0)
		p.states(map[uuid.UUID]string{payment.AggregateID: "pending 1"})
	})

	line("the batch is sent", func(t *testing.T, p *payouts) {
		paid, _, out := p.sent()
		p.is("sent", -hundred-feeOf, 0, 0, 0, hundred)
		p.states(map[uuid.UUID]string{paid.TransferID: "settled 2", out.TransferID: "pending 1"})
	})

	line("the provider confirms", func(t *testing.T, p *payouts) {
		_, _, out := p.sent()
		p.must(settle(out.TransferID))
		// the payee is owed the same as before the confirmation
		p.is("confirmed", -hundred-feeOf, 0, 0, hundred, hundred)
	})

	line("not claimed yet", func(t *testing.T, p *payouts) {
		_, _, out := p.sent()
		// nothing is posted, and nothing ends it: PayOut has no timeout. It is in the list of what waits
		for _, l := range p.Registry().Ledgers {
			for _, tr := range l.Transfers {
				if tr.Name == "PayOut" && tr.Timeout != 0 {
					t.Errorf("a PayOut fails by itself after %s, and the provider may still pay it", tr.Timeout)
				}
			}
		}
		waiting, err := p.PendingTransfers(t.Context(), 0, 0, 1000)
		if err != nil {
			t.Fatal(err)
		}
		found := 0
		for _, w := range waiting {
			if w.ID == out.TransferID {
				found++
			}
		}
		if found != 1 {
			t.Errorf("the payout is %d times in the list of what waits", found)
		}
		p.is("not claimed", -hundred-feeOf, 0, 0, 0, hundred)
	})

	line("within the platform", func(t *testing.T, p *payouts) {
		paid, fee := p.asks()
		p.must(paid, fee, settle(paid.TransferID))
		p.is("within the platform", -hundred-feeOf, hundred, hundred, 0, 0)
	})

	line("refused before it was paid", func(t *testing.T, p *payouts) {
		paid, _ := p.processed()
		p.must(p.fee()) // for the failure
		p.is("refused", -hundred-2*feeOf, 0, hundred, 0, 0)
		p.states(map[uuid.UUID]string{paid.TransferID: "pending 1"}) // it is still owed
	})

	line("refused after it was sent", func(t *testing.T, p *payouts) {
		for _, confirmed := range []bool{false, true} {
			p.org, p.payee, p.provider = uuid.New(), uuid.New(), uuid.New()
			paid, _, out := p.sent()
			var undone loom.Command = fail(out.TransferID)
			wantOut := "failed 2 R03"
			if confirmed {
				p.must(settle(out.TransferID))
				undone, wantOut = giveBack(out.TransferID, hundred), "returned 3 R10"
			}
			next := inPlaceOf(paid)
			// all or none: in the wrong order the new one replaces a payment that has not come back
			p.refused("replaces must name", undone, next, giveBack(paid.TransferID, hundred))
			p.must(undone, giveBack(paid.TransferID, hundred), next)
			p.is("refused after it was sent", -hundred-feeOf, 0, hundred, 0, 0)
			p.states(map[uuid.UUID]string{paid.TransferID: "returned 3 R10", out.TransferID: wantOut, next.TransferID: "pending 1"})
		}
	})

	line("cancelled or written off", func(t *testing.T, p *payouts) {
		paid, fee := p.processed()
		p.must(fail(paid.TransferID), giveBack(fee.TransferID, feeOf))
		p.is("cancelled", 0, 0, 0, 0, 0)

		// one that had settled, within the platform
		paid, fee = p.processed()
		p.must(settle(paid.TransferID))
		p.must(giveBack(paid.TransferID, hundred), giveBack(fee.TransferID, feeOf))
		p.is("written off", 0, 0, 0, 0, 0)
	})

	line("a replacement is created", func(t *testing.T, p *payouts) {
		paid, _ := p.processed()
		// nothing is posted. It could not be: the old payment is still owed
		p.refused("replaces must name", inPlaceOf(paid))
		p.is("a replacement that is not released", -hundred-feeOf, 0, hundred, 0, 0)
	})

	line("a replacement is released", func(t *testing.T, p *payouts) {
		paid, _ := p.processed()
		next := inPlaceOf(paid)
		p.must(fail(paid.TransferID), next)
		p.is("released", -hundred-feeOf, 0, hundred, 0, 0)
		p.states(map[uuid.UUID]string{paid.TransferID: "failed 2 R03", next.TransferID: "pending 1"})

		// it is released once: another one would be paid as well
		wantReplaced(t, p.refused("", inPlaceOf(paid)), paid.TransferID, next.TransferID)
	})

	line("covered by a payment that exists", func(t *testing.T, p *payouts) {
		exists, _ := p.processed()
		paid, fee := p.processed()
		p.must(fail(paid.TransferID), giveBack(fee.TransferID, feeOf))
		p.is("covered", -hundred-feeOf, 0, hundred, 0, 0)
		p.states(map[uuid.UUID]string{exists.TransferID: "pending 1", paid.TransferID: "failed 2 R03"})
	})

	line("reopened", func(t *testing.T, p *payouts) {
		paid, fee := p.processed()
		again, feeAgain := inPlaceOf(paid), p.fee()
		feeAgain.Replaces = fee.TransferID
		// neither was taken off, so there is nothing to post, and Replaces sees to it
		p.refused("replaces must name", again)
		p.refused("replaces must name", feeAgain)
		p.is("reopened, and still owed", -hundred-feeOf, 0, hundred, 0, 0)

		p.must(fail(paid.TransferID), giveBack(fee.TransferID, feeOf))
		p.is("cancelled", 0, 0, 0, 0, 0)
		p.must(again, feeAgain)
		p.is("reopened", -hundred-feeOf, 0, hundred, 0, 0)
	})

	line("sent again through another provider", func(t *testing.T, p *payouts) {
		_, _, out := p.sent()
		other := uuid.New()
		next := payOut(p.payee, other, hundred)
		next.Replaces = out.TransferID
		p.refused("replaces must name", next) // the first provider may still pay it
		p.must(fail(out.TransferID), next)
		p.is("sent again", -hundred-feeOf, 0, 0, 0, 0)
		p.has("sent again", booksgen.PayoutsProvider(other), "USD", 0, hundred)
	})

	line("the bank says it again", func(t *testing.T, p *payouts) {
		paid, fee, out := p.sent()
		at := settle(out.TransferID)
		at.At = time.Date(2026, 2, 3, 0, 0, 0, 0, time.UTC)
		p.must(at)
		p.same(at, out, settle(paid.TransferID), fee, paid)
	})
	b.proven()
}
