package loomtest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/ledgerbook"
)

// --- ledgers ---

// LedgerScenario holds the ledgers of a service in memory. It runs their commands and answers the reads of a loom.Client,
// by the rules of the runtime and with its errors:
//
//	books := loomtest.Ledgers(t, reg).
//		Given(&loomgen.PostPay{Namespace: "eu", TransferID: id, Org: org, Payee: payee, Amount: 500, Unit: "USD"}).
//		When(&loomgen.SettlePayouts{Namespace: "eu", TransferID: id})
//	balance, err := books.Balance(t.Context(), "eu", payee, "USD") // 500 available
//
// It is a loom.LedgerReader. As Reader.Ledgers it is what a handler or a reaction reads with loom.Balance, loom.Total and
// loom.Transfer, and what the timers and looks of a scenario post to.
//
// Loom's dates are time.Now(), so inside a synctest bubble they are the bubble's. A transfer that is pending for longer
// than its timeout has failed by the time that anything is asked.
//
// Not here: the policies and processes that a step starts, a gate (@role, @allow), and the refusal of a transfer for which
// a yearly total has no room in 64 bits. Balances are never held, as nothing can damage them.
type LedgerScenario struct {
	t      testing.TB
	book   ledgerBook
	events []any
	err    error
	ran    bool
}

type ledgerBook interface {
	loom.LedgerReader
	BalanceAt(context.Context, loom.BalanceQuery) (loom.LedgerBalance, error)
	Statement(context.Context, loom.StatementQuery) ([]loom.StatementEntry, error)
	Takes(loom.Command) bool
	Dispatch(...loom.Command) ([]any, error)
}

// Ledgers starts a scenario with empty accounts.
func Ledgers(t testing.TB, reg *loom.Registry) *LedgerScenario {
	t.Helper()
	if len(reg.Ledgers) == 0 {
		t.Fatalf("loomtest: service %s has no ledger", reg.Service)
	}
	return &LedgerScenario{t: t, book: ledgerbook.Open(reg).(ledgerBook)}
}

// Given runs commands of the ledgers, each in a unit of work of its own, and none may be refused.
func (s *LedgerScenario) Given(cmds ...loom.Command) *LedgerScenario {
	s.t.Helper()
	for _, cmd := range cmds {
		if _, err := s.book.Dispatch(cmd); err != nil {
			s.t.Fatalf("loomtest: given %s: %v", cmd.LoomCommand(), err)
		}
	}
	return s
}

// When runs commands of the ledgers in one unit of work: if one is refused, none has happened.
func (s *LedgerScenario) When(cmds ...loom.Command) *LedgerScenario {
	s.ran = true
	s.events, s.err = s.book.Dispatch(cmds...)
	return s
}

// Err is why the last When was refused, nil if it was not: for errors.As.
func (s *LedgerScenario) Err() error { return s.err }

// Events are those of the last When.
func (s *LedgerScenario) Events() []any { return s.events }

// Then asserts the events of the last When, in order, by JSON equality. They have the dates of the steps, which are those
// of the commands, or time.Now().
func (s *LedgerScenario) Then(want ...loom.DomainEvent) *LedgerScenario {
	s.t.Helper()
	s.mustRun()
	if s.err != nil {
		s.t.Fatalf("loomtest: the ledger refused: %v", s.err)
	}
	if len(s.events) != len(want) {
		s.t.Fatalf("loomtest: %d events, want %d:\n got: %s\nwant: %s", len(s.events), len(want), dump(s.events), dumpDE(want))
	}
	for i := range want {
		if !sameJSON(s.events[i], want[i]) {
			s.t.Fatalf("loomtest: event %d differs:\n got: %s\nwant: %s", i, js(s.events[i]), js(want[i]))
		}
	}
	return s
}

// ThenNothing asserts that the last When was a repeat, which does nothing.
func (s *LedgerScenario) ThenNothing() *LedgerScenario {
	s.t.Helper()
	return s.Then()
}

// ThenError asserts that the last When was refused.
func (s *LedgerScenario) ThenError(contains string) *LedgerScenario {
	s.t.Helper()
	s.mustRun()
	if s.err == nil || !strings.Contains(s.err.Error(), contains) {
		s.t.Fatalf("loomtest: want error containing %q, got err=%v events=%s", contains, s.err, dump(s.events))
	}
	return s
}

func (s *LedgerScenario) mustRun() {
	s.t.Helper()
	if !s.ran {
		s.t.Fatalf("loomtest: call When before Then")
	}
}

// Balance is loom.Client.Balance.
func (s *LedgerScenario) Balance(ctx context.Context, namespace string, account loom.AccountRef, unit string) (loom.LedgerBalance, error) {
	return s.book.Balance(ctx, namespace, account, unit)
}

// BalanceAt is loom.Client.BalanceAt.
func (s *LedgerScenario) BalanceAt(ctx context.Context, query loom.BalanceQuery) (loom.LedgerBalance, error) {
	return s.book.BalanceAt(ctx, query)
}

// Statement is loom.Client.Statement.
func (s *LedgerScenario) Statement(ctx context.Context, query loom.StatementQuery) ([]loom.StatementEntry, error) {
	return s.book.Statement(ctx, query)
}

// Total is loom.Client.Total.
func (s *LedgerScenario) Total(ctx context.Context, query loom.TotalQuery) (loom.LedgerTotal, error) {
	return s.book.Total(ctx, query)
}

// Transfer is loom.Client.Transfer.
func (s *LedgerScenario) Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*loom.LedgerTransfer, error) {
	return s.book.Transfer(ctx, ledger, namespace, id)
}

var errNoLedgers = errors.New("loomtest: this Reader reads no ledgers: set Reader.Ledgers, to Ledgers(t, reg) for example")

// Balance reads Ledgers.
func (r *Reader) Balance(ctx context.Context, namespace string, account loom.AccountRef, unit string) (loom.LedgerBalance, error) {
	if r.Ledgers == nil {
		return loom.LedgerBalance{}, errNoLedgers
	}
	return r.Ledgers.Balance(ctx, namespace, account, unit)
}

// Total reads Ledgers.
func (r *Reader) Total(ctx context.Context, query loom.TotalQuery) (loom.LedgerTotal, error) {
	if r.Ledgers == nil {
		return loom.LedgerTotal{}, errNoLedgers
	}
	return r.Ledgers.Total(ctx, query)
}

// Transfer reads Ledgers.
func (r *Reader) Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*loom.LedgerTransfer, error) {
	if r.Ledgers == nil {
		return nil, errNoLedgers
	}
	return r.Ledgers.Transfer(ctx, ledger, namespace, id)
}
