package loom

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// BenchmarkLedger measures transfers between accounts that have a minimum of 0, with the ledger, and with what a service writes without
// one: an aggregate for each account, which folds its balance and refuses to go below zero. A transfer is there two commands in one dispatch.
//
//	go test -run '^$' -bench '^BenchmarkLedger$' -benchtime 1000x .
//
// docs/measurements/ledger.md has what it says.
func BenchmarkLedger(b *testing.B) {
	for _, store := range []string{"postgres", "sqlite"} {
		for _, busy := range []string{"one busy account", "many accounts"} {
			for _, callers := range []int{1, 8} {
				for _, way := range benchWays {
					b.Run(fmt.Sprintf("%s/%s/callers=%d/%s", store, busy, callers, way.name), func(b *testing.B) {
						l := way.open(b, store, true)
						l.fund(b, b.N+1)
						b.ReportAllocs()
						b.ResetTimer()
						benchCalls(b, callers, func(ctx context.Context, i int) error {
							from := 0
							if busy == "many accounts" {
								from = i % benchAccounts
							}
							return l.pay(ctx, i, from, (from+1+i*7%(benchAccounts-1))%benchAccounts)
						})
						b.StopTimer()
						l.check(b)
					})
				}
			}
		}
	}
}

// BenchmarkLedgerComesBack has many payments of one payer that fail, or come back after they had settled, reported by 8 callers at once.
//
//	go test -run '^$' -bench '^BenchmarkLedgerComesBack$' -benchtime 1000x .
func BenchmarkLedgerComesBack(b *testing.B) {
	for _, store := range []string{"postgres", "sqlite"} {
		for _, how := range []string{"failed", "returned"} {
			for _, way := range benchWays {
				b.Run(fmt.Sprintf("%s/%s/%s", store, how, way.name), func(b *testing.B) {
					l := way.open(b, store, false)
					l.fund(b, b.N+1)
					benchCalls(b, 8, func(ctx context.Context, i int) error { return l.pay(ctx, i, 0, 1+i%(benchAccounts-1)) })
					if how == "returned" {
						benchCalls(b, 8, l.settle)
					}
					b.ReportAllocs()
					b.ResetTimer()
					benchCalls(b, 8, func(ctx context.Context, i int) error { return l.back(ctx, i, 1+i%(benchAccounts-1), how) })
					b.StopTimer()
					l.check(b)
				})
			}
		}
	}
}

const benchAccounts = 1000

// benchCalls makes b.N calls, so many at a time.
func benchCalls(b *testing.B, callers int, call func(context.Context, int) error) {
	b.Helper()
	var next atomic.Int64
	var wg sync.WaitGroup
	began := time.Now()
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < b.N; i = int(next.Add(1)) - 1 {
				if err := call(b.Context(), i); err != nil {
					b.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	b.ReportMetric(float64(b.N)/time.Since(began).Seconds(), "transfers/s")
}

// benchMoney is one way to keep the accounts, which are numbers from 0.
type benchMoney interface {
	// fund gives each account that much.
	fund(b *testing.B, amount int)
	pay(ctx context.Context, i, from, to int) error
	settle(ctx context.Context, i int) error
	// back gives the payment to the account 0 again.
	back(ctx context.Context, i, from int, how string) error
	// check is that no money was made or lost.
	check(b *testing.B)
}

var benchWays = []struct {
	name string
	open func(b *testing.B, store string, instant bool) benchMoney
}{
	{"ledger", func(b *testing.B, store string, instant bool) benchMoney {
		rules := &ledgerlaws.Rules{Instant: []string{"Cash Give"}, Min: map[string]int64{"Cash hand": 0}}
		if instant {
			rules.Instant = append(rules.Instant, "Cash Lend")
		}
		return &benchLedger{benchClient(b, store, lawRegistry("bench", rules))}
	}},
	{"aggregate", func(b *testing.B, store string, _ bool) benchMoney {
		return &benchAggregate{benchClient(b, store, benchPurseRegistry())}
	}},
}

func benchClient(b *testing.B, store string, reg *Registry) *Client {
	b.Helper()
	cfg := Config{Registry: reg, Generation: -1, ConflictRetries: 1000, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if store == "postgres" {
		cfg.DB = checkpointPG(b, nil)
	} else {
		cfg.SQLitePath = filepath.Join(b.TempDir(), "bench.db")
	}
	c, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := c.Close(context.Background()); err != nil {
			b.Error(err)
		}
	})
	if err := c.Migrate(b.Context()); err != nil {
		b.Fatal(err)
	}
	return c
}

func benchAccount(n int) uuid.UUID { return lawID('a', 0, n) }

// inPages dispatches a command for each account, many at a time.
func inPages(b *testing.B, c *Client, cmd func(int) Command) {
	b.Helper()
	for from := 0; from < benchAccounts; from += 100 {
		var cmds []Command
		for n := range 100 {
			cmds = append(cmds, cmd(from+n))
		}
		if err := c.Dispatch(b.Context(), cmds...); err != nil {
			b.Fatal(err)
		}
	}
}

type benchLedger struct{ c *Client }

func (l *benchLedger) fund(b *testing.B, amount int) {
	inPages(b, l.c, func(n int) Command {
		return &lawGive[lawCash]{Namespace: "eu", TransferID: lawID('f', 0, n), Maker: benchAccount(0), Hand: benchAccount(n), Amount: int64(amount), Unit: "USD"}
	})
}

func (l *benchLedger) pay(ctx context.Context, i, from, to int) error {
	return l.c.Dispatch(ctx, &lawLend[lawCash]{Namespace: "eu", TransferID: lawTransferID(i + 1), FromHand: benchAccount(from), ToHand: benchAccount(to), Amount: 1, Unit: "USD"})
}

func (l *benchLedger) settle(ctx context.Context, i int) error {
	return l.c.Dispatch(ctx, &lawSettle[lawCash]{Namespace: "eu", TransferID: lawTransferID(i + 1)})
}

func (l *benchLedger) back(ctx context.Context, i, _ int, how string) error {
	if how == "failed" {
		return l.c.Dispatch(ctx, &lawFail[lawCash]{Namespace: "eu", TransferID: lawTransferID(i + 1), Reason: "R01"})
	}
	return l.c.Dispatch(ctx, &lawReturn[lawCash]{Namespace: "eu", TransferID: lawTransferID(i + 1), ReturnID: lawReturnID(1), Amount: 1, Reason: "R01"})
}

func (l *benchLedger) check(b *testing.B) {
	if proof, err := l.c.VerifyLedgers(b.Context(), nil); err != nil || proof.Steps < int64(b.N) {
		b.Errorf("%+v, %v", proof, err)
	}
}

// benchPurse is an account as an aggregate.
type (
	benchPurse struct {
		Balance int64 `json:"balance"`
	}
	benchMove struct {
		CommandBase
		Amount   int64     `json:"amount"`
		Transfer uuid.UUID `json:"transfer"`
		Reason   string    `json:"reason"`
	}
	benchMoved struct {
		Amount   int64     `json:"amount"`
		Transfer uuid.UUID `json:"transfer"`
		Reason   string    `json:"reason"`
	}
)

func (*benchMove) LoomCommand() string { return "Move" }
func (*benchMoved) LoomEvent() string  { return "Moved" }

func (p *benchPurse) Fold(_ string, data any) error {
	p.Balance += data.(*benchMoved).Amount
	return nil
}

func benchPurseRegistry() *Registry {
	return &Registry{
		Service: "bench",
		Events:  []*EventDef{{Name: "Moved", SchemaVersion: 1, New: func() any { return &benchMoved{} }}},
		Aggregates: []*AggregateDef{{Name: "Purse", SnapshotEvery: 50, StateShape: "1", NewState: func() AggregateState { return &benchPurse{} }, Commands: []*CommandDef{{
			Name: "Move", New: func() Command { return &benchMove{} }, Emits: []string{"Moved"},
			Handle: func(_ context.Context, state AggregateState, cmd Command) ([]any, error) {
				m := cmd.(*benchMove)
				if state.(*benchPurse).Balance+m.Amount < 0 {
					return nil, errors.New("there is not enough")
				}
				return []any{&benchMoved{Amount: m.Amount, Transfer: m.Transfer, Reason: m.Reason}}, nil
			},
		}}}},
	}
}

type benchAggregate struct{ c *Client }

func (a *benchAggregate) move(i, account int, amount int64, reason string) *benchMove {
	return &benchMove{CommandBase{Namespace: "eu", AggregateID: benchAccount(account)}, amount, lawTransferID(i + 1), reason}
}

func (a *benchAggregate) fund(b *testing.B, amount int) {
	inPages(b, a.c, func(n int) Command { return a.move(-1, n, int64(amount), "") })
}

func (a *benchAggregate) pay(ctx context.Context, i, from, to int) error {
	return a.c.Dispatch(ctx, a.move(i, from, -1, ""), a.move(i, to, 1, ""))
}

func (a *benchAggregate) settle(context.Context, int) error { return nil } // it has no such step

func (a *benchAggregate) back(ctx context.Context, i, from int, _ string) error {
	return a.c.Dispatch(ctx, a.move(i, 0, 1, "R01"), a.move(i, from, -1, "R01"))
}

func (a *benchAggregate) check(b *testing.B) {
	sum := int64(0)
	for n := range benchAccounts {
		state, _, err := a.c.Load(b.Context(), "Purse", "eu", benchAccount(n))
		if err != nil {
			b.Fatal(err)
		}
		sum += state.(*benchPurse).Balance
	}
	if want := int64(benchAccounts) * int64(b.N+1); sum != want {
		b.Errorf("the accounts have %d, want %d", sum, want)
	}
}
