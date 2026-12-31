package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/internal/postgres"
)

// Wallet is a record beside the ledger, as a service may have one: it counts what it was told. The policy topUp
// posts a purchase for each WalletToppedUp, so the record's row is locked first and the ledger after it. The
// policy spend tells the wallet of each unlock, so there the ledger is locked first.
type Wallet struct{ Topped, Spent int64 }

type walletCommand struct {
	loom.CommandBase
	Name   string
	Amount int64
}

func (c *walletCommand) LoomCommand() string { return c.Name }

type walletToppedUp struct{ Amount int64 }
type walletSpent struct{ Amount int64 }

func (*walletToppedUp) LoomEvent() string { return "WalletToppedUp" }
func (*walletSpent) LoomEvent() string    { return "WalletSpent" }

func topUp(wallet uuid.UUID, amount int64) *walletCommand {
	return &walletCommand{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: wallet}, Name: "TopUp", Amount: amount}
}

// walletBooks is the books service with that record. handling is called in each command of the
// record, when its row is locked, and before the policy spend answers, when the log is.
func walletBooks(handling func(ctx context.Context, where string)) *loom.Registry {
	if handling == nil {
		handling = func(context.Context, string) {}
	}
	reg := books.NewRegistry()
	handle := func(ctx context.Context, state any, cmd loom.Command) ([]any, error) {
		w, c := state.(*Wallet), cmd.(*walletCommand)
		handling(ctx, c.Name)
		if c.Name == "TopUp" {
			w.Topped += c.Amount
			return []any{&walletToppedUp{c.Amount}}, nil
		}
		w.Spent += c.Amount
		return []any{&walletSpent{c.Amount}}, nil
	}
	record := &loom.RecordDef{Name: "Wallet", NewState: func() any { return &Wallet{} }}
	for _, name := range []string{"TopUp", "Spend"} {
		record.Commands = append(record.Commands, &loom.RecordCommandDef{Name: name, New: func() loom.Command { return &walletCommand{Name: name} },
			Emits: []string{"WalletToppedUp", "WalletSpent"}, Handle: handle})
	}
	reg.Records = append(reg.Records, record)
	reg.Events = append(reg.Events,
		&loom.EventDef{Name: "WalletToppedUp", SchemaVersion: 1, New: func() any { return &walletToppedUp{} }},
		&loom.EventDef{Name: "WalletSpent", SchemaVersion: 1, New: func() any { return &walletSpent{} }})
	tell := func(ctx context.Context, ns string, wallet uuid.UUID, amount int64) []loom.Command {
		handling(ctx, "spend")
		return []loom.Command{&walletCommand{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: wallet}, Name: "Spend", Amount: amount}}
	}
	reg.Policies = append(reg.Policies,
		&loom.ReactorDef{Name: "topUp", Events: []string{"WalletToppedUp"}, React: func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
			cmd := purchase(evt.AggregateID, evt.Data.(*walletToppedUp).Amount)
			cmd.Namespace, cmd.TransferID = evt.Namespace, uuid.NewSHA1(evt.AggregateID, fmt.Append(nil, "top up ", evt.Version))
			return []loom.Command{cmd}, nil
		}},
		&loom.ReactorDef{Name: "spend", Events: []string{"CreditsSettled"}, React: func(ctx context.Context, evt *loom.Event) ([]loom.Command, error) {
			if data := evt.Data.(*booksgen.CreditsSettled); data.Transfer == "Unlock" {
				return tell(ctx, evt.Namespace, data.FromId, data.Amount), nil
			}
			return nil, nil
		}},
		// the same without a ledger: an aggregate's append takes the log lock, and its policy goes on to the record
		&loom.ReactorDef{Name: "spendPaid", Events: []string{"PaymentPaid"}, React: func(ctx context.Context, evt *loom.Event) ([]loom.Command, error) {
			if evt.Namespace != "eu" || !strings.HasPrefix(evt.Meta.Actor, "wallet ") {
				return nil, nil
			}
			return tell(ctx, evt.Namespace, uuid.MustParse(strings.TrimPrefix(evt.Meta.Actor, "wallet ")), 1), nil
		}})
	return reg
}

// endedAsDeadlock reports PostgreSQL's refusal of a transaction that waited in a circle with another one.
func endedAsDeadlock(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "40P01"
}

// walletIs checks that the record and the ledger say the same.
func (b *ledgerBooks) walletIs(c *loom.Client, wallet uuid.UUID, topped, spent int64) {
	b.t.Helper()
	got, err := c.Record(b.t.Context(), "Wallet", "eu", wallet)
	if err != nil {
		b.t.Fatal(err)
	}
	if want := (Wallet{topped, spent}); got == nil && want != (Wallet{}) || got != nil && *got.(*Wallet) != want {
		b.t.Errorf("the wallet is %+v, want %+v", got, want)
	}
	if got, err := b.Balance(b.t.Context(), "eu", booksgen.CreditsCustomer(wallet), ""); err != nil || got.Available != topped-spent {
		b.t.Errorf("the ledger has %+v, %v, want %d", got, err, topped-spent)
	}
}

// testLocksBothWays: a record's event posts a transfer, and a transfer changes the record, each in one
// unit of work, which leaves nothing if either refuses.
func testLocksBothWays(t *testing.T, b *ledgerBooks) {
	c := booksClient(t, b.store, 0, walletBooks(nil))
	wallet := uuid.New()
	for _, cmd := range []loom.Command{topUp(wallet, 10), unlock(wallet, 3)} {
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Dispatch(t.Context(), unlock(wallet, 2), topUp(wallet, 5), unlock(wallet, 1)); err != nil {
		t.Fatal(err)
	}
	b.walletIs(c, wallet, 15, 6)
	records := b.lines(`SELECT version, updated_at FROM loom_records`)
	b.refusedBy(c, "too much", topUp(wallet, 1), unlock(wallet, 1), unlock(wallet, 11))
	b.refusedBy(c, "too much", unlock(wallet, 10)) // the ledger refuses before the record is asked
	if got := b.lines(`SELECT version, updated_at FROM loom_records`); !slices.Equal(got, records) {
		t.Errorf("a refused unit of work changed the record from %q to %q", records, got)
	}
	b.walletIs(c, wallet, 15, 6)
	b.proven()
}

// testLocksCrossing: one unit of work has locked the record and wants the log, the other has the log and wants the
// record. PostgreSQL ends one of them, as it does if an aggregate is in the place of the ledger.
func testLocksCrossing(t *testing.T, b *ledgerBooks) {
	wallet := uuid.New()
	b.exec(`ALTER ROLE CURRENT_USER IN DATABASE "` + b.lines(`SELECT current_database()::text`)[0] + `" SET deadlock_timeout='50ms'`)
	setup := booksClient(t, b.store, 0, walletBooks(nil))
	if err := setup.Dispatch(t.Context(), topUp(wallet, 100)); err != nil {
		t.Fatal(err)
	}
	topped, spent := int64(100), int64(0)
	for _, other := range []string{"a ledger", "an aggregate"} {
		for range 3 {
			recordLocked, logLocked := make(chan struct{}), make(chan struct{})
			var once [2]sync.Once
			at := func(ctx context.Context, where string) {
				switch where {
				case "TopUp":
					once[0].Do(func() { close(recordLocked) })
					select {
					case <-logLocked:
					case <-ctx.Done():
					}
				case "spend":
					once[1].Do(func() { close(logLocked) })
				}
			}
			pool, err := pgxpool.NewWithConfig(t.Context(), b.store.DB.Config()) // whose sessions have the setting
			if err != nil {
				t.Fatal(err)
			}
			c, err := loom.New(loom.Config{DB: pool, Registry: walletBooks(at), Logger: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatal(err)
			}
			recordFirst := topUp(wallet, 5)
			var logFirst loom.Command = unlock(wallet, 1)
			ctx := t.Context()
			if other == "an aggregate" {
				logFirst = &booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}}
				ctx = loom.WithMeta(ctx, loom.Metadata{Actor: "wallet " + wallet.String()})
			}
			one := inBackground(func() error { return c.Dispatch(t.Context(), recordFirst) })
			arrives(t, "the record's lock", recordLocked)
			two := inBackground(func() error { return c.Dispatch(ctx, logFirst) })
			first, second := arrives(t, "the record's unit of work", one), arrives(t, "the other unit of work", two)
			if endedAsDeadlock(first) == endedAsDeadlock(second) || (first != nil) == (second != nil) {
				t.Fatalf("beside %s: got %v and %v, want one of them to be ended as a deadlock", other, first, second)
			}
			if first == nil {
				topped += 5
			}
			if second == nil {
				spent++
			}
			if other == "a ledger" { // the aggregate moves no credits
				b.walletIs(c, wallet, topped, spent)
				// what was refused has left nothing, and is asked again
				again := loom.Command(recordFirst)
				if second != nil {
					again, spent = logFirst, spent+1
				} else {
					topped += 5
				}
				if err := c.Dispatch(t.Context(), again); err != nil {
					t.Fatal(err)
				}
				b.walletIs(c, wallet, topped, spent)
			}
			if err := c.Close(context.Background()); err != nil {
				t.Error(err)
			}
			pool.Close()
		}
	}
	b.proven()
}

// testLocksNewRecord: neither finds the record, so there is no row to lock, and both would add it. The one that comes
// second is retried, as for any record, and posts once.
func testLocksNewRecord(t *testing.T, b *ledgerBooks) {
	for range 5 {
		wallet := uuid.New()
		b.must(purchase(wallet, 10))
		tries := atomic.Int64{}
		logLocked := make(chan struct{})
		started := make(chan struct{})
		var once, begun sync.Once
		c := booksClient(t, b.store, 0, walletBooks(func(ctx context.Context, where string) {
			switch where {
			case "TopUp":
				tries.Add(1)
				begun.Do(func() { close(started) })
				if b.lite == nil { // SQLite has one writer: the other cannot begin
					select {
					case <-logLocked:
					case <-ctx.Done():
					}
				}
			case "spend":
				once.Do(func() { close(logLocked) })
			}
		}))
		one := inBackground(func() error { return c.Dispatch(t.Context(), topUp(wallet, 5)) })
		arrives(t, "the new record", started)
		two := inBackground(func() error { return c.Dispatch(t.Context(), unlock(wallet, 1)) })
		if err := errors.Join(arrives(t, "the record's unit of work", one), arrives(t, "the ledger's", two)); err != nil {
			t.Fatal(err)
		}
		if n := tries.Load(); b.lite == nil && n != 2 {
			t.Errorf("the record's command was tried %d times, want 2", n)
		}
		if got := b.counters(booksgen.CreditsCustomer(wallet)); got != "14 14 0 0" {
			t.Errorf("the customer has %s", got)
		}
	}
	b.proven()
}

// testLocksTogether: many callers in both directions, on few wallets. A caller that PostgreSQL ends asks
// again. In the end the records, the ledger and what the callers were told agree.
func testLocksTogether(t *testing.T, b *ledgerBooks) {
	if b.lite == nil {
		b.exec(`ALTER ROLE CURRENT_USER IN DATABASE "` + b.lines(`SELECT current_database()::text`)[0] + `" SET deadlock_timeout='20ms'`)
		b.store.DB.Reset() // whose next sessions have the setting
	}
	clients := []*loom.Client{booksClient(t, b.store, 0, walletBooks(nil)), booksClient(t, b.store, 0, walletBooks(nil))}
	wallets := []uuid.UUID{uuid.New(), uuid.New()}
	var topped, spent [2]atomic.Int64
	for i, wallet := range wallets {
		if err := clients[0].Dispatch(t.Context(), topUp(wallet, 1000)); err != nil {
			t.Fatal(err)
		}
		topped[i].Add(1000)
	}
	var ended atomic.Int64
	var callers sync.WaitGroup
	deadline := time.Now().Add(waitLimit)
	for n := range 6 {
		callers.Go(func() {
			r := rand.New(rand.NewPCG(uint64(n), 8))
			for range 12 {
				i, both := r.IntN(2), r.IntN(4) == 0
				cmds := []loom.Command{topUp(wallets[i], 2)}
				if n%2 == 1 {
					cmds[0] = unlock(wallets[i], 1)
				}
				if both {
					cmds = []loom.Command{unlock(wallets[i], 1), topUp(wallets[i], 2)}
				}
				err := clients[n%2].Dispatch(t.Context(), cmds...)
				for endedAsDeadlock(err) && time.Now().Before(deadline) { // of each circle one gets through
					ended.Add(1)
					err = clients[n%2].Dispatch(t.Context(), cmds...)
				}
				if err != nil {
					t.Error(err)
					return
				}
				if both || n%2 == 0 {
					topped[i].Add(2)
				}
				if both || n%2 == 1 {
					spent[i].Add(1)
				}
			}
		})
	}
	callers.Wait()
	for i, wallet := range wallets {
		b.walletIs(clients[0], wallet, topped[i].Load(), spent[i].Load())
	}
	t.Logf("PostgreSQL ended %d units of work", ended.Load())
	b.sound()
	b.proven()
}

// onQuery is a tracer that calls f before each statement.
type onQuery func(sql string)

func (f onQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	f(q.SQL)
	return ctx
}
func (onQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// testLifeResetFirstLedger: the first ledger of the store is migrated, and a transfer posted, after a reset has looked
// which tables there are.
func testLifeResetFirstLedger(t *testing.T, b *ledgerBooks) {
	tables := b.lines(`SELECT tablename::text FROM pg_tables WHERE schemaname=current_schema() AND tablename LIKE 'loom_ledger%'`)
	for _, table := range tables { // not there yet
		b.exec(`ALTER TABLE ` + table + ` RENAME TO later_` + table)
	}
	cfg := b.store.DB.Config()
	var once sync.Once
	cfg.ConnConfig.Tracer = onQuery(func(sql string) {
		if !strings.Contains(sql, "DELETE FROM") {
			return
		}
		once.Do(func() {
			for _, table := range tables {
				b.exec(`ALTER TABLE later_` + table + ` RENAME TO ` + table)
			}
			b.must(purchase(uuid.New(), 5))
		})
	})
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	c, err := loom.New(loom.Config{DB: pool, Registry: &loom.Registry{Service: "books"}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	if _, err := c.Reset(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.sound()
	b.proven()
	if got := b.everything(); got != "" {
		t.Errorf("the reset left\n%s", got)
	}
}

// ledgerTables are the tables of a ledger with a total, in the order in which Migrate makes them, each in a transaction of its own.
func ledgerTables() (names []string) {
	for _, made := range regexp.MustCompile(`CREATE TABLE IF NOT EXISTS (\w+)`).FindAllStringSubmatch(postgres.LedgerDDL+postgres.LedgerTotalDDL, -1) {
		names = append(names, made[1])
	}
	return names
}

// testLifeResetHalfLedger: the first Migrate of a ledger has made the tables up to this one when a reset looks which there are. It makes
// the others, and a transfer is posted, before the reset has a lock.
func testLifeResetHalfLedger(t *testing.T, store e2e.ResourceStore, last string) {
	traced := func(f onQuery) *pgxpool.Pool {
		cfg := store.DB.Config()
		cfg.ConnConfig.Tracer = f
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	var looked, armed bool
	var comes func()
	other := store
	other.DB = traced(func(sql string) {
		if looked && armed {
			armed = false
			comes()
		}
		looked = strings.Contains(sql, "FROM pg_tables")
	})
	c := booksClient(t, other, 0, &loom.Registry{Service: "other"})
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}

	stopped, goOn := make(chan struct{}), make(chan struct{})
	var made, once bool
	slow := store
	slow.DB = traced(func(sql string) {
		if made && !once {
			once = true
			close(stopped)
			select {
			case <-goOn:
			case <-t.Context().Done():
			}
		}
		made = made || strings.HasPrefix(sql, "CREATE TABLE IF NOT EXISTS "+last+" ")
	})
	migrating := booksClient(t, slow, 0, books.NewRegistry())
	migrated := inBackground(func() error { return migrating.Migrate(t.Context()) })
	arrives(t, "Migrate to make "+last, stopped)
	if _, err := c.Reset(t.Context()); err != nil {
		t.Errorf("a reset beside a ledger that is made up to %s: %v", last, err)
	}
	b := &ledgerBooks{Client: ledgerClient(t, store, 0, nil), t: t, store: store}
	comes = func() {
		close(goOn)
		if err := arrives(t, "Migrate to end", migrated); err != nil {
			t.Error(err)
		}
		b.must(purchase(uuid.New(), 5), pay(uuid.New(), uuid.New(), 7), &booksgen.PostBonus{Namespace: "eu", TransferID: uuid.New(),
			Employer: booksgen.WagesEmployer(uuid.New()), Worker: booksgen.WagesWorker(uuid.New()), Amount: 9, Unit: "USD"})
	}
	armed = true
	if _, err := c.Reset(t.Context()); err != nil {
		t.Fatal(err)
	}
	if armed {
		t.Fatal("the reset did not look which tables there are")
	}
	b.sound()
	b.proven()
	got := b.everything() + strings.Join(append(b.lines(`SELECT 'total step', total FROM loom_ledger_total_steps`), b.lines(`SELECT 'total', total FROM loom_ledger_totals`)...), "\n")
	if got != "" {
		t.Errorf("the reset left\n%s", got)
	}
}

// testLifeResetProtectedHalf: behind graphql.Protect, a build without a ledger is asked for a reset while another one migrates the first. The
// first attempt sees no account, and is undone since a table came. Before the second the ledger is there, and a transfer is posted. So what the
// first attempt found counts no more: the caller is refused, or told to ask again if they may read the new accounts, and the transfer stays.
func testLifeResetProtectedHalf(t *testing.T, store e2e.ResourceStore, access loomgql.Access, want int) {
	traced := func(f onQuery) e2e.ResourceStore {
		cfg := store.DB.Config()
		cfg.ConnConfig.Tracer = f
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		own := store
		own.DB = pool
		return own
	}
	// Migrate stops after the first table of a ledger, and after the second.
	type stop struct{ reached, goOn chan struct{} }
	stops := []stop{{make(chan struct{}), make(chan struct{})}, {make(chan struct{}), make(chan struct{})}}
	at, made := 0, false
	migrating := booksClient(t, traced(func(sql string) {
		if made {
			made = false
			close(stops[at].reached)
			select {
			case <-stops[at].goOn:
			case <-t.Context().Done():
			}
			at++
		}
		made = at < len(stops) && strings.HasPrefix(sql, "CREATE TABLE IF NOT EXISTS "+ledgerTables()[at]+" ")
	}), 0, books.NewRegistry())

	const lists, listed, undone, again = 0, 1, 2, 3 // what the reset does, and is to do next
	b := &ledgerBooks{Client: ledgerClient(t, store, 0, nil), t: t, store: store}
	var migrated <-chan error
	var before string
	reset := lists
	c := booksClient(t, traced(func(sql string) {
		switch {
		case reset == lists && strings.HasPrefix(sql, "SELECT tablename FROM pg_tables"):
			reset = listed
		case reset == listed: // one more table comes, and no account yet
			reset = undone
			close(stops[0].goOn)
			arrives(t, "Migrate to make the second table", stops[1].reached)
		case reset == undone && sql == "begin":
			reset = again
			close(stops[1].goOn)
			if err := arrives(t, "Migrate to end", migrated); err != nil {
				t.Error(err)
			}
			b.must(purchase(uuid.New(), 5))
			before = b.everything()
		}
	}), 0, &loom.Registry{Service: "books"})
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	migrated = inBackground(func() error { return migrating.Migrate(t.Context()) })
	arrives(t, "Migrate to make the first table", stops[0].reached)

	rec := httptest.NewRecorder()
	auth := func(*http.Request) (loomgql.Access, error) { return access, nil }
	loomgql.Protect(auth, c.HTTPHandler()).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/reset", strings.NewReader(`{"confirm":"books"}`)))
	if reset != again {
		t.Fatalf("the reset was not made again, so nothing was tested: %d %s", rec.Code, rec.Body)
	}
	if rec.Code != want || want == http.StatusConflict && !strings.Contains(rec.Body.String(), "nothing was done") {
		t.Errorf("got %d %s, want %d", rec.Code, rec.Body, want)
	}
	if after := b.everything(); before == "" || after != before {
		t.Errorf("the reset changed something: before\n%s\nafter\n%s", before, after)
	}
	b.sound()
	b.proven()
}

// testLifeResetRecord: a unit of work has locked a record and not yet asked for the log lock when a reset comes, which takes
// that one and then waits for the record. The reset gives way: neither is ended as a deadlock.
func testLifeResetRecord(t *testing.T, b *ledgerBooks) {
	reached, goOn := make(chan struct{}), make(chan struct{})
	var pause atomic.Bool
	c := booksClient(t, b.store, 0, walletBooks(func(ctx context.Context, where string) {
		if where == "TopUp" && pause.CompareAndSwap(true, false) {
			close(reached)
			select {
			case <-goOn:
			case <-ctx.Done():
			}
		}
	}))
	wallet := uuid.New()
	if err := c.Dispatch(t.Context(), topUp(wallet, 5)); err != nil {
		t.Fatal(err)
	}
	pause.Store(true)
	topped := inBackground(func() error { return c.Dispatch(t.Context(), topUp(wallet, 5)) })
	arrives(t, "the record's lock", reached)
	reset := inBackground(func() error { _, err := b.Reset(t.Context()); return err })
	b.untilBlocked("the reset", 1)
	close(goOn)
	if err := arrives(t, "the record's unit of work", topped); err != nil {
		t.Errorf("a unit of work beside a reset: %v", err)
	}
	if err := arrives(t, "the reset", reset); err != nil {
		t.Errorf("a reset beside a unit of work: %v", err)
	}
	b.walletIs(c, wallet, 0, 0)
	if left := b.everything(); left != "" {
		t.Errorf("the reset left\n%s", left)
	}
	b.proven()
}
