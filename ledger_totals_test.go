package loom

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// The commands and events of a small ledger, as loom generate writes them.
type (
	jarPost struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		Giver      uuid.UUID `json:"giver"`
		Jar        uuid.UUID `json:"jar"`
		Amount     int64     `json:"amount"`
		At         time.Time `json:"at,omitzero"`
	}
	jarSettle struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
	}
	jarFail struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		Reason     string    `json:"reason"`
	}
	jarReturn struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		ReturnID   uuid.UUID `json:"return_id"`
		Amount     int64     `json:"amount"`
		Reason     string    `json:"reason"`
	}
	jarEvent struct {
		Transfer   string    `json:"transfer"`
		From       string    `json:"from"`
		FromID     uuid.UUID `json:"from_id"`
		To         string    `json:"to"`
		ToID       uuid.UUID `json:"to_id"`
		Amount     int64     `json:"amount"`
		Unit       string    `json:"unit"`
		At         time.Time `json:"at"`
		CountsFrom time.Time `json:"counts_from"`
		name       string
	}
)

func (*jarPost) LoomCommand() string                    { return "PostGift" }
func (c *jarPost) CommandTarget() (string, uuid.UUID)   { return c.Namespace, c.TransferID }
func (*jarSettle) LoomCommand() string                  { return "SettleJars" }
func (c *jarSettle) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }
func (*jarFail) LoomCommand() string                    { return "FailJars" }
func (c *jarFail) CommandTarget() (string, uuid.UUID)   { return c.Namespace, c.TransferID }
func (*jarReturn) LoomCommand() string                  { return "ReturnJars" }
func (c *jarReturn) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }
func (e *jarEvent) LoomEvent() string                   { return e.name }

// jarRegistry is a service with that ledger.
func jarRegistry() *Registry {
	reg := &Registry{Service: "jars"}
	step := func(event string, empty func() Command) LedgerStepDef {
		reg.Events = append(reg.Events, &EventDef{Name: event, SchemaVersion: 1, New: func() any { return &jarEvent{name: event} }})
		return LedgerStepDef{Command: empty().LoomCommand(), Event: event, New: empty}
	}
	l := &LedgerDef{
		Name: "Jars", Unit: "coin", Pending: "JarsPending",
		Accounts:  []LedgerAccountDef{{Name: "giver", HasID: true}, {Name: "jar", HasID: true}},
		Transfers: []LedgerTransferDef{{Name: "Gift", From: "giver", To: "jar", Command: "PostGift", New: func() Command { return &jarPost{} }}},
		Settle:    step("JarsSettled", func() Command { return &jarSettle{} }),
		Fail:      step("JarsFailed", func() Command { return &jarFail{} }),
		Return:    step("JarsReturned", func() Command { return &jarReturn{} }),
	}
	reg.Events = append(reg.Events, &EventDef{Name: l.Pending, SchemaVersion: 1, New: func() any { return &jarEvent{name: l.Pending} }})
	reg.Ledgers = []*LedgerDef{l}
	return reg
}

// ledgerStatements is what each step of a ledger without a total sent at commit
// 4e0334f, the last one before totals: this same test, run there, gave these numbers.
var ledgerStatements = map[string]map[string]int{
	"sqlite": {
		"migrate": 78, "migrate again": 46, "first post": 15, "post": 15, "the same post": 4,
		"settle": 12, "fail": 12, "return": 12, "balance": 2, "the check of Start": 1,
	},
	"postgres": {
		"migrate": 151, "migrate again": 61, "first post": 15, "post": 15, "the same post": 4,
		"settle": 12, "fail": 12, "return": 12, "balance": 2, "the check of Start": 1,
	},
}

// waitingStatements is what loom_ledger_pending has added since, for a ledger with a total and without
// one: its table and index, its row when a transfer is posted that waits, and the end of that row. The
// last of each Migrate is the table loom_ledger_batch_refusals. The first Migrate also makes the index of
// the balances that loom ledger rebuild holds, and that of the entries by what their transfer replaces, a
// statement of its own on PostgreSQL. loom_ledger_transfers is a table there, also a statement, and
// a row for the one transfer. No transfer and no step sends a statement more for that.
var waitingStatements = map[string]map[string]int{
	"sqlite":   {"migrate": 1, "migrate again": 1, "first post": 1, "post": 1, "settle": 1, "fail": 1},
	"postgres": {"migrate": 7, "migrate again": 4, "first post": 1, "post": 1, "settle": 1, "fail": 1},
}

// releasedStatements is what the releases from v0.223.0 to v0.225.1 have added to Migrate, for a service without a ledger too. With an
// empty registry the ledger's branch sent 71 and 39 before it had them, and 139 and 50 on PostgreSQL. v0.225.1 sends 79, 43, 145 and 51.
var releasedStatements = map[string]map[string]int{
	"sqlite":   {"migrate": 79 - 71, "migrate again": 43 - 39},
	"postgres": {"migrate": 145 - 139, "migrate again": 51 - 50},
}

// TestLedgerTotals: a ledger without a total sends no more statements than before there were any.
func TestLedgerTotals(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		cfg := Config{Registry: jarRegistry()}
		if store == "postgres" {
			cfg.DB = checkpointPG(t, nil)
		} else {
			cfg.SQLitePath = filepath.Join(t.TempDir(), "loom.db")
		}
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close(context.Background()) })
		counted := &countedStorage{Storage: c.db}
		g02SetStorage(t, c, counted)
		ctx := t.Context()
		step := func(name string, run func() error) {
			t.Helper()
			counted.take()
			if err := run(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			sent := counted.take()
			want, ok := ledgerStatements[store][name]
			if want += waitingStatements[store][name] + releasedStatements[store][name]; !ok || len(sent) > want {
				t.Errorf("%s sent %d statements, and %d without what totals add:\n  %s", name, len(sent), want, strings.Join(sent, "\n  "))
			}
		}
		jar := uuid.New()
		gift := func() *jarPost {
			return &jarPost{Namespace: "eu", TransferID: uuid.New(), Giver: uuid.New(), Jar: jar, Amount: 5}
		}
		step("migrate", func() error { return c.Migrate(ctx) })
		step("migrate again", func() error { return c.Migrate(ctx) })
		first, second := gift(), gift()
		step("first post", func() error { return c.Dispatch(ctx, first) })
		step("post", func() error { return c.Dispatch(ctx, second) })
		step("the same post", func() error { return c.Dispatch(ctx, second) })
		step("settle", func() error { return c.Dispatch(ctx, &jarSettle{Namespace: "eu", TransferID: first.TransferID}) })
		step("fail", func() error {
			return c.Dispatch(ctx, &jarFail{Namespace: "eu", TransferID: second.TransferID, Reason: "R"})
		})
		step("return", func() error {
			return c.Dispatch(ctx, &jarReturn{Namespace: "eu", TransferID: first.TransferID, ReturnID: uuid.New(), Amount: 2, Reason: "R"})
		})
		step("balance", func() error {
			_, err := c.Balance(ctx, "eu", LedgerAccount{Ledger: "Jars", Name: "jar", ID: jar}, "")
			return err
		})
		step("the check of Start", func() error { return c.checkLedgers(ctx) })
	})
}
