package e2e_test

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// A rewrap swaps the KeyWrapper under sealed data: DEKs are re-wrapped in
// place, ciphertext is untouched, and a client holding the NEW wrapper
// reads everything — master-key rotation / LocalKeys→KMS migration. One that
// has the old wrapper alone does not. RewrapKeys does it on both stores, and Rewrap on PostgreSQL.
func TestRewrap(t *testing.T) {
	newKey := func() loom.KeyWrapper {
		raw := make([]byte, 32)
		if _, err := rand.Read(raw); err != nil {
			t.Fatal(err)
		}
		k, err := loom.LocalKeys(raw)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		client := func(keys loom.KeyWrapper) *loom.Client {
			t.Helper()
			c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: billing.NewRegistry(), Keys: keys})
			if err != nil {
				t.Fatal(err)
			}
			return c
		}
		first, second, third := newKey(), newKey(), newKey()

		cli := client(first)
		if err := cli.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := cli.Start(ctx, 100*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		register := func() uuid.UUID {
			t.Helper()
			payee := uuid.New()
			if err := cli.Dispatch(ctx, &billinggen.RegisterPayee{
				CommandBase: loom.CommandBase{AggregateID: payee, Namespace: "default"},
				Name:        "Jordan Rivers",
				Tin:         "123-45-6789",
				TinLast4:    "6789",
				BankToken:   "tok-rotate-me",
			}); err != nil {
				t.Fatal(err)
			}
			return payee
		}
		// Clients that have cached nothing: one with the new wrapper reads the sealed fields, one with the old wrapper cannot.
		moved := func(from, to loom.KeyWrapper, payee uuid.UUID) {
			t.Helper()
			state, _, err := client(to).Load(ctx, "Payee", "default", payee)
			if err != nil {
				t.Fatal(err)
			}
			p := state.(*billinggen.Payee)
			if p.Tin != "123-45-6789" || p.BankToken != "tok-rotate-me" {
				t.Fatalf("after rewrap: tin=%q bank_token=%q", p.Tin, p.BankToken)
			}
			if _, _, err := client(from).Load(ctx, "Payee", "default", payee); err == nil {
				t.Fatal("old wrapper still reads after rewrap — rotation did nothing")
			}
		}
		rewrap := func(dry bool, want loom.RewrapReport) {
			t.Helper()
			got, err := loom.RewrapKeys(ctx, loom.RewrapConfig{DB: store.DB, SQLitePath: store.SQLitePath, From: first, To: second, DryRun: dry})
			if err != nil || got != want {
				t.Fatalf("dry run %t: %+v (%v), want %+v", dry, got, err, want)
			}
		}

		payee := register()
		rewrap(true, loom.RewrapReport{UnderOld: 1})
		rewrap(false, loom.RewrapReport{Rewrapped: 1})
		moved(first, second, payee)

		later := register() // by the client that still has the old wrapper
		rewrap(false, loom.RewrapReport{Rewrapped: 1, OnTarget: 1})
		rewrap(true, loom.RewrapReport{OnTarget: 2})
		moved(first, second, later)

		if store.DB != nil {
			n, err := loom.Rewrap(ctx, store.DB, second, third)
			if err != nil {
				t.Fatal(err)
			}
			if n != 2 {
				t.Fatalf("rewrapped %d keys, want 2", n)
			}
			moved(second, third, payee)
		}
	})
}
