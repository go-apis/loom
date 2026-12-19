package e2e_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

// BenchmarkBackgroundRemoteWatch includes dispatch + commit + coalesced
// NOTIFY + the other instance's LISTEN + Watch. A one-hour poll ensures
// this measures wake delivery rather than periodic polling. It does not
// include projection catch-up, HTTP streaming or external APIs.
func BenchmarkBackgroundRemoteWatch(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := loomtest.Postgres(b)
	keys, err := loom.LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		b.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	writer, err := loom.New(loom.Config{DB: pool, Registry: billing.NewRegistry(), Keys: keys, Generation: -1, Logger: logger})
	if err != nil {
		b.Fatal(err)
	}
	if err := writer.Migrate(ctx); err != nil {
		b.Fatal(err)
	}
	observer, err := loom.New(loom.Config{DB: pool, Registry: &loom.Registry{Service: "billing"}, Generation: -1, Logger: logger})
	if err != nil {
		b.Fatal(err)
	}
	wake, unwatch := observer.Watch()
	defer unwatch()
	if err := observer.Start(ctx, time.Hour); err != nil {
		b.Fatal(err)
	}
	awaitWake := func() {
		b.Helper()
		select {
		case <-wake:
		case <-time.After(5 * time.Second):
			b.Fatal("remote Watch did not wake")
		}
	}
	awaitWake() // initial LISTEN refresh establishes that the subscription is active
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := writer.Dispatch(ctx, &billinggen.RaiseInvoice{
			CommandBase: loom.CommandBase{Namespace: "bench", AggregateID: uuid.New()},
			CustomerId:  uuid.New(), AmountCents: 100, Currency: "USD",
		}); err != nil {
			b.Fatal(err)
		}
		awaitWake()
	}
	b.StopTimer()
}
