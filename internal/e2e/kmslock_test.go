package e2e_test

import (
	"context"
	"crypto/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// gateKeys wraps a real KeyWrapper and blocks the first call to whichever
// of Wrap/Unwrap it is told to gate until the test releases it: entered
// closes the instant that call is reached (proof the caller is inside it),
// release is what lets it return. Later calls pass straight through, so a
// dispatch that goes on to encrypt or decrypt again after being released
// is never blocked twice.
type gateKeys struct {
	inner              loom.KeyWrapper
	blockWrap, blockUn bool
	entered            chan struct{}
	release            chan struct{}
	tripped            atomic.Bool
}

func (g *gateKeys) gate() {
	if g.tripped.CompareAndSwap(false, true) {
		close(g.entered)
		<-g.release
	}
}

func (g *gateKeys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	if g.blockWrap {
		g.gate()
	}
	return g.inner.Wrap(ctx, dek)
}

func (g *gateKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if g.blockUn {
		g.gate()
	}
	return g.inner.Unwrap(ctx, wrapped)
}

// everyCallGate wraps a real KeyWrapper and blocks on EVERY Wrap/Unwrap
// call, not just the first — unlike gateKeys, which is spent after one
// trip. A single dispatch can make several KeyWrapper calls (minting a
// new stream's key takes a Wrap then an Unwrap to use it right away; a
// due snapshot's StatePII resolves the same key a second time), and a
// test that releases after the first call would never notice the lock
// being held across a later one. entered reports which call is blocked
// so the test can drive an arbitrary, unknown-in-advance number of them.
type everyCallGate struct {
	inner   loom.KeyWrapper
	entered chan string
	release chan struct{}
}

func (g *everyCallGate) gate(which string) {
	g.entered <- which
	<-g.release
}

func (g *everyCallGate) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	g.gate("Wrap")
	return g.inner.Wrap(ctx, dek)
}

func (g *everyCallGate) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	g.gate("Unwrap")
	return g.inner.Unwrap(ctx, wrapped)
}

// raiseInvoiceErr dispatches a plain, non-PII command on its own stream —
// the "a different stream" of this file's two tests, which must never
// wait on a PII stream's key resolution — returning the error instead of
// failing the test, so the caller can bound how long it waits.
func raiseInvoiceErr(ctx context.Context, cli *loom.Client, id uuid.UUID) error {
	return cli.Dispatch(ctx, &billinggen.RaiseInvoice{
		CommandBase: loom.CommandBase{AggregateID: id, Namespace: "default"},
		CustomerId:  uuid.New(),
		AmountCents: 100,
		Currency:    "USD",
	})
}

// TestDispatchDoesNotHoldTheLockThroughWrap: a dispatch that mints a new
// stream's data key blocks inside KeyWrapper.Wrap (a stand-in for a slow
// or stuck KMS call) before it ever takes the service's log lock. A
// concurrent dispatch to an unrelated stream in the same service commits
// while the first is still stuck in Wrap — proof the lock was never taken
// across the call, not merely that nothing deadlocked.
func TestDispatchDoesNotHoldTheLockThroughWrap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testDB(t, ctx)

	seed, err := loom.New(loom.Config{DB: pool, Registry: billing.NewRegistry(), Keys: testKeys(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	gate := &gateKeys{inner: testKeys(t), blockWrap: true, entered: make(chan struct{}), release: make(chan struct{})}
	cli, err := loom.New(loom.Config{DB: pool, Registry: billing.NewRegistry(), Keys: gate})
	if err != nil {
		t.Fatal(err)
	}

	payee := uuid.New()
	errA := make(chan error, 1)
	go func() {
		errA <- cli.Dispatch(ctx, &billinggen.RegisterPayee{
			CommandBase: loom.CommandBase{AggregateID: payee, Namespace: "default"},
			Name:        "Blocked", Tin: "111-11-1111", TinLast4: "1111",
		})
	}()

	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("dispatch A never reached KeyWrapper.Wrap")
	}

	invoice := uuid.New()
	bctx, bcancel := context.WithTimeout(ctx, 5*time.Second)
	defer bcancel()
	if err := raiseInvoiceErr(bctx, cli, invoice); err != nil {
		t.Fatalf("dispatch B to an unrelated stream, while A is blocked in Wrap: %v (the log lock is held across the KeyWrapper call)", err)
	}

	// A really was still stuck — B's commit was concurrent with it, not
	// after it
	select {
	case err := <-errA:
		t.Fatalf("dispatch A returned (%v) before the test released its Wrap call", err)
	default:
	}

	close(gate.release)
	if err := <-errA; err != nil {
		t.Fatalf("dispatch A: %v", err)
	}
	if _, version, err := cli.Load(ctx, "Payee", "default", payee); err != nil || version != 1 {
		t.Fatalf("payee after release: version %d (%v), want 1", version, err)
	}
}

// TestDispatchDoesNotHoldTheLockThroughUnwrap: a dispatch that opens an
// existing stream's data key — present in loom_keys, but never read by
// this process before — blocks inside KeyWrapper.Unwrap before it ever
// takes the service's log lock. A concurrent dispatch to an unrelated
// stream commits while the first is still stuck in Unwrap.
func TestDispatchDoesNotHoldTheLockThroughUnwrap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testDB(t, ctx)
	keys := testKeys(t)

	seed, err := loom.New(loom.Config{DB: pool, Registry: billing.NewRegistry(), Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	// mint and store the stream's key directly, ahead of any event for it:
	// the row is in loom_keys, committed, but no process has read it yet
	payee := uuid.New()
	dek := make([]byte, 32)
	if _, err := rand.Read(dek); err != nil {
		t.Fatal(err)
	}
	wrapped, err := keys.Wrap(ctx, dek)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO loom_keys (service, namespace, stream_id, wrapped_dek) VALUES ($1,$2,$3,$4)`,
		"billing", "default", payee, wrapped); err != nil {
		t.Fatal(err)
	}

	gate := &gateKeys{inner: keys, blockUn: true, entered: make(chan struct{}), release: make(chan struct{})}
	cli, err := loom.New(loom.Config{DB: pool, Registry: billing.NewRegistry(), Keys: gate})
	if err != nil {
		t.Fatal(err)
	}

	errA := make(chan error, 1)
	go func() {
		errA <- cli.Dispatch(ctx, &billinggen.RegisterPayee{
			CommandBase: loom.CommandBase{AggregateID: payee, Namespace: "default"},
			Name:        "Blocked", Tin: "222-22-2222", TinLast4: "2222",
		})
	}()

	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("dispatch A never reached KeyWrapper.Unwrap")
	}

	invoice := uuid.New()
	bctx, bcancel := context.WithTimeout(ctx, 5*time.Second)
	defer bcancel()
	if err := raiseInvoiceErr(bctx, cli, invoice); err != nil {
		t.Fatalf("dispatch B to an unrelated stream, while A is blocked in Unwrap: %v (the log lock is held across the KeyWrapper call)", err)
	}

	select {
	case err := <-errA:
		t.Fatalf("dispatch A returned (%v) before the test released its Unwrap call", err)
	default:
	}

	close(gate.release)
	if err := <-errA; err != nil {
		t.Fatalf("dispatch A: %v", err)
	}
	if _, version, err := cli.Load(ctx, "Payee", "default", payee); err != nil || version != 1 {
		t.Fatalf("payee after release: version %d (%v), want 1", version, err)
	}
}

// TestDispatchDoesNotHoldTheLockThroughAnyKeyCall: RegisterPayee targets
// Payee, which snapshots every version (`@snapshot(1)`) and carries `tin`
// as both event `@pii` and aggregate `StatePII`. Minting its stream's key
// takes a Wrap (to store it) and an Unwrap (to use it right away), and a
// due snapshot resolves the same key a second time — three KeyWrapper
// calls in one dispatch. Gating every one of them (not just the first, as
// TestDispatchDoesNotHoldTheLockThroughWrap/Unwrap above do) and checking
// a concurrent dispatch to an unrelated stream commits at each one in turn
// proves the log lock is never held across ANY of them — including the
// snapshot's, which a fix that only moved the event-PII seal ahead of the
// lock would still hold.
func TestDispatchDoesNotHoldTheLockThroughAnyKeyCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testDB(t, ctx)

	seed, err := loom.New(loom.Config{DB: pool, Registry: billing.NewRegistry(), Keys: testKeys(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	gate := &everyCallGate{inner: testKeys(t), entered: make(chan string), release: make(chan struct{})}
	cli, err := loom.New(loom.Config{DB: pool, Registry: billing.NewRegistry(), Keys: gate})
	if err != nil {
		t.Fatal(err)
	}

	payee := uuid.New()
	errA := make(chan error, 1)
	go func() {
		errA <- cli.Dispatch(ctx, &billinggen.RegisterPayee{
			CommandBase: loom.CommandBase{AggregateID: payee, Namespace: "default"},
			Name:        "Blocked", Tin: "333-33-3333", TinLast4: "3333",
		})
	}()

	calls := 0
	for {
		select {
		case which := <-gate.entered:
			calls++
			invoice := uuid.New()
			bctx, bcancel := context.WithTimeout(ctx, 5*time.Second)
			err := raiseInvoiceErr(bctx, cli, invoice)
			bcancel()
			if err != nil {
				t.Fatalf("dispatch B to an unrelated stream, while A is blocked in %s (call %d): %v (the log lock is held across the KeyWrapper call)", which, calls, err)
			}
			gate.release <- struct{}{}
		case err := <-errA:
			if err != nil {
				t.Fatalf("dispatch A: %v", err)
			}
			if calls < 3 {
				t.Fatalf("dispatch A made only %d KeyWrapper call(s); want 3 (mint Wrap, mint Unwrap, snapshot StatePII Unwrap) — this test proves nothing about the snapshot path otherwise", calls)
			}
			// seed, not cli: cli's every Wrap/Unwrap still gates on
			// nothing reading gate.entered now that the loop is about
			// to return, and Load decrypts tin, so it would deadlock.
			if _, version, err := seed.Load(ctx, "Payee", "default", payee); err != nil || version != 1 {
				t.Fatalf("payee after release: version %d (%v), want 1", version, err)
			}
			return
		case <-time.After(10 * time.Second):
			t.Fatal("dispatch A stalled: neither a gated KeyWrapper call nor completion within 10s")
		}
	}
}
