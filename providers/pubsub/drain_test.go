package pubsub

import (
	"context"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/go-apis/loom"
)

func TestPushInFlightDeliveryFinishesDuringShutdownDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		life, cancel := context.WithCancel(context.Background())
		defer cancel()
		entered, finish := make(chan struct{}), make(chan struct{})
		b.registerPush(life, "service.process", func(ctx context.Context, _ *loom.Envelope) error {
			close(entered)
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		done := make(chan int, 1)
		go func() { done <- pushRequest(b, "service.process").Code }()
		<-entered
		cancel()
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		close(finish)
		if code := <-done; code != http.StatusNoContent {
			t.Fatalf("shutdown aborted in-flight delivery: %d", code)
		}
		if code := pushRequest(b, "service.process").Code; code != http.StatusServiceUnavailable {
			t.Fatalf("accepted new delivery after shutdown: %d", code)
		}
	})
}

func TestPushShutdownDrainIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		life, cancel := context.WithCancel(context.Background())
		defer cancel()
		entered := make(chan struct{})
		b.registerPush(life, "service.process", func(ctx context.Context, _ *loom.Envelope) error { close(entered); <-ctx.Done(); return ctx.Err() })
		done := make(chan int, 1)
		go func() { done <- pushRequest(b, "service.process").Code }()
		<-entered
		start := time.Now()
		cancel()
		if code := <-done; code != http.StatusInternalServerError {
			t.Fatalf("code=%d", code)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Fatalf("drain=%s, want 5s", elapsed)
		}
	})
}

type drainingReceiver struct {
	handler func(context.Context, func(context.Context, *pubsub.Message))
}

func (r drainingReceiver) Receive(ctx context.Context, h func(context.Context, *pubsub.Message)) error {
	r.handler(ctx, h)
	return ctx.Err()
}

func TestPullInFlightDeliveryFinishesDuringShutdownDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		life, cancel := context.WithCancel(context.Background())
		defer cancel()
		entered, finish := make(chan struct{}), make(chan struct{})
		result := make(chan error, 1)
		receiver := drainingReceiver{handler: func(ctx context.Context, h func(context.Context, *pubsub.Message)) {
			h(ctx, &pubsub.Message{Data: []byte(`{"type":"Remote"}`)})
		}}
		b.wg.Add(1)
		go b.receiveLoop(life, receiver, "service.process", func(ctx context.Context, _ *loom.Envelope) error {
			close(entered)
			var err error
			select {
			case <-finish:
			case <-ctx.Done():
				err = ctx.Err()
			}
			result <- err
			return err
		})
		<-entered
		cancel()
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		close(finish)
		if err := <-result; err != nil {
			t.Fatalf("pull delivery cancelled instead of drained: %v", err)
		}
		b.wg.Wait()
	})
}

func TestPushBusCloseStillAbortsInFlightDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		entered := make(chan struct{})
		b.registerPush(context.Background(), "service.process", func(ctx context.Context, _ *loom.Envelope) error { close(entered); <-ctx.Done(); return ctx.Err() })
		done := make(chan int, 1)
		go func() { done <- pushRequest(b, "service.process").Code }()
		<-entered
		start := time.Now()
		b.cancel()
		<-done
		if time.Since(start) != 0 {
			t.Fatal("bus close did not abort immediately")
		}
	})
}

func TestPullShutdownDrainIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		life, cancel := context.WithCancel(context.Background())
		defer cancel()
		entered := make(chan struct{})
		result := make(chan error, 1)
		receiver := drainingReceiver{handler: func(ctx context.Context, h func(context.Context, *pubsub.Message)) {
			h(ctx, &pubsub.Message{Data: []byte(`{"type":"Remote"}`)})
		}}
		b.wg.Add(1)
		go b.receiveLoop(life, receiver, "service.process", func(ctx context.Context, _ *loom.Envelope) error {
			close(entered)
			<-ctx.Done()
			result <- ctx.Err()
			return ctx.Err()
		})
		<-entered
		start := time.Now()
		cancel()
		<-result
		b.wg.Wait()
		if time.Since(start) != 5*time.Second {
			t.Fatalf("pull drain=%s", time.Since(start))
		}
	})
}
