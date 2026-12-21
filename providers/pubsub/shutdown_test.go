package pubsub

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/go-apis/loom"
)

func TestShutdownWaitsForActivePushDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		entered, finish := make(chan struct{}), make(chan struct{})
		b.registerPush(context.Background(), "service.process", func(ctx context.Context, _ *loom.Envelope) error {
			close(entered)
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		response := make(chan int, 1)
		go func() { response <- pushRequest(b, "service.process").Code }()
		<-entered
		stopped := make(chan error, 1)
		go func() { stopped <- b.Shutdown(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("shutdown returned before delivery: %v", err)
		default:
		}
		time.Sleep(100 * time.Millisecond)
		close(finish)
		if code := <-response; code != http.StatusNoContent {
			t.Fatalf("drained response=%d", code)
		}
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
		if code := pushRequest(b, "service.process").Code; code != http.StatusServiceUnavailable {
			t.Fatalf("accepted delivery after shutdown: %d", code)
		}
	})
}

func TestShutdownWaitsForActivePullDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		entered, finish := make(chan struct{}), make(chan struct{})
		result := make(chan error, 1)
		receiver := drainingReceiver{handler: func(ctx context.Context, h func(context.Context, *pubsub.Message)) {
			h(ctx, &pubsub.Message{Data: []byte(`{"type":"Remote"}`)})
			<-ctx.Done()
		}}
		b.wg.Add(1)
		go b.receiveLoop(context.Background(), receiver, "service.process", func(ctx context.Context, _ *loom.Envelope) error {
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
		stopped := make(chan error, 1)
		go func() { stopped <- b.Shutdown(context.Background()) }()
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		close(finish)
		if err := <-result; err != nil {
			t.Fatalf("pull aborted instead of drained: %v", err)
		}
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
	})
}

func TestShutdownDeadlineAbortsRemainingDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		entered := make(chan struct{})
		b.registerPush(context.Background(), "service.process", func(ctx context.Context, _ *loom.Envelope) error { close(entered); <-ctx.Done(); return ctx.Err() })
		response := make(chan int, 1)
		go func() { response <- pushRequest(b, "service.process").Code }()
		<-entered
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if err := b.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("shutdown=%v", err)
		}
		if time.Since(start) != time.Second {
			t.Fatalf("shutdown ignored caller deadline: %s", time.Since(start))
		}
		if code := <-response; code != http.StatusInternalServerError {
			t.Fatalf("aborted response=%d", code)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestShutdownAndCloseAreConcurrentAndIdempotent(t *testing.T) {
	b := testPushBus()
	defer b.cancel()
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if err := b.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			if err := b.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := b.Subscribe(context.Background(), "closed", nil); err == nil {
		t.Fatal("accepted subscription after shutdown")
	}
	if err := b.Publish(context.Background(), &loom.Envelope{}); err == nil {
		t.Fatal("accepted publish after shutdown")
	}
}

func TestShutdownDeadlineReturnsEvenWhenHandlerIgnoresCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		entered, finish := make(chan struct{}), make(chan struct{})
		b.registerPush(context.Background(), "service.process", func(context.Context, *loom.Envelope) error { close(entered); <-finish; return nil })
		response := make(chan int, 1)
		go func() { response <- pushRequest(b, "service.process").Code }()
		<-entered
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := b.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("shutdown=%v", err)
		}
		close(finish)
		<-response
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
