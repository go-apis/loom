package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/go-apis/loom"
	"google.golang.org/api/idtoken"
)

func testPushBus() *Bus {
	ctx, cancel := context.WithCancel(context.Background())
	stopCtx, stop := context.WithCancel(context.Background())
	return &Bus{topicID: "events", codec: nativeCodec{}, log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		cctx: ctx, cancel: cancel, stopCtx: stopCtx, stop: stop, pushHandlers: map[string]*pushConsumer{}}
}

func pushRequest(b *Bus, group string) *httptest.ResponseRecorder {
	pm := pushMessage{Subscription: "projects/test/subscriptions/" + b.subID(group)}
	pm.Message.Data = []byte(`{"type":"Remote","service":"other"}`)
	raw, _ := json.Marshal(pm)
	req := httptest.NewRequest(http.MethodPost, "/?group="+b.subID(group), strings.NewReader(string(raw)))
	w := httptest.NewRecorder()
	b.PushHandler().ServeHTTP(w, req)
	return w
}

func TestPushAcknowledgesOnlySuccessfulActiveHandlers(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "ack", true: "nack"}[fail], func(t *testing.T) {
			b := testPushBus()
			defer b.cancel()
			calls := 0
			b.registerPush(context.Background(), "service.process", func(context.Context, *loom.Envelope) error {
				calls++
				if fail {
					return errors.New("retry")
				}
				return nil
			})
			w := pushRequest(b, "service.process")
			want := http.StatusNoContent
			if fail {
				want = http.StatusInternalServerError
			}
			if w.Code != want || calls != 1 {
				t.Fatalf("code=%d calls=%d", w.Code, calls)
			}
		})
	}
}

func TestCancelledPushConsumerNacksWithoutCallingHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		ctx, cancel := context.WithCancel(context.Background())
		b.registerPush(ctx, "service.process", func(context.Context, *loom.Envelope) error { t.Error("called cancelled handler"); return nil })
		cancel()
		if w := pushRequest(b, "service.process"); w.Code != http.StatusServiceUnavailable {
			t.Fatalf("code=%d", w.Code)
		}
		synctest.Wait()
		b.mu.RLock()
		defer b.mu.RUnlock()
		if len(b.pushHandlers) != 0 {
			t.Fatal("cancelled handler retained")
		}
	})
}

func TestPushCancellationDoesNotRemoveReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		ctx, cancel := context.WithCancel(context.Background())
		b.registerPush(ctx, "service.process", nil)
		called := false
		b.registerPush(context.Background(), "service.process", func(context.Context, *loom.Envelope) error { called = true; return nil })
		cancel()
		synctest.Wait()
		if w := pushRequest(b, "service.process"); w.Code != http.StatusNoContent || !called {
			t.Fatalf("replacement code=%d called=%v", w.Code, called)
		}
	})
}

func TestPushInFlightDeliveryCancelledWithSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		ctx, cancel := context.WithCancel(context.Background())
		b.registerPush(ctx, "service.process", func(ctx context.Context, _ *loom.Envelope) error { <-ctx.Done(); return ctx.Err() })
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- pushRequest(b, "service.process") }()
		synctest.Wait()
		cancel()
		if w := <-done; w.Code != http.StatusInternalServerError {
			t.Fatalf("code=%d", w.Code)
		}
	})
}

type fakeReceiver struct{ receive func(context.Context) error }

func (f fakeReceiver) Receive(ctx context.Context, _ func(context.Context, *pubsub.Message)) error {
	return f.receive(ctx)
}

func TestPullConsumerStopsOnSubscriptionOrBusCancellation(t *testing.T) {
	for _, busCancel := range []bool{false, true} {
		t.Run(map[bool]string{false: "subscription", true: "bus"}[busCancel], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := testPushBus()
				defer b.cancel()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan struct{})
				recv := fakeReceiver{receive: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }}
				b.wg.Add(1)
				go func() { b.receiveLoop(ctx, recv, "service.process", nil); close(done) }()
				synctest.Wait()
				if busCancel {
					b.cancel()
				} else {
					cancel()
				}
				<-done
				b.wg.Wait()
			})
		})
	}
}

func TestPullConsumerRetriesWithFakeTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testPushBus()
		defer b.cancel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls atomic.Int64
		recv := fakeReceiver{receive: func(ctx context.Context) error {
			if calls.Add(1) == 1 {
				return errors.New("connection lost")
			}
			<-ctx.Done()
			return ctx.Err()
		}}
		b.wg.Add(1)
		go b.receiveLoop(ctx, recv, "service.process", nil)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatal("initial Receive")
		}
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatal("retried early")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatal("did not reconnect")
		}
		cancel()
		b.wg.Wait()
	})
}

func TestPushIdentityMustBeTheConfiguredVerifiedServiceAccount(t *testing.T) {
	const email = "push@test.iam.gserviceaccount.com"
	for _, tc := range []struct {
		name   string
		claims map[string]interface{}
		ok     bool
	}{
		{"valid", map[string]interface{}{"email": email, "email_verified": true}, true},
		{"other account", map[string]interface{}{"email": "other@test.iam.gserviceaccount.com", "email_verified": true}, false},
		{"unverified", map[string]interface{}{"email": email, "email_verified": false}, false},
		{"missing verification", map[string]interface{}{"email": email}, false},
		{"wrong claim type", map[string]interface{}{"email": email, "email_verified": "true"}, false},
		{"missing email", map[string]interface{}{"email_verified": true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := verifyPushIdentity(&idtoken.Payload{Claims: tc.claims}, email); (err == nil) != tc.ok {
				t.Fatalf("verify=%v", err)
			}
		})
	}
	if err := verifyPushIdentity(nil, email); err == nil {
		t.Fatal("nil payload accepted")
	}
}
