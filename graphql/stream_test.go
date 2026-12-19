package graphql

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gql "github.com/graphql-go/graphql"
)

type brokenStream struct {
	header    http.Header
	failWrite atomic.Bool
	failFlush atomic.Bool
}

func (w *brokenStream) Header() http.Header { return w.header }
func (*brokenStream) WriteHeader(int)       {}
func (w *brokenStream) Write(p []byte) (int, error) {
	if w.failWrite.Load() {
		return 0, errors.New("disconnected")
	}
	return len(p), nil
}
func (*brokenStream) Flush() {}
func (w *brokenStream) FlushError() error {
	if w.failFlush.Load() {
		return errors.New("flush failed")
	}
	return nil
}

func streamSchema(t *testing.T, stopped chan struct{}, emit bool) gql.Schema {
	t.Helper()
	schema, err := gql.NewSchema(gql.SchemaConfig{
		Query: gql.NewObject(gql.ObjectConfig{Name: "Query", Fields: gql.Fields{"noop": &gql.Field{Type: gql.String}}}),
		Subscription: gql.NewObject(gql.ObjectConfig{Name: "Subscription", Fields: gql.Fields{
			"changed": &gql.Field{Type: gql.String, Resolve: func(p gql.ResolveParams) (any, error) { return p.Source, nil },
				Subscribe: func(p gql.ResolveParams) (any, error) {
					out := make(chan any)
					go func() {
						defer close(out)
						defer close(stopped)
						if emit {
							select {
							case out <- "changed":
							case <-p.Context.Done():
								return
							}
						}
						<-p.Context.Done()
					}()
					return out, nil
				}},
		}}),
	})
	if err != nil {
		t.Fatal(err)
	}
	return schema
}

func TestSSEWriteFailureCancelsGraphQLSubscription(t *testing.T) {
	for _, flush := range []bool{false, true} {
		t.Run(map[bool]string{false: "write", true: "flush"}[flush], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stopped := make(chan struct{})
				schema := streamSchema(t, stopped, false)
				w := &brokenStream{header: http.Header{}}
				done := make(chan struct{})
				go func() {
					defer close(done)
					(&handler{}).serveSSE(w, httptest.NewRequest(http.MethodGet, "/", nil), gql.Params{
						Schema: schema, RequestString: "subscription { changed }", Context: context.Background(),
					})
				}()
				synctest.Wait()
				w.failFlush.Store(flush)
				w.failWrite.Store(!flush)
				time.Sleep(15 * time.Second)
				<-done
				<-stopped
			})
		})
	}
}

func TestSSEFailedResultWriteCancelsGraphQLSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopped := make(chan struct{})
		schema := streamSchema(t, stopped, true)
		w := &brokenStream{header: http.Header{}}
		w.failWrite.Store(true)
		(&handler{}).serveSSE(w, httptest.NewRequest(http.MethodGet, "/", nil), gql.Params{
			Schema: schema, RequestString: "subscription { changed }", Context: context.Background(),
		})
		<-stopped
	})
}

type blockedResultWriter struct {
	brokenStream
	entered, release chan struct{}
}

func (w *blockedResultWriter) Write([]byte) (int, error) {
	close(w.entered)
	<-w.release
	return 0, errors.New("disconnected")
}
func TestSSEFailureDrainsPendingGraphQLResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := make(chan any, 2)
		source <- "first"
		source <- "second"
		close(source)
		schema, err := gql.NewSchema(gql.SchemaConfig{
			Query: gql.NewObject(gql.ObjectConfig{Name: "Query", Fields: gql.Fields{"noop": {Type: gql.String}}}),
			Subscription: gql.NewObject(gql.ObjectConfig{Name: "Subscription", Fields: gql.Fields{"changed": {
				Type: gql.String, Subscribe: func(gql.ResolveParams) (any, error) { return source, nil }, Resolve: func(p gql.ResolveParams) (any, error) { return p.Source, nil },
			}}}),
		})
		if err != nil {
			t.Fatal(err)
		}
		w := &blockedResultWriter{brokenStream: brokenStream{header: http.Header{}}, entered: make(chan struct{}), release: make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			(&handler{}).serveSSE(w, httptest.NewRequest(http.MethodGet, "/", nil), gql.Params{Schema: schema, RequestString: "subscription { changed }", Context: context.Background()})
		}()
		<-w.entered
		synctest.Wait() // graphql-go is now blocked forwarding result two.
		close(w.release)
		<-done
		// synctest requires all goroutines to exit; a blocked forwarding send
		// after handler return causes a deterministic deadlock failure here.
	})
}

func TestSSEDisconnectDoesNotWaitForUncooperativeSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		source := make(chan any)
		close(source)
		schema, err := gql.NewSchema(gql.SchemaConfig{
			Query:        gql.NewObject(gql.ObjectConfig{Name: "Query", Fields: gql.Fields{"noop": {Type: gql.String}}}),
			Subscription: gql.NewObject(gql.ObjectConfig{Name: "Subscription", Fields: gql.Fields{"changed": {Type: gql.String, Subscribe: func(gql.ResolveParams) (any, error) { close(entered); <-release; return source, nil }}}}),
		})
		if err != nil {
			t.Fatal(err)
		}
		w := &brokenStream{header: http.Header{}}
		w.failWrite.Store(true)
		done := make(chan struct{})
		go func() {
			defer close(done)
			(&handler{}).serveSSE(w, httptest.NewRequest(http.MethodGet, "/", nil), gql.Params{Schema: schema, RequestString: "subscription { changed }", Context: context.Background()})
		}()
		<-entered
		time.Sleep(15 * time.Second)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Error("HTTP handler waited for a subscriber ignoring cancellation")
		}
		close(release)
		<-done
	})
}
