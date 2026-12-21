package pubsub

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/go-apis/loom"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type pausedPublisherServer struct {
	pubsubpb.UnimplementedPublisherServer
	entered, release chan struct{}
	once             sync.Once
}

func (s *pausedPublisherServer) Publish(ctx context.Context, r *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	ids := make([]string, len(r.Messages))
	for i := range ids {
		ids[i] = "published"
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}
func TestGracefulShutdownFinishesAcceptedPublish(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	publisher := &pausedPublisherServer{entered: make(chan struct{}), release: make(chan struct{})}
	pubsubpb.RegisterPublisherServer(server, publisher)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///publisher-test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client, err := pubsub.NewClient(context.Background(), "test", option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	b := testPushBus()
	b.client = client
	b.publisher = client.Publisher("events")
	b.publisher.PublishSettings.CountThreshold = 1
	b.publisher.PublishSettings.DelayThreshold = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	published := make(chan error, 1)
	go func() { published <- b.Publish(ctx, &loom.Envelope{Type: "Remote"}) }()
	select {
	case <-publisher.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	shutdown := make(chan error, 1)
	go func() { shutdown <- b.Shutdown(ctx) }()
	select {
	case <-b.cctx.Done():
		t.Error("graceful shutdown aborted an accepted publish before flushing")
	case <-time.After(100 * time.Millisecond):
	}
	close(publisher.release)
	if err := <-published; err != nil {
		t.Errorf("accepted publish failed during graceful shutdown: %v", err)
	}
	if err := <-shutdown; err != nil {
		t.Fatal(err)
	}
}
