package pubsub

import (
	"context"
	"net"
	"testing"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type fakeSubscriptionAdmin struct {
	pubsubpb.UnimplementedSubscriberServer
	current *pubsubpb.Subscription
	updates int
}

func (s *fakeSubscriptionAdmin) GetSubscription(context.Context, *pubsubpb.GetSubscriptionRequest) (*pubsubpb.Subscription, error) {
	return s.current, nil
}
func (s *fakeSubscriptionAdmin) UpdateSubscription(_ context.Context, r *pubsubpb.UpdateSubscriptionRequest) (*pubsubpb.Subscription, error) {
	s.updates++
	s.current = r.Subscription
	return s.current, nil
}

func fakePushAdmin(t *testing.T) (*pubsub.Client, *fakeSubscriptionAdmin) {
	t.Helper()
	ctx := context.Background()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	admin := &fakeSubscriptionAdmin{}
	pubsubpb.RegisterSubscriberServer(server, admin)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client, err := pubsub.NewClient(ctx, "test", option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, admin
}

func TestPushConfigurationUpdatesIdentityEvenWhenEndpointIsUnchanged(t *testing.T) {
	ctx := context.Background()
	client, admin := fakePushAdmin(t)
	b := &Bus{client: client, topicID: "events", pushEndpoint: "https://api.test/push",
		pushSA: "new@test.iam.gserviceaccount.com", pushAudience: "new-audience"}
	want := b.pushConfig("service.process")
	old := proto.Clone(want).(*pubsubpb.PushConfig)
	old.GetOidcToken().ServiceAccountEmail = "old@test.iam.gserviceaccount.com"
	old.GetOidcToken().Audience = "old-audience"
	admin.current = &pubsubpb.Subscription{PushConfig: old}
	if err := b.ensurePushSubscription(ctx, "service.process"); err != nil {
		t.Fatal(err)
	}
	if admin.updates != 1 || !proto.Equal(admin.current.PushConfig, want) {
		t.Fatal("same endpoint hid changed push credentials")
	}
	if err := b.ensurePushSubscription(ctx, "service.process"); err != nil {
		t.Fatal(err)
	}
	if admin.updates != 1 {
		t.Fatal("unchanged configuration updated again")
	}
}

func TestPushConfigurationPreservesServerAndOperatorFields(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		configuredSA, changeEndpoint bool
	}{
		{"server defaults", true, false},
		{"infrastructure owns auth", false, false},
		{"endpoint changes preserve infrastructure auth", false, true},
		{"endpoint changes preserve server fields", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, admin := fakePushAdmin(t)
			b := &Bus{client: client, topicID: "events", pushEndpoint: "https://api.test/push", pushSA: "push@test.iam.gserviceaccount.com", pushAudience: "https://api.test/push"}
			existing := b.pushConfig("service.process")
			existing.Attributes = map[string]string{"x-goog-version": "v1", "operator": "retained"}
			existing.Wrapper = &pubsubpb.PushConfig_PubsubWrapper_{PubsubWrapper: &pubsubpb.PushConfig_PubsubWrapper{}}
			expected := proto.Clone(existing).(*pubsubpb.PushConfig)
			if !tc.configuredSA {
				b.pushSA = ""
			}
			if tc.changeEndpoint {
				existing.PushEndpoint = "https://old.test/push?group=" + b.subID("service.process")
			}
			admin.current = &pubsubpb.Subscription{PushConfig: existing}
			if err := b.ensurePushSubscription(context.Background(), "service.process"); err != nil {
				t.Fatal(err)
			}
			updates := 0
			if tc.changeEndpoint {
				updates = 1
			}
			if admin.updates != updates {
				t.Fatalf("updates=%d, want %d", admin.updates, updates)
			}
			if !proto.Equal(admin.current.PushConfig, expected) {
				t.Fatalf("configuration was overwritten: got %v want %v", admin.current.PushConfig, expected)
			}
			if err := b.ensurePushSubscription(context.Background(), "service.process"); err != nil {
				t.Fatal(err)
			}
			if admin.updates != updates {
				t.Fatal("reconciliation is not idempotent")
			}
		})
	}
}

func TestPushCredentialChangesPreserveUnownedFields(t *testing.T) {
	client, admin := fakePushAdmin(t)
	b := &Bus{client: client, topicID: "events", pushEndpoint: "https://api.test/push", pushSA: "new@test.iam.gserviceaccount.com", pushAudience: "new-audience"}
	existing := b.pushConfig("service.process")
	existing.GetOidcToken().ServiceAccountEmail = "old@test.iam.gserviceaccount.com"
	existing.Attributes = map[string]string{"x-goog-version": "v1"}
	existing.Wrapper = &pubsubpb.PushConfig_NoWrapper_{NoWrapper: &pubsubpb.PushConfig_NoWrapper{WriteMetadata: true}}
	admin.current = &pubsubpb.Subscription{PushConfig: existing}
	expected := proto.Clone(existing).(*pubsubpb.PushConfig)
	expected.GetOidcToken().ServiceAccountEmail = b.pushSA
	if err := b.ensurePushSubscription(context.Background(), "service.process"); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(admin.current.PushConfig, expected) {
		t.Fatalf("credential update lost operator fields: %v", admin.current.PushConfig)
	}
}

func TestPushConfigDefaultsAudienceToEndpoint(t *testing.T) {
	b := &Bus{topicID: "events", pushEndpoint: "https://api.test/push", pushSA: "push@test.iam.gserviceaccount.com"}
	if got := b.pushConfig("service.process").GetOidcToken().Audience; got != b.pushEndpoint {
		t.Fatalf("audience=%q, want %q", got, b.pushEndpoint)
	}
}
