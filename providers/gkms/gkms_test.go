package gkms

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	kms "cloud.google.com/go/kms/apiv1"
	"cloud.google.com/go/kms/apiv1/kmspb"
	"google.golang.org/api/option"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/go-apis/loom"
)

const ring = "projects/p/locations/l/keyRings/r/cryptoKeys/"

// fakeKMS has crypto keys that open only what they have wrapped, and answers with the codes of Cloud KMS.
type fakeKMS struct {
	kmspb.UnimplementedKeyManagementServiceServer
	dial func(context.Context, string) (net.Conn, error)

	mu     sync.Mutex
	fails  map[string]error // what a key answers instead
	asked  []string         // the keys that Decrypt was asked for
	given  [][]byte         // and the ciphertexts
	before func()           // runs in each Decrypt
	conns  []*grpc.ClientConn
}

func newFakeKMS(t *testing.T) *fakeKMS {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	f := &fakeKMS{fails: map[string]error{}, dial: func(context.Context, string) (net.Conn, error) { return listener.Dial() }}
	server := grpc.NewServer()
	kmspb.RegisterKeyManagementServiceServer(server, f)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return f
}

func fakeCrypt(name string, in []byte) []byte {
	pad := sha256.Sum256([]byte(name))
	out := bytes.Clone(in)
	for i := range out {
		out[i] ^= pad[i%len(pad)]
	}
	return out
}

func (f *fakeKMS) Encrypt(_ context.Context, r *kmspb.EncryptRequest) (*kmspb.EncryptResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fails[r.Name]; err != nil {
		return nil, err
	}
	return &kmspb.EncryptResponse{Ciphertext: append([]byte(r.Name+"|"), fakeCrypt(r.Name, r.Plaintext)...)}, nil
}

func (f *fakeKMS) Decrypt(_ context.Context, r *kmspb.DecryptRequest) (*kmspb.DecryptResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, strings.TrimPrefix(r.Name, ring))
	f.given = append(f.given, r.Ciphertext)
	if f.before != nil {
		f.before()
	}
	if err := f.fails[r.Name]; err != nil {
		return nil, err
	}
	sealed, mine := bytes.CutPrefix(r.Ciphertext, []byte(r.Name+"|"))
	if !mine {
		return nil, status.Error(codes.InvalidArgument, "Decryption failed: verify that 'name' refers to the correct CryptoKey.")
	}
	return &kmspb.DecryptResponse{Plaintext: fakeCrypt(r.Name, sealed)}, nil
}

// calls gives the keys that were asked since the last time.
func (f *fakeKMS) calls() (asked []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	asked, f.asked = f.asked, nil
	return asked
}

func (f *fakeKMS) fail(key string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fails[ring+key] = err
}

// open is New on the fake. The client does not repeat a call, since it would do so for a minute.
func (f *fakeKMS) open(name string) (*Keys, error) {
	conn, err := grpc.NewClient("passthrough:///fake", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(f.dial))
	if err != nil {
		return nil, err
	}
	client, err := kms.NewKeyManagementClient(context.Background(), option.WithGRPCConn(conn))
	if err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	client.CallOptions.Decrypt, client.CallOptions.Encrypt = nil, nil
	f.conns = append(f.conns, conn)
	return &Keys{client: client, name: name}, nil
}

func (f *fakeKMS) closed() (n int) {
	for _, conn := range f.conns {
		if conn.GetState() == connectivity.Shutdown {
			n++
		}
	}
	return n
}

func (f *fakeKMS) multi(t *testing.T, primary string, older ...string) *Multi {
	t.Helper()
	m, err := newMulti(f.open, primary, older...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func external(t *testing.T, violation string) error {
	t.Helper()
	st, err := status.New(codes.FailedPrecondition, "the external key "+violation).WithDetails(&errdetails.PreconditionFailure{
		Violations: []*errdetails.PreconditionFailure_Violation{{Type: "KEY_STATE"}, {Type: violation}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return st.Err()
}

var dek = bytes.Repeat([]byte("d"), 32)

func wrapped(t *testing.T, k loom.KeyWrapper) []byte {
	t.Helper()
	out, err := k.Wrap(t.Context(), dek)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMultiOpensWhatAnyKeyWrapped(t *testing.T) {
	f := newFakeKMS(t)
	m := f.multi(t, ring+"new", " "+ring+"old", ring+"oldest\n")
	for key, want := range map[string][]string{"new": {"new"}, "old": {"new", "old"}, "oldest": {"new", "old", "oldest"}} {
		stored := wrapped(t, f.multi(t, ring+key))
		got, err := m.Unwrap(t.Context(), stored)
		if asked := f.calls(); err != nil || !bytes.Equal(got, dek) || !slices.Equal(asked, want) {
			t.Errorf("a data key of %s: got %x, %v from %v, want %v", key, got, err, asked, want)
		}
		for _, given := range f.given {
			if !bytes.Equal(given, stored) {
				t.Errorf("a data key of %s: a key was given %q, want %q", key, given, stored)
			}
		}
		f.given = nil
	}
	if !bytes.HasPrefix(wrapped(t, m), []byte(ring+"new|")) {
		t.Error("it does not wrap with the primary")
	}

	_, err := m.Unwrap(t.Context(), []byte("nobody's"))
	if status.Code(err) != codes.InvalidArgument || strings.Count(err.Error(), "Decryption failed") != 3 || errors.Is(err, loom.ErrKeysUnavailable) {
		t.Errorf("a data key of no key: %v", err)
	}
}

// Beside LocalKeys, in either order: that is how a service goes from one to the other.
func TestMultiKeysWithLocalKeys(t *testing.T) {
	f := newFakeKMS(t)
	cloud, err := f.open(ring + "k")
	if err != nil {
		t.Fatal(err)
	}
	defer cloud.Close()
	local, err := loom.LocalKeys(bytes.Repeat([]byte("l"), 32))
	if err != nil {
		t.Fatal(err)
	}
	for name, m := range map[string]loom.KeyWrapper{"KMS first": loom.MultiKeys(cloud, local), "local first": loom.MultiKeys(local, cloud)} {
		for of, k := range map[string]loom.KeyWrapper{"KMS": cloud, "local": local} {
			if got, err := m.Unwrap(t.Context(), wrapped(t, k)); err != nil || !bytes.Equal(got, dek) {
				t.Errorf("%s, a data key of %s: got %x, %v", name, of, got, err)
			}
		}
	}
	ofLocal := wrapped(t, local)
	f.fail("k", status.Error(codes.Unavailable, "down"))
	if _, err := loom.MultiKeys(cloud, local).Unwrap(t.Context(), ofLocal); !errors.Is(err, loom.ErrKeysUnavailable) {
		t.Errorf("without the KMS: %v", err)
	}
}

func TestARefusalAndAPassingFailure(t *testing.T) {
	f := newFakeKMS(t)
	m := f.multi(t, ring+"new", ring+"old")
	ofNew := wrapped(t, m)
	ofOld := wrapped(t, f.multi(t, ring+"old"))
	for name, c := range map[string]struct {
		err    error
		passes bool
	}{
		"another key's or damaged": {err: status.Error(codes.InvalidArgument, "Decryption failed")},
		"no such key":              {err: status.Error(codes.NotFound, "CryptoKey not found")},
		"no right":                 {err: status.Error(codes.PermissionDenied, "cloudkms.cryptoKeyVersions.useToDecrypt denied")},
		"disabled or destroyed":    {err: status.Error(codes.FailedPrecondition, "is not enabled, current state is: DISABLED")},
		"external: no such key":    {err: external(t, "EXTERNAL_NOT_FOUND")},
		"external: no right":       {err: external(t, "EXTERNAL_PERMISSION_DENIED")},
		"unavailable":              {err: status.Error(codes.Unavailable, "down"), passes: true},
		"deadline":                 {err: status.Error(codes.DeadlineExceeded, "slow"), passes: true},
		"quota":                    {err: status.Error(codes.ResourceExhausted, "Quota exceeded"), passes: true},
		"canceled":                 {err: status.Error(codes.Canceled, "canceled"), passes: true},
		"internal":                 {err: status.Error(codes.Internal, "internal"), passes: true},
		"unknown":                  {err: status.Error(codes.Unknown, "?"), passes: true},
		"no token":                 {err: status.Error(codes.Unauthenticated, "no token"), passes: true},
		"external: throttled":      {err: external(t, "EXTERNAL_RESOURCE_EXHAUSTED"), passes: true},
		"external: unreachable":    {err: external(t, "UNREACHABLE_NETWORK"), passes: true},
		"external: overloaded":     {err: external(t, "OVERLOADED_EKM"), passes: true},
		"external: slow":           {err: external(t, "TIMEOUT"), passes: true},
		"external: canceled":       {err: external(t, "REQUEST_CANCELLED"), passes: true},
		"external: certificate":    {err: external(t, "TLS_CERT"), passes: true},
		"external: garbled":        {err: external(t, "UNEXPECTED_RESPONSE"), passes: true},
		"external: server error":   {err: external(t, "EXTERNAL_SERVER_ERROR"), passes: true},
		"external: no route":       {err: external(t, "SD_RESOURCE_PERMISSION_DENIED"), passes: true},
		"external: a bad route":    {err: external(t, "SD_RESOURCE_MALFORMED"), passes: true},
		"external: no address":     {err: external(t, "DNS"), passes: true},
		"external: something else": {err: external(t, "UNEXPECTED_ERROR"), passes: true},
	} {
		t.Run(name, func(t *testing.T) {
			f.fail("new", c.err)
			defer f.fail("new", nil)
			f.calls()
			got, err := m.Unwrap(t.Context(), ofOld)
			asked := f.calls()
			if !c.passes {
				if err != nil || !bytes.Equal(got, dek) || !slices.Equal(asked, []string{"new", "old"}) {
					t.Errorf("a refusal: got %x, %v from %v", got, err, asked)
				}
			} else if !errors.Is(err, loom.ErrKeysUnavailable) || got != nil || !slices.Equal(asked, []string{"new"}) {
				t.Errorf("a failure that passes: got %x, %v from %v", got, err, asked)
			}

			_, err = m.Unwrap(t.Context(), ofNew)
			if status.Code(err) != status.Code(c.err) || errors.Is(err, loom.ErrKeysUnavailable) != c.passes || strings.Contains(err.Error(), "older key") == c.passes {
				t.Errorf("a data key of its own: %v", err)
			}
			if _, err := m.Wrap(t.Context(), dek); status.Code(err) != status.Code(c.err) || errors.Is(err, loom.ErrKeysUnavailable) != c.passes {
				t.Errorf("Wrap: %v", err)
			}
		})
	}
}

// With the client as New makes it, which repeats a call: the caller's context ends that.
func TestACanceledContextIsNoRefusal(t *testing.T) {
	f := newFakeKMS(t)
	m := f.multi(t, ring+"new", ring+"old")
	m.keys[0].client.CallOptions = kmsDefaults(t)
	stored := wrapped(t, f.multi(t, ring+"old"))
	f.fail("new", status.Error(codes.Unavailable, "down"))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.before = cancel
	if _, err := m.Unwrap(ctx, stored); !errors.Is(err, loom.ErrKeysUnavailable) || !slices.Equal(f.calls(), []string{"new"}) {
		t.Errorf("got %v", err)
	}
}

func kmsDefaults(t *testing.T) *kms.KeyManagementCallOptions {
	t.Helper()
	client, err := kms.NewKeyManagementClient(t.Context(), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	return client.CallOptions
}

func TestNewMultiRefusesBadNames(t *testing.T) {
	for name, c := range map[string]struct {
		names []string
		says  string
	}{
		"no primary":       {[]string{"", "a"}, "crypto key 1 of 2 has no resource name"},
		"an empty one":     {[]string{"a", "b", " "}, "crypto key 3 of 3 has no resource name"},
		"the primary, too": {[]string{"a", "b", "a"}, "crypto keys 1 and 3 are the same: a"},
		"an older one":     {[]string{"a", "b", " b"}, "crypto keys 2 and 3 are the same: b"},
	} {
		if m, err := NewMulti(t.Context(), c.names[0], c.names[1:]...); m != nil || err == nil || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%s: %v, want %q", name, err, c.says)
		}
		opened := 0
		_, _ = newMulti(func(string) (*Keys, error) { opened++; return nil, errors.New("opened") }, c.names[0], c.names[1:]...)
		if opened != 0 {
			t.Errorf("%s: a client was opened first", name)
		}
	}
}

func TestMultiClosesEveryClient(t *testing.T) {
	t.Run("Close", func(t *testing.T) {
		f := newFakeKMS(t)
		m := f.multi(t, "a", "b", "c")
		if n := f.closed(); len(f.conns) != 3 || n != 0 {
			t.Fatalf("%d of %d clients are closed at the start", n, len(f.conns))
		}
		if err := m.keys[0].Close(); err != nil { // so that the first fails below
			t.Fatal(err)
		}
		if err := m.Close(); err == nil {
			t.Error("the failure of one was not reported")
		}
		if n := f.closed(); n != 3 {
			t.Errorf("%d of 3 clients are closed", n)
		}
	})
	t.Run("a later one fails", func(t *testing.T) {
		f := newFakeKMS(t)
		broken := errors.New("no credentials")
		m, err := newMulti(func(name string) (*Keys, error) {
			if name == "c" {
				return nil, broken
			}
			return f.open(name)
		}, "a", "b", "c", "d")
		if m != nil || !errors.Is(err, broken) || !strings.Contains(err.Error(), "crypto key c") {
			t.Errorf("newMulti = %v, %v", m, err)
		}
		if n := f.closed(); len(f.conns) != 2 || n != 2 {
			t.Errorf("%d of %d clients are closed, want 2 of 2", n, len(f.conns))
		}
	})
}

// NewMulti itself, on credentials that are never used, and without any. It calls nothing.
func TestNewMultiConnects(t *testing.T) {
	file := filepath.Join(t.TempDir(), "adc.json")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", file)
	if m, err := NewMulti(t.Context(), ring+"new", ring+"old"); m != nil || err == nil {
		t.Errorf("without credentials: %v, %v", m, err)
	}
	if err := os.WriteFile(file, []byte(`{"type":"authorized_user","client_id":"i","client_secret":"s","refresh_token":"t"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	list := []string{" " + ring + "new", ring + "old "}
	m, err := NewMulti(t.Context(), list[0], list[1:]...)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.keys) != 2 || m.keys[0].name != ring+"new" || m.keys[1].name != ring+"old" {
		t.Errorf("keys %+v", m.keys)
	}
	if list[0] != " "+ring+"new" || list[1] != ring+"old " {
		t.Errorf("the list was changed: %q", list)
	}
	if err := m.Close(); err != nil {
		t.Error(err)
	}
}
