package s3blob

import (
	"context"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
)

func TestOpenRange(t *testing.T) {
	ctx := context.Background()
	store, _ := testStore(t)
	if err := store.Put(ctx, loom.UploadInit{Key: "k/obj", ContentType: "text/plain"}, strings.NewReader("0123456789")); err != nil {
		t.Fatal(err)
	}
	var _ loom.RangeOpener = store
	rc, err := store.OpenRange(ctx, "k/obj", 4, 3)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if string(b) != "456" {
		t.Fatalf("range read %q", b)
	}
	if _, err := store.OpenRange(ctx, "missing", 0, 1); err == nil {
		t.Fatal("missing object should error")
	}
}

func TestSignDownload(t *testing.T) {
	ctx := context.Background()
	store, _ := testStore(t)
	var _ loom.DownloadSigner = store

	// opt-in: no DownloadTTL, no URL
	if u, err := store.SignDownload(ctx, "k/obj", "a.pdf"); err != nil || u != "" {
		t.Fatalf("disabled signer returned %q %v", u, err)
	}

	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	signing, err := New(Config{
		Bucket: "test-bucket", Endpoint: "https://acct.r2.example", Region: "auto",
		AccessKeyID: "test-access", SecretAccessKey: "test-secret",
		DownloadTTL: 48 * time.Hour, now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := signing.SignDownload(ctx, "svc/ns/id/up/file", "report é.pdf")
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	if u.Path != "/test-bucket/svc/ns/id/up/file" {
		t.Errorf("path %q", u.Path)
	}
	if q.Get("X-Amz-Expires") != "3600" {
		t.Errorf("TTL not clamped to MaxDownloadTTL: %q", q.Get("X-Amz-Expires"))
	}
	if q.Get("X-Amz-Signature") == "" || q.Get("X-Amz-Date") != "20261220T100000Z" {
		t.Errorf("unsigned or wrong date: %s", raw)
	}
	if d := q.Get("response-content-disposition"); !strings.HasPrefix(d, "attachment;") || !strings.Contains(d, "report") {
		t.Errorf("disposition %q", d)
	}

	// the signature must cover the query exactly as emitted: re-presign
	// the same request and compare
	again, _ := signing.SignDownload(ctx, "svc/ns/id/up/file", "report é.pdf")
	if again != raw {
		t.Errorf("signing not deterministic for a fixed clock")
	}
	other, _ := signing.SignDownload(ctx, "svc/ns/id/up/other", "report é.pdf")
	o, _ := url.Parse(other)
	if o.Query().Get("X-Amz-Signature") == q.Get("X-Amz-Signature") {
		t.Errorf("signature not bound to key")
	}
}
