package gblob_test

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gblob"
)

// httpClient stands in for credentials: signing never touches the network.
var httpClient http.Client

func TestOpenRange(t *testing.T) {
	ctx := context.Background()
	srv := fakeGCS(t, map[string]string{"svc/acme/s1/W9/f1": "0123456789"})
	defer srv.Close()
	store, err := gblob.New(ctx, gblob.Config{Bucket: "bkt", Endpoint: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var _ loom.RangeOpener = store
	rc, err := store.OpenRange(ctx, "svc/acme/s1/W9/f1", 2, 4)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if string(b) != "2345" {
		t.Fatalf("range read %q", b)
	}
	if _, err := store.OpenRange(ctx, "svc/acme/s1/W9/missing", 0, 1); err == nil {
		t.Fatal("missing object should error")
	}
}

func TestSignDownload(t *testing.T) {
	ctx := context.Background()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(key)
	signBytes, err := gblob.RSASigner(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	if err != nil {
		t.Fatal(err)
	}

	// opt-in: no DownloadTTL, no URL
	plain, _ := gblob.New(ctx, gblob.Config{Bucket: "bkt", HTTPClient: &httpClient})
	var _ loom.DownloadSigner = plain
	if u, err := plain.SignDownload(ctx, "a/b", "x.pdf"); err != nil || u != "" {
		t.Fatalf("disabled signer: %q %v", u, err)
	}

	// enabling without a signer fails loudly at construction
	if _, err := gblob.New(ctx, gblob.Config{Bucket: "bkt", HTTPClient: &httpClient, DownloadTTL: time.Minute}); err == nil {
		t.Fatal("DownloadTTL without SignerEmail/SignBytes should error")
	}

	store, err := gblob.New(ctx, gblob.Config{
		Bucket: "bkt", HTTPClient: &httpClient,
		DownloadTTL: 10 * time.Minute, SignerEmail: "svc@proj.iam.gserviceaccount.com", SignBytes: signBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := store.SignDownload(ctx, "svc/acme/s1/W9/f 1", "w9 form.pdf")
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if u.Host != "storage.googleapis.com" || u.EscapedPath() != "/bkt/svc/acme/s1/W9/f%201" {
		t.Fatalf("url %s", raw)
	}
	q := u.Query()
	if q.Get("X-Goog-Algorithm") != "GOOG4-RSA-SHA256" || q.Get("X-Goog-Expires") != "600" ||
		!strings.HasPrefix(q.Get("X-Goog-Credential"), "svc@proj.iam.gserviceaccount.com/") {
		t.Fatalf("query %v", q)
	}
	if !strings.Contains(q.Get("response-content-disposition"), "w9 form.pdf") {
		t.Errorf("disposition %q", q.Get("response-content-disposition"))
	}

	// rebuild the V4 canonical request independently and verify the RSA signature
	sig, _ := hex.DecodeString(q.Get("X-Goog-Signature"))
	q.Del("X-Goog-Signature")
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, url.QueryEscape(k)+"="+strings.ReplaceAll(url.QueryEscape(q.Get(k)), "+", "%20"))
	}
	canonical := "GET\n" + u.EscapedPath() + "\n" + strings.Join(parts, "&") + "\n" +
		"host:storage.googleapis.com\n\nhost\nUNSIGNED-PAYLOAD"
	date := q.Get("X-Goog-Date")
	scope := strings.SplitN(q.Get("X-Goog-Credential"), "/", 2)[1]
	sum := sha256.Sum256([]byte(canonical))
	sts := "GOOG4-RSA-SHA256\n" + date + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	digest := sha256.Sum256([]byte(sts))
	if err := rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, digest[:], sig); err != nil {
		t.Fatalf("signature does not verify: %v", err)
	}
}
