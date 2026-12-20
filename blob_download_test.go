package loom

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const dlKey = "svc/ns1/00000000-0000-0000-0000-000000000001/w9/00000000-0000-0000-0000-000000000002"

func dirClient(t *testing.T) (*Client, *DirBlobStore) {
	t.Helper()
	store := NewDirBlobStore(t.TempDir(), "http://blobs.test")
	err := store.Put(context.Background(), UploadInit{
		Key: dlKey, Name: "report.pdf", ContentType: "application/pdf",
		Metadata: map[string]string{metaName: "report.pdf"},
	}, strings.NewReader("0123456789"))
	if err != nil {
		t.Fatal(err)
	}
	return &Client{blobs: store}, store
}

func serve(c *Client, method, rangeHdr string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "/files?key="+dlKey, nil)
	if rangeHdr != "" {
		r.Header.Set("Range", rangeHdr)
	}
	w := httptest.NewRecorder()
	c.ServeFile(w, r, dlKey)
	return w
}

func TestServeFileRangeDirStore(t *testing.T) {
	c, _ := dirClient(t)

	full := serve(c, http.MethodGet, "")
	if full.Code != http.StatusOK || full.Body.String() != "0123456789" {
		t.Fatalf("full: %d %q", full.Code, full.Body.String())
	}
	if full.Header().Get("Accept-Ranges") != "bytes" {
		t.Errorf("full: Accept-Ranges = %q", full.Header().Get("Accept-Ranges"))
	}
	if got := full.Header().Get("Content-Disposition"); !strings.Contains(got, "report.pdf") {
		t.Errorf("Content-Disposition = %q", got)
	}

	part := serve(c, http.MethodGet, "bytes=2-5")
	if part.Code != http.StatusPartialContent || part.Body.String() != "2345" {
		t.Fatalf("range: %d %q", part.Code, part.Body.String())
	}
	if got := part.Header().Get("Content-Range"); got != "bytes 2-5/10" {
		t.Errorf("Content-Range = %q", got)
	}
	if got := part.Header().Get("Content-Type"); got != "application/pdf" {
		t.Errorf("Content-Type = %q", got)
	}

	tail := serve(c, http.MethodGet, "bytes=7-")
	if tail.Code != http.StatusPartialContent || tail.Body.String() != "789" {
		t.Fatalf("open range: %d %q", tail.Code, tail.Body.String())
	}

	bad := serve(c, http.MethodGet, "bytes=50-60")
	if bad.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("unsatisfiable: %d", bad.Code)
	}
	if got := bad.Header().Get("Content-Range"); got != "bytes */10" {
		t.Errorf("416 Content-Range = %q", got)
	}
}

func TestServeFileRejectsTraversalKeys(t *testing.T) {
	c, _ := dirClient(t)
	// would be authorized by a gateway as namespace "other" but resolve to ns1
	for _, key := range []string{
		"svc/other/../ns1/00000000-0000-0000-0000-000000000001/w9/00000000-0000-0000-0000-000000000002",
		"svc/ns1/./00000000-0000-0000-0000-000000000001/w9/00000000-0000-0000-0000-000000000002",
		"svc//ns1",
		"",
	} {
		r := httptest.NewRequest(http.MethodGet, "/files", nil)
		w := httptest.NewRecorder()
		c.ServeFile(w, r, key)
		if w.Code != http.StatusNotFound {
			t.Errorf("key %q: %d %q", key, w.Code, w.Body.String())
		}
	}
}

func TestServeFileAfterShred(t *testing.T) {
	c, store := dirClient(t)
	if err := store.DeletePrefix(context.Background(), "svc/ns1/"); err != nil {
		t.Fatal(err)
	}
	if w := serve(c, http.MethodGet, "bytes=0-1"); w.Code != http.StatusNotFound {
		t.Fatalf("after shred: %d", w.Code)
	}
}

// rangeStore is a remote-style store: Open is not seekable, OpenRange
// serves byte windows, SignDownload is configurable.
type rangeStore struct {
	*DirBlobStore
	data     string
	opens    []string
	signed   string
	signName string
}

func (s *rangeStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	s.opens = append(s.opens, "full")
	return io.NopCloser(strings.NewReader(s.data)), nil
}

func (s *rangeStore) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	s.opens = append(s.opens, fmt.Sprintf("%d+%d", offset, length))
	return io.NopCloser(bytes.NewReader([]byte(s.data[offset : offset+length]))), nil
}

func (s *rangeStore) SignDownload(ctx context.Context, key, filename string) (string, error) {
	s.signName = filename
	return s.signed, nil
}

func TestServeFileRangeRemoteStore(t *testing.T) {
	c, dir := dirClient(t)
	rs := &rangeStore{DirBlobStore: dir, data: "0123456789"}
	c.blobs = rs

	w := serve(c, http.MethodGet, "bytes=3-4")
	if w.Code != http.StatusPartialContent || w.Body.String() != "34" {
		t.Fatalf("remote range: %d %q", w.Code, w.Body.String())
	}
	if len(rs.opens) != 1 || rs.opens[0] != "3+2" {
		t.Errorf("OpenRange calls = %v (want a single bounded window)", rs.opens)
	}

	rs.opens = nil
	if w := serve(c, http.MethodGet, "bytes=99-"); w.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("remote 416: %d", w.Code)
	}
	if len(rs.opens) != 0 {
		t.Errorf("416 must not read storage: %v", rs.opens)
	}

	multi := serve(c, http.MethodGet, "bytes=0-1,8-")
	if multi.Code != http.StatusPartialContent || !strings.HasPrefix(multi.Header().Get("Content-Type"), "multipart/byteranges") ||
		!strings.Contains(multi.Body.String(), "\r\n01\r\n") || !strings.Contains(multi.Body.String(), "\r\n89\r\n") {
		t.Fatalf("multi range: %d %q", multi.Code, multi.Body.String())
	}

	suffix := serve(c, http.MethodGet, "bytes=-3")
	if suffix.Code != http.StatusPartialContent || suffix.Body.String() != "789" {
		t.Fatalf("suffix range: %d %q", suffix.Code, suffix.Body.String())
	}

	rs.opens = nil
	if w := serve(c, http.MethodGet, ""); w.Code != http.StatusOK || w.Body.String() != "0123456789" {
		t.Fatalf("remote full: %d %q", w.Code, w.Body.String())
	}
}

func TestServeFileSignedRedirect(t *testing.T) {
	c, dir := dirClient(t)
	rs := &rangeStore{DirBlobStore: dir, data: "0123456789"}
	c.blobs = rs

	// signing disabled ("" URL) streams through the service
	if w := serve(c, http.MethodGet, ""); w.Code != http.StatusOK {
		t.Fatalf("unsigned: %d", w.Code)
	}

	rs.signed = "https://storage.test/obj?sig=abc"
	w := serve(c, http.MethodGet, "bytes=0-1")
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != rs.signed {
		t.Fatalf("signed: %d %q", w.Code, w.Header().Get("Location"))
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("signed redirect Cache-Control = %q", w.Header().Get("Cache-Control"))
	}
	if rs.signName != "report.pdf" {
		t.Errorf("signed filename = %q", rs.signName)
	}

	// HEAD never redirects: a presigned GET would not validate it
	if w := serve(c, http.MethodHead, ""); w.Code != http.StatusOK {
		t.Fatalf("HEAD: %d", w.Code)
	}

	// shredded objects are not signed: Stat gates the redirect
	if err := dir.DeletePrefix(context.Background(), "svc/"); err != nil {
		t.Fatal(err)
	}
	if w := serve(c, http.MethodGet, ""); w.Code != http.StatusNotFound {
		t.Fatalf("signed after shred: %d", w.Code)
	}
}
