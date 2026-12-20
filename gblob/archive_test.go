package gblob_test

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gblob"
)

const privateBucket = `{"iamConfiguration":{"uniformBucketLevelAccess":{"enabled":true},"publicAccessPrevention":"enforced"}}`

func TestGCSArchive(t *testing.T) {
	key := "loom-archive/v1/abc"
	data := []byte{0, 1, 2, 255, 0, 7}
	var object []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/storage/v1/b/private" {
			io.WriteString(w, privateBucket)
			return
		}
		if r.Method == "GET" && r.URL.Path == "/storage/v1/b/unprotected" {
			io.WriteString(w, `{"iamConfiguration":{"publicAccessPrevention":"inherited"}}`)
			return
		}
		q := r.URL.Query()
		if r.Method == "GET" && r.URL.Path == "/storage/v1/b/private/o/"+key && q.Get("alt") == "media" {
			w.Write(object)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/upload/storage/v1/b/private/o" || q.Get("uploadType") != "multipart" || q.Get("ifGenerationMatch") != "0" {
			t.Errorf("unexpected archive request: %s", r.URL)
			w.WriteHeader(400)
			return
		}
		if object != nil {
			w.WriteHeader(412)
			return
		}
		_, p, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		reader := multipart.NewReader(r.Body, p["boundary"])
		first, err := reader.NextPart()
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		var meta struct{ Name, CacheControl, ContentType string }
		if err := json.NewDecoder(first).Decode(&meta); err != nil || meta.Name != key || meta.CacheControl != "private, no-store" || meta.ContentType != "application/octet-stream" {
			t.Errorf("invalid metadata: %+v %v", meta, err)
			w.WriteHeader(400)
			return
		}
		media, err := reader.NextPart()
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		object, err = io.ReadAll(media)
		if err != nil {
			t.Error(err)
		}
		w.WriteHeader(200)
	}))
	defer srv.Close()
	cfg := gblob.Config{Bucket: "private", Endpoint: srv.URL, HTTPClient: srv.Client()}
	store, err := gblob.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	var _ loom.ArchiveStore = store
	if err := store.CreateArchive(t.Context(), key, data); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateArchive(t.Context(), key, []byte("overwrite")); err == nil {
		t.Fatal("overwrite succeeded")
	}
	r, err := store.Open(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("readback %x %v", got, err)
	}
	cfg.Bucket = "unprotected"
	insecure, err := gblob.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := insecure.CreateArchive(t.Context(), "unsafe", data); err == nil {
		t.Fatal("missing bucket protections accepted")
	}
	cfg.PublicBaseURL = "https://public.invalid"
	public, err := gblob.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := public.CreateArchive(t.Context(), "unsafe", data); err == nil {
		t.Fatal("public URL configuration accepted")
	}
}
