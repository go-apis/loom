package gblob_test

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gblob"
	"github.com/google/uuid"
)

// Exercise a whole QueryLog page (SQLite, the real gblob client and a
// loopback HTTP endpoint, decryption and decompression). No artificial
// latency. GETs and transferred bytes exclude upload verification.
func BenchmarkArchivePage(b *testing.B) {
	for _, tc := range []struct {
		name  string
		limit int64
		warm  bool
	}{{"disabled", -1, false}, {"cold", 0, false}, {"warm", 0, true}} {
		b.Run(tc.name, func(b *testing.B) {
			var gets, transferred atomic.Int64
			var object atomic.Pointer[[]byte]
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == "/storage/v1/b/private" {
					io.WriteString(w, privateBucket)
					return
				}
				if r.Method == http.MethodGet && object.Load() != nil {
					block := *object.Load()
					gets.Add(1)
					transferred.Add(int64(len(block)))
					_, _ = w.Write(block)
					return
				}
				if r.Method != http.MethodPost || r.URL.Query().Get("ifGenerationMatch") != "0" {
					w.WriteHeader(400)
					return
				}
				_, p, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
				parts := multipart.NewReader(r.Body, p["boundary"])
				if _, err := parts.NextPart(); err != nil {
					w.WriteHeader(400)
					return
				}
				media, err := parts.NextPart()
				if err != nil {
					w.WriteHeader(400)
					return
				}
				data, err := io.ReadAll(media)
				if err != nil || !object.CompareAndSwap(nil, &data) {
					w.WriteHeader(412)
					return
				}
				w.WriteHeader(200)
			}))
			defer srv.Close()
			ctx := b.Context()
			store, err := gblob.New(ctx, gblob.Config{Bucket: "private", Endpoint: srv.URL, HTTPClient: srv.Client()})
			if err != nil {
				b.Fatal(err)
			}
			path := filepath.Join(b.TempDir(), "archive.db")
			cfg := loom.Config{Registry: &loom.Registry{Service: "demo", Aggregates: []*loom.AggregateDef{{Name: "Audit", ArchiveDays: 7}}}, SQLitePath: path, ArchiveStore: store, ArchiveOffload: true, ArchiveCacheBytes: tc.limit}
			c, err := loom.New(cfg)
			if err != nil {
				b.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				b.Fatal(err)
			}
			seedEvents(ctx, b, path)
			n, err := c.ArchiveEvents(ctx, "Audit")
			if err != nil || n != 100 {
				b.Fatalf("archive %d: %v", n, err)
			}
			query := func() {
				page, err := c.QueryLog(ctx, loom.LogQuery{Limit: 100})
				if err != nil || len(page) != 100 {
					b.Fatalf("page %d: %v", len(page), err)
				}
			}
			if tc.warm {
				query()
			}
			gets.Store(0)
			transferred.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if tc.name == "cold" {
					c.ClearArchiveCache()
				}
				query()
			}
			b.ReportMetric(float64(gets.Load())/float64(b.N), "GET/page")
			b.ReportMetric(float64(transferred.Load())/float64(b.N), "body-B/page")
		})
	}
}
func seedEvents(ctx context.Context, b *testing.B, path string) {
	b.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	for i := range 100 {
		_, err = tx.ExecContext(ctx, `INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,at,data) VALUES('demo','default','Audit',?,1,'Recorded',?,?)`, uuid.NewString(), time.Now().Add(-30*24*time.Hour).UnixMicro(), fmt.Sprintf(`{"action":"call","request":%d,"id":%q}`, i, uuid.NewString()))
		if err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
}
