package gblob_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"

	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gblob"
	"github.com/google/uuid"
	"golang.org/x/oauth2/google"
)

var (
	stagingBucket  = flag.String("dr.staging-bucket", "", "dedicated private GCS bucket for synthetic recovery data")
	stagingProject = flag.String("dr.staging-project-number", "", "expected numeric GCP project owning the staging bucket")
	allowUpload    = flag.Bool("dr.confirm-upload", false, "permit create-only synthetic GCS uploads; bucket lifecycle handles cleanup")
)

// Never derive the destination from the active gcloud project. All three
// parameters are mandatory for the network path, even if ADC is available.
func drillStore(ctx context.Context, bucket, project string, confirm bool) (gblob.Config, error) {
	if !confirm || !regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$`).MatchString(bucket) || !regexp.MustCompile(`^[1-9][0-9]{0,19}$`).MatchString(project) {
		return gblob.Config{}, errors.New("provide the staging bucket, project number and explicit upload confirmation")
	}
	client, err := google.DefaultClient(ctx, "https://www.googleapis.com/auth/devstorage.read_write")
	if err != nil {
		return gblob.Config{}, errors.New("staging ADC unavailable")
	}
	if err := checkDrillOwner(ctx, client, "https://storage.googleapis.com", bucket, project); err != nil {
		return gblob.Config{}, err
	}
	return gblob.Config{Bucket: bucket, HTTPClient: client}, nil
}

func checkDrillOwner(ctx context.Context, client *http.Client, endpoint, bucket, project string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/storage/v1/b/"+url.PathEscape(bucket)+"?fields=projectNumber", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("cannot read staging bucket ownership")
	}
	defer resp.Body.Close()
	var meta struct {
		Project string `json:"projectNumber"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&meta) != nil || meta.Project != project {
		return errors.New("cannot verify staging bucket owner")
	}
	return nil
}

func TestGCSRecoveryDrillGuards(t *testing.T) {
	for _, args := range []struct {
		bucket, project string
		confirm         bool
	}{{"private", "123", false}, {"private", "", true}, {"", "123", true}, {"gs://bucket/dir", "123", true}, {"private", "test-project", true}} {
		if _, err := drillStore(t.Context(), args.bucket, args.project, args.confirm); err == nil {
			t.Fatal("accepted incomplete staging destination")
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/storage/v1/b/private" || r.URL.Query().Get("fields") != "projectNumber" {
			t.Error("unexpected owner probe")
			w.WriteHeader(400)
			return
		}
		io.WriteString(w, `{"projectNumber":"123"}`)
	}))
	defer srv.Close()
	if err := checkDrillOwner(t.Context(), srv.Client(), srv.URL, "private", "456"); err == nil {
		t.Fatal("wrong project accepted")
	}
	if err := checkDrillOwner(t.Context(), srv.Client(), srv.URL, "private", "123"); err != nil {
		t.Fatal(err)
	}
}

type drillCmd struct{ loom.CommandBase }

func (drillCmd) LoomCommand() string { return "Record" }

type drillEvent struct {
	Value string `json:"value"`
}

func (drillEvent) LoomEvent() string { return "Recorded" }

type drillState struct {
	Count int
	Value string
}

func (s *drillState) Fold(_ string, v any) error {
	s.Count++
	s.Value = v.(*drillEvent).Value
	return nil
}

func drillRegistry() *loom.Registry {
	command := &loom.CommandDef{
		Name: "Record", New: func() loom.Command { return &drillCmd{} }, Emits: []string{"Recorded"},
		Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
			return []any{&drillEvent{"first"}, &drillEvent{"second"}}, nil
		},
	}
	return &loom.Registry{
		Service: "drill",
		Events:  []*loom.EventDef{{Name: "Recorded", SchemaVersion: 1, New: func() any { return &drillEvent{} }, PII: []string{"value"}}},
		Aggregates: []*loom.AggregateDef{{
			Name: "Audit", ArchiveDays: 1, VerifyReplay: true,
			NewState: func() loom.AggregateState { return &drillState{} }, Commands: []*loom.CommandDef{command},
		}},
	}
}

func TestGCSRecoveryDrill(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	var storeConfig gblob.Config
	if *stagingBucket == "" && *stagingProject == "" && !*allowUpload {
		t.Log("mode: loopback, not GCS staging")
		storeConfig = drillEmulator(t)
	} else {
		t.Log("mode: live staging")
		var err error
		storeConfig, err = drillStore(ctx, *stagingBucket, *stagingProject, *allowUpload)
		if err != nil {
			t.Fatal(err)
		}
	}
	store, err := gblob.New(ctx, storeConfig)
	if err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	rand.Read(key)
	keys, err := loom.LocalKeys(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	source, copyPath := filepath.Join(dir, "source.db"), filepath.Join(dir, "backup.db")
	cfg := loom.Config{Registry: drillRegistry(), SQLitePath: source, Keys: keys, ArchiveStore: store, ArchiveOffload: true, ArchiveCacheBytes: -1}
	c, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	live, erased := uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{live, erased} {
		if err := c.Dispatch(ctx, &drillCmd{loom.CommandBase{Namespace: "test", AggregateID: id}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Shred(ctx, "test", erased); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `UPDATE loom_events SET at=?`, time.Now().Add(-72*time.Hour).UnixMicro()); err != nil {
		t.Fatal(err)
	}
	if n, err := c.ArchiveEvents(ctx, "Audit"); err != nil || n != 4 {
		t.Fatalf("archived %d of four synthetic events: %v", n, err)
	}
	m := loom.RecoveryManifest{Service: "drill", Namespace: "test", Aggregate: "Audit"}
	if err = db.QueryRowContext(ctx, `SELECT max(global_seq) FROM loom_events`).Scan(&m.Watermark); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uuid.UUID{live, erased} {
		want := &drillState{Count: 2, Value: "second"}
		if id == erased {
			want.Value = ""
		}
		digest, err := loom.RecoveryStateDigest(want)
		if err != nil {
			t.Fatal(err)
		}
		m.Streams = append(m.Streams, loom.RecoveryStream{ID: id, Version: 2, Erased: id == erased, StateSHA256: digest})
	}
	if _, err = db.ExecContext(ctx, `VACUUM INTO ?`, copyPath); err != nil {
		t.Fatal(err)
	}
	reader, err := gblob.New(ctx, storeConfig)
	if err != nil {
		t.Fatal(err)
	}
	restoredKeys, err := loom.LocalKeys(key)
	if err != nil {
		t.Fatal(err)
	}
	restored := loom.Config{Registry: drillRegistry(), SQLitePath: copyPath, ArchiveStore: reader, Keys: restoredKeys, ArchiveCacheBytes: -1}
	check := func(want string) loom.RecoveryReport {
		t.Helper()
		r, err := loom.CheckRecovery(ctx, restored, copyPath, m)
		if r.Status != want || (err == nil) != (want == "verified") {
			t.Fatalf("want %s: %+v (%v)", want, r, err)
		}
		return r
	}
	r := check("verified")
	if !r.SchemaCurrent || r.StreamsVerified != 2 || r.ArchivesVerified != 4 || r.OffloadedVerified != 4 || r.EventsRead != 4 || r.FieldsDecrypted != 2 || r.FieldsErased != 2 {
		t.Fatal(r)
	}
	t.Logf("cold recovery: %+v", r)
	restored.Keys = nil
	check("key_unavailable")
	restored.Keys = restoredKeys
	restored.ArchiveStore = nil
	check("store_unconfigured")
	restored.ArchiveStore = unavailableArchive{reader}
	check("block_unavailable")
	restored.ArchiveStore = reader
	restoredClient, err := loom.New(restored)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := restoredClient.RestoreStream(ctx, "Audit", "test", live); err != nil || n != 2 {
		t.Fatalf("restore on copy: %d, %v", n, err)
	}
	restored.ArchiveStore = nil
	offline, err := loom.New(restored)
	if err != nil {
		t.Fatal(err)
	}
	state, version, err := offline.Load(ctx, "Audit", "test", live)
	if err != nil || version != 2 || *state.(*drillState) != (drillState{Count: 2, Value: "second"}) {
		t.Fatalf("offline read failed at version %d: %v", version, err)
	}
	var cold int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM loom_events WHERE archive_state=1`).Scan(&cold); err != nil || cold != 4 {
		t.Fatal("source archive changed")
	}
}

func drillEmulator(t *testing.T) gblob.Config {
	var mu sync.Mutex
	objects := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		q := r.URL.Query()
		const root = "/storage/v1/b/private"
		switch {
		case r.Method == "GET" && r.URL.Path == root:
			io.WriteString(w, privateBucket)
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, root+"/o/") && q.Get("alt") == "media":
			payload, ok := objects[strings.TrimPrefix(r.URL.Path, root+"/o/")]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Write(payload)
		case r.Method == "POST" && r.URL.Path == "/upload"+root+"/o" && q.Get("ifGenerationMatch") == "0":
			_, p, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
			parts := multipart.NewReader(r.Body, p["boundary"])
			meta, err := parts.NextPart()
			var o struct{ Name string }
			if err != nil || json.NewDecoder(meta).Decode(&o) != nil || !strings.HasPrefix(o.Name, "loom-archive/v1/") {
				w.WriteHeader(400)
				return
			}
			if _, ok := objects[o.Name]; ok {
				w.WriteHeader(412)
				return
			}
			media, err := parts.NextPart()
			if err != nil {
				w.WriteHeader(400)
				return
			}
			data, err := io.ReadAll(media)
			if err != nil {
				w.WriteHeader(400)
				return
			}
			objects[o.Name] = data
		default:
			t.Errorf("unexpected %s in archive drill", r.Method)
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(srv.Close)
	return gblob.Config{Bucket: "private", Endpoint: srv.URL, HTTPClient: srv.Client()}
}

// Simulate a missing block without deleting or overwriting the real object.
type unavailableArchive struct{ *gblob.Store }

func (unavailableArchive) Open(context.Context, string) (io.ReadCloser, error) {
	return nil, errors.New("object unavailable")
}
