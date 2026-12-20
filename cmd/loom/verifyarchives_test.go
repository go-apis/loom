package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom"
)

func TestRoadmapVerifyCLI(t *testing.T) {
	// An archive-only maintenance command can run against the stored schema
	// without generated code, workers, a writable DB or an archive bucket.
	path := filepath.Join(t.TempDir(), "report ? #.db")
	var out bytes.Buffer
	args := []string{"--service", "demo", "--sqlite", path, "--limit", "1"}
	if err := runVerifyArchives(args, &out); err == nil {
		t.Fatal("missing database accepted")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("created missing database", err)
	}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: path}).String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE loom_events(global_seq INTEGER PRIMARY KEY,service TEXT,archive_state INTEGER,aggregate_type TEXT,namespace TEXT,aggregate_id TEXT);
	CREATE TABLE loom_event_archive(seq INTEGER PRIMARY KEY,packed BLOB,raw_bytes INTEGER);
	INSERT INTO loom_events VALUES(1,'demo',1,'Order','ns','f9a9aa14-adc5-4079-ab9e-fdd2a7525469'),(2,'demo',1,'Order','ns','97317b07-1b69-402d-984d-352b77461390');
	INSERT INTO loom_event_archive VALUES(1,x'02',10);`)
	if err != nil {
		t.Fatal(err)
	}
	if err := runVerifyArchives(args, &out); err == nil {
		t.Fatal("successful exit for damaged archives")
	}
	dec := json.NewDecoder(&out)
	for i, reason := range []string{"invalid_reference", "missing_archive", ""} {
		var page loom.ArchiveVerification
		if err := dec.Decode(&page); err != nil {
			t.Fatal(err)
		}
		if reason == "" {
			if page.Checked != 0 || page.LastSequence != 2 {
				t.Fatal(page)
			}
		} else if page.Checked != 1 || len(page.Failures) != 1 || page.Failures[0] != (loom.ArchiveFailure{Sequence: int64(i + 1), Reason: reason}) {
			t.Fatal(page)
		}
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		t.Fatal("unexpected extra output", err)
	}
	out.Reset()
	if err := runVerifyArchives(append(args, "--aggregate", "Order", "--namespace", "ns", "--id", "97317b07-1b69-402d-984d-352b77461390"), &out); err == nil || strings.Contains(out.String(), "invalid_reference") || !strings.Contains(out.String(), "missing_archive") {
		t.Fatal(out.String(), err)
	}
	out.Reset()
	if err := runVerifyArchives(append(args, "--after", "2"), &out); err != nil {
		t.Fatal(err)
	}
}
