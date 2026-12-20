package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
)

func costArgs(manifest, db string) []string {
	return []string{
		"cost", "--registry", manifest, "--sqlite", db,
		"--service", "shop", "--aggregate", "Order", "--namespace", "west",
		"--currency", "USD", "--window", "24h", "--storage-per-gib-month", "0",
		"--read-per-1000", "2", "--write-per-1000", "0.25", "--retrieval-per-gib", "3",
	}
}

func TestRoadmapCostCLIValidation(t *testing.T) {
	args := costArgs("manifest", "db")
	for _, extra := range [][]string{
		{"--window", "0s"},
		{"--window", "-1h"},
		{"--currency", "usd"},
		{"--read-per-1000", "NaN"},
		{"--storage-per-gib-month", "-1"},
		{"--retrieval-per-gib", "+Inf"},
		{"--read-requests", "-1"},
		{"--write-requests", "18446744073709551616"},
		{"--bucket", "test"},
		{"--execute"},
		{"--cold-sweep", "--sampled"},
		{"--cold-sweep", "--retrieved-bytes", "0"},
	} {
		if _, err := parseArchive(append(args, extra...)); !errors.Is(err, errArchiveUsage) {
			t.Errorf("accepted %v: %v", extra, err)
		}
	}
	if _, err := parseArchive(args[:len(args)-2]); !errors.Is(err, errArchiveUsage) {
		t.Fatal("accepted missing rate")
	}
}

func TestRoadmapCostCLIObserved(t *testing.T) {
	path := loomtest.SQLitePath(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE loom_events(global_seq INTEGER,archive_state INTEGER,service TEXT,namespace TEXT,aggregate_type TEXT);
CREATE TABLE loom_event_archive(seq INTEGER,packed BLOB);
INSERT INTO loom_events VALUES(1,1,'other','west','Order'),(2,1,'shop','outside','Order'),(3,1,'shop','west','Other'),(4,0,'shop','west','Order')`); err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(t.TempDir(), "manifest.json")
	args := costArgs(manifest, path)
	if err := os.WriteFile(manifest, []byte(`{"version":1,"service":"shop","aggregates":{"Order":{}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	run := func(extra ...string) loom.ArchiveCostEstimate {
		t.Helper()
		var out bytes.Buffer
		if err := runArchive(append(args, extra...), &out); err != nil {
			t.Fatal(err)
		}
		var report loom.ArchiveCostEstimate
		if err := json.Unmarshal(out.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		return report
	}
	if r := run("--write-requests", "0"); r.WriteCost == nil || *r.WriteCost != 0 || r.ReadCost != nil || r.RetrievalCost != nil || r.TotalCost != nil {
		t.Fatal(r)
	}
	counts := []string{"--read-requests", "250", "--write-requests", "2000", "--retrieved-bytes", "536870912"}
	if r := run(counts...); r.UnknownEvents != 0 || r.StorageCost != 0 || *r.ReadCost != 0.5 || *r.WriteCost != 0.5 || *r.RetrievalCost != 1.5 || *r.TotalCost != 2.5 {
		t.Fatal(r)
	}
	if r := run(append(counts, "--sampled")...); *r.RetrievalCost != 1.5 || r.TotalCost != nil {
		t.Fatal(r)
	}
	var out bytes.Buffer
	if err := runArchive(append(args, "--read-per-1000", "1e308", "--read-requests", "10000"), &out); err == nil || out.Len() != 0 {
		t.Fatal("overflow emitted estimate", err)
	}
}
