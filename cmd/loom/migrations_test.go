package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/loomtest"
)

func TestRoadmapMigrationCLI(t *testing.T) {
	ctx := context.Background()
	path := loomtest.SQLitePath(t)
	manifest := filepath.Join(t.TempDir(), "registry.json")
	data, err := json.Marshal(orders.NewRegistry().MigrationSchema())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifest, data, 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"plan", "--registry", manifest, "--sqlite", path, "--sqlite-list-indexes"}
	var out bytes.Buffer
	if err := runMigrations(ctx, args, &out); err == nil {
		t.Fatal("inspected missing database")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("inspection created file: %v", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE VIEW loom_events AS SELECT 1 AS service"); err != nil {
		t.Fatal(err)
	}
	if err := runMigrations(ctx, args, &out); err != nil {
		t.Fatal(err)
	}
	var p loom.MigrationPlan
	if err := json.Unmarshal(out.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	changes := map[string]string{}
	for _, c := range p.Changes {
		changes[c.Object] = c.Action
	}
	if p.Status != "review" || changes["loom_events"] != "review" || changes["loom_entities_newest"] != "create_index" || changes["loom_s_orders_sku_price"] != "create_table" {
		t.Fatal(p)
	}
	var version int
	if err := db.QueryRow("PRAGMA schema_version").Scan(&version); err != nil || version != 1 {
		t.Fatalf("schema changed: version=%d err=%v", version, err)
	}
	out.Reset()
	args[0] = "status"
	if err := runMigrations(ctx, args, &out); err != nil {
		t.Fatal(err)
	}
	var status struct {
		Status  string
		Changes int
	}
	if err := json.Unmarshal(out.Bytes(), &status); err != nil || status.Status != p.Status || status.Changes != len(p.Changes) {
		t.Fatalf("%s: %v", out.Bytes(), err)
	}
	for _, input := range []string{`{"service":"orders"}`, string(data) + "{}", `{"version":2,"service":"orders","tables":[],"series":[]}`} {
		if err := os.WriteFile(manifest, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		out.Reset()
		if err := runMigrations(ctx, args, &out); err == nil || out.Len() != 0 {
			t.Fatal("invalid registry produced a report")
		}
	}
}
