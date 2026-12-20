package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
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

func TestRoadmapMigratecliProjectVerify(t *testing.T) {
	path := loomtest.SQLitePath(t)
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = runMigrations(context.Background(), []string{"verify", "--dir", "../../internal/e2e/orders", "--sqlite", path}, &out)
	var plan loom.MigrationPlan
	if json.Unmarshal(out.Bytes(), &plan) != nil || err == nil || plan.Status != "pending" || plan.Service != orders.NewRegistry().Service {
		t.Fatalf("expected pending project report and nonzero result, got %q, %v", out.String(), err)
	}
	for _, c := range plan.Changes {
		if c.Object == "loom_s_orders_sku_price" && c.Action == "create_table" {
			return
		}
	}
	t.Fatal("generated series missing from plan")
}

func TestRoadmapMigratecliDefaultRedaction(t *testing.T) {
	path := loomtest.SQLitePath(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE loom_shred_epochs (service text PRIMARY KEY, epoch bigint DEFAULT 'private-default-marker')"); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = runMigrations(context.Background(), []string{"verify", "--dir", "../../internal/e2e/orders", "--sqlite", path}, &out)
	if err == nil || !bytes.Contains(out.Bytes(), []byte("default differs")) || bytes.Contains(out.Bytes(), []byte("private-default-marker")) {
		t.Fatal("expected a redacted default drift finding")
	}
}

func TestRoadmapMigratecliProjectAndRegistry(t *testing.T) {
	ctx := context.Background()
	path := loomtest.SQLitePath(t)
	reg := orders.NewRegistry()
	c, err := loom.New(loom.Config{Registry: reg, SQLitePath: path, SQLiteListIndexes: true, Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(reg.MigrationSchema())
	if err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(t.TempDir(), "orders.json")
	if err := os.WriteFile(manifest, data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"status", "plan", "verify"} {
		var project, registry bytes.Buffer
		for _, src := range []struct {
			args []string
			out  *bytes.Buffer
		}{
			{[]string{"--dir", "../../internal/e2e/orders"}, &project},
			{[]string{"--registry", manifest}, &registry},
		} {
			args := append([]string{action, "--sqlite", path, "--sqlite-list-indexes"}, src.args...)
			if err := runMigrations(ctx, args, src.out); err != nil {
				t.Fatal(action, err, src.out.String())
			}
		}
		if !bytes.Equal(project.Bytes(), registry.Bytes()) {
			t.Fatalf("%s differs between project and registry", action)
		}
	}
}

func TestRoadmapMigratecliInvalidSources(t *testing.T) {
	ctx := context.Background()
	path := loomtest.SQLitePath(t)
	for _, args := range [][]string{
		{"apply", "--confirm"},
		{"apply", "--registry", "registry.json", "--confirm"},
		{"status", "--dir", "", "--sqlite", path},
		{"verify", "--dir", ".", "--registry", "registry.json"},
		{"verify", "--registry", "registry.json", "--sqlite", path, "--sqlite", path},
		{"verify", "--dir", "../../internal/e2e/orders", "--sqlite", path},
		{"verify", "--dir", "../../internal/e2e/orders", "--unknown=private-input"},
		{"verify", "--dir", "../../internal/e2e/orders", "--sqlite-list-indexes"},
	} {
		var out bytes.Buffer
		err := runMigrations(ctx, args, &out)
		if err == nil || strings.Contains(err.Error(), "private-input") || out.Len() != 0 {
			t.Fatal("invalid source or arguments produced report or unsafe error")
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("inspection affected missing database: %v", err)
	}
}
