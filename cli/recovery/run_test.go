package recovery_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/recovery"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type failedOutput struct{}

func (failedOutput) Write([]byte) (int, error) { return 0, errors.New("closed") }

func TestRoadmapRecoveryCLI(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
			for _, a := range cfg.Registry.Aggregates {
				if a.Name == "Order" {
					a.VerifyReplay = true
				}
			}
			var target string
			if engine == "sqlite" {
				cfg.SQLitePath = loomtest.SQLitePath(t)
			} else {
				cfg.DB = loomtest.Postgres(t)
			}
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			id := uuid.New()
			cmd := &loomgen.PlaceOrder{CommandBase: loom.CommandBase{Namespace: "private-namespace", AggregateID: id}, Currency: "AUD", CustomerId: uuid.New(), Items: []loomgen.OrderItem{{Quantity: 2, PriceCents: 11}}}
			if err := c.Dispatch(ctx, cmd); err != nil {
				t.Fatal(err)
			}
			expected := &loomgen.Order{Status: loomgen.OrderStatusPlaced, Currency: "AUD", CustomerId: cmd.CustomerId, Items: cmd.Items, TotalCents: 22}
			digest, err := loom.RecoveryStateDigest(expected)
			if err != nil {
				t.Fatal(err)
			}
			manifest := loom.RecoveryManifest{Service: cfg.Registry.Service, Namespace: cmd.Namespace, Aggregate: "Order", Watermark: 1, Streams: []loom.RecoveryStream{{ID: id, Version: 1, StateSHA256: digest}}}
			if engine == "sqlite" {
				// Produce an independent, consistent SQLite image, including committed WAL data.
				db, err := sql.Open("sqlite", cfg.SQLitePath)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				target = filepath.Join(t.TempDir(), "isolated restore.db")
				if _, err := db.ExecContext(ctx, "VACUUM INTO ?", target); err != nil {
					t.Fatal(err)
				}
				cfg.SQLitePath = target
			} else {
				cfg.DB = recoveryPGCopy(t, cfg.DB)
				target = cfg.DB.Config().ConnConfig.Database
			}
			input, err := json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			args := []string{"--isolated-restore", target}
			var out bytes.Buffer
			run := func(args []string, body []byte, want int, status string) {
				t.Helper()
				out.Reset()
				code := recovery.Run(ctx, cfg, args, bytes.NewReader(body), &out)
				var r loom.RecoveryReport
				if err := json.Unmarshal(out.Bytes(), &r); err != nil || code != want || r.Status != status {
					t.Fatalf("code %d, report %s", code, out.Bytes())
				}
				for _, s := range []string{digest, id.String(), cmd.CustomerId.String(), cmd.Namespace, target} {
					if strings.Contains(out.String(), s) {
						t.Fatal("unredacted output")
					}
				}
			}
			run(args, input, 0, "verified")
			run(nil, input, 2, "invalid_request")
			run(args, append(bytes.Clone(input), []byte(" {}")...), 2, "invalid_request")
			run(args, bytes.Replace(input, []byte(digest), []byte(strings.Repeat("0", 64)), 1), 1, "state_mismatch")
			if recovery.Run(ctx, cfg, args, bytes.NewReader(input), failedOutput{}) != 1 {
				t.Fatal("lost write error")
			}
			if engine == "sqlite" {
				cfg.SQLitePath = filepath.Join(t.TempDir(), "missing.db")
				code := recovery.Run(ctx, cfg, []string{"--isolated-restore", cfg.SQLitePath}, bytes.NewReader(input), io.Discard)
				if _, err := os.Stat(cfg.SQLitePath); code != 1 || !os.IsNotExist(err) {
					t.Fatalf("missing restore code=%d stat=%v", code, err)
				}
			}
		})
	}
}

// Clone the quiescent test database using PostgreSQL's native template copy.
// Closing the source pool leaves no sessions in the template during the copy.
func recoveryPGCopy(t *testing.T, source *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	cfg := source.Config()
	template := pgx.Identifier{cfg.ConnConfig.Database}.Sanitize()
	source.Close()
	admin := loomtest.Postgres(t)
	cfg.ConnConfig.Database = "loom_dr_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	name := pgx.Identifier{cfg.ConnConfig.Database}.Sanitize()
	if _, err := admin.Exec(t.Context(), "CREATE DATABASE "+name+" TEMPLATE "+template); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Database removal can wait on a server checkpoint under full-suite
		// load. Keep its budget independent of the CLI assertions above.
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+name); err != nil {
			t.Errorf("drop recovery test database: %v", err)
		}
	})
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
