package loom

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestSQLiteConstraintSQLStates(t *testing.T) {
	db, err := openSQLite(filepath.Join(t.TempDir(), "constraints.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	// Keep foreign_keys on the connection executing the probes; do not assume
	// a PRAGMA on one pooled connection also changes every other connection.
	db.SetMaxOpenConns(1)
	s := &sqliteStorage{db: db}
	ctx := context.Background()
	for _, stmt := range []string{`PRAGMA foreign_keys=ON`, `CREATE TABLE parent(id INTEGER PRIMARY KEY)`, `INSERT INTO parent VALUES(1)`, `CREATE TABLE probe(id INTEGER PRIMARY KEY, name TEXT UNIQUE, required TEXT NOT NULL, positive INTEGER CHECK(positive>0), parent_id INTEGER REFERENCES parent(id))`, `INSERT INTO probe VALUES(1,'first','ok',1,1)`, `CREATE TRIGGER block_probe BEFORE INSERT ON probe WHEN NEW.name='blocked' BEGIN SELECT RAISE(ABORT,'blocked by probe'); END`} {
		if _, err := s.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, sql, code, diagnostic string }{
		{"primary key", `INSERT INTO probe VALUES(1,'other','ok',1,1)`, "23505", "UNIQUE constraint failed"},
		{"unique", `INSERT INTO probe VALUES(2,'first','ok',1,1)`, "23505", "UNIQUE constraint failed"},
		{"not null", `INSERT INTO probe VALUES(2,'other',NULL,1,1)`, "23502", "NOT NULL constraint failed"},
		{"check", `INSERT INTO probe VALUES(2,'other','ok',0,1)`, "23514", "CHECK constraint failed"},
		{"foreign key", `INSERT INTO probe VALUES(2,'other','ok',1,999)`, "23503", "FOREIGN KEY constraint failed"},
		{"other constraint", `INSERT INTO probe VALUES(2,'blocked','ok',1,1)`, "23000", "blocked by probe"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, method := range []string{"Exec", "QueryRow", "Query"} {
				t.Run(method, func(t *testing.T) {
					var err error
					switch method {
					case "Exec":
						_, err = s.Exec(ctx, tc.sql)
					case "QueryRow":
						var id int
						err = s.QueryRow(ctx, tc.sql+" RETURNING id").Scan(&id)
					case "Query":
						var rows Rows
						rows, err = s.Query(ctx, tc.sql+" RETURNING id")
						if err == nil {
							for rows.Next() {
							}
							err = rows.Err()
							rows.Close()
						}
					}
					var pg *pgconn.PgError
					if !errors.As(err, &pg) || pg.Code != tc.code {
						t.Fatalf("got %v, want SQLSTATE %s", err, tc.code)
					}
					if !strings.Contains(pg.Message, tc.diagnostic) {
						t.Fatalf("lost original diagnostic: %+v", pg)
					}
					if pg.ConstraintName == "loom_events_stream" {
						t.Fatal("unrelated constraint became a stream conflict")
					}
				})
			}
		})
	}
	if !errors.Is(translateSQLiteErr(sql.ErrNoRows), pgx.ErrNoRows) {
		t.Fatal("lost ErrNoRows mapping")
	}
	sentinel := errors.New("other error")
	if translateSQLiteErr(sentinel) != sentinel || translateSQLiteErr(nil) != nil {
		t.Fatal("changed unrelated error")
	}
}

func TestSQLiteStreamConstraintName(t *testing.T) {
	c := sqliteQueryClient(t)
	ctx := context.Background()
	insert := `INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,schema_version,at,data) VALUES('svc','ns','Thing','00000000-0000-0000-0000-000000000001',1,'Made',1,100000000,'{}')`
	if _, err := c.db.Exec(ctx, insert); err != nil {
		t.Fatal(err)
	}
	_, err := c.db.Exec(ctx, insert)
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "23505" || pg.ConstraintName != "loom_events_stream" {
		t.Fatalf("actual stream conflict not recognized: %+v", err)
	}
	t.Run("appendEvents returns ConflictError", func(t *testing.T) {
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		event := &Event{Service: "svc", Namespace: "ns", AggregateType: "Thing", AggregateID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), Version: 1, Type: "Made", SchemaVersion: 1, At: time.Unix(100, 0).UTC(), Data: map[string]any{}}
		err = c.appendEvents(ctx, tx, []*Event{event})
		var conflict *ConflictError
		if !errors.As(err, &conflict) || conflict.Version != 1 || conflict.AggregateID != event.AggregateID {
			t.Fatalf("stream collision did not become typed ConflictError: %v", err)
		}
	})
	// A collision on the event log's global primary key is not an optimistic
	// version conflict, even though it names the very same table.
	_, err = c.db.Exec(ctx, `INSERT INTO loom_events(global_seq,service,namespace,aggregate_type,aggregate_id,version,type,schema_version,at,data) SELECT global_seq,'other',namespace,aggregate_type,aggregate_id,version,type,schema_version,at,data FROM loom_events LIMIT 1`)
	if !errors.As(err, &pg) || pg.Code != "23505" || pg.ConstraintName == "loom_events_stream" {
		t.Fatalf("global primary key misclassified: %+v", err)
	}
	for _, prefix := range []string{"", "constraint failed: "} {
		t.Run(fmt.Sprintf("prefix=%q", prefix), func(t *testing.T) {
			msg := prefix + "UNIQUE constraint failed: loom_events.service, loom_events.namespace, loom_events.aggregate_type, loom_events.aggregate_id, loom_events.version (2067)"
			if got := constraintNameFromMessage(msg); got != "loom_events_stream" {
				t.Fatalf("got %q for %q", got, msg)
			}
		})
	}
	for _, msg := range []string{"", "constraint failed: NOT NULL constraint failed: loom_events.version (1299)", "UNIQUE constraint failed: loom_events.global_seq (1555)", "UNIQUE constraint failed: other.id (1555)", "UNIQUE constraint failed: loom_events.service, loom_events.namespace (2067)"} {
		if got := constraintNameFromMessage(msg); got == "loom_events_stream" {
			t.Fatalf("misclassified %q", msg)
		}
	}
}
