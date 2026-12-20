package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

func TestRoadmapPagingCLI(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Generation: -1, Registry: &loom.Registry{Service: "fixture", Projections: []*loom.ProjectionDef{{Name: "Notes", Entity: "NoteView"}}}}
			args := []string{"--service", "fixture", "--namespace", "north", "--projection", "Notes", "--limit", "1"}
			id := uuid.New()
			const insert = `INSERT INTO loom_entities(service,namespace,entity_type,id,data) VALUES('fixture','north','NoteView',$1,'{"count":7}')`
			var write func() error
			if pg {
				cfg.DB = loomtest.Postgres(t)
				conn := cfg.DB.Config().ConnConfig
				t.Setenv("PGDATABASE", conn.Database)
				t.Setenv("PGUSER", conn.User)
				t.Setenv("PGHOST", conn.Host)
				t.Setenv("PGPORT", strconv.Itoa(int(conn.Port)))
				t.Setenv("PGPASSWORD", conn.Password)
				args = append(args, "--postgres")
				write = func() error { _, err := cfg.DB.Exec(ctx, insert, id); return err }
			} else {
				cfg.SQLitePath = loomtest.SQLitePath(t)
				args = append(args, "--sqlite", cfg.SQLitePath)
				db, err := sql.Open("sqlite", cfg.SQLitePath)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				write = func() error { _, err := db.ExecContext(ctx, insert, id.String()); return err }
			}
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if err := c.EnableProjectionPaging(ctx, "Notes", "north"); err != nil {
				t.Fatal(err)
			}
			if err := write(); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if err := runPaging(ctx, args, &out); err == nil || out.Len() != 0 {
				t.Fatal("registry-free CLI read without explicit trust", err, out.String())
			}
			args = append(args, "--trust-registration")
			if err := runPaging(ctx, args, &out); err != nil {
				t.Fatal(err)
			}
			var p loom.ProjectionPage
			if err := json.Unmarshal(out.Bytes(), &p); err != nil || len(p.Changes) != 1 || p.Changes[0].ID != id || p.More || p.Cursor == "" {
				t.Fatal(out.String(), err)
			}
			out.Reset()
			args = append(args, "--cursor", p.Cursor)
			if err := runPaging(ctx, args, &out); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(out.Bytes(), &p); err != nil || len(p.Changes) != 0 {
				t.Fatal(out.String(), err)
			}
			if err := c.Rebuild(ctx, "Notes"); err != nil {
				t.Fatal(err)
			}
			if err := runPaging(ctx, args, &out); !errors.Is(err, loom.ErrStaleProjectionCursor) {
				t.Fatal(err)
			}
		})
	}
}
