package e2e_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

// exec runs SQL on the store without Loom.
func (r rawStore) exec(t *testing.T, query string) {
	t.Helper()
	var err error
	if r.pg != nil {
		_, err = r.pg.Exec(t.Context(), query)
	} else {
		_, err = r.sqlite.ExecContext(t.Context(), query)
	}
	if err != nil {
		t.Fatalf("%.200s: %v", query, err)
	}
}

// state is all that a store holds: its whole schema, and every row of every
// table, Loom's or not. For SQLite it also has the names and the bytes of the
// store's files. It is read from a copy of them, since to open the store
// would change it. The -shm file is Loom's index of the log while the store is
// open, and any reader leaves its mark there, so only its name counts.
func state(t *testing.T, s e2e.ResourceStore) (out []string) {
	t.Helper()
	raw := openedCopy(t, s)
	if raw.pg == nil {
		files, err := filepath.Glob(filepath.Join(filepath.Dir(s.SQLitePath), "*"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			if strings.HasSuffix(file, "-shm") {
				out = append(out, "file "+file)
				continue
			}
			content, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("file %s %x", file, content))
		}
		out = append(out, raw.strings(t, `SELECT 'schema ' || type || ' ' || name || ' ' || tbl_name || ' ' || rootpage || ' ' || coalesce(sql, '') FROM sqlite_master ORDER BY 1`)...)
		if slices.Contains(raw.strings(t, `SELECT name FROM sqlite_master`), "sqlite_sequence") {
			out = append(out, raw.strings(t, `SELECT 'sequence ' || name || ' ' || seq FROM sqlite_sequence ORDER BY 1`)...)
		}
	} else {
		for _, query := range []string{
			`SELECT 'schema ' || nspname FROM pg_namespace WHERE nspname NOT LIKE 'pg\_%' ORDER BY 1`,
			`SELECT concat_ws(' ', 'relation', relname, oid, relkind, relfilenode, relrowsecurity, reloptions) FROM pg_class WHERE relnamespace='public'::regnamespace ORDER BY 1`,
			`SELECT concat_ws(' ', 'column', attrelid::regclass, attnum, attname, format_type(atttypid, atttypmod), attnotnull, attidentity, attgenerated, attisdropped, pg_get_expr(adbin, adrelid))
				FROM pg_attribute JOIN pg_class c ON c.oid=attrelid LEFT JOIN pg_attrdef ON adrelid=attrelid AND adnum=attnum WHERE relnamespace='public'::regnamespace AND attnum > 0 ORDER BY 1`,
			`SELECT concat_ws(' ', 'index', pg_get_indexdef(indexrelid), indisvalid) FROM pg_index JOIN pg_class c ON c.oid=indrelid WHERE relnamespace='public'::regnamespace ORDER BY 1`,
			`SELECT concat_ws(' ', 'constraint', conrelid::regclass, conname, pg_get_constraintdef(oid)) FROM pg_constraint WHERE connamespace='public'::regnamespace ORDER BY 1`,
			`SELECT concat_ws(' ', 'trigger', pg_get_triggerdef(oid)) FROM pg_trigger WHERE tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace='public'::regnamespace) ORDER BY 1`,
			`SELECT concat_ws(' ', 'function', pg_get_functiondef(oid)) FROM pg_proc WHERE pronamespace='public'::regnamespace ORDER BY 1`,
			`SELECT concat_ws(' ', 'sequence', sequencename, last_value) FROM pg_sequences WHERE schemaname='public' ORDER BY 1`,
		} {
			out = append(out, raw.strings(t, query)...)
		}
	}
	for _, table := range raw.tables(t) {
		for _, row := range raw.rows(t, table) {
			out = append(out, "row "+table+" "+row)
		}
	}
	return out
}

func openedCopy(t *testing.T, s e2e.ResourceStore) rawStore {
	t.Helper()
	if s.DB != nil {
		return rawStore{pg: s.DB}
	}
	return openRaw(t, copied(t, s, "", "-wal"))
}

// copied is a store with a copy of the files that have these suffixes.
func copied(t *testing.T, s e2e.ResourceStore, suffixes ...string) e2e.ResourceStore {
	t.Helper()
	to := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "copy.db")}
	for _, suffix := range suffixes {
		content, err := os.ReadFile(s.SQLitePath + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(to.SQLitePath+suffix, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return to
}

// changed is what one state has and the other has not, cut short.
func changed(before, after []string) (out []string) {
	for _, side := range []struct {
		sign string
		a, b []string
	}{{"-", before, after}, {"+", after, before}} {
		for _, line := range side.a {
			if !slices.Contains(side.b, line) {
				out = append(out, fmt.Sprintf("%s %.160s", side.sign, line))
			}
		}
	}
	return out
}

// refusedAlone: a replay refuses the store, says why, and leaves it as it was.
func refusedAlone(t *testing.T, s e2e.ResourceStore, table string) {
	t.Helper()
	before := state(t, s)
	var hooked []string
	o := replayfixture.NewOutside(madeAt)
	r, err := loomtest.OpenReplay(t.Context(), on(replayConfig(t, o, &hooked), s), committed(t))
	if err == nil {
		r.Close(context.Background())
		t.Error("a store with data was replayed into")
	} else if !strings.Contains(err.Error(), "not empty: "+table+" has rows") {
		t.Errorf("refused with %v, want the rows of %s named", err, table)
	}
	untouched(t, o, hooked)
	if diff := changed(before, state(t, s)); len(diff) > 0 {
		t.Errorf("the refusal changed the store in %d places:\n%s", len(diff), strings.Join(diff[:min(len(diff), 12)], "\n"))
	}
}

// accepted: a replay works on the store.
func accepted(t *testing.T, s e2e.ResourceStore) {
	t.Helper()
	var hooked []string
	rec, err := loomtest.ReplayFixture(t.Context(), on(replayConfig(t, replayfixture.NewOutside(madeAt), &hooked), s), committed(t), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Deadlines) == 0 {
		t.Error("the replay did nothing")
	}
}

// madeByV0223 is the store with data that v0.223.0 left, of either kind.
func madeByV0223(t *testing.T, s e2e.ResourceStore) e2e.ResourceStore {
	t.Helper()
	s = s.Another(t)
	if s.DB != nil {
		openRaw(t, s).exec(t, string(unpacked(t, madePostgres)))
		return s
	}
	if err := os.WriteFile(s.SQLitePath, unpacked(t, madeStore), 0o600); err != nil {
		t.Fatal(err)
	}
	return s
}

func openPool(t *testing.T, cfg *pgxpool.Config) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func migrated(t *testing.T, s e2e.ResourceStore) *loom.Client {
	t.Helper()
	c := replayClient(t, s, replayfixture.NewOutside(time.Now()))
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// TestReplayLeavesAUsedStoreAlone: a configuration that still names a live
// store is refused before this build changes anything there.
func TestReplayLeavesAUsedStoreAlone(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("v0.223.0 with data", func(t *testing.T) {
			s := madeByV0223(t, store)
			before := state(t, s)
			for _, table := range []string{"loom_events", "loom_effects", "loom_keys"} {
				if !slices.ContainsFunc(before, func(line string) bool { return strings.HasPrefix(line, "row "+table+" ") }) {
					t.Fatalf("v0.223.0 left no row in %s", table)
				}
			}
			if slices.ContainsFunc(before, func(line string) bool { return strings.Contains(line, "loom_dismissed_letters") }) {
				t.Fatal("a later release migrated the store")
			}
			refusedAlone(t, s, "loom_agents")
			// The comparison sees what a migration of this build does.
			migrated(t, s)
			if len(changed(before, state(t, s))) == 0 {
				t.Error("a migration changed nothing that is compared")
			}
		})

		// A fixture holds no rows of these, and a table can be of a service
		// that this build does not know.
		for table, seed := range map[string]string{
			"loom_records":        "INSERT INTO loom_records (service, namespace, record_type, id, version, data, updated_at) VALUES ('other', 'n', 'R', '5f0e8a34-6c1b-4a55-9d2b-0d6b2f6f1aff', 1, '{}', CURRENT_TIMESTAMP)",
			"loom_event_floors":   `INSERT INTO loom_event_floors (service, event_type, release) VALUES ('other', 'E', 1)`,
			"loom_t_other_parcel": `CREATE TABLE loom_t_other_parcel (id text); INSERT INTO loom_t_other_parcel VALUES ('x')`,
		} {
			t.Run("only "+table, func(t *testing.T) {
				s := store.Another(t)
				migrated(t, s)
				openRaw(t, s).exec(t, seed)
				refusedAlone(t, s, table)
			})
		}

		t.Run("empty", func(t *testing.T) { accepted(t, store.Another(t)) })
		t.Run("migrated", func(t *testing.T) {
			s := store.Another(t)
			migrated(t, s)
			// The one row that Migrate itself writes, with Config.Cache.Entities.
			openRaw(t, s).exec(t, `CREATE TABLE loom_entity_revisions (model text PRIMARY KEY, revision text NOT NULL);
				INSERT INTO loom_entity_revisions VALUES ('m', 'r'); CREATE TABLE kept (id text); INSERT INTO kept VALUES ('not of Loom')`)
			accepted(t, s)
		})

		if store.Postgres() {
			t.Run("another schema", func(t *testing.T) {
				s := madeByV0223(t, store)
				cfg := s.DB.Config()
				openRaw(t, s).exec(t, `CREATE SCHEMA replay`)
				cfg.ConnConfig.RuntimeParams["search_path"] = "replay, public"
				through := openPool(t, cfg)
				before := state(t, s)
				var hooked []string
				_, err := loomtest.OpenReplay(t.Context(), on(replayConfig(t, replayfixture.NewOutside(madeAt), &hooked), e2e.ResourceStore{DB: through}), committed(t))
				if err == nil || !strings.Contains(err.Error(), "not empty") {
					t.Errorf("tables that the search path leads to were not seen: %v", err)
				}
				if diff := changed(before, state(t, s)); len(diff) > 0 {
					t.Errorf("the refusal changed the store: %v", diff)
				}
				cfg = s.DB.Config()
				cfg.ConnConfig.RuntimeParams["search_path"] = "replay"
				accepted(t, e2e.ResourceStore{DB: openPool(t, cfg)})
				if diff := changed(before, state(t, s)); len(diff) > 0 {
					t.Errorf("a replay in a schema of its own changed the other: %v", diff)
				}
			})
			return
		}
		replaySQLiteFiles(t, store)
	})
}

// replaySQLiteFiles: what is beside a SQLite file depends on who has it open
// and on how the last one left it.
func replaySQLiteFiles(t *testing.T, store e2e.ResourceStore) {
	used := madeByV0223(t, store)
	service := migrated(t, used) // it stays open, and writes to its log
	if err := service.Dispatch(t.Context(), &replayfixture.Note{CommandBase: loom.CommandBase{Namespace: replayfixture.Namespace, AggregateID: replayfixture.Release.ID}, Noted: replayfixture.Noted{Kind: "later"}}); err != nil {
		t.Fatal(err)
	}
	empty := store.Another(t)
	migrated(t, empty)
	for _, s := range []e2e.ResourceStore{used, empty} {
		if log, err := os.Stat(s.SQLitePath + "-wal"); err != nil || log.Size() == 0 {
			t.Fatalf("a client that is open has no log: %v", err)
		}
	}
	crashed, unindexed := []string{"", "-wal", "-shm"}, []string{"", "-wal"}

	t.Run("open in a service", func(t *testing.T) { refusedAlone(t, used, "loom_agents") })
	t.Run("left by a crash", func(t *testing.T) {
		refusedAlone(t, copied(t, used, crashed...), "loom_agents")
		accepted(t, copied(t, empty, crashed...))
	})
	t.Run("log without its index", func(t *testing.T) {
		refusedAlone(t, copied(t, used, unindexed...), "loom_agents")
		accepted(t, copied(t, empty, unindexed...))
	})
	t.Run("rows only in the log", func(t *testing.T) {
		s := store.Another(t)
		c := migrated(t, s)
		openRaw(t, s).exec(t, `PRAGMA wal_checkpoint(TRUNCATE)`)
		if err := c.Dispatch(t.Context(), &replayfixture.Note{CommandBase: loom.CommandBase{Namespace: replayfixture.Namespace, AggregateID: replayfixture.Release.ID}, Noted: replayfixture.Noted{Kind: "opened"}}); err != nil {
			t.Fatal(err)
		}
		refusedAlone(t, s, "loom_event_floors")
		refusedAlone(t, copied(t, s, crashed...), "loom_event_floors")
		refusedAlone(t, copied(t, s, unindexed...), "loom_event_floors")
	})
	t.Run("rollback journal", func(t *testing.T) {
		s := madeByV0223(t, store)
		raw := openRaw(t, s)
		raw.exec(t, `PRAGMA journal_mode=DELETE`)
		raw.sqlite.Close()
		refusedAlone(t, s, "loom_agents")
	})
	t.Run("behind a link with an odd name", func(t *testing.T) {
		s := madeByV0223(t, store)
		odd := filepath.Join(filepath.Dir(s.SQLitePath), "a 100%.db")
		if err := os.Symlink(s.SQLitePath, odd); err != nil {
			t.Skip(err)
		}
		refusedAlone(t, e2e.ResourceStore{SQLitePath: odd}, "loom_agents")
	})
}
