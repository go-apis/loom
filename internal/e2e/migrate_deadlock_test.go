package e2e_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/internal/migrationmode"
)

// These tests make PostgreSQL end a statement of Migrate with a real deadlock.
// A trigger in the database takes the locks A, gate and B, in that order, within
// the statement that a test picks. The rival holds B and waits for A:
//
//	Migrate: has A, waits at the gate
//	rival:   has B, waits for A
//	gate:    opens, once the rival is seen to wait
//	Migrate: waits for B, which closes the circle
//
// Only the session that waits last looks for a circle, after its
// deadlock_timeout. That is Migrate, and the rival's timeout is an hour, so it
// is always Migrate that is ended.
const (
	lockA, lockB, lockGate = 1, 2, 3
	migratorName           = "loom_test_migrator"
)

type deadlockRig struct {
	t           *testing.T
	ctx         context.Context
	plain       *pgxpool.Pool // watches, and prepares
	migrator    *loom.Client
	rival, gate *pgx.Conn
	holders     map[int32]bool // who had the migration lock before and after each deadlock
}

// newDeadlockRig is a migrated database, and a client for the Migrate under test.
func newDeadlockRig(t *testing.T, ctx context.Context) *deadlockRig {
	t.Helper()
	needPG(t, ctx)
	r := &deadlockRig{t: t, ctx: ctx, plain: testDB(t, ctx), holders: map[int32]bool{}}
	cfg := r.plain.Config()
	cfg.ConnConfig.RuntimeParams["application_name"] = migratorName
	cfg.ConnConfig.RuntimeParams["deadlock_timeout"] = "20ms"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	r.migrator, err = loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(),
		Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local"),
		Cache: loom.CacheConfig{Entities: []string{"OrderSummary"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.migrator.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r.rival, r.gate = r.session(), r.session()
	return r
}

// session is a connection that never gives up a wait.
func (r *deadlockRig) session() *pgx.Conn {
	r.t.Helper()
	cfg := r.plain.Config().ConnConfig
	cfg.RuntimeParams["deadlock_timeout"] = "1h"
	conn, err := pgx.ConnectConfig(r.ctx, cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func (r *deadlockRig) exec(sql string, args ...any) {
	r.t.Helper()
	if _, err := r.plain.Exec(r.ctx, sql, args...); err != nil {
		r.t.Fatalf("%s: %v", sql, err)
	}
}

func (r *deadlockRig) lock(conn *pgx.Conn, fn string, key int) {
	r.t.Helper()
	if _, err := conn.Exec(r.ctx, `SELECT `+fn+`($1)`, key); err != nil {
		r.t.Fatalf("%s(%d): %v", fn, key, err)
	}
}

// trap makes the DDL statements of Migrate that contain text take the locks,
// or its inserts into a table, if table is not empty.
func (r *deadlockRig) trap(text, table string) {
	r.t.Helper()
	r.exec(`CREATE OR REPLACE FUNCTION trap_locks() RETURNS void LANGUAGE plpgsql AS $$ BEGIN
		IF current_setting('application_name') = '` + migratorName + `' THEN
			PERFORM pg_advisory_xact_lock(1); PERFORM pg_advisory_xact_lock(3); PERFORM pg_advisory_xact_lock(2);
		END IF; END $$`)
	r.exec(`CREATE OR REPLACE FUNCTION trap_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
		PERFORM trap_locks(); RETURN NULL; END $$`)
	if table != "" && text == "" {
		r.exec(`CREATE TRIGGER trap BEFORE INSERT ON ` + table + ` FOR EACH STATEMENT EXECUTE FUNCTION trap_insert()`)
		return
	}
	if table != "" { // the table is not there yet: text creates it
		r.exec(`CREATE FUNCTION trap_ddl() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN
			IF strpos(current_query(), '` + text + `') > 0 THEN
				CREATE TRIGGER trap BEFORE INSERT ON ` + table + ` FOR EACH STATEMENT EXECUTE FUNCTION trap_insert();
			END IF; END $$`)
		r.exec(`CREATE EVENT TRIGGER trap ON ddl_command_end WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION trap_ddl()`)
		return
	}
	r.exec(`CREATE FUNCTION trap_ddl() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN
		IF strpos(current_query(), '` + text + `') > 0 THEN PERFORM trap_locks(); END IF; END $$`)
	r.exec(`CREATE EVENT TRIGGER trap ON ddl_command_start EXECUTE FUNCTION trap_ddl()`)
}

// migrate runs Migrate with the trap set for the first times tries, and
// answers its error. after is called after each deadlock, while the next try,
// if there is one, cannot get past A.
func (r *deadlockRig) migrate(ctx context.Context, times int, after func(n int)) error {
	r.t.Helper()
	r.lock(r.rival, "pg_advisory_lock", lockB)
	r.lock(r.gate, "pg_advisory_lock", lockGate)
	result := make(chan error, 1)
	go func() { result <- r.migrator.Migrate(ctx) }()
	for n := 1; n <= times; n++ {
		r.await(result, "Migrate at the gate", `SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			WHERE l.locktype='advisory' AND l.classid=0 AND l.objid=$1 AND NOT l.granted AND a.application_name=$2
			AND a.datname=current_database())`, lockGate, migratorName)
		hasA := make(chan error, 1)
		go func() {
			_, err := r.rival.Exec(r.ctx, `SELECT pg_advisory_lock($1)`, lockA)
			hasA <- err
		}()
		r.await(result, "the rival waiting for A", `SELECT EXISTS (SELECT 1 FROM pg_locks
			WHERE locktype='advisory' AND classid=0 AND objid=$1 AND NOT granted AND pid=$2)`, lockA, r.rival.PgConn().PID())
		r.noteHolder()
		r.lock(r.gate, "pg_advisory_unlock", lockGate)
		// only the end of Migrate's transaction lets the rival have A
		if err := <-hasA; err != nil {
			r.t.Fatal(err)
		}
		if n < times { // after the last one Migrate may give up, and let go
			r.noteHolder()
		}
		if after != nil {
			after(n)
		}
		if n < times {
			r.lock(r.gate, "pg_advisory_lock", lockGate)
		} else {
			r.lock(r.rival, "pg_advisory_unlock", lockB)
		}
		r.lock(r.rival, "pg_advisory_unlock", lockA)
	}
	select {
	case err := <-result:
		return err
	case <-r.ctx.Done():
		r.t.Fatal("Migrate did not end")
		return nil
	}
}

// await waits until a query answers true. It fails if Migrate ends before.
func (r *deadlockRig) await(result <-chan error, what, sql string, args ...any) {
	r.t.Helper()
	for {
		var ok bool
		if err := r.plain.QueryRow(r.ctx, sql, args...).Scan(&ok); err != nil {
			r.t.Fatalf("waiting for %s: %v", what, err)
		}
		if ok {
			return
		}
		select {
		case err := <-result:
			r.t.Fatalf("waiting for %s, but Migrate ended: %v", what, err)
		case <-time.After(2 * time.Millisecond):
		}
	}
}

func (r *deadlockRig) noteHolder() {
	r.t.Helper()
	var pid int32
	if err := r.plain.QueryRow(r.ctx, `SELECT coalesce(max(pid), 0) FROM pg_locks WHERE locktype='advisory' AND granted
		AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
		AND (classid::bigint << 32 | objid::bigint) = hashtext('loom_migrate')::bigint`).Scan(&pid); err != nil {
		r.t.Fatal(err)
	}
	r.holders[pid] = true
}

// keptTheLock fails unless one session had the migration lock before and after every deadlock.
func (r *deadlockRig) keptTheLock() {
	r.t.Helper()
	if len(r.holders) != 1 || r.holders[0] {
		r.t.Errorf("the migration lock was held by the sessions %v, want one (0 is none)", r.holders)
	}
}

func (r *deadlockRig) truth(what, sql string) {
	r.t.Helper()
	var ok bool
	if err := r.plain.QueryRow(r.ctx, sql).Scan(&ok); err != nil || !ok {
		r.t.Errorf("%s: %v (%v)", what, ok, err)
	}
}

// TestMigrateRetriesADeadlock: Migrate gets over a deadlock in each kind of
// step, under one migration lock, and leaves what it leaves without one.
func TestMigrateRetriesADeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	needPG(t, ctx)
	for _, tc := range []struct {
		name        string
		prepare     string // makes the step have work to do
		text, table string // the trap
		check       string
	}{
		{name: "core schema", prepare: `ALTER TABLE loom_events DROP COLUMN command`,
			text:  "ALTER TABLE loom_events ADD COLUMN IF NOT EXISTS command",
			check: `SELECT count(*)=1 FROM information_schema.columns WHERE table_name='loom_events' AND column_name='command'`},
		{name: "archive", prepare: `ALTER TABLE loom_events DROP COLUMN archive_state`,
			text:  "ALTER TABLE loom_events ADD COLUMN IF NOT EXISTS archive_state",
			check: `SELECT count(*)=1 FROM information_schema.columns WHERE table_name='loom_events' AND column_name='archive_state'`},
		{name: "operation history", table: "loom_operation_history", check: `SELECT true`},
		{name: "event floors", prepare: `DELETE FROM loom_event_floors`, table: "loom_event_floors",
			check: `SELECT count(*)=1 FROM loom_event_floors WHERE event_type='ParcelRegistered'`},
		{name: "typed table", prepare: `DROP TABLE loom_t_orders_parcel`,
			text:  "CREATE TABLE IF NOT EXISTS loom_t_orders_parcel",
			check: `SELECT count(*)=2 FROM loom_t_orders_parcel`},
		// the first try has created the table, so a second that only looked
		// whether it is there would leave the mirror empty
		{name: "backfill of a mirror", prepare: `DROP TABLE loom_t_orders_parcel`,
			text: "CREATE TABLE IF NOT EXISTS loom_t_orders_parcel", table: "loom_t_orders_parcel",
			check: `SELECT count(*)=2 FROM loom_t_orders_parcel`},
		{name: "typed column", prepare: `ALTER TABLE loom_t_orders_parcel DROP COLUMN label`,
			text:  "ALTER TABLE loom_t_orders_parcel ADD COLUMN",
			check: `SELECT count(*)=1 FROM information_schema.columns WHERE table_name='loom_t_orders_parcel' AND column_name='label'`},
		{name: "entity triggers", text: "CREATE OR REPLACE FUNCTION loom_rev_",
			check: `SELECT count(*)=4 FROM pg_trigger WHERE tgrelid='loom_t_orders_order_summary'::regclass AND tgname LIKE 'loom_rev_%' AND tgenabled='A'`},
		{name: "retired index", prepare: `CREATE INDEX loom_events_correlation ON loom_events (service, correlation_id)`,
			text: "DROP INDEX CONCURRENTLY", check: `SELECT to_regclass('loom_events_correlation') IS NULL`},
		{name: "series", text: "CREATE INDEX IF NOT EXISTS loom_s_orders_",
			check: `SELECT count(*)>0 FROM pg_inherits WHERE inhrelid::regclass::text LIKE 'loom_s_orders_%_p________'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			r := newDeadlockRig(t, ctx)
			for range 2 {
				if err := r.migrator.Dispatch(ctx, &ordersgen.RegisterParcel{
					CommandBase: loom.CommandBase{AggregateID: uuid.New(), Namespace: "default"},
					DepotId:     uuid.New(), Label: "a",
				}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.prepare != "" {
				r.exec(tc.prepare)
			}
			r.trap(tc.text, tc.table)
			if err := r.migrate(ctx, 2, nil); err != nil {
				t.Fatalf("Migrate: %v", err)
			}
			r.keptTheLock()
			r.truth("after Migrate, "+tc.check, tc.check)
		})
	}

	// CREATE INDEX CONCURRENTLY has committed an invalid index by the time that
	// it waits for writers, so a deadlock there leaves one behind.
	for name, preserve := range map[string]bool{"invalid index": false, "invalid index, preserving": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			migrateOverAnInvalidIndex(t, ctx, preserve)
		})
	}
}

// migrateOverAnInvalidIndex gets a concurrent build into a deadlock with the
// table's own locks. The build waits twice for the transactions that write the
// table: before it reads the rows, for the writer, and after it, for the rival.
// Meanwhile the rival waits for the lock that the build keeps throughout.
func migrateOverAnInvalidIndex(t *testing.T, ctx context.Context, preserve bool) {
	r := newDeadlockRig(t, ctx)
	mctx := ctx
	if preserve { // as `loom migrate apply` does
		mctx = migrationmode.PreserveExisting(ctx)
	}
	const table = "loom_t_orders_order_summary"
	r.exec(`DROP INDEX ` + summaryIndex)
	run := func(conn *pgx.Conn, sql string) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	// the triggers of a reused entity would wait for the writer, before the
	// index is reached, so the writer begins once they are done
	r.trap("CREATE INDEX CONCURRENTLY IF NOT EXISTS "+summaryIndex, "")
	writer := r.session()
	r.lock(r.gate, "pg_advisory_lock", lockGate)
	result := make(chan error, 1)
	go func() { result <- r.migrator.Migrate(mctx) }()
	const waits = `SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		WHERE NOT l.granted AND a.datname=current_database() AND a.application_name=$1 AND l.locktype=$2)`
	r.await(result, "Migrate at the index", waits, migratorName, "advisory")
	run(writer, `BEGIN`)
	run(writer, `LOCK TABLE `+table+` IN ROW EXCLUSIVE MODE`)
	r.lock(r.gate, "pg_advisory_unlock", lockGate)
	r.await(result, "the build waiting for the writer", waits, migratorName, "virtualxid")

	run(r.rival, `BEGIN`)
	run(r.rival, `LOCK TABLE `+table+` IN ROW EXCLUSIVE MODE`)
	alone := make(chan error, 1)
	go func() {
		_, err := r.rival.Exec(ctx, `LOCK TABLE `+table+` IN ACCESS EXCLUSIVE MODE`)
		alone <- err
	}()
	r.await(result, "the rival waiting for the table", `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND pid=$1)`, r.rival.PgConn().PID())
	run(writer, `COMMIT`)
	// the rival gets the table only once the build was ended, and while it has
	// it nothing can drop what the build left
	if err := <-alone; err != nil {
		t.Fatal(err)
	}
	r.noteHolder()
	// (pg_indexes would wait for the table)
	r.truth("the deadlock left an invalid index", `SELECT count(*)=1 AND bool_and(NOT indisvalid) FROM pg_index
		WHERE indexrelid=to_regclass('`+summaryIndex+`')`)
	run(r.rival, `COMMIT`)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Migrate: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Migrate did not end")
	}
	requireSummaryIndex(t, ctx, r.plain, "after the repeated build")
	r.keptTheLock()
}

// TestMigrateGivesUpOnADeadlock: after a bounded number of tries Migrate
// answers their number and the error of PostgreSQL, and has let the migration
// lock go. A context that ends stops it earlier.
func TestMigrateGivesUpOnADeadlock(t *testing.T) {
	needPG(t, t.Context())
	const column = "ALTER TABLE loom_events ADD COLUMN IF NOT EXISTS command"
	rig := func(t *testing.T) (*deadlockRig, context.Context) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		t.Cleanup(cancel)
		r := newDeadlockRig(t, ctx)
		r.exec(`ALTER TABLE loom_events DROP COLUMN command`)
		r.trap(column, "")
		return r, ctx
	}
	t.Run("too many", func(t *testing.T) {
		t.Parallel()
		r, ctx := rig(t)
		err := r.migrate(ctx, 10, nil)
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "40P01" {
			t.Fatalf("Migrate: %v, want an error that unwraps to SQLSTATE 40P01", err)
		}
		if !strings.Contains(err.Error(), "gave up after 10 tries") {
			t.Errorf("Migrate: %v, want the number of tries", err)
		}
		r.keptTheLock()
		// nothing is in the way now: neither the locks nor the migration lock
		if err := r.migrator.Migrate(ctx); err != nil {
			t.Fatalf("Migrate afterwards: %v", err)
		}
		r.truth("the column is there", `SELECT count(*)=1 FROM information_schema.columns WHERE table_name='loom_events' AND column_name='command'`)
	})
	t.Run("the context ends", func(t *testing.T) {
		t.Parallel()
		r, ctx := rig(t)
		mctx, stop := context.WithCancel(ctx)
		defer stop()
		err := r.migrate(mctx, 3, func(n int) {
			if n == 3 {
				stop()
			}
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Migrate: %v, want the context's error", err)
		}
	})
}
