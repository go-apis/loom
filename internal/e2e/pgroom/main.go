// Command pgroom runs a command while it holds a number of connections of the
// PostgreSQL server at LOOM_TEST_PG for it:
//
//	pgroom CONNECTIONS COMMAND [ARGUMENT...]
//
// If the server has not so many to spare it says so and starts nothing: tests
// that find too few fail one by one, for a reason that they cannot name. What
// other pgrooms hold on that server is not to spare, and neither is what anybody
// has open. suite.sh runs in one.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

// The advisory locks. Of the first key, the second is the number held.
const (
	held     = 0x6c6f6f6d // "loom"
	deciding = held + 1
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: pgroom CONNECTIONS COMMAND [ARGUMENT...]")
		os.Exit(2)
	}
	conn, err := hold(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	cmd := exec.Command(os.Args[2], os.Args[3:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	err = cmd.Run()
	_ = conn.Close(context.Background()) // which gives them back
	if exit := (*exec.ExitError)(nil); errors.As(err, &exit) {
		os.Exit(max(exit.ExitCode(), 1))
	} else if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func hold(connections string) (*pgx.Conn, error) {
	need, err := strconv.Atoi(connections)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, os.Getenv("LOOM_TEST_PG"))
	if err != nil {
		return nil, fmt.Errorf("no PostgreSQL server at LOOM_TEST_PG: %w", err)
	}
	if err := reserve(ctx, conn, need); err != nil {
		_ = conn.Close(ctx)
		return nil, err
	}
	return conn, nil
}

func reserve(ctx context.Context, conn *pgx.Conn, need int) error {
	// One decides at a time, of those that use the same database: an advisory lock
	// is of one database. pg_locks shows the locks of all, so what a run in another
	// database already holds is counted. But two that start at the same moment in
	// different databases may both be let in, though there is room for only one. A
	// known limit: give them the same database, or room for both.
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1::int8)`, deciding); err != nil {
		return err
	}
	defer conn.Exec(ctx, `SELECT pg_advisory_unlock($1::int8)`, deciding)
	// reserved_connections came with PostgreSQL 16. Of the connections of other
	// roles, one that is no superuser sees no type, only that they have a database.
	var limit, reserved, used, others int
	if err := conn.QueryRow(ctx, `SELECT current_setting('max_connections')::int,
		current_setting('superuser_reserved_connections')::int + coalesce(current_setting('reserved_connections', true), '0')::int,
		(SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' OR backend_type IS NULL AND datid IS NOT NULL),
		(SELECT coalesce(sum(objid::int8), 0) FROM pg_locks WHERE locktype='advisory' AND classid::int8=$1 AND objsubid=2 AND granted)`,
		int64(held)).Scan(&limit, &reserved, &used, &others); err != nil {
		return err
	}
	// Whose connections are open cannot be told, so those of a run that is under
	// way count twice. What is free is then more than this says, never less.
	if free := max(limit-reserved-used-others, 0); free < need {
		return fmt.Errorf("PostgreSQL allows too few connections: these tests may open %d at once, and %d are free "+
			"(max_connections=%d, less %d reserved, %d in use and %d held for other runs of suite.sh).\n"+
			"Raise max_connections, wait for the other run, or name some of the shards at a time in JOBS (docs/notes/test-suites.md)",
			need, free, limit, reserved, used, others)
	}
	_, err := conn.Exec(ctx, `SELECT pg_advisory_lock_shared($1::int4, $2::int4)`, held, need)
	return err
}
