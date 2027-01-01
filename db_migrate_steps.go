package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/go-apis/loom/internal/retry"
)

// How often Migrate tries a step that ends in a deadlock, and how long it
// waits in between: from migrateWaitMin up to a ceiling that doubles with each
// try, to migrateWaitMax. That is some 9 s of waiting at most for one step.
const (
	migrateTries   = 10
	migrateWaitMin = 25 * time.Millisecond
	migrateWaitMax = 2 * time.Second
)

// isDeadlock reports whether PostgreSQL ended a statement to break a deadlock,
// which rolled back its whole transaction.
func isDeadlock(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "40P01"
}

// retryDeadlock runs one step of Migrate until it ends without a deadlock, at
// most migrateTries times. Any other error returns at once. The step is
// repeated from its start, so it has to be safe to repeat after any of its
// transactions. The caller holds the migration lock on a session of its own,
// which no deadlock of a step ends. SQLite has no such error.
func (c *Client) retryDeadlock(ctx context.Context, step func() error) error {
	for try := 1; ; try++ {
		err := step()
		if !isDeadlock(err) {
			return err
		}
		if try == migrateTries {
			return fmt.Errorf("loom: migrate: gave up after %d tries that each ended in a deadlock: %w", try, err)
		}
		wait := time.NewTimer(retry.Jitter(migrateWaitMin, migrateWaitMax, try+1))
		select {
		case <-wait.C:
		case <-ctx.Done():
			wait.Stop()
			return fmt.Errorf("loom: migrate: %w after %d tries that each ended in a deadlock: %w", ctx.Err(), try, err)
		}
		c.log.InfoContext(ctx, "loom: a step of Migrate ended in a deadlock and is tried again", "service", c.reg.Service, "tries", try, "err", err)
	}
}

// ddlStatements splits Loom's own DDL, whose literals hold no semicolon.
func ddlStatements(ddl string) []string {
	var out []string
	for _, stmt := range strings.Split(ddlComment.ReplaceAllString(ddl, ""), ";") {
		if stmt = strings.TrimSpace(stmt); stmt != "" {
			out = append(out, stmt)
		}
	}
	return out
}

// migratePostgresDDL applies Loom's own DDL so that a running service does not
// get into a deadlock with it.
//
// Each statement is a transaction of its own, and locks one table. In one
// transaction for all, Migrate held a table that a dispatch needed while it
// waited for one that the dispatch had read. Every statement is additive and
// says IF NOT EXISTS, so what a stopped Migrate leaves is completed by the next.
//
// What is there already is left out: ADD COLUMN IF NOT EXISTS takes an
// exclusive lock, and CREATE INDEX IF NOT EXISTS one that stops writes, before
// they look. Only the schema that CREATE TABLE writes to counts, since a table
// of that name further down the search path is not the one they would change.
func (c *Client) migratePostgresDDL(ctx context.Context, ddl string) error {
	stmts := ddlStatements(ddl)
	var have map[string]bool
	if err := c.retryDeadlock(ctx, func() (err error) {
		have, err = c.liveObjects(ctx)
		return err
	}); err != nil {
		return err
	}
	for _, stmt := range stmts {
		if have[ddlObject(stmt)] {
			continue
		}
		if err := c.retryDeadlock(ctx, func() error {
			_, err := c.db.Exec(ctx, stmt)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

// ddlObject names what a statement adds, as liveObjects does: table.column, or
// an index. It is empty for any other statement, which then always runs. A
// CREATE TABLE IF NOT EXISTS is one, since it locks no table that exists.
func ddlObject(stmt string) string {
	if a := alterPattern.FindStringSubmatch(stmt); a != nil {
		return a[1] + "." + strings.Fields(a[2])[0]
	}
	if a := indexPattern.FindStringSubmatch(stmt); a != nil {
		return a[2]
	}
	return ""
}

// liveObjects is the columns and indexes of Loom's own tables in the current schema.
func (c *Client) liveObjects(ctx context.Context) (map[string]bool, error) {
	rows, err := c.db.Query(ctx, `
		SELECT CASE WHEN c.relkind = 'i' THEN c.relname::text ELSE c.relname || '.' || a.attname END
		FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname LIKE 'loom\_%'
		  AND c.relkind IN ('r', 'i') AND a.attnum > 0 AND NOT a.attisdropped`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		have[name] = true
	}
	return have, rows.Err()
}
