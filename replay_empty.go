package loom

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// A replay migrates the store that its configuration names. That may by
// mistake be a live one, so its rows are looked for first, by reads alone: an
// older store keeps the schema that its service runs on.

// migrateRows are the tables that Migrate itself writes rows to in a store that
// holds nothing (installEntityReuse, and what a ledger is declared as). Rows of
// any other table are data.
var migrateRows = append([]string{"loom_entity_revisions"}, ledgerDeclarations...)

// refuseUsedStore fails if the store that cfg names has a row in any table of
// Loom, of whichever service. It writes and creates nothing there. A store
// that is missing, or was only migrated, passes.
func refuseUsedStore(ctx context.Context, cfg Config) error {
	var used string
	var err error
	switch {
	case cfg.DB != nil:
		used, err = usedPostgresTable(ctx, cfg.DB)
	case cfg.SQLitePath != "":
		used, err = usedSQLiteStore(ctx, sqliteFile(sqliteDSN(cfg.SQLitePath)))
	}
	if err != nil {
		return fmt.Errorf("loom: replay: cannot tell whether the store is empty, and changed nothing in it: %w", err)
	}
	if used != "" {
		return fmt.Errorf("loom: replay: the store is not empty: %s has rows. Nothing in it was changed. Replay into an empty store made for it", used)
	}
	return nil
}

// usedPostgresTable is the first table with rows, or "". It looks at every
// schema that the search path leads to: a client without tables of its own in
// the first one works on those of the next.
func usedPostgresTable(ctx context.Context, pool *pgxpool.Pool) (string, error) {
	rows, err := pool.Query(ctx, `SELECT n.nspname::text, c.relname::text
		FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relname LIKE 'loom\_%' AND c.relname::text <> ALL($1)
		  AND pg_catalog.pg_table_is_visible(c.oid)
		ORDER BY c.relname`, migrateRows)
	if err != nil {
		return "", err
	}
	tables, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (pgx.Identifier, error) {
		name := make(pgx.Identifier, 2)
		return name, row.Scan(&name[0], &name[1])
	})
	if err != nil {
		return "", err
	}
	for _, table := range tables {
		var used bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+table.Sanitize()+`)`).Scan(&used); err != nil {
			return "", fmt.Errorf("%s: %w", table[1], err)
		}
		if used {
			return table[1], nil
		}
	}
	return "", nil
}

// usedSQLiteStore is usedPostgresTable for a SQLite file. Even a connection
// with mode=ro makes a -wal and a -shm file beside a store in WAL mode that
// has none, and leaves them. Which way of reading does not depends on what is
// there.
func usedSQLiteStore(ctx context.Context, file string) (string, error) {
	file, err := filepath.EvalSymlinks(file) // as SQLite does, to name the files beside it
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	size := func(suffix string) (n int64) {
		info, statErr := os.Stat(file + suffix)
		if errors.Is(statErr, fs.ErrNotExist) {
			return -1
		}
		if statErr != nil {
			err = errors.Join(err, statErr)
			return -1
		}
		return info.Size()
	}
	wal, shm, journal := size("-wal"), size("-shm"), size("-journal")
	switch {
	case err != nil:
		return "", err
	case wal >= 0 && shm >= 0:
		// Open in a process, or left by one that crashed. SQLite then reads
		// the log without writing to its index.
		return usedSQLiteTable(ctx, file, "mode=ro&readonly_shm=1")
	case journal > 0:
		// In rollback mode a reader makes no file. After a crash it would have
		// to roll back, and fails instead.
		return usedSQLiteTable(ctx, file, "mode=ro")
	}
	// Nobody has it open: the file is read alone, without locks.
	used, err := usedSQLiteTable(ctx, file, "mode=ro&immutable=1")
	if err != nil || used != "" || wal <= 0 {
		return used, err
	}
	// A log without its index, as in a copy of a live store. To read it,
	// SQLite must build the index, so it does that beside another copy.
	dir, err := os.MkdirTemp("", "loom-replay-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	copied := filepath.Join(dir, "store.db")
	for _, suffix := range []string{"", "-wal"} {
		if err := copyFile(copied+suffix, file+suffix); err != nil {
			return "", err
		}
	}
	return usedSQLiteTable(ctx, copied, "mode=ro")
}

func usedSQLiteTable(ctx context.Context, file, params string) (_ string, err error) {
	db, err := sql.Open("sqlite", "file:"+sqliteURIEscape.Replace(file)+"?_busy_timeout=5000&"+params)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	db.SetMaxOpenConns(1)
	rows, err := db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'loom\_%' ESCAPE '\' ORDER BY name`)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", err
		}
		if !slices.Contains(migrateRows, name) {
			tables = append(tables, name)
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return "", err
	}
	for _, table := range tables {
		var used bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM `+pgx.Identifier{table}.Sanitize()+`)`).Scan(&used); err != nil {
			return "", fmt.Errorf("%s: %w", table, err)
		}
		if used {
			return table, nil
		}
	}
	return "", nil
}

func copyFile(to, from string) (err error) {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	_, err = io.Copy(out, in)
	return err
}

var (
	sqliteURIEscape = strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23")
	sqliteURIHex    = regexp.MustCompile(`%[0-9A-Fa-f]{2}`)
)

// sqliteFile is the file that SQLite opens for a DSN of openSQLite.
func sqliteFile(dsn string) string {
	file := strings.TrimPrefix(dsn, "file:")
	if i := strings.IndexAny(file, "?#"); i >= 0 {
		file = file[:i]
	}
	if rest, ok := strings.CutPrefix(file, "//"); ok { // an authority, empty or localhost
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			file = rest[i:]
		}
	}
	return sqliteURIHex.ReplaceAllStringFunc(file, func(hex string) string {
		b, _ := strconv.ParseUint(hex[1:], 16, 8)
		return string([]byte{byte(b)})
	})
}
