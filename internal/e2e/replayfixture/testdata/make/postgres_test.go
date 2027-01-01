package loom_test

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

// ddlTrace keeps the statements that change a schema.
type ddlTrace struct {
	mu   sync.Mutex
	stmt []string
}

var (
	traceComment = regexp.MustCompile(`(?m)--.*$`)
	traceDDL     = regexp.MustCompile(`(?i)^(CREATE|ALTER|DROP|DO|COMMENT)\b`)
)

func (d *ddlTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if sql := strings.TrimSpace(traceComment.ReplaceAllString(q.SQL, "")); traceDDL.MatchString(sql) {
		d.mu.Lock()
		// The file is run as one transaction, which CONCURRENTLY refuses.
		sql = strings.ReplaceAll(sql, " CONCURRENTLY", "")
		d.stmt = append(d.stmt, strings.TrimSuffix(sql, ";")+";")
		d.mu.Unlock()
	}
	return ctx
}

func (*ddlTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestMakeReplayStorePostgres is not part of this repository's tests: make.sh
// copies it into v0.223.0 and runs it there. It writes a PostgreSQL store as
// SQL: the DDL that v0.223.0 ran, and every row that the scenario left. A
// database has its own clock, so the times are those of the run.
func TestMakeReplayStorePostgres(t *testing.T) {
	ctx, trace := t.Context(), &ddlTrace{}
	base := loomtest.Postgres(t).Config()
	open := func() *pgxpool.Pool {
		cfg := base.Copy()
		cfg.ConnConfig.Tracer = trace
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	o := replayfixture.NewOutside(time.Now())
	client := func(pool *pgxpool.Pool) (*loom.Client, error) {
		cfg, err := o.Config()
		if err != nil {
			return nil, err
		}
		cfg.DB = pool
		return loom.New(cfg)
	}
	first, second := open(), open()
	c, err := client(first)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	loomtest.TrustFreshResourceStore(t, c, replayfixture.Installation, "")
	running, stop := context.WithCancel(ctx)
	defer stop()
	if err := replayfixture.Play(ctx, running, c, func() (*loom.Client, error) {
		stop()
		first.Close() // waits until the runners have let go of it
		return client(second)
	}); err != nil {
		t.Fatal(err)
	}

	query := func(sql string, args ...any) []string {
		rows, err := second.Query(ctx, sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		out, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return out
	}
	trace.mu.Lock()
	out := slices.Clone(trace.stmt)
	trace.mu.Unlock()
	for _, table := range query(`SELECT relname::text FROM pg_class WHERE relkind='r' AND relnamespace='public'::regnamespace ORDER BY 1`) {
		columns := query(`SELECT quote_ident(attname) FROM pg_attribute WHERE attrelid=$1::text::regclass AND attnum>0 AND NOT attisdropped ORDER BY attnum`, table)
		var values []string
		for _, col := range columns {
			values = append(values, `quote_nullable(`+col+`::text)`)
		}
		out = append(out, query(fmt.Sprintf(`SELECT 'INSERT INTO %s (%s) OVERRIDING SYSTEM VALUE VALUES (' || concat_ws(', ', %s) || ');' FROM %[1]s ORDER BY 1`,
			table, strings.Join(columns, ", "), strings.Join(values, ", ")))...)
		out = append(out, query(`SELECT format('SELECT setval(%L, %s);', s.seq, p.last_value)
			FROM (SELECT pg_get_serial_sequence($1, attname) AS seq FROM pg_attribute WHERE attrelid=$1::text::regclass AND attidentity <> '') s
			JOIN pg_sequences p ON format('%I.%I', p.schemaname, p.sequencename) = s.seq WHERE p.last_value IS NOT NULL`, table)...)
	}
	if err := os.WriteFile(os.Getenv("LOOM_FIXTURE_OUT"), []byte(strings.Join(out, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}
