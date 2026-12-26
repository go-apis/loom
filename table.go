package loom

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/migrationmode"
)

// Typed entity tables (@table). The generated TableDef owns the shape —
// DDL, column list, typed value extractor — and everything here is built
// once at boot: the write path never assembles SQL per event and never
// reflects.

type tableSQL struct {
	def         *TableDef
	upsert      string
	selectDoc   string // one row, doc-shaped (Entity reads)
	selectBatch string // every row a fold batch touches, doc-shaped, locked
	upsertBatch string // every row a fold batch changed, one statement
	// sqlite marks SQL built by buildSQLiteTable (table_sqlite.go): no
	// upsertBatch, keys bound as JSON, values adapted by values().
	sqlite bool
}

func buildTables(reg *Registry, sqlite bool) map[string]*tableSQL {
	out := map[string]*tableSQL{}
	for _, def := range reg.Tables {
		if sqlite {
			out[def.Entity] = buildSQLiteTable(def)
			continue
		}
		out[def.Entity] = &tableSQL{
			def:         def,
			upsert:      tableUpsert(def),
			selectDoc:   tableSelectDoc(def),
			selectBatch: tableSelectBatch(def),
			upsertBatch: tableUpsertBatch(def),
		}
	}
	return out
}

// tableSelectDoc reads one row back into the shared doc shape: to_jsonb of
// the row minus the meta columns is exactly the entity state document, so
// typed Entity reads reuse the same unmarshal path as the doc store.
func tableSelectDoc(def *TableDef) string {
	return fmt.Sprintf(
		`SELECT to_jsonb(t) - 'service' - 'namespace' - 'id' - 'updated_at' FROM %s t WHERE service=$1 AND namespace=$2 AND id=$3`,
		def.Name)
}

// tableSelectBatch reads every row a fold batch touches at once, locked for
// the rest of the transaction: namespace, id and the doc-shaped columns,
// keyed by the (namespace, id) pairs the batch names. It builds the doc
// with jsonb_build_object over the named columns rather than to_jsonb(t):
// a batch's whole point is one read instead of one per event, and
// jsonb_build_object is the same column-naming path tableListSQL already
// uses for a narrowed field list.
func tableSelectBatch(def *TableDef) string {
	var pairs []string
	for _, col := range def.Columns {
		pairs = append(pairs, fmt.Sprintf("'%s', %s", col.Name, quoteIdent(col.Name)))
	}
	return fmt.Sprintf(`
		SELECT t.namespace, t.id, %s FROM %s t
		JOIN unnest($2::text[], $3::uuid[]) AS want(namespace, id) USING (namespace, id)
		WHERE t.service=$1
		FOR UPDATE OF t`, buildObjectSQL(pairs), def.Name)
}

// tableUpsertBatch writes every row a fold batch changed in one statement:
// $2 is a jsonb array of {namespace, id, <columns>} objects, unpacked by
// jsonb_to_recordset — one parameter regardless of column count, unlike a
// parallel-array unnest, since a @table's column list (and its types)
// varies per entity.
func tableUpsertBatch(def *TableDef) string {
	var insertCols, selectCols, sets, fields []string
	for _, col := range def.Columns {
		insertCols = append(insertCols, quoteIdent(col.Name))
		selectCols = append(selectCols, "w."+quoteIdent(col.Name))
		sets = append(sets, fmt.Sprintf("%s = EXCLUDED.%s", quoteIdent(col.Name), quoteIdent(col.Name)))
		fields = append(fields, fmt.Sprintf("%s %s", quoteIdent(col.Name), col.Type))
	}
	return fmt.Sprintf(
		`INSERT INTO %s (service, namespace, id, %s, updated_at)
		 SELECT $1, w.namespace, w.id, %s, now()
		 FROM jsonb_to_recordset($2::jsonb) AS w(namespace text, id uuid, %s)
		 ON CONFLICT (service, namespace, id) DO UPDATE SET %s, updated_at = now()`,
		def.Name, strings.Join(insertCols, ", "), strings.Join(selectCols, ", "),
		strings.Join(fields, ", "), strings.Join(sets, ", "))
}

func tableUpsert(def *TableDef) string {
	var cols, params, sets []string
	for i, col := range def.Columns {
		cols = append(cols, quoteIdent(col.Name))
		params = append(params, fmt.Sprintf("$%d", i+4))
		sets = append(sets, fmt.Sprintf("%s = EXCLUDED.%s", quoteIdent(col.Name), quoteIdent(col.Name)))
	}
	sets = append(sets, "updated_at = now()")
	insertCols := append([]string{"service", "namespace", "id"}, cols...)
	insertParams := append([]string{"$1", "$2", "$3"}, params...)
	return fmt.Sprintf(
		`INSERT INTO %s (%s, updated_at) VALUES (%s, now()) ON CONFLICT (service, namespace, id) DO UPDATE SET %s`,
		def.Name, strings.Join(insertCols, ", "), strings.Join(insertParams, ", "), strings.Join(sets, ", "))
}

func quoteIdent(name string) string {
	return `"` + name + `"`
}

// migrateTables applies each @table entity's DDL, then diffs the live
// column shape against the declaration. The diff is additive-only: missing
// columns are added, extra live columns are left alone, and a type
// mismatch is an error — never an ALTER TYPE or a drop. This is the
// deliberate opposite of AutoMigrate: projections are rebuildable, so the
// remediation for incompatible drift is drop table, Migrate, Rebuild.
func (c *Client) migrateTables(ctx context.Context) error {
	if c.pool == nil {
		return c.migrateSQLiteTables(ctx)
	}
	var drift []string
	for _, ts := range sortedTables(c.tables) {
		// a @table aggregate's mirror created after the aggregate has
		// history starts empty — replay every stream into it once. Whether
		// it is new is read before the first try alone: a try that created
		// it and then met a deadlock leaves it there, not yet filled
		var pre map[string]string
		if err := c.retryDeadlock(ctx, func() (err error) {
			pre, err = c.liveColumns(ctx, ts.def.Name)
			return err
		}); err != nil {
			return err
		}
		if err := c.retryDeadlock(ctx, func() error {
			if _, err := c.db.Exec(ctx, ts.def.DDL); err != nil {
				return fmt.Errorf("loom: create %s: %w", ts.def.Name, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if len(pre) == 0 {
			// its upserts are safe to repeat
			if err := c.retryDeadlock(ctx, func() error { return c.backfillAggregateTable(ctx, ts) }); err != nil {
				return err
			}
		}
		var differs []string
		if err := c.retryDeadlock(ctx, func() (err error) {
			differs, err = c.migrateTableColumns(ctx, ts.def)
			return err
		}); err != nil {
			return err
		}
		drift = append(drift, differs...)
	}
	if len(drift) > 0 {
		return fmt.Errorf(
			"loom: incompatible table drift (the read model is rebuildable — drop the table, Migrate, then Rebuild the projection):\n  - %s",
			strings.Join(drift, "\n  - "))
	}
	return nil
}

// migrateTableColumns adds the columns that a typed table lacks, and answers
// those whose type is not the declared one.
func (c *Client) migrateTableColumns(ctx context.Context, def *TableDef) (drift []string, err error) {
	live, err := c.liveColumns(ctx, def.Name)
	if err != nil {
		return nil, err
	}
	for _, col := range def.Columns {
		liveType, ok := live[col.Name]
		if !ok {
			if _, err := c.db.Exec(ctx, fmt.Sprintf(
				`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`,
				def.Name, quoteIdent(col.Name), col.Type)); err != nil {
				return nil, fmt.Errorf("loom: add %s.%s: %w", def.Name, col.Name, err)
			}
			continue
		}
		if liveType != pgTypeName(col.Type) {
			drift = append(drift, fmt.Sprintf(
				"%s.%s is %s, schema wants %s", def.Name, col.Name, liveType, col.Type))
		}
	}
	return drift, nil
}

// indexAttempts bounds how many times Migrate creates one declared index
// before it gives up and names it.
const indexAttempts = 3

// migrateIndexes creates every @table entity's declared indexes
// (TableDef.Indexes). Each DDL is CREATE INDEX CONCURRENTLY, which cannot
// run inside a transaction block, so it runs autocommitted on its own
// acquired connection, after migrateTables has committed the table DDL.
func (c *Client) migrateIndexes(ctx context.Context) error {
	if c.pool == nil {
		return c.migrateSQLiteIndexes(ctx)
	}
	for _, ts := range sortedTables(c.tables) {
		for _, idx := range ts.def.Indexes {
			own := false
			if err := c.retryDeadlock(ctx, func() error { return c.createIndex(ctx, ts.def.Name, idx, &own) }); err != nil {
				return err
			}
		}
	}
	return nil
}

// retiredIndexes are indexes an older loom created on its own tables and
// this one no longer wants. Migrate drops each, so a database migrated by
// an older release loses it at the next deploy.
var retiredIndexes = []string{
	// GIN (data jsonb_path_ops) on loom_entities: no loom query uses
	// containment, and maintaining it cost bulk upserts about 20%
	"loom_entities_data",
	// btree (service, correlation_id) on loom_events: one entry per event,
	// read only by QueryLog's correlation filter and never scanned on the
	// largest logs
	"loom_events_correlation",
}

// dropRetiredIndexes drops every retiredIndexes entry. DROP INDEX
// CONCURRENTLY takes no lock that blocks writes but refuses a transaction
// block, so each runs autocommitted on its own acquired connection, like
// createIndex. A missing index is a no-op.
func (c *Client) dropRetiredIndexes(ctx context.Context) error {
	if migrationmode.PreservingExisting(ctx) {
		return nil
	}
	conn, err := c.db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	for _, name := range retiredIndexes {
		// a DROP that stopped halfway leaves an invalid index, which the
		// next one drops
		if err := c.retryDeadlock(ctx, func() error {
			_, err := conn.Exec(ctx, `DROP INDEX CONCURRENTLY IF EXISTS `+quoteIdent(name))
			return err
		}); err != nil {
			return fmt.Errorf("loom: drop retired index %s: %w", name, err)
		}
	}
	return nil
}

// createIndex makes one declared index exist and be valid. A failed or
// interrupted CREATE INDEX CONCURRENTLY leaves an invalid index behind
// (pg_index.indisvalid false) that IF NOT EXISTS would then skip forever
// while the planner never uses it: an invalid one is dropped concurrently
// and created again, up to indexAttempts times. A valid one is a no-op, so
// a second Migrate changes nothing.
//
// A deadlock returns at once, for retryDeadlock to wait and call again. own
// then says that the invalid index is this Migrate's: a mode that preserves
// what it finds has found none, and may drop it.
func (c *Client) createIndex(ctx context.Context, table string, idx TableIndex, own *bool) error {
	conn, err := c.db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	var lastErr error
	for attempt := 0; ; attempt++ {
		valid, exists, err := indexValid(ctx, conn, idx.Name)
		if err != nil {
			return fmt.Errorf("loom: index %s on %s: %w", idx.Name, table, err)
		}
		if exists && valid {
			return nil
		}
		if attempt == indexAttempts {
			if lastErr == nil {
				lastErr = errors.New("still invalid")
			}
			return fmt.Errorf("loom: create index %s on %s: gave up after %d attempts: %w",
				idx.Name, table, indexAttempts, lastErr)
		}
		if exists {
			if migrationmode.PreservingExisting(ctx) && !*own {
				return fmt.Errorf("loom: invalid index %s requires review", idx.Name)
			}
			if _, err := conn.Exec(ctx, `DROP INDEX CONCURRENTLY IF EXISTS `+quoteIdent(idx.Name)); err != nil {
				lastErr = fmt.Errorf("drop invalid index: %w", err)
				if isDeadlock(err) {
					return fmt.Errorf("loom: index %s on %s: %w", idx.Name, table, lastErr)
				}
				continue
			}
		}
		if _, err := conn.Exec(ctx, idx.DDL); err != nil {
			lastErr = err
			if isDeadlock(err) {
				*own = true
				return fmt.Errorf("loom: create index %s on %s: %w", idx.Name, table, err)
			}
		}
	}
}

// indexValid reports whether an index of this name exists in the current
// schema and, if so, whether pg_index marks it valid. The name is cut to
// Postgres's 63-byte identifier limit, as CREATE INDEX cuts it.
func indexValid(ctx context.Context, conn Conn, name string) (valid, exists bool, err error) {
	if len(name) > 63 {
		name = name[:63]
	}
	err = conn.QueryRow(ctx, `
		SELECT i.indisvalid FROM pg_index i
		JOIN pg_class ic ON ic.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = ic.relnamespace
		WHERE n.nspname = current_schema() AND ic.relname = $1`, name).Scan(&valid)
	if errors.Is(err, ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return valid, true, nil
}

// backfillAggregateTable fills a freshly created @table aggregate mirror
// from the event log: every stream of the aggregate type is loaded
// (snapshot + events) and upserted. Entity tables are skipped — their
// remediation is projection Rebuild.
func (c *Client) backfillAggregateTable(ctx context.Context, ts *tableSQL) error {
	var agg *AggregateDef
	for _, a := range c.reg.Aggregates {
		if a.Name == ts.def.Entity {
			agg = a
		}
	}
	if agg == nil {
		return nil
	}
	rows, err := c.db.Query(ctx, `
		SELECT DISTINCT namespace, aggregate_id FROM loom_events
		WHERE service=$1 AND aggregate_type=$2`, c.reg.Service, agg.Name)
	if err != nil {
		return err
	}
	type stream struct {
		ns string
		id uuid.UUID
	}
	var streams []stream
	for rows.Next() {
		var s stream
		if err := rows.Scan(&s.ns, &s.id); err != nil {
			rows.Close()
			return err
		}
		streams = append(streams, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, s := range streams {
		state, version, err := c.loadState(ctx, c.db, agg, s.ns, s.id)
		if err != nil {
			return fmt.Errorf("loom: backfill %s %s/%s: %w", agg.Name, s.ns, s.id, err)
		}
		if version == 0 {
			continue
		}
		args, err := ts.upsertArgs(c.reg.Service, s.ns, s.id, state)
		if err != nil {
			return fmt.Errorf("loom: backfill %s %s/%s: %w", agg.Name, s.ns, s.id, err)
		}
		if _, err := c.db.Exec(ctx, ts.upsert, args...); err != nil {
			return fmt.Errorf("loom: backfill %s %s/%s: %w", agg.Name, s.ns, s.id, err)
		}
	}
	return nil
}

func (c *Client) liveColumns(ctx context.Context, table string) (map[string]string, error) {
	query := `
		SELECT column_name, data_type FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1`
	if c.pool == nil {
		query = `SELECT name, lower(type) FROM pragma_table_info($1)`
	}
	rows, err := c.db.Query(ctx, query, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return nil, err
		}
		out[name] = typ
	}
	return out, rows.Err()
}

// pgTypeName maps a DDL type to information_schema.columns.data_type.
func pgTypeName(ddlType string) string {
	switch ddlType {
	case "timestamptz":
		return "timestamp with time zone"
	default:
		return ddlType
	}
}

func sortedTables(tables map[string]*tableSQL) []*tableSQL {
	out := make([]*tableSQL, 0, len(tables))
	for _, ts := range tables {
		out = append(out, ts)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].def.Name < out[j].def.Name })
	return out
}

// queryTable is the typed-table twin of queryDocs: same Query in, same Row
// out, but filters and ORDER BY compile to real columns — no jsonb casts.
func (c *Client) queryTable(ctx context.Context, ts *tableSQL, q Query) ([]Row, error) {
	build := tableListSQL
	if ts.sqlite {
		build = sqliteTableListSQL
	}
	query, args, err := build(ts.def, c.reg.Service, q)
	if err != nil {
		return nil, err
	}
	return c.scanRows(ctx, query, args)
}

// tableListSQL builds the @table list read. Pure, so the SQL shape is
// unit-testable without Postgres. The whole-row doc is to_jsonb(t), which
// detoasts every column; Query.Fields narrows it to jsonb_build_object over
// only the named columns.
func tableListSQL(def *TableDef, service string, q Query) (string, []any, error) {
	if q.Namespace == "" && !q.AllNamespaces {
		return "", nil, fmt.Errorf("loom: query needs a namespace")
	}
	q.Limit = clampLimit(q.Limit)
	colType := map[string]string{}
	for _, col := range def.Columns {
		colType[col.Name] = col.Type
	}

	doc := "to_jsonb(t) - 'service' - 'namespace' - 'id' - 'updated_at'"
	if len(q.Fields) > 0 {
		var pairs []string
		for _, f := range q.Fields {
			if metaField(f) {
				continue
			}
			if _, ok := colType[f]; !ok {
				return "", nil, fmt.Errorf("loom: bad field %q", f)
			}
			pairs = append(pairs, fmt.Sprintf("'%s', %s", f, quoteIdent(f)))
		}
		doc = buildObjectSQL(pairs)
	}

	var b strings.Builder
	var args []any
	if q.AllNamespaces {
		args = []any{service}
		fmt.Fprintf(&b,
			`SELECT id, namespace, updated_at, %s FROM %s t WHERE service=$1`,
			doc, def.Name)
	} else {
		args = []any{service, q.Namespace}
		fmt.Fprintf(&b,
			`SELECT id, namespace, updated_at, %s FROM %s t WHERE service=$1 AND namespace=$2`,
			doc, def.Name)
	}

	for _, f := range q.Filters {
		typ, ok := colType[f.Field]
		if !ok {
			return "", nil, fmt.Errorf("loom: bad filter field %q", f.Field)
		}
		if typ == "jsonb" {
			return "", nil, fmt.Errorf("loom: field %q is not a scalar column and cannot be filtered", f.Field)
		}
		if f.Op == "like" {
			if typ != "text" {
				return "", nil, fmt.Errorf("loom: like filter needs a string field, %q is %s", f.Field, typ)
			}
			args = append(args, "%"+f.Value+"%")
			fmt.Fprintf(&b, " AND %s ILIKE $%d", quoteIdent(f.Field), len(args))
			continue
		}
		op, ok := map[string]string{
			"": "=", "eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=",
		}[f.Op]
		if !ok {
			return "", nil, fmt.Errorf("loom: bad filter op %q", f.Op)
		}
		// the column type drives the comparison: the text value is bound as
		// an untyped parameter and Postgres parses it as the column's type
		args = append(args, f.Value)
		fmt.Fprintf(&b, " AND %s %s $%d", quoteIdent(f.Field), op, len(args))
	}

	orderCol, desc, notNull := "updated_at", true, true
	if q.OrderBy != "" {
		field := strings.TrimPrefix(q.OrderBy, "-")
		desc = strings.HasPrefix(q.OrderBy, "-")
		if field != "updated_at" {
			if _, ok := colType[field]; !ok {
				return "", nil, fmt.Errorf("loom: bad order field %q", field)
			}
			orderCol = quoteIdent(field)
			notNull = q.OrderNotNull
		}
	}

	if q.After != nil {
		keysetFilter(&b, &args, orderCol, "id", desc, notNull, *q.After)
	}

	dir, idDir := "ASC", "ASC"
	if desc {
		dir, idDir = "DESC", "DESC"
		if !notNull {
			// same as queryDocs: Postgres defaults DESC to NULLS FIRST,
			// which pins never-set rows to the top of newest-first lists
			dir = "DESC NULLS LAST"
		}
	}
	fmt.Fprintf(&b, " ORDER BY %s %s, id %s LIMIT %d", orderCol, dir, idDir, q.Limit)
	return b.String(), args, nil
}

// ListSQL exposes tableListSQL to callers outside this package — namely
// cmd/explainlist, which measures the real @table list-read SQL rather
// than a hand-written stand-in.
func ListSQL(def *TableDef, service string, q Query) (string, []any, error) {
	return tableListSQL(def, service, q)
}
