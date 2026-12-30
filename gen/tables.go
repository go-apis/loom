package gen

import (
	"fmt"
	"strings"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/schema"
)

// --- typed entity tables (@table) ---

// tableColumns derives the column shape of an @table entity: one column
// per state field, in sorted field order. Scalars get real SQL types;
// arrays, maps, named types, files, and bytes ride jsonb. All data columns
// are nullable — upserts always write every column, so NOT NULL would only
// buy ADD COLUMN pain on shape changes.
func (g *generator) tableColumns(pl *schema.Payload) []loom.TableColumn {
	var out []loom.TableColumn
	if pl == nil {
		return out
	}
	// @pii fields never become columns: entities reject the combination
	// outright, and @table aggregates keep sealed state out of the mirror
	pii := map[string]bool{}
	for _, f := range pl.PIIFields() {
		pii[f] = true
	}
	for _, field := range sortedKeys(boolKeys(pl.Properties)) {
		if pii[field] {
			continue
		}
		out = append(out, loom.TableColumn{Name: field, Type: g.sqlType(pl.Properties[field])})
	}
	return out
}

func (g *generator) sqlType(pl *schema.Payload) string {
	if pl != nil && pl.Ref != "" && g.s.FindEnum(pl.Ref) != nil {
		return "text" // an enum is its string value at rest
	}
	if pl == nil || pl.Ref != "" {
		return "jsonb"
	}
	switch pl.Type {
	case "string":
		switch pl.Format {
		case "uuid":
			return "uuid"
		case "date-time":
			return "timestamptz"
		case "byte":
			return "jsonb" // base64 via the json round-trip, like the doc store
		default:
			return "text"
		}
	case "integer":
		return "bigint"
	case "number":
		return "double precision"
	case "boolean":
		return "boolean"
	default:
		return "jsonb"
	}
}

func (g *generator) tableName(name string) string {
	return "loom_t_" + identLower(g.s.Service) + "_" + toSnake(name)
}

func (g *generator) tableDDL(name string, pl *schema.Payload) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n", g.tableName(name))
	b.WriteString("\tservice    text NOT NULL,\n\tnamespace  text NOT NULL,\n\tid         uuid NOT NULL,\n")
	for _, col := range g.tableColumns(pl) {
		fmt.Fprintf(&b, "\t%q %s,\n", col.Name, col.Type)
	}
	// Postgres accepts a bare function call as a column DEFAULT; SQLite's
	// grammar does not — it wants a literal, a signed number, or a
	// parenthesized expression — so a SQLite target wraps now() in its
	// own parens. Either way the default is never actually read: every
	// upsert supplies updated_at explicitly (tableUpsert/tableUpsertBatch).
	now := "now()"
	if g.cfg.Target == "sqlite" {
		now = "(now())"
	}
	fmt.Fprintf(&b, "\tupdated_at timestamptz NOT NULL DEFAULT %s,\n\tPRIMARY KEY (service, namespace, id)\n);", now)
	return b.String()
}

// tablePayloads lists every @table shape in declaration order: entities
// first, then aggregates whose state mirrors into a typed table. Only an
// entity may declare indexes (schema.Validate refuses them on an
// aggregate's mirror table); a mirror has the one its @key asks for.
func (g *generator) tablePayloads() []struct {
	Name    string
	State   *schema.Payload
	Indexes []*schema.Index
} {
	var out []struct {
		Name    string
		State   *schema.Payload
		Indexes []*schema.Index
	}
	for _, e := range g.s.Entities {
		if e.Table {
			out = append(out, struct {
				Name    string
				State   *schema.Payload
				Indexes []*schema.Index
			}{e.Name, e.State, e.Indexes})
		}
	}
	for _, a := range g.s.Aggregates {
		if a.Table {
			out = append(out, struct {
				Name    string
				State   *schema.Payload
				Indexes []*schema.Index
			}{a.Name, a.State, mirrorIndexes(a)})
		}
	}
	return out
}

// mirrorIndexes are the indexes of an aggregate's mirror table.
func mirrorIndexes(a *schema.Aggregate) []*schema.Index {
	if idx := a.KeyIndex(); idx != nil {
		return []*schema.Index{idx}
	}
	return nil
}

// indexDDL renders the full CREATE INDEX statement for one declared index.
// On Postgres (the default) it is CREATE INDEX CONCURRENTLY: CONCURRENTLY
// cannot run inside a transaction, so Migrate (item 3) issues it on its own
// connection after the migration commits. SQLite has no concurrent index
// build — nothing else in a single process holds the table open against
// it — so a SQLite target drops CONCURRENTLY, the one piece of this
// statement SQLite's parser rejects outright. SQLite's CREATE INDEX also
// rejects any explicit NULLS FIRST/LAST (its parser calls it "unsupported
// use of NULLS LAST" even when it only restates a column's own default
// null order), so a SQLite target drops that too, keeping ASC/DESC.
func (g *generator) indexDDL(tableName string, idx *schema.Index) string {
	cols := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		col := fmt.Sprintf("%q", c.Name)
		if c.Desc {
			col += " DESC"
		}
		if g.cfg.Target != "sqlite" {
			switch c.Nulls {
			case "first":
				col += " NULLS FIRST"
			case "last":
				col += " NULLS LAST"
			}
		}
		cols[i] = col
	}
	concurrently := " CONCURRENTLY"
	if g.cfg.Target == "sqlite" {
		concurrently = ""
	}
	return fmt.Sprintf("CREATE INDEX%s IF NOT EXISTS %s ON %s (%s);", concurrently, idx.Name, tableName, strings.Join(cols, ", "))
}

// sqliteRefusedIndex reports the jsonb-backed column (if any) of idx that
// a SQLite target cannot index: an array, map, named type, file, or bytes
// field, which only means anything to a query as a GIN/containment index
// on Postgres (ADR 0011's declared indexes are otherwise plain btree).
// SQLite has no such index, and a plain one over the serialized text would
// not match what the column means, so generate refuses rather than build
// something that errors — or silently does the wrong thing — at run time.
func sqliteRefusedIndex(colType map[string]string, idx *schema.Index) (col, typ string, bad bool) {
	for _, c := range idx.Columns {
		if t := colType[c.Name]; t == "jsonb" {
			return c.Name, t, true
		}
	}
	return "", "", false
}

// tablesSQL keeps each table together with its indexes and each series
// with its partition and policy notes. The default is one review artifact.
func (g *generator) tablesSQL() (map[string]string, error) {
	builders := map[string]*strings.Builder{}
	taken := map[string]bool{}
	artifact := func(kind, name string) *strings.Builder {
		file := "tables_gen.sql"
		if g.cfg.SplitGenerated {
			file = uniqueStem(kind+"_"+safeStem(toSnake(name)), taken) + "_gen.sql"
		}
		if b := builders[file]; b != nil {
			return b
		}
		b := new(strings.Builder)
		b.WriteString("-- Code generated by loom generate. DO NOT EDIT.\n--\n-- Typed tables for @table entities/aggregates and series. Migrate\n-- executes these and then applies an additive column diff; incompatible\n-- drift is an error. @table remediation is drop table, Migrate, Rebuild;\n-- series data is NOT rebuildable — incompatible series drift is migrated\n-- by hand. On TimescaleDB, Migrate turns each series table into a\n-- hypertable on its time column (with a retention policy for @retain);\n-- on plain Postgres a @retain series is range-partitioned by day.\n\n")
		builders[file] = b
		return b
	}
	for _, t := range g.tablePayloads() {
		b := artifact("table", t.Name)
		b.WriteString(g.tableDDL(t.Name, t.State))
		b.WriteString("\n\n")
		colType := map[string]string{"service": "text", "namespace": "text", "id": "uuid", "updated_at": "timestamptz"}
		for _, col := range g.tableColumns(t.State) {
			colType[col.Name] = col.Type
		}
		for _, idx := range t.Indexes {
			if g.cfg.Target == "sqlite" {
				if col, _, bad := sqliteRefusedIndex(colType, idx); bad {
					return nil, fmt.Errorf("gen: table %s index %s indexes %q, a jsonb column — SQLite has no GIN/jsonb-operator index for it; drop the index or the field from it", g.tableName(t.Name), idx.Name, col)
				}
			}
			if idx.Supersedes != "" {
				fmt.Fprintf(b, "-- %s is superseded by %s: its declared `query` now prepends service, namespace\n-- to its filter columns (ADR 0011, amended 2026-12-01), which changed this index's\n-- default name. Migrate only ever creates what is declared, so a database migrated\n-- before the amendment still carries the old index, unused — drop it by hand once\n-- nothing needs it.\n", idx.Supersedes, idx.Name)
			}
			b.WriteString(g.indexDDL(g.tableName(t.Name), idx))
			b.WriteString("\n\n")
		}
	}
	for _, sr := range g.s.Series {
		b := artifact("series", sr.Name)
		b.WriteString(g.seriesDDL(sr))
		b.WriteString("\n\n")
		if sr.RetainDays > 0 && g.cfg.Target != "sqlite" {
			fmt.Fprintf(b, "-- @retain(%dd): on plain Postgres Migrate creates the partitioned form instead and drops day partitions past retention;\n-- on TimescaleDB it adds a retention policy to the hypertable.\n", sr.RetainDays)
			b.WriteString(g.seriesDDLForm(sr, true))
			b.WriteString("\n\n")
		}
		if sr.CompressDays > 0 {
			fmt.Fprintf(b, "-- @compress(%dd): on TimescaleDB Migrate enables compression segmented by service and namespace and adds a compression policy;\n-- ordinary PostgreSQL and SQLite ignore this policy.\n\n", sr.CompressDays)
		}
		if len(sr.Rollups) > 0 {
			fmt.Fprintf(b, "-- @rollup(%s): on TimescaleDB Migrate keeps one continuous aggregate per unit, grouped by every dim;\n-- on ordinary PostgreSQL and SQLite bucket queries read this table.\n\n", strings.Join(sr.Rollups, ", "))
		}
	}
	out := map[string]string{}
	for name, b := range builders {
		out[name] = b.String()
	}
	return out, nil
}

// --- series tables ---

func (g *generator) seriesTableName(name string) string {
	return "loom_s_" + identLower(g.s.Service) + "_" + toSnake(name)
}

// seriesDDL renders a series' CREATE TABLE: identity columns (dims/keys
// and the time field) NOT NULL, value columns nullable (additive shape
// changes leave older rows NULL), primary key (service, namespace,
// identity..., time) — the time column last, which is also what
// TimescaleDB requires of a hypertable's unique index.
func (g *generator) seriesDDL(sr *schema.Series) string {
	return g.seriesDDLForm(sr, false)
}

// seriesDDLForm renders the plain or the range-partitioned form.
func (g *generator) seriesDDLForm(sr *schema.Series, partitioned bool) string {
	notNull := map[string]bool{sr.Time: true}
	for _, d := range sr.Dims {
		notNull[d] = true
	}
	for _, k := range sr.Keys {
		notNull[k] = true
	}
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n", g.seriesTableName(sr.Name))
	b.WriteString("\tservice    text NOT NULL,\n\tnamespace  text NOT NULL,\n")
	for _, col := range g.tableColumns(sr.State) {
		fmt.Fprintf(&b, "\t%q %s", col.Name, col.Type)
		if notNull[col.Name] {
			b.WriteString(" NOT NULL")
		}
		b.WriteString(",\n")
	}
	pk := []string{"service", "namespace"}
	for _, f := range sr.IdentityFields() {
		pk = append(pk, fmt.Sprintf("%q", f))
	}
	pk = append(pk, fmt.Sprintf("%q", sr.Time))
	fmt.Fprintf(&b, "\tPRIMARY KEY (%s)\n)", strings.Join(pk, ", "))
	if partitioned {
		// The time column closes the primary key, so it is a valid
		// partition key; Migrate picks this form on plain Postgres for a
		// @retain series and drops whole day partitions on expiry.
		fmt.Fprintf(&b, " PARTITION BY RANGE (%q)", sr.Time)
	}
	b.WriteString(";")
	return b.String()
}

// A @table entity's registry entry is added by the types file of the
// schema file that declares it, a @table aggregate's by its own file: the
// DDL and column shape Migrate applies, and the typed value extractor
// upserts ride on (jsonb columns pre-marshaled via loom.JSONValue so the
// driver never guesses at encoding). Aggregate state structs satisfy
// loom.EntityState (same Fold shape), so both kinds share the extractor
// signature.

// tableDef renders one TableDef entry; open is how it begins: "{" in a
// slice literal, "&loom.TableDef{" in an append. indexes is nil for an
// aggregate's mirror table — only an entity may declare them.
func (g *generator) tableDef(b *strings.Builder, open, name string, state *schema.Payload, indexes []*schema.Index) {
	fmt.Fprintf(b, "\t\t\t%s\n\t\t\t\tEntity: %q,\n\t\t\t\tName: %q,\n\t\t\t\tDDL: `%s`,\n", open, name, g.tableName(name), g.tableDDL(name, state))
	b.WriteString("\t\t\t\tColumns: []loom.TableColumn{\n")
	for _, col := range g.tableColumns(state) {
		fmt.Fprintf(b, "\t\t\t\t\t{Name: %q, Type: %q},\n", col.Name, col.Type)
	}
	b.WriteString("\t\t\t\t},\n")
	fmt.Fprintf(b, "\t\t\t\tValues: func(state loom.EntityState) []any {\n\t\t\t\t\te := state.(*%s)\n\t\t\t\t\treturn []any{\n", name)
	for _, col := range g.tableColumns(state) {
		if col.Type == "jsonb" {
			fmt.Fprintf(b, "\t\t\t\t\t\tloom.JSONValue(e.%s),\n", exported(col.Name))
		} else {
			fmt.Fprintf(b, "\t\t\t\t\t\te.%s,\n", exported(col.Name))
		}
	}
	b.WriteString("\t\t\t\t\t}\n\t\t\t\t},\n")
	if len(indexes) > 0 {
		b.WriteString("\t\t\t\tIndexes: []loom.TableIndex{\n")
		for _, idx := range indexes {
			fmt.Fprintf(b, "\t\t\t\t\t{Name: %q, DDL: `%s`},\n", idx.Name, g.indexDDL(g.tableName(name), idx))
		}
		b.WriteString("\t\t\t\t},\n")
	}
	b.WriteString("\t\t\t},\n")
}

// seriesDefs renders the registry entries for series: the DDL and column
// shape Migrate applies, and the typed value extractor appends ride on
// (jsonb columns pre-marshaled via loom.JSONValue, like tableDefs).
// seriesDef renders one series's registry entry, as an element of a
// slice literal.
func (g *generator) seriesDef(b *strings.Builder, sr *schema.Series) {
	fmt.Fprintf(b, "\t\t\t{\n\t\t\t\tName: %q,\n\t\t\t\tTable: %q,\n\t\t\t\tDDL: `%s`,\n\t\t\t\tTime: %q,\n\t\t\t\tDims: %s,\n",
		sr.Name, g.seriesTableName(sr.Name), g.seriesDDL(sr), sr.Time, stringSlice(sr.Dims))
	if len(sr.Keys) > 0 {
		fmt.Fprintf(b, "\t\t\t\tKeys: %s,\n", stringSlice(sr.Keys))
	}
	if sr.RetainDays > 0 {
		fmt.Fprintf(b, "\t\t\t\tRetainDays: %d,\n\t\t\t\tPartitionDDL: `%s`,\n", sr.RetainDays, g.seriesDDLForm(sr, true))
	}
	if sr.CompressDays > 0 {
		fmt.Fprintf(b, "\t\t\t\tCompressDays: %d,\n", sr.CompressDays)
	}
	if len(sr.Rollups) > 0 {
		fmt.Fprintf(b, "\t\t\t\tRollups: %s,\n", stringSlice(sr.Rollups))
	}
	b.WriteString("\t\t\t\tColumns: []loom.TableColumn{\n")
	for _, col := range g.tableColumns(sr.State) {
		fmt.Fprintf(b, "\t\t\t\t\t{Name: %q, Type: %q},\n", col.Name, col.Type)
	}
	b.WriteString("\t\t\t\t},\n")
	if req := requiredFields(sr.State); len(req) > 0 {
		fmt.Fprintf(b, "\t\t\t\tRequired: %s,\n", stringSlice(req))
	}
	fmt.Fprintf(b, "\t\t\t\tNew: func() loom.SeriesRow { return &%s{} },\n", sr.Name)
	fmt.Fprintf(b, "\t\t\t\tValues: func(row loom.SeriesRow) []any {\n\t\t\t\t\te := row.(*%s)\n\t\t\t\t\treturn []any{\n", sr.Name)
	for _, col := range g.tableColumns(sr.State) {
		if col.Type == "jsonb" {
			fmt.Fprintf(b, "\t\t\t\t\t\tloom.JSONValue(e.%s),\n", exported(col.Name))
		} else {
			fmt.Fprintf(b, "\t\t\t\t\t\te.%s,\n", exported(col.Name))
		}
	}
	b.WriteString("\t\t\t\t\t}\n\t\t\t\t},\n\t\t\t},\n")
}
