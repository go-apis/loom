package loom

import (
	"fmt"
	"regexp"
	"strings"
)

// Recognize Loom's own small DDL vocabulary. Unknown declarations fail inspection.
// Catalog/manifest text is data and is never interpolated into a database query.
var (
	identPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
	tablePattern = regexp.MustCompile(`(?is)^CREATE TABLE IF NOT EXISTS ("?[a-z_][a-z0-9_]*"?)\s*\((.*)\)$`)
	alterPattern = regexp.MustCompile(`(?is)^ALTER TABLE ([a-z_][a-z0-9_]*) ADD COLUMN (?:IF NOT EXISTS )?(.+)$`)
	indexPattern = regexp.MustCompile(`(?is)^CREATE (UNIQUE )?INDEX (?:CONCURRENTLY )?(?:IF NOT EXISTS )?([a-z_][a-z0-9_]*) ON ([a-z_][a-z0-9_]*)(?: USING (btree|brin))?\s*(\(.+)$`)
	ddlComment   = regexp.MustCompile(`(?m)^\s*--[^\n]*`)
)

// These are the column forms in the shared DDL and generated storage declarations.
var columnPattern = regexp.MustCompile(`^("[a-z_][a-z0-9_]*"|[a-z_][a-z0-9_]*)\s+((?i:uuid text|jsonb text|double precision|bigint|int|integer|smallint|text|uuid|timestamptz|timestamp|boolean|jsonb|bytea|blob))( NOT NULL)?( GENERATED ALWAYS AS IDENTITY)?( PRIMARY KEY)?( AUTOINCREMENT)?( REFERENCES loom_events\(global_seq\) ON DELETE CASCADE)?(?: DEFAULT (now\(\)|\(now\(\)\)|'[^']*'|[0-9]+|false))?$`)
var indexKeysPattern = regexp.MustCompile(`^\((?:(?:#|"?)[a-z_][a-z0-9_]*"?(?: (?:ASC|DESC))?(?: NULLS (?:FIRST|LAST))?)(?:,\s*(?:#|"?)[a-z_][a-z0-9_]*"?(?: (?:ASC|DESC))?(?: NULLS (?:FIRST|LAST))?)*\)$`)

// resourceDueKey is when an attempt is due.
const resourceDueKey = "(coalesce(retry_at, opened_at))"

// indexExpressions are the keys of Loom's own indexes that are no columns, each with the
// name that stands for it here, as indexKeysPattern knows names alone, and as
// PostgreSQL writes it. Those without that are in an index on SQLite only. No column can have
// a name with a #, or an index of a service's own on such a column would be taken for one of these.
var indexExpressions = []struct{ key, name, live string }{
	{resourceDueKey, "#due_expression", "COALESCE(retry_at, opened_at)"},
	{"(" + timerHash + ")", "#hash_expression", "hashtextextended(((((service || ' '::text) || " +
		"COALESCE((command ->> 'aggregate_id'::text), ((command -> 'event'::text) ->> 'aggregate_id'::text), ''::text)) || ' '::text) || " +
		"COALESCE((command ->> 'namespace'::text), ((command -> 'event'::text) ->> 'namespace'::text), namespace)), (0)::bigint)"},
	{"(" + timerKeyStart + ")", "#key_start", "left(key, 100)"},
	{"(" + timerKeyHash + ")", "#key_hash", "hashtextextended(key, (0)::bigint)"},
	{"(" + sqliteTarget + ")", "#target_expression", ""},
	{"(" + sqliteNamespace + ")", "#namespace_expression", ""},
	{"(" + sqliteClaimText + ")", "#sqlite_claim_expression", ""},
	{"(" + timerClaimText + ")", "#claim_expression", "COALESCE((meta ->> 'claimed_until'::text), 'waits'::text)"},
}

func nameIndexExpressions(keys string) string {
	for _, e := range indexExpressions {
		keys = strings.Replace(keys, e.key, e.name, 1)
	}
	return keys
}

type migrationColumn struct {
	typ, alt, defaultSQL    string
	required, add, identity bool
}
type migrationTable struct {
	cols                             map[string]migrationColumn
	primary, streamKey, partitionKey string
	partitioned                      bool
	createDetail                     string
}
type migrationIndex struct {
	table, method, body string
	unique              bool
}
type migrationModel struct {
	tables  map[string]*migrationTable
	indexes map[string]migrationIndex
}

func newMigrationModel() migrationModel {
	return migrationModel{map[string]*migrationTable{}, map[string]migrationIndex{}}
}

func (m migrationModel) readDDL(sql string) error {
	for _, stmt := range strings.Split(ddlComment.ReplaceAllString(sql, ""), ";") {
		stmt = strings.TrimSpace(stmt)
		switch {
		case stmt == "":
		case strings.HasPrefix(stmt, "CREATE TABLE"):
			if _, _, err := m.table(stmt); err != nil {
				return err
			}
		case strings.HasPrefix(stmt, "CREATE INDEX"), strings.HasPrefix(stmt, "CREATE UNIQUE INDEX"):
			if err := m.index(stmt, "", ""); err != nil {
				return err
			}
		default:
			a := alterPattern.FindStringSubmatch(stmt)
			if a == nil || m.tables[a[1]] == nil {
				return fmt.Errorf("unsupported migration statement: %s", stmt)
			}
			if err := m.tables[a[1]].column(a[2], true); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m migrationModel) table(stmt string) (string, *migrationTable, error) {
	a := tablePattern.FindStringSubmatch(strings.TrimSuffix(strings.TrimSpace(stmt), ";"))
	if a == nil {
		return "", nil, fmt.Errorf("unsupported migration table declaration")
	}
	name := strings.Trim(a[1], `"`)
	if !identPattern.MatchString(name) {
		return "", nil, fmt.Errorf("unsupported table identifier %q", name)
	}
	if _, exists := m.indexes[name]; exists {
		return "", nil, fmt.Errorf("table %s conflicts with an index", name)
	}
	if m.tables[name] != nil {
		return "", nil, fmt.Errorf("duplicate migration table %s", name)
	}
	t := &migrationTable{cols: map[string]migrationColumn{}, createDetail: "missing table"}
	// Split column/constraint declarations only at top-level commas.
	depth, start := 0, 0
	for i, r := range a[2] + "," {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				item := strings.TrimSpace(a[2][start:i])
				start = i + 1
				switch {
				case strings.HasPrefix(item, "PRIMARY KEY (") && strings.HasSuffix(item, ")"):
					keys := strings.Split(item[len("PRIMARY KEY ("):len(item)-1], ",")
					for i, k := range keys {
						keys[i] = strings.Trim(strings.TrimSpace(k), `"`)
					}
					t.primary = strings.Join(keys, ",")
				case strings.HasPrefix(item, "CONSTRAINT loom_events_stream UNIQUE (") && strings.HasSuffix(item, ")"):
					t.streamKey = strings.TrimSuffix(strings.TrimPrefix(item, "CONSTRAINT loom_events_stream UNIQUE ("), ")")
				default:
					if err := t.column(item, false); err != nil {
						return "", nil, err
					}
				}
			}
		}
		if depth < 0 {
			return "", nil, fmt.Errorf("unbalanced table definition for %s", name)
		}
	}
	if depth != 0 || len(t.cols) == 0 || t.primary == "" {
		return "", nil, fmt.Errorf("incomplete table definition for %s", name)
	}
	for _, key := range strings.Split(t.primary, ",") {
		if _, ok := t.cols[key]; !ok {
			return "", nil, fmt.Errorf("unknown primary key column %s.%s", name, key)
		}
	}
	m.tables[name] = t
	return name, t, nil
}

func (t *migrationTable) column(item string, add bool) error {
	fields := columnPattern.FindStringSubmatch(item)
	if fields == nil {
		return fmt.Errorf("unsupported migration column declaration: %s", item)
	}
	name := strings.Trim(fields[1], `"`)
	typ := strings.ToLower(fields[2])
	if _, ok := t.cols[name]; ok {
		return fmt.Errorf("duplicate column %s", name)
	}
	t.cols[name] = migrationColumn{typ: typ, defaultSQL: fields[8], required: fields[3] != "", add: add, identity: fields[4] != ""}
	if strings.Contains(item, " PRIMARY KEY") {
		t.primary = name
	}
	return nil
}

func (m migrationModel) register(r migrationRelation, source string, sqlite, typed bool) (*migrationTable, error) {
	name, t, err := m.table(source)
	if err != nil {
		return nil, err
	}
	if name != r.Name {
		return nil, fmt.Errorf("registered table %s declares %s", r.Name, name)
	}
	for _, col := range r.Columns {
		c, ok := t.cols[col.Name]
		if !ok {
			return nil, fmt.Errorf("%s.%s absent from registered DDL", name, col.Name)
		}
		typ := col.Type
		if sqlite && typed {
			typ = sqliteColumnType(typ)
			c.alt = col.Type
		}
		if c.typ != typ {
			return nil, fmt.Errorf("%s.%s has inconsistent registered types", name, col.Name)
		}
		// Migrate adds nullable columns. A missing identity/dimension with a
		// NOT NULL declaration needs more than that operation.
		c.add = !c.required
		t.cols[col.Name] = c
	}
	if sqlite && typed {
		for col, alt := range map[string]string{"id": "uuid", "updated_at": "timestamptz"} {
			c := t.cols[col]
			c.alt = alt
			t.cols[col] = c
		}
	}
	return t, nil
}

func (m migrationModel) index(stmt, name, table string) error {
	a := indexPattern.FindStringSubmatch(strings.TrimSuffix(strings.TrimSpace(stmt), ";"))
	if a == nil || table != "" && (a[1] != "" || name != a[2] || table != a[3]) {
		return fmt.Errorf("unsupported or inconsistent index declaration %q", name)
	}
	indexName := a[2]
	if _, exists := m.indexes[indexName]; exists {
		return fmt.Errorf("conflicting index declarations for %s", indexName)
	}
	keys, pred, _ := strings.Cut(a[5], " WHERE ")
	if name == "" {
		keys = nameIndexExpressions(keys)
	}
	if !indexKeysPattern.MatchString(keys) || (pred != "" && (name != "" || strings.ContainsAny(pred, ";\""))) {
		return fmt.Errorf("unsupported index definition for %s", indexName)
	}
	if _, exists := m.tables[indexName]; exists {
		return fmt.Errorf("index %s conflicts with a table", indexName)
	}
	if table != "" && m.tables[table] == nil {
		return fmt.Errorf("unknown index owner %s", table)
	}
	if table != "" {
		for _, key := range strings.Split(strings.Trim(keys, "()"), ",") {
			col := strings.Trim(strings.Fields(key)[0], `"`)
			if _, ok := m.tables[table].cols[col]; !ok {
				return fmt.Errorf("index %s refers to unknown column %s", name, col)
			}
		}
	}
	method := a[4]
	if method == "" {
		method = "btree"
	}
	m.indexes[indexName] = migrationIndex{table: a[3], method: method, body: a[5], unique: a[1] != ""}
	return nil
}

// Preserve literal values and token boundaries. Only unquote simple lowercase
// identifiers. A different spelling we cannot prove equivalent needs review.
var sqlTokens = regexp.MustCompile(`'(?:''|[^'])*'|"(?:""|[^"])*"|[[:alnum:]_]+|[^[:space:]]`)

func indexTokens(sql string) string {
	tokens := sqlTokens.FindAllString(sql, -1)
	for i, t := range tokens {
		if strings.HasPrefix(t, "'") {
			continue
		}
		if strings.HasPrefix(t, `"`) {
			id := strings.TrimSuffix(strings.TrimPrefix(t, `"`), `"`)
			if identPattern.MatchString(id) {
				tokens[i] = id
			}
			continue
		}
		tokens[i] = strings.ToLower(t)
	}
	return strings.Join(tokens, " ")
}

func indexMatches(idx migrationIndex, live catalogObject, sqlite bool) bool {
	if sqlite {
		a := indexPattern.FindStringSubmatch(live.definition)
		return a != nil && (a[1] != "") == idx.unique && indexTokens(a[5]) == indexTokens(idx.body)
	}
	// pg_get_indexdef qualifies the owner; owner and validity were checked
	// separately. Keep uniqueness, access method, keys, sort and predicate.
	prefix := "CREATE INDEX "
	if idx.unique {
		prefix = "CREATE UNIQUE INDEX "
	}
	if !strings.HasPrefix(live.definition, prefix) {
		return false
	}
	_, body, ok := strings.Cut(live.definition, " USING ")
	if !ok {
		return false
	}
	expected := idx.body
	keys, pred, partial := strings.Cut(expected, " WHERE ")
	keys = nameIndexExpressions(keys)
	// PostgreSQL omits explicit default sort/null order when deparsing.
	parts := strings.Split(strings.Trim(keys, "()"), ",")
	for i, part := range parts {
		fields := strings.Fields(part)
		desc := len(fields) > 1 && fields[1] == "DESC"
		key := fields[0]
		if desc {
			key += " DESC"
		}
		if len(fields) >= 3 && fields[len(fields)-2] == "NULLS" {
			pos := fields[len(fields)-1]
			if desc && pos == "LAST" || !desc && pos == "FIRST" {
				key += " NULLS " + pos
			}
		}
		for _, e := range indexExpressions {
			if key == e.name {
				key = e.live
			}
		}
		parts[i] = key
	}
	expected = "(" + strings.Join(parts, ", ") + ")"
	if partial {
		switch pred {
		case "status IN ('pending','working')":
			pred = "(status = ANY (ARRAY['pending'::text, 'working'::text]))"
		case "status='running'":
			pred = "(status = 'running'::text)"
		case "status <> 'done'":
			pred = "(status <> 'done'::text)"
		case "desired='hold' AND status='requested' AND NOT uncertain_start":
			pred = "((desired = 'hold'::text) AND (status = 'requested'::text) AND (NOT uncertain_start))"
		case "desired='hold' AND (uncertain_start OR status IN ('starting', 'running', 'unknown'))":
			pred = "((desired = 'hold'::text) AND (uncertain_start OR (status = ANY (ARRAY['starting'::text, 'running'::text, 'unknown'::text]))))"
		case "meta->>'claimed_until' IS NOT NULL":
			pred = "((meta ->> 'claimed_until'::text) IS NOT NULL)"
		case "desired='release' AND status<>'released'":
			pred = "((desired = 'release'::text) AND (status <> 'released'::text))"
		default:
			pred = "(" + pred + ")"
		}
		expected += " WHERE " + pred
	}
	return indexTokens(body) == indexTokens(idx.method+" "+expected)
}
