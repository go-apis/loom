package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const pageDocumentTable = "loom_entities"

type pageSource struct {
	table   string
	binding string
	typed   *TableDef
}

// EnableProjectionPaging indexes existing rows and starts tracking this exact
// scope for an eligible public document or typed entity projection. Re-enabling
// rebuilds the index and invalidates its existing cursors.
func (c *Client) EnableProjectionPaging(ctx context.Context, projection, namespace string) error {
	ctx, leave, err := c.enter(ctx, "enable projection paging")
	if err != nil {
		return err
	}
	defer leave()
	if namespace == "" || strings.ContainsRune(namespace, 0) || strings.ContainsRune(c.reg.Service, 0) {
		return errors.New("loom: invalid paging namespace or service")
	}
	source, err := c.pagingSource(projection)
	if err != nil {
		return err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	idType := "text"
	if c.pool != nil {
		idType = "uuid"
		// Serialize paging setup, storage moves and Reset with older clients.
		// SQLite begins an immediate transaction.
		if _, err := tx.Exec(ctx, "LOCK TABLE loom_entities IN SHARE ROW EXCLUSIVE MODE"); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS loom_page_scopes (
		service text NOT NULL, namespace text NOT NULL, projection text NOT NULL,
		entity text NOT NULL, scope text NOT NULL UNIQUE, epoch text NOT NULL, revision bigint NOT NULL,
		PRIMARY KEY(service,namespace,projection));
		CREATE TABLE IF NOT EXISTS loom_page_keys (
		scope text NOT NULL, id `+idType+` NOT NULL, revision bigint NOT NULL,
		PRIMARY KEY(scope,id), UNIQUE(scope,revision))`); err != nil {
		return err
	}
	var previous string
	err = tx.QueryRow(ctx, `SELECT entity FROM loom_page_scopes WHERE service=$1 AND namespace=$2 AND projection=$3`,
		c.reg.Service, namespace, projection).Scan(&previous)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	previousTable, err := registeredPageTable(previous)
	if err != nil {
		return err
	}
	if c.pool != nil {
		// Fence writers before reading the baseline or replacing old hooks.
		// An operator may have dropped the old table during a storage move.
		tables := []string{source.table, previousTable}
		slices.Sort(tables)
		for _, table := range slices.Compact(tables) {
			if table == pageDocumentTable {
				continue
			}
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, table).Scan(&exists); err != nil {
				return err
			}
			if !exists && table == previousTable && table != source.table {
				previousTable = ""
				continue
			}
			if _, err := tx.Exec(ctx, "LOCK TABLE "+quoteIdent(table)+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
				return err
			}
		}
	}
	if source.typed != nil {
		var valid bool
		if err := tx.QueryRow(ctx, `SELECT `+c.pageTableValidSQL("$1", true), source.table).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			return errors.New("loom: projection table is incompatible with paging")
		}
	}
	var scope string
	err = tx.QueryRow(ctx, `INSERT INTO loom_page_scopes(service,namespace,projection,entity,scope,epoch,revision)
		VALUES ($1,$2,$3,$4,$5,$6,0) ON CONFLICT(service,namespace,projection)
		DO UPDATE SET epoch=excluded.epoch, entity=excluded.entity, revision=0 RETURNING scope`,
		c.reg.Service, namespace, projection, source.binding, strings.ReplaceAll(uuid.NewString(), "-", ""), uuid.NewString()).Scan(&scope)
	if err != nil {
		return err
	}
	if _, err := uuid.Parse(scope); err != nil || len(scope) != 32 {
		return errors.New("loom: invalid stored paging scope")
	}
	if _, err := tx.Exec(ctx, `DELETE FROM loom_page_keys WHERE scope=$1`, scope); err != nil {
		return err
	}
	baseline := `INSERT INTO loom_page_keys(scope,id,revision)
		SELECT $1,id,row_number() OVER (ORDER BY id) FROM ` + quoteIdent(source.table) + ` WHERE service=$2 AND namespace=$3`
	args := []any{scope, c.reg.Service, namespace}
	if source.typed == nil {
		baseline += ` AND entity_type=$4`
		args = append(args, source.binding)
	}
	if _, err := tx.Exec(ctx, baseline, args...); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_page_scopes SET revision=(SELECT count(*) FROM loom_page_keys WHERE scope=$1) WHERE scope=$1`, scope); err != nil {
		return err
	}
	if err := c.installPageTriggers(ctx, tx, scope, namespace, source, previousTable); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Use the same public-model policy for installation and every registry-backed read.
func (c *Client) pagingSource(projection string) (pageSource, error) {
	var entity string
	for _, p := range c.reg.Projections {
		if p.Name == projection {
			if entity != "" || p.Entity == "" {
				return pageSource{}, errors.New("loom: paging requires one declared entity projection")
			}
			entity = p.Entity
		}
	}
	if entity == "" {
		return pageSource{}, errors.New("loom: paging requires a declared entity projection")
	}
	selected, err := selectCacheEntities(c.reg, []string{entity}, c.pool == nil)
	if err != nil {
		return pageSource{}, err
	}
	source := pageSource{table: selected[entity].table, binding: entity}
	for _, table := range c.reg.Tables {
		if table.Entity == entity {
			if source.typed != nil {
				return pageSource{}, errors.New("loom: paging requires one typed table definition per entity")
			}
			source.typed = table
		}
	}
	if source.typed == nil {
		return source, nil
	}
	if c.reg.aggregateDef(entity) != nil {
		return pageSource{}, errors.New("loom: paging does not support aggregate mirrors")
	}
	if !validTypedPageTable(source.table) {
		return pageSource{}, errors.New("loom: paging requires a loom_t_ typed table")
	}
	for _, table := range c.reg.Tables {
		if table != source.typed && table.Name == source.table {
			return pageSource{}, errors.New("loom: paging requires a dedicated typed projection table")
		}
	}
	columns := slices.Clone(source.typed.Columns)
	slices.SortFunc(columns, func(a, b TableColumn) int { return strings.Compare(a.Name, b.Name) })
	for i, column := range columns {
		_, known := sqliteColumnTypes[column.Type]
		if !validPageColumnName(column.Name) || !known || (i > 0 && columns[i-1].Name == column.Name) {
			return pageSource{}, fmt.Errorf("loom: invalid paging column %q", column.Name)
		}
	}
	// Document scopes keep their original plain entity names. A typed scope
	// binds the table and field shape in the same metadata slot. The leading
	// slash cannot occur in a document entity name, including legacy names.
	shape, err := json.Marshal(columns)
	if err != nil {
		return pageSource{}, err
	}
	source.binding = "/" + source.table + "/" + entity + "/" + string(shape)
	return source, nil
}

func validTypedPageTable(table string) bool {
	return strings.HasPrefix(table, "loom_t_") && len(table) <= 63 && identPattern.MatchString(table)
}

func validPageColumnName(name string) bool {
	if name == "" || name == "service" || metaField(name) {
		return false
	}
	for i, r := range name {
		if r != '_' && !unicode.IsLetter(r) && (i == 0 || !unicode.IsDigit(r)) {
			return false
		}
	}
	return true
}

func registeredPageTable(binding string) (string, error) {
	if typed, ok := strings.CutPrefix(binding, "/"); ok {
		table, _, ok := strings.Cut(typed, "/")
		if !ok || !validTypedPageTable(table) {
			return "", errors.New("loom: invalid registered paging table")
		}
		return table, nil
	}
	return pageDocumentTable, nil
}

// Reset clears every scope's index. Fence direct writers to the tracked
// typed tables before deleting their rows, including other services' tables.
func lockTypedPageTablesForReset(ctx context.Context, tx Tx, existing []string) error {
	rows, err := tx.Query(ctx, `SELECT DISTINCT split_part(entity,'/',2) AS table_name
		FROM loom_page_scopes WHERE substr(entity,1,1)='/' ORDER BY table_name`)
	if err != nil {
		return err
	}
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			rows.Close()
			return err
		}
		tables = append(tables, table)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, table := range tables {
		if !validTypedPageTable(table) {
			return errors.New("loom: invalid registered paging table")
		}
		if slices.Contains(existing, table) {
			if _, err := tx.Exec(ctx, "LOCK TABLE "+quoteIdent(table)+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Client) pageTableValidSQL(table string, typed bool) string {
	if c.pool == nil {
		unique := `NOT EXISTS (SELECT 1 FROM pragma_index_list(` + table + `) WHERE "unique"=1 AND origin<>'pk')`
		if !typed {
			return unique
		}
		return `EXISTS (SELECT 1 FROM pragma_table_list WHERE schema='main' AND name=` + table + ` AND type='table')
			AND ` + unique + `
			AND (SELECT group_concat(name,',') FROM (SELECT name FROM pragma_table_info(` + table + `) WHERE pk>0 ORDER BY pk))
				= 'service,namespace,id'`
	}
	return `EXISTS (SELECT 1 FROM pg_catalog.pg_class p WHERE p.oid=to_regclass(` + table + `)
		AND p.relkind='r' AND NOT p.relhassubclass AND NOT p.relrowsecurity
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid=p.oid))`
}

func (c *Client) installPageTriggers(ctx context.Context, tx Tx, scope, namespace string, source pageSource, previousTable string) error {
	// Hex literals keep arbitrary scope text out of SQL syntax (and out
	// of the SQLite adapter's placeholder and dialect rewrites).
	prefix := "loom_page_" + scope
	scopeText := func(value string) string {
		if c.pool == nil {
			return fmt.Sprintf("cast(X'%x' as text)", value)
		}
		return fmt.Sprintf("convert_from(decode('%x','hex'),'UTF8')", value)
	}
	serviceSQL, namespaceSQL := scopeText(c.reg.Service), scopeText(namespace)
	table := quoteIdent(source.table)
	identity := "service,namespace,id"
	if source.typed == nil {
		identity += ",entity_type"
	}
	key := func(side string) string {
		return side + "." + strings.ReplaceAll(identity, ",", ","+side+".")
	}
	var schema string
	if c.pool != nil {
		if err := tx.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
			return err
		}
	}
	dropPrevious := func(name string) error {
		if c.pool == nil || previousTable == "" || previousTable == source.table {
			return nil
		}
		_, err := tx.Exec(ctx, "DROP TRIGGER IF EXISTS "+name+" ON "+quoteIdent(previousTable))
		return err
	}
	bump := func(side string) string {
		advance := fmt.Sprintf("UPDATE loom_page_scopes SET revision=revision+1 WHERE scope='%s';", scope)
		if c.pool != nil {
			// A repeatable-read writer whose snapshot predates installation
			// must retry. Silently skipping an invisible scope loses its row.
			advance += " IF NOT FOUND THEN RAISE EXCEPTION 'paging scope invisible to writer' USING ERRCODE='40001'; END IF;"
		}
		return advance + fmt.Sprintf(` INSERT INTO loom_page_keys(scope,id,revision) SELECT scope,%s.id,revision
			FROM loom_page_scopes WHERE scope='%s'
			ON CONFLICT(scope,id) DO UPDATE SET revision=excluded.revision;`, side, scope)
	}
	// A key move deletes the old identity and writes the new one, including
	// the service move used to switch an online rebuild into place.
	for _, op := range []struct{ name, event, body string }{
		{"ins", "INSERT", bump("NEW")}, {"del", "DELETE", bump("OLD")},
		{"upd", "UPDATE", bump("NEW")}, {"move", "UPDATE", bump("OLD")},
	} {
		name := prefix + "_" + op.name
		if err := dropPrevious(name); err != nil {
			return err
		}
		side := "NEW"
		if op.name == "move" || op.name == "del" {
			side = "OLD"
		}
		predicate := fmt.Sprintf("(%[1]s.service,%[1]s.namespace)=(%[2]s,%[3]s)", side, serviceSQL, namespaceSQL)
		if source.typed == nil {
			predicate += " AND " + side + ".entity_type=" + scopeText(source.binding)
		}
		if op.name == "move" {
			predicate += " AND (" + key("OLD") + ") <> (" + key("NEW") + ")"
		}
		condition := " WHEN (" + predicate + ")"
		ddl := "DROP TRIGGER IF EXISTS " + name + "; CREATE TRIGGER " + name + " AFTER " + op.event + " ON " + table + " FOR EACH ROW" + condition + " BEGIN " + op.body + " END"
		if c.pool != nil {
			ddl = fmt.Sprintf(`CREATE OR REPLACE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, %[2]s, pg_temp AS $$ BEGIN %[3]s RETURN NULL; END; $$;
				DROP TRIGGER IF EXISTS %[1]s ON %[6]s;
				CREATE TRIGGER %[1]s AFTER %[4]s ON %[6]s FOR EACH ROW%[5]s EXECUTE FUNCTION %[1]s();
				ALTER TABLE %[6]s ENABLE ALWAYS TRIGGER %[1]s`, name, pgx.Identifier{schema}.Sanitize(), op.body, op.event, condition, table)
		}
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	if c.pool != nil {
		name := prefix + "_trunc"
		if err := dropPrevious(name); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, fmt.Sprintf(`CREATE OR REPLACE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, %[2]s, pg_temp AS $$ BEGIN
			DELETE FROM loom_page_keys WHERE scope='%[3]s';
			UPDATE loom_page_scopes SET epoch=gen_random_uuid()::text, revision=0 WHERE scope='%[3]s'; RETURN NULL; END; $$;
			DROP TRIGGER IF EXISTS %[1]s ON %[4]s;
			CREATE TRIGGER %[1]s AFTER TRUNCATE ON %[4]s EXECUTE FUNCTION %[1]s();
			ALTER TABLE %[4]s ENABLE ALWAYS TRIGGER %[1]s`, name, pgx.Identifier{schema}.Sanitize(), scope, table))
		return err
	}
	return nil
}

// Invalidate even an empty projection. The opt-in tables need not exist.
func (c *Client) invalidateProjectionPages(ctx context.Context, tx Tx, projection string) error {
	var installed bool
	if err := tx.QueryRow(ctx, "SELECT to_regclass('loom_page_scopes') IS NOT NULL").Scan(&installed); err != nil || !installed {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE loom_page_scopes SET epoch=`+c.pageEpochSQL()+` WHERE service=$1 AND projection=$2`, c.reg.Service, projection)
	return err
}

func (c *Client) pageEpochSQL() string {
	if c.pool == nil {
		return "lower(hex(randomblob(16)))"
	}
	return "gen_random_uuid()::text"
}
