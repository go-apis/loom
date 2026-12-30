package loom

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type catalogColumn struct {
	typ, defaultSQL             string
	required, special, identity bool
}
type catalogObject struct {
	kind, owner, definition, primary, partitionKey string
	valid, partitioned, streamUnique               bool
	cols                                           map[string]catalogColumn
}
type migrationCatalog struct {
	objects map[string]catalogObject
}

func (s MigrationSchema) inspect(ctx context.Context, pool *pgxpool.Pool, path string, listIndexes bool) (MigrationPlan, error) {
	if pool != nil {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			return MigrationPlan{}, err
		}
		defer tx.Rollback(ctx)
		return s.inspectPostgres(ctx, &pgTx{tx: tx}, listIndexes)
	}
	// The serving handle uses WAL initialization and immediate transactions.
	// Use a separate read-only file connection, including on first inspection.
	if strings.HasPrefix(path, "file:") {
		u, err := url.Parse(path)
		if err != nil || (u.RawQuery != "mode=ro" && u.RawQuery != "mode=rw") || u.Fragment != "" || u.User != nil || u.Host != "" || u.Path == "" {
			return MigrationPlan{}, fmt.Errorf("unsupported SQLite file URI for migration inspection")
		}
		path = u.Path
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return MigrationPlan{}, err
	}
	registerSQLiteFuncs()
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}).String())
	if err != nil {
		return MigrationPlan{}, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return MigrationPlan{}, err
	}
	defer tx.Rollback()
	return s.inspectSnapshot(ctx, &sqliteTx{tx: tx}, false, true, listIndexes)
}

func (s MigrationSchema) inspectPostgres(ctx context.Context, q querier, listIndexes bool) (MigrationPlan, error) {
	var schema string
	var timescale bool
	if err := q.QueryRow(ctx, "SELECT current_schema(), EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname='timescaledb')").Scan(&schema, &timescale); err != nil {
		return MigrationPlan{}, err
	}
	return s.inspectSnapshot(ctx, q, timescale, false, listIndexes)
}

func (s MigrationSchema) inspectSnapshot(ctx context.Context, q querier, timescale, sqlite, listIndexes bool) (MigrationPlan, error) {
	model, p, err := s.expected(timescale, sqlite, listIndexes)
	if err != nil {
		return MigrationPlan{}, err
	}
	catalog := migrationCatalog{objects: map[string]catalogObject{}}
	if err := catalog.read(ctx, q, model, sqlite); err != nil {
		return MigrationPlan{}, err
	}
	return model.compare(p, catalog, sqlite), nil
}

func (c *migrationCatalog) read(ctx context.Context, q querier, model migrationModel, sqlite bool) error {
	// Include every relation kind: a view or another service's same-named
	// index occupies the namespace too. Never inspect user table rows.
	objects := `SELECT r.relname,
 CASE WHEN n.nspname<>current_schema() OR NOT pg_catalog.pg_table_is_visible(r.oid) THEN 'shadowed'
 WHEN r.relkind IN ('r','p') THEN 'table' WHEN r.relkind IN ('i','I') THEN 'index' ELSE r.relkind::text END,
 coalesce(t.relname,''),coalesce(pg_catalog.pg_get_indexdef(i.indexrelid),''),coalesce(i.indisvalid AND i.indisready,false),r.relkind='p',CASE WHEN r.relkind='p' THEN pg_catalog.pg_get_partkeydef(r.oid) ELSE '' END
 FROM pg_catalog.pg_class r JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
 LEFT JOIN pg_catalog.pg_index i ON i.indexrelid=r.oid LEFT JOIN pg_catalog.pg_class t ON t.oid=i.indrelid
 WHERE r.relname=ANY($1::text[]) AND (n.nspname=current_schema() OR (n.nspname=ANY(current_schemas(true)) AND pg_catalog.pg_table_is_visible(r.oid)))`
	names := slices.AppendSeq(slices.Clone(retiredIndexes), maps.Keys(model.tables))
	names = slices.AppendSeq(names, maps.Keys(model.indexes))
	var param any = names
	if sqlite {
		encoded, err := json.Marshal(names)
		if err != nil {
			return err
		}
		param = string(encoded)
		objects = `SELECT s.name, CASE WHEN s.type='table' THEN coalesce(t.type,'unknown') ELSE s.type END,
 s.tbl_name,coalesce(s.sql,''),1,0,'' FROM main.sqlite_schema s
 LEFT JOIN pragma_table_list t ON t.schema='main' AND t.name=s.name WHERE s.type<>'trigger' AND lower(s.name) IN (SELECT value FROM json_each($1))`
	}
	rows, err := q.Query(ctx, objects, param)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var v catalogObject
		if err := rows.Scan(&name, &v.kind, &v.owner, &v.definition, &v.valid, &v.partitioned, &v.partitionKey); err != nil {
			return err
		}
		if sqlite && strings.ToLower(name) != name {
			name = strings.ToLower(name)
			v.kind = "case mismatch"
		}
		c.objects[name] = v
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()

	for name, v := range c.objects {
		if v.kind != "table" || model.tables[name] == nil {
			continue
		}
		if key := model.tables[name].streamKey; key != "" {
			query := `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k
 JOIN pg_catalog.pg_class t ON t.oid=k.conrelid JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
 JOIN pg_catalog.pg_index i ON i.indexrelid=k.conindid
 WHERE n.nspname=current_schema() AND t.relname=$1 AND k.conname='loom_events_stream'
 AND k.contype='u' AND i.indisvalid AND i.indisready AND pg_catalog.pg_get_constraintdef(k.oid)=$2)`
			expected := "UNIQUE (" + key + ")"
			if sqlite {
				query = `SELECT EXISTS (SELECT 1 FROM pragma_index_list($1,'main') i
 WHERE i.origin='u' AND i."unique" AND NOT i.partial AND
 (SELECT group_concat(x.name,',' ORDER BY x.seqno) FROM pragma_index_xinfo(i.name,'main') x WHERE x.key)=$2)`
				expected = strings.ReplaceAll(key, " ", "")
			}
			if err := q.QueryRow(ctx, query, name, expected).Scan(&v.streamUnique); err != nil {
				return err
			}
		}
		if err := v.columns(ctx, q, name, sqlite); err != nil {
			return err
		}
		c.objects[name] = v
	}
	return nil
}

func (v *catalogObject) columns(ctx context.Context, q querier, name string, sqlite bool) error {
	query := `SELECT a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),a.attnotnull,
 coalesce(array_position(k.conkey,a.attnum),0)::int,(a.attgenerated<>'' OR a.attidentity='d'),a.attidentity='a',coalesce(pg_catalog.pg_get_expr(d.adbin,d.adrelid),'')
 FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class t ON t.oid=a.attrelid
 JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
 LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=t.oid AND d.adnum=a.attnum
 LEFT JOIN pg_catalog.pg_constraint k ON k.conrelid=t.oid AND k.contype='p'
 WHERE n.nspname=current_schema() AND t.relname=$1 AND a.attnum>0 AND NOT a.attisdropped`
	if sqlite {
		query = `SELECT name,type,"notnull",pk,hidden<>0,0,coalesce(dflt_value,'') FROM pragma_table_xinfo($1,'main')`
	}
	rows, err := q.Query(ctx, query, name)
	if err != nil {
		return err
	}
	defer rows.Close()
	v.cols = map[string]catalogColumn{}
	keys := map[int]string{}
	for rows.Next() {
		var col string
		var c catalogColumn
		var pk int
		if err := rows.Scan(&col, &c.typ, &c.required, &pk, &c.special, &c.identity, &c.defaultSQL); err != nil {
			return err
		}
		c.typ = strings.ToLower(c.typ)
		v.cols[col] = c
		if pk > 0 {
			keys[pk] = col
		}
	}
	var primary []string
	for i := 1; i <= len(keys); i++ {
		primary = append(primary, keys[i])
	}
	v.primary = strings.Join(primary, ",")
	return rows.Err()
}
