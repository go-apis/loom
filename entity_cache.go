package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type entityReuse struct {
	proj          *ProjectionDef
	table, marker string
	probe         string
	// The SQLite schema cookie changes transactionally with trigger DDL.
	sqliteSchema atomic.Int64
}

func selectCacheEntities(r *Registry, names []string, sqlite bool) (map[string]*entityReuse, error) {
	if len(names) == 0 {
		return nil, nil
	}
	selected := make(map[string]*entityReuse)
	for _, name := range names {
		var p *ProjectionDef
		for _, proj := range r.Projections {
			if proj.Entity != name {
				continue
			}
			if p != nil || len(proj.PII)+len(proj.EntityReadRoles)+len(proj.EntityReadAllow)+len(proj.EntityFieldAllow) != 0 {
				return nil, fmt.Errorf("loom: entity cache requires one public projection for %q", name)
			}
			for _, event := range proj.Events {
				if e := r.eventDef(event); e == nil || len(e.PII) != 0 {
					return nil, fmt.Errorf("loom: entity cache requires public input events for %q", name)
				}
			}
			p = proj
		}
		if p == nil {
			return nil, fmt.Errorf("loom: unknown cache entity %q", name)
		}
		table := "loom_entities"
		for _, t := range r.Tables {
			if t.Entity == name {
				table = t.Name
			}
		}
		if !identPattern.MatchString(table) || !identPattern.MatchString(strings.ToLower(name)) {
			return nil, fmt.Errorf("loom: invalid entity cache identifier %q", name)
		}
		digest := sha256.Sum256([]byte(table + "\x00" + name))
		e := &entityReuse{proj: p, table: table, marker: fmt.Sprintf("%x", digest[:16])}
		e.probe = e.probeSQL(sqlite)
		selected[name] = e
	}
	return selected, nil
}

// Install only on opt-in migration. Hooks live with the table so even an
// older writer, a shadow swap, or a direct SQL update changes the revision.
func (c *Client) migrateEntityReuse(ctx context.Context) error {
	if len(c.cacheEntities) == 0 {
		return nil
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS loom_entity_revisions (model text PRIMARY KEY, revision text NOT NULL)`); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(c.cacheEntities)) {
		e := c.cacheEntities[name]
		if err := e.install(ctx, tx, c.pool == nil); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (e *entityReuse) install(ctx context.Context, tx Tx, sqlite bool) error {
	prefix := "loom_rev_" + e.marker
	token := "hex(randomblob(16))"
	if !sqlite {
		token = "pg_catalog.gen_random_uuid()::text"
	}
	bump := fmt.Sprintf(`INSERT INTO loom_entity_revisions(model,revision) VALUES ('%s',%s) ON CONFLICT(model) DO UPDATE SET revision=excluded.revision`, e.marker, token)
	if !sqlite {
		// Keep unqualified revision writes in the migration schema even if the
		// mutating connection uses a different search path.
		var schema string
		if err := tx.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "CREATE OR REPLACE FUNCTION "+prefix+"() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, "+pgx.Identifier{schema}.Sanitize()+", pg_temp AS $$ BEGIN "+bump+"; RETURN NULL; END; $$")
		if err != nil {
			return err
		}
	}
	ops := []string{"INSERT", "UPDATE", "DELETE"}
	if !sqlite {
		ops = append(ops, "TRUNCATE")
	}
	for _, op := range ops {
		trigger := prefix + "_" + strings.ToLower(op)
		condition := ""
		// SQLite REPLACE may silently remove a different row on a unique
		// conflict, without running its delete trigger. Invalidate conservatively.
		if e.table == "loom_entities" && op != "TRUNCATE" && (!sqlite || op == "DELETE") {
			old := "OLD.entity_type='" + e.proj.Entity + "'"
			newRow := "NEW.entity_type='" + e.proj.Entity + "'"
			switch op {
			case "INSERT":
				condition = newRow
			case "DELETE":
				condition = old
			default:
				condition = old + " OR " + newRow
			}
			condition = " WHEN (" + condition + ")"
		}
		var ddl string
		if sqlite {
			ddl = "DROP TRIGGER IF EXISTS " + trigger + "; CREATE TRIGGER " + trigger + " AFTER " + op + " ON " + e.table + condition + " BEGIN " + bump + "; END"
		} else {
			level := "ROW"
			if op == "TRUNCATE" {
				level = "STATEMENT"
			}
			ddl = "DROP TRIGGER IF EXISTS " + trigger + " ON " + e.table + "; CREATE TRIGGER " + trigger + " AFTER " + op + " ON " + e.table + " FOR EACH " + level + condition + " EXECUTE FUNCTION " + prefix + "()"
		}
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	// Also rotate on migration, including an existing table being re-adopted.
	_, err := tx.Exec(ctx, bump)
	return err
}

type projectionRevision struct {
	token  string
	shred  int64
	schema int64
}

// Verify the hooks still belong to the live relation. Replacing a table
// removes its hooks but can leave its last revision in the side table.
func (e *entityReuse) probeSQL(sqlite bool) string {
	const probe = `SELECT revision,coalesce((SELECT epoch FROM loom_shred_epochs WHERE service=$2),0) FROM loom_entity_revisions WHERE model=$1`
	prefix := "loom_rev_" + e.marker
	hooks := fmt.Sprintf("('%s_insert','%s_update','%s_delete','%s_truncate')", prefix, prefix, prefix, prefix)
	if sqlite {
		return probe + ` AND 3=(SELECT count(*) FROM main.sqlite_schema WHERE type='trigger' AND tbl_name=$3 AND name IN ` + hooks + ")"
	}
	// Column-specific grants and row-security policies require a normal read.
	return probe + ` AND EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE oid=$3::text::regclass AND NOT relrowsecurity AND has_table_privilege(oid,'SELECT')) AND 4=(SELECT count(*) FROM pg_catalog.pg_trigger WHERE tgrelid=$3::text::regclass AND tgenabled IN ('O','A') AND tgname IN ` + hooks + ")"
}

func (c *Client) projectionRevision(ctx context.Context, e *entityReuse) (projectionRevision, error) {
	var r projectionRevision
	var err error
	if c.pool == nil {
		err = c.db.QueryRow(ctx, `SELECT revision,coalesce((SELECT epoch FROM loom_shred_epochs WHERE service=$2),0),schema_version FROM loom_entity_revisions,pragma_schema_version WHERE model=$1`, e.marker, c.reg.Service).Scan(&r.token, &r.shred, &r.schema)
		// The common path reads both revisions in one statement. Re-inspect
		// installed hooks only when SQLite reports a different catalog version.
		if err == nil && (r.schema == 0 || r.schema != e.sqliteSchema.Load()) {
			var verified projectionRevision
			err = c.db.QueryRow(ctx, e.probe+` AND (SELECT schema_version FROM pragma_schema_version)=$4`, e.marker, c.reg.Service, e.table, r.schema).Scan(&verified.token, &verified.shred)
			if err == nil {
				e.sqliteSchema.Store(r.schema)
				verified.schema = r.schema
				r = verified
			}
		}
	} else {
		err = c.db.QueryRow(ctx, e.probe, e.marker, c.reg.Service, e.table).Scan(&r.token, &r.shred)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return projectionRevision{}, nil
	}
	return r, err
}

func (r projectionRevision) keyPrefix(ns string) []byte {
	// Reserve space for the UUID suffix used for each row of the batch.
	key := make([]byte, 0, len(r.token)+1+16+len(ns)+16)
	key = append(key, r.token...)
	key = append(key, 0)
	key = binary.BigEndian.AppendUint64(key, uint64(r.shred))
	key = binary.BigEndian.AppendUint64(key, uint64(r.schema))
	return append(key, ns...)
}

func (c *Client) reuseEntities(ctx context.Context, e *entityReuse, ns string, ids []uuid.UUID) (map[uuid.UUID]EntityState, error) {
	if _, inUnit := ctx.Value(readerKey{}).(txReader); inUnit {
		return c.readEntities(ctx, e.proj, ns, ids, nil)
	}
	rev, err := c.projectionRevision(ctx, e)
	if err != nil {
		return nil, err
	}
	if rev.token == "" {
		return c.readEntities(ctx, e.proj, ns, ids, nil)
	}
	prefix := rev.keyPrefix(ns)
	key := func(id uuid.UUID) [32]byte { return sha256.Sum256(append(prefix, id[:]...)) }
	out := make(map[uuid.UUID]EntityState)
	var missing []uuid.UUID
	for _, id := range ids {
		if _, seen := out[id]; seen {
			continue
		}
		raw := c.entityCache.get(key(id), true)
		if raw == nil {
			missing = append(missing, id)
			out[id] = nil
			continue
		}
		s := e.proj.NewState()
		if err := json.Unmarshal(bytes.Clone(raw), s); err != nil {
			return nil, err
		}
		out[id] = s
	}
	if len(missing) == 0 {
		return out, nil
	}
	docs := make(map[uuid.UUID][]byte)
	remaining := c.entityCache.stats.Limit
	rows, err := c.readEntities(ctx, e.proj, ns, missing, func(id uuid.UUID, data []byte) {
		// Bound even the provisional documents awaiting the closing probe.
		if int64(len(data)) <= remaining {
			docs[id] = bytes.Clone(data)
			remaining -= int64(len(data))
		}
	})
	if err != nil {
		return nil, err
	}
	// Never combine hits and misses from different revisions, or publish
	// rows to a reader whose probe preceded a concurrent commit.
	after, err := c.projectionRevision(ctx, e)
	if err != nil {
		return nil, err
	}
	if after != rev {
		return c.readEntities(ctx, e.proj, ns, ids, nil)
	}
	for _, id := range missing {
		delete(out, id)
	}
	maps.Copy(out, rows)
	for id, doc := range docs {
		c.entityCache.put(key(id), doc)
	}
	return out, nil
}
