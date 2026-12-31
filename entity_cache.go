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
//
// Each entity has a transaction of its own, so that no lock on one entity's
// table is held while the next is waited for: a fold may write both.
func (c *Client) migrateEntityReuse(ctx context.Context) error {
	for _, name := range slices.Sorted(maps.Keys(c.cacheEntities)) {
		if err := c.retryDeadlock(ctx, func() error { return c.installEntityReuse(ctx, c.cacheEntities[name]) }); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) installEntityReuse(ctx context.Context, e *entityReuse) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS loom_entity_revisions (model text PRIMARY KEY, revision text NOT NULL)`); err != nil {
		return err
	}
	if err := e.install(ctx, tx, c.pool == nil); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (e *entityReuse) install(ctx context.Context, tx Tx, sqlite bool) error {
	prefix := "loom_rev_" + e.marker
	if !sqlite {
		return e.installPostgres(ctx, tx, prefix)
	}
	bump := fmt.Sprintf(`INSERT INTO loom_entity_revisions(model,revision) VALUES ('%s',hex(randomblob(16))) ON CONFLICT(model) DO UPDATE SET revision=excluded.revision`, e.marker)
	for _, op := range []string{"INSERT", "UPDATE", "DELETE"} {
		trigger := prefix + "_" + strings.ToLower(op)
		condition := ""
		// SQLite REPLACE may silently remove a different row on a unique
		// conflict, without running its delete trigger. Invalidate conservatively.
		if e.table == "loom_entities" && op == "DELETE" {
			condition = " WHEN (OLD.entity_type='" + e.proj.Entity + "')"
		}
		ddl := "DROP TRIGGER IF EXISTS " + trigger + "; CREATE TRIGGER " + trigger + " AFTER " + op + " ON " + e.table + condition + " BEGIN " + bump + "; END"
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	// Also rotate on migration, including an existing table being re-adopted.
	_, err := tx.Exec(ctx, bump)
	return err
}

// One revision change per statement. Concurrent transactions select independent
// slots so unrelated base-table writes never wait for the same metadata row.
// Slots are reused after commit and grow only when all visible slots are busy
// (or invisible to the writer's snapshot).
func (e *entityReuse) installPostgres(ctx context.Context, tx Tx, prefix string) error {
	var schema string
	if err := tx.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		return err
	}
	// The strongest lock first. CREATE TRIGGER takes a weaker one, and the next
	// DROP TRIGGER would raise it, in a deadlock with a fold that has read the
	// table and now waits to write it.
	if _, err := tx.Exec(ctx, "LOCK TABLE "+e.table+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		return err
	}
	// Each slot has its own random primary key.
	const change = `UPDATE loom_entity_revisions SET revision=gen_random_uuid()::text
		WHERE model=(SELECT model FROM loom_entity_revisions WHERE left(model,32)='%[1]s' LIMIT 1 FOR UPDATE SKIP LOCKED);
		IF NOT FOUND THEN
			INSERT INTO loom_entity_revisions(model,revision) VALUES ('%[1]s'||gen_random_uuid()::text,gen_random_uuid()::text);
		END IF;`
	bump := fmt.Sprintf(change, e.marker)
	for _, op := range []string{"INSERT", "UPDATE", "DELETE", "TRUNCATE"} {
		trigger := prefix + "_" + strings.ToLower(op)
		var transitions, filter string
		if e.table == "loom_entities" && op != "TRUNCATE" {
			var sources, conditions []string
			for _, side := range []string{"OLD", "NEW"} {
				if side == "OLD" && op == "INSERT" || side == "NEW" && op == "DELETE" {
					continue
				}
				alias := strings.ToLower(side) + "_rows"
				sources = append(sources, side+" TABLE AS "+alias)
				conditions = append(conditions, "EXISTS (SELECT FROM "+alias+" WHERE entity_type='"+e.proj.Entity+"')")
			}
			transitions = " REFERENCING " + strings.Join(sources, " ")
			filter = "IF NOT (" + strings.Join(conditions, " OR ") + ") THEN RETURN NULL; END IF; "
		}
		// Anchor revision writes in the migration schema. ALWAYS also tracks
		// logical replication apply and sessions in replica mode.
		ddl := fmt.Sprintf(`CREATE OR REPLACE FUNCTION %[1]s() RETURNS trigger
			LANGUAGE plpgsql SET search_path = pg_catalog, %[2]s, pg_temp AS $$
			BEGIN %[3]s %[4]s RETURN NULL; END; $$;
			DROP TRIGGER IF EXISTS %[1]s ON %[5]s;
			CREATE TRIGGER %[1]s AFTER %[6]s ON %[5]s%[7]s
				FOR EACH STATEMENT EXECUTE FUNCTION %[1]s();
			ALTER TABLE %[5]s ENABLE ALWAYS TRIGGER %[1]s`,
			trigger, pgx.Identifier{schema}.Sanitize(), filter, bump, e.table, op, transitions)
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	// Retire the old single-slot token. Clients using the old probe will
	// then bypass reuse even when multiple new slots are active.
	if _, err := tx.Exec(ctx, "DELETE FROM loom_entity_revisions WHERE model=$1", e.marker); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "DO $$ BEGIN "+bump+" END $$")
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
	// Include the live column descriptors in the revision. DDL from a
	// nonparticipating migrator becomes visible atomically with its new shape.
	return `SELECT (SELECT string_agg(revision,',' ORDER BY model) FROM loom_entity_revisions WHERE left(model,32)=$1)
		|| ':' || c.oid::text || ':' || c.relfilenode::text
		|| ':' || (SELECT string_agg(ROW(attname,atttypid,atttypmod,attisdropped)::text,',' ORDER BY attnum)
			FROM pg_catalog.pg_attribute WHERE attrelid=c.oid AND attnum>0),
		coalesce((SELECT epoch FROM loom_shred_epochs WHERE service=$2),0)
		FROM pg_catalog.pg_class c WHERE c.oid=pg_catalog.to_regclass($3) AND c.relkind='r'
		AND NOT c.relhassubclass AND NOT c.relrowsecurity
		AND 2=(SELECT count(*) FROM pg_catalog.pg_class m WHERE m.oid IN
		    ('loom_entity_revisions'::regclass,'loom_shred_epochs'::regclass)
		    AND m.relnamespace=c.relnamespace AND NOT m.relrowsecurity)
		AND has_table_privilege(c.oid,'SELECT')
		AND 4=(SELECT count(*) FROM pg_catalog.pg_trigger WHERE tgrelid=c.oid AND tgenabled='A' AND tgname IN ` + hooks + ")"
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
	if err != nil || rev.token == "" {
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
	// With no hits and no admissible documents, the storage result is complete.
	if len(docs) == 0 && len(out) == len(missing) {
		return rows, nil
	}
	after, err := c.projectionRevision(ctx, e)
	if err != nil || after != rev {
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
