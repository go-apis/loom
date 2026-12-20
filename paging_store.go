package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// EnableProjectionPaging indexes existing rows and starts tracking this exact
// scope. Re-enabling rebuilds the index and invalidates its existing cursors.
func (c *Client) EnableProjectionPaging(ctx context.Context, projection, namespace string) error {
	if namespace == "" || strings.ContainsRune(namespace, 0) || strings.ContainsRune(c.reg.Service, 0) {
		return errors.New("loom: invalid paging namespace or service")
	}
	entity, err := c.pagingEntity(projection)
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
		// No legacy writer may slip between reading the baseline and
		// installing the triggers. SQLite begins an immediate transaction.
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
	var scope string
	err = tx.QueryRow(ctx, `INSERT INTO loom_page_scopes(service,namespace,projection,entity,scope,epoch,revision)
		VALUES ($1,$2,$3,$4,$5,$6,0) ON CONFLICT(service,namespace,projection)
		DO UPDATE SET epoch=excluded.epoch, entity=excluded.entity, revision=0 RETURNING scope`,
		c.reg.Service, namespace, projection, entity, strings.ReplaceAll(uuid.NewString(), "-", ""), uuid.NewString()).Scan(&scope)
	if err != nil {
		return err
	}
	if _, err := uuid.Parse(scope); err != nil || len(scope) != 32 {
		return errors.New("loom: invalid stored paging scope")
	}
	if _, err := tx.Exec(ctx, `DELETE FROM loom_page_keys WHERE scope=$1`, scope); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO loom_page_keys(scope,id,revision)
		SELECT $1,id,row_number() OVER (ORDER BY id) FROM loom_entities
		WHERE service=$2 AND namespace=$3 AND entity_type=$4`, scope, c.reg.Service, namespace, entity); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_page_scopes SET revision=(SELECT count(*) FROM loom_page_keys WHERE scope=$1) WHERE scope=$1`, scope); err != nil {
		return err
	}
	if err := c.installPageTriggers(ctx, tx, scope, namespace, entity); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Use the same public-model policy for installation and every registry-backed read.
func (c *Client) pagingEntity(projection string) (string, error) {
	var entity string
	for _, p := range c.reg.Projections {
		if p.Name == projection {
			if entity != "" || p.Entity == "" {
				return "", errors.New("loom: paging requires one declared document projection")
			}
			entity = p.Entity
		}
	}
	if entity == "" || c.tables[entity] != nil {
		return "", errors.New("loom: paging requires a declared document projection")
	}
	if _, err := selectCacheEntities(c.reg, []string{entity}, c.pool == nil); err != nil {
		return "", err
	}
	return entity, nil
}

func (c *Client) installPageTriggers(ctx context.Context, tx Tx, scope, namespace, entity string) error {
	// Hex literals keep arbitrary scope text out of SQL syntax (and out
	// of the SQLite adapter's placeholder and dialect rewrites).
	prefix := "loom_page_" + scope
	scopeText := func(value string) string {
		if c.pool == nil {
			return fmt.Sprintf("cast(X'%x' as text)", value)
		}
		return fmt.Sprintf("convert_from(decode('%x','hex'),'UTF8')", value)
	}
	serviceSQL, namespaceSQL, entitySQL := scopeText(c.reg.Service), scopeText(namespace), scopeText(entity)
	var schema string
	if c.pool != nil {
		if err := tx.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
			return err
		}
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
		side := "NEW"
		if op.name == "move" || op.name == "del" {
			side = "OLD"
		}
		predicate := fmt.Sprintf("(%[1]s.service,%[1]s.namespace,%[1]s.entity_type)=(%[2]s,%[3]s,%[4]s)", side, serviceSQL, namespaceSQL, entitySQL)
		if op.name == "move" {
			predicate += " AND (OLD.service,OLD.namespace,OLD.entity_type,OLD.id) <> (NEW.service,NEW.namespace,NEW.entity_type,NEW.id)"
		}
		condition := " WHEN (" + predicate + ")"
		ddl := "DROP TRIGGER IF EXISTS " + name + "; CREATE TRIGGER " + name + " AFTER " + op.event + " ON loom_entities FOR EACH ROW" + condition + " BEGIN " + op.body + " END"
		if c.pool != nil {
			ddl = fmt.Sprintf(`CREATE OR REPLACE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, %[2]s, pg_temp AS $$ BEGIN %[3]s RETURN NULL; END; $$;
				DROP TRIGGER IF EXISTS %[1]s ON loom_entities;
				CREATE TRIGGER %[1]s AFTER %[4]s ON loom_entities FOR EACH ROW%[5]s EXECUTE FUNCTION %[1]s();
				ALTER TABLE loom_entities ENABLE ALWAYS TRIGGER %[1]s`, name, pgx.Identifier{schema}.Sanitize(), op.body, op.event, condition)
		}
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	if c.pool != nil {
		name := prefix + "_trunc"
		_, err := tx.Exec(ctx, fmt.Sprintf(`CREATE OR REPLACE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, %[2]s, pg_temp AS $$ BEGIN
			DELETE FROM loom_page_keys WHERE scope='%[3]s';
			UPDATE loom_page_scopes SET epoch=gen_random_uuid()::text, revision=0 WHERE scope='%[3]s'; RETURN NULL; END; $$;
			DROP TRIGGER IF EXISTS %[1]s ON loom_entities;
			CREATE TRIGGER %[1]s AFTER TRUNCATE ON loom_entities EXECUTE FUNCTION %[1]s();
			ALTER TABLE loom_entities ENABLE ALWAYS TRIGGER %[1]s`, name, pgx.Identifier{schema}.Sanitize(), scope))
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
