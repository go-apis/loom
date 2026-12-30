package loom

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Reset factory-resets the store: clear the data in every loom_* table
// in the current schema — events, snapshots, entities, records, checkpoints,
// dedup, outbox, timers, batches, effects, dead letters, and the
// per-stream data keys. Generated @table mirrors (loom_t_*) ride the
// same sweep; a hand-named TableDef gets a service-scoped DELETE. All
// one transaction, then this instance's unwrapped-key cache drops. The
// returned list names the reset tables. Paging scopes retain their opt-in
// registration, with fresh cursor epochs and an empty index.
// Tables are emptied with DELETE, never truncated or dropped: the schema
// and every index survive — loom's own and a @table's declared ones
// (TableDef.Indexes, built CONCURRENTLY by Migrate and slow to rebuild on
// a large table) — and no re-migration is needed.
//
// It is refused while any service holds a resource that is not released.
// The loom_resource_* tables survive it: the binding, attempt numbers and
// barriers keep an outside name from being used twice, and the audit is
// append-only.
//
// Scope: the WHOLE schema, every service sharing it — the log is one
// table, so there is no per-service reset. Sequences are NOT restarted:
// a running fan-out reader holds its position in memory, and continuing
// seqs mean post-reset events are still seen without a restart.
//
// Other instances of a scaled service should still be restarted after a
// reset: their unwrapped-key caches can hold a deleted stream's key,
// and a re-created stream with the same id mints a fresh one.
func (c *Client) Reset(ctx context.Context) ([]string, error) {
	ctx, leave, err := c.enter(ctx, "reset")
	if err != nil {
		return nil, err
	}
	defer leave()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// Wait for any in-flight fold so pre-reset rows cannot land after the
	// delete. Each step takes this lock before writing its read model.
	for _, p := range c.reg.Projections {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_' || $1 || '_' || $2))`, c.reg.Service, "projection:"+p.Name); err != nil {
			return nil, err
		}
	}
	if c.pool != nil {
		var documents bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass('loom_entities') IS NOT NULL`).Scan(&documents); err != nil {
			return nil, err
		}
		// Fence document writers and paging setup before taking the catalog
		// snapshot. EnableProjectionPaging takes the same lock first.
		if documents {
			if _, err := tx.Exec(ctx, "LOCK TABLE loom_entities IN SHARE ROW EXCLUSIVE MODE"); err != nil {
				return nil, err
			}
		}
	}
	catalog := `SELECT tablename FROM pg_tables WHERE schemaname = current_schema() AND tablename LIKE 'loom\_%'`
	if c.pool == nil {
		catalog = `SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB 'loom_*'`
	}
	rows, err := tx.Query(ctx, catalog)
	if err != nil {
		return nil, err
	}
	var tables []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			rows.Close()
			return nil, err
		}
		tables = append(tables, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(tables) == 0 {
		return nil, fmt.Errorf("no loom tables in the current schema")
	}

	if slices.Contains(tables, "loom_resources") {
		if err := c.resetResources(ctx, tx); err != nil {
			return nil, err
		}
		// Bindings, attempt numbers, barriers and the audit are not data to
		// start over from: they keep identities from being used twice.
		tables = slices.DeleteFunc(tables, func(t string) bool { return strings.HasPrefix(t, "loom_resource_") })
	}

	// Nor is what tells Loom's files beside a SQLite database from others.
	tables = slices.DeleteFunc(tables, func(t string) bool { return t == "loom_timer_files" })

	// What a ledger counts in, its minimums and its totals are its schema, not
	// data: a transfer after the reset still obeys them.
	tables = slices.DeleteFunc(tables, func(t string) bool {
		return t == "loom_ledgers" || t == "loom_ledger_accounts" || t == "loom_ledger_transfers" || t == "loom_ledger_total_rules"
	})

	paging := slices.Contains(tables, "loom_page_scopes")
	if paging && c.pool != nil {
		if err := lockTypedPageTablesForReset(ctx, tx, tables); err != nil {
			return nil, err
		}
	}
	// no loom table references another, so the order is free; a
	// partitioned series parent's DELETE also empties its partitions
	var resetRevisions bool
	for _, t := range tables {
		// Row triggers can recreate projection revision records during this sweep.
		if t == "loom_page_scopes" || t == "loom_page_keys" {
			continue
		}
		if t == "loom_entity_revisions" {
			resetRevisions = true
			continue
		}
		if _, err := tx.Exec(ctx, `DELETE FROM `+pgx.Identifier{t}.Sanitize()); err != nil {
			return nil, err
		}
	}
	// generated @table mirrors are loom_t_* and already emptied above;
	// a hand-named TableDef escapes the prefix, so sweep it here —
	// service-scoped, since only this registry knows it belongs to loom
	seen := map[string]bool{}
	for _, t := range tables {
		seen[t] = true
	}
	for _, ts := range sortedTables(c.tables) {
		if seen[ts.def.Name] {
			continue
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE service=$1`, ts.def.Name), c.reg.Service); err != nil {
			return nil, err
		}
		tables = append(tables, ts.def.Name)
	}
	if paging {
		if _, err := tx.Exec(ctx, "UPDATE loom_page_scopes SET revision=0, epoch="+c.pageEpochSQL()); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, "DELETE FROM loom_page_keys"); err != nil {
			return nil, err
		}
	}
	if resetRevisions {
		if _, err := tx.Exec(ctx, `DELETE FROM loom_entity_revisions`); err != nil {
			return nil, err
		}
	}
	// the fan-out buffer holds pre-reset events, pre-decrypted: drop it
	// while the projections are still held, so the first step after the
	// commit reads an empty log, not the buffer
	c.fan.flush()
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	// the floors are gone too: each is written again when it is next needed
	c.floors.mu.Lock()
	c.floors.seen = nil
	c.floors.mu.Unlock()

	// the key rows are gone; a cached unwrapped key must not outlive them
	c.dekMu.Lock()
	c.dekEpoch++
	c.deks = map[string]*dataKey{}
	c.keyHomes = map[string]string{}
	c.dekMu.Unlock()
	c.fan.wakeAll()

	return tables, nil
}
