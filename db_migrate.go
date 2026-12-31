package loom

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-apis/loom/internal/postgres"
	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
)

// Migrate applies the storage schema, including any @table entity tables
// with their additive column diff and their declared indexes. Idempotent; meant for a deploy-time
// migration endpoint or command, never for application boot.
//
// One Migrate runs on a database at a time: CREATE ... IF NOT EXISTS
// does not stop two sessions creating the same table, or the same day's
// partition of a @retain series, from colliding in the catalog, so the
// instances of a rollout, or a test suite's packages on one DSN, wait
// their turn on a lock held for the whole migration.
//
// It may run beside a service on PostgreSQL. A step that ends in a deadlock
// (SQLSTATE 40P01) is tried again under the same lock, up to 10 times with a
// growing wait that ends with ctx. After the last try the error gives their
// number and unwraps to the *pgconn.PgError. Any other error returns at once.
func (c *Client) Migrate(ctx context.Context) error {
	ctx, leave, err := c.enter(ctx, "migrate")
	if err != nil {
		return err
	}
	defer leave()
	if _, fixture := c.db.(*workflowTestStorage); fixture {
		// Schema defaults and database functions keep the store's native clock.
		ctx = context.WithValue(ctx, workflowMigrationKey{}, true)
	}
	unlock, err := c.migrateLock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if c.pool != nil {
		if err := c.migratePostgresDDL(ctx, postgres.DDL+dedupDDL+shredEpochDDL); err != nil {
			return err
		}
	} else {
		schema := sqlitedialect.DDL
		if c.sqliteListIndexes {
			schema += sqlitedialect.ListIndexDDL
		}
		if _, err := c.db.Exec(ctx, schema+dedupDDL+shredEpochDDL); err != nil {
			return err
		}
	}
	// each step retries its own deadlocks: as a whole where that is safe, and
	// in smaller parts where it is not, or where a part takes long
	whole := func(step func(context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error {
			return c.retryDeadlock(ctx, func() error { return step(ctx) })
		}
	}
	if err := whole(c.migrateOperationHistory)(ctx); err != nil {
		return err
	}
	if c.pool == nil {
		for _, col := range []struct{ table, name, ddl string }{
			{"loom_snapshots", "shape", sqlitedialect.SnapshotShapeColumnDDL},
			{"loom_snapshots", "shape_version", sqlitedialect.SnapshotShapeVersionColumnDDL},
			{"loom_keys", "minted_after", sqlitedialect.KeyMintedAfterColumnDDL},
			{"loom_loop_due", "lease_worker", sqlitedialect.LoopWorkerColumnDDL},
			{"loom_loop_due", "lease_worker_until", sqlitedialect.LoopWorkerUntilColumnDDL},
			{"loom_loop_due", "wake_version", sqlitedialect.LoopWakeColumnDDL},
			{"loom_loop_due", "event_version", sqlitedialect.LoopEventColumnDDL},
			{"loom_loop_due", "outside_version", sqlitedialect.LoopOutsideColumnDDL},
			{"loom_loop_due", "event_observed_at", sqlitedialect.LoopEventObservedColumnDDL},
			{"loom_loop_due", "outside_observed_at", sqlitedialect.LoopOutsideObservedColumnDDL},
			{"loom_loop_due", "workflow_failure", sqlitedialect.LoopFailureColumnDDL},
			{"loom_loop_due", "workflow_retry_at", sqlitedialect.LoopRetryAtColumnDDL},
			{"loom_loop_due", "handoff_contention", sqlitedialect.LoopContentionColumnDDL},
			{"loom_dedup", "event", sqlitedialect.DedupEventColumnDDL},
			{"loom_dedup", "dismissed", sqlitedialect.DedupDismissedColumnDDL},
			{"loom_dead_letters", "workflow_failure", sqlitedialect.DeadLetterFailureColumnDDL},
			{"loom_dead_letters", "redrive_claim", sqlitedialect.DeadLetterClaimColumnDDL},
			{"loom_dead_letters", "redriving_until", sqlitedialect.DeadLetterRedrivingColumnDDL},
			{"loom_dead_letters", "retry_key", sqlitedialect.DeadLetterRetryKeyColumnDDL},
			{"loom_agents", "offer_attempts", sqlitedialect.AgentOfferAttemptsColumnDDL},
			{"loom_agents", "offer_uncertain", sqlitedialect.AgentOfferUncertainColumnDDL},
			{"loom_agents", "offer_failure", sqlitedialect.AgentOfferFailureColumnDDL},
			{"loom_agents", "offer_retry_at", sqlitedialect.AgentOfferRetryAtColumnDDL},
			{"loom_agents", "timing", sqlitedialect.AgentTimingColumnDDL},
			{"loom_effects", "provider_key", sqlitedialect.EffectProviderKeyDDL},
			{"loom_effects", "intent", sqlitedialect.EffectIntentDDL},
			{"loom_effects", "submit_until", sqlitedialect.EffectSubmitUntilDDL},
			{"loom_resources", "error_detail", sqlitedialect.ResourceErrorDetailColumnDDL},
			{"loom_resource_archive", "error_detail", sqlitedialect.ResourceArchiveErrorDetailColumnDDL},
			{"loom_resource_bindings", "trusted_drivers", sqlitedialect.ResourceTrustedDriversColumnDDL},
			{"loom_timers", "claimed_by", sqlitedialect.TimerClaimedByDDL},
			{"loom_timers", "claimed_until", sqlitedialect.TimerClaimedUntilDDL},
			{"loom_timers", "claimed_due", sqlitedialect.TimerClaimedDueDDL},
			{"loom_batch_items", "claimed_by", sqlitedialect.BatchClaimedByDDL},
			{"loom_batch_items", "claimed_by_at", sqlitedialect.BatchClaimedByAtDDL},
			{"loom_effects", "submit_worker", sqlitedialect.EffectSubmitWorkerDDL},
			{"loom_effects", "submit_worker_until", sqlitedialect.EffectSubmitWorkerUntilDDL},
			{"loom_checkpoints", "step_trace", sqlitedialect.CheckpointStepTraceDDL},
			{"loom_checkpoints", "step_seq", sqlitedialect.CheckpointStepSeqDDL},
			{"loom_effects", "trace", sqlitedialect.EffectTraceDDL},
			{"loom_dead_letters", "trace", sqlitedialect.DeadLetterTraceDDL},
			{"loom_approvals", "command", sqlitedialect.ApprovalCommandDDL},
			{"loom_approvals", "transports", sqlitedialect.ApprovalTransportsDDL},
			{"loom_approvals", "no_gateway", sqlitedialect.ApprovalNoGatewayDDL},
			{"loom_approvals", "evidence", sqlitedialect.ApprovalEvidenceDDL},
			{"loom_setting_changes", "imported_at", sqlitedialect.SettingImportedAtDDL},
			{"loom_setting_changes", "imported_by", sqlitedialect.SettingImportedByDDL},
			{"loom_loop_due", "definition_version", sqlitedialect.LoopVersionColumnDDL},
			{"loom_loop_due", "version_hold", sqlitedialect.LoopHoldColumnDDL},
			{"loom_operation_plans", "definition_version", sqlitedialect.PlanVersionColumnDDL},
			{"loom_operation_plans", "advanced_by", sqlitedialect.PlanAdvancedByColumnDDL},
			{"loom_operation_runs", "advanced_by", sqlitedialect.RunAdvancedByColumnDDL},
			{"loom_operation_runs", "policy_revision", sqlitedialect.RunPolicyColumnDDL},
			{"loom_effects", "definition_version", sqlitedialect.EffectVersionColumnDDL},
			{"loom_effects", "ended", sqlitedialect.EffectEndedColumnDDL},
		} {
			if err := c.migrateSQLiteColumn(ctx, col.table, col.name, col.ddl); err != nil {
				return err
			}
		}
		if _, err := c.db.Exec(ctx, sqlitedialect.LoopHeldIndexDDL); err != nil {
			return err
		}
	}
	for _, step := range []func(context.Context) error{
		c.migrateArchive,
		whole(c.seedFloors),
		whole(c.checkBaselines),
		c.migrateTables,
		c.migrateEntityReuse,
		// CREATE INDEX CONCURRENTLY refuses a transaction: declared @table
		// indexes go after the table DDL, each on its own connection
		c.migrateIndexes,
		c.dropRetiredIndexes,
		whole(c.migrateSeries),
		whole(c.checkStoredCommands),
		whole(c.checkLogTypes),
	} {
		if err := step(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) migrateSQLiteColumn(ctx context.Context, table, name, ddl string) error {
	var exists bool
	if err := c.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pragma_table_info($1) WHERE name=$2)`, table, name).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		_, err := c.db.Exec(ctx, ddl)
		return err
	}
	return nil
}

// migrating holds, for each pool, the turn of the one Migrate that runs
// on it at a time. Clients of one process often share a pool, and each
// waiting on the database's lock holds a connection: all of them
// waiting at once could leave the one that holds the lock no connection
// to migrate with.
var migrating sync.Map // *pgxpool.Pool → chan struct{}

// migrateLock holds a session lock, one for the whole database since
// services share loom's own tables, on a connection of its own, and
// answers what lets it go. The migration's statements run on the pool's
// other connections, so a pool of one connection migrates unlocked
// across processes rather than waiting on itself.
func (c *Client) migrateLock(ctx context.Context) (func(), error) {
	t, _ := migrating.LoadOrStore(c.pool, make(chan struct{}, 1))
	turn := t.(chan struct{})
	select {
	case turn <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("loom: migrate lock: %w", ctx.Err())
	}
	if c.pool == nil {
		// single SQLite process, nothing else to lock against; every
		// SQLite Client in this process shares turn, keyed by the same
		// nil pool, which already serializes their migrations
		return func() { <-turn }, nil
	}
	if c.pool.Config().MaxConns < 2 {
		return func() { <-turn }, nil
	}
	conn, err := c.db.Acquire(ctx)
	if err != nil {
		<-turn
		return nil, fmt.Errorf("loom: migrate lock: %w", err)
	}
	// asked again and again, never waited on inside one statement: a
	// session waiting on the lock would hold a snapshot, and the
	// migration's CREATE INDEX CONCURRENTLY waits for every snapshot
	// older than its own to go
	for locked := false; !locked; {
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext('loom_migrate'))`).Scan(&locked); err != nil {
			conn.Release()
			<-turn
			return nil, fmt.Errorf("loom: migrate lock: %w", err)
		}
		if locked {
			break
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			conn.Release()
			<-turn
			return nil, fmt.Errorf("loom: migrate lock: %w", ctx.Err())
		}
	}
	return func() {
		defer func() { <-turn }()
		// the caller's ctx may be done; the lock must still be let go
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(release, `SELECT pg_advisory_unlock(hashtext('loom_migrate'))`); err != nil {
			// a connection that cannot unlock is closed, which lets the lock go
			_ = conn.Conn().Close(release)
		}
		conn.Release()
	}, nil
}

// checkLogTypes refuses a migration whose registry cannot name every event
// type already in this service's log. Runners decode lazily now, so an
// undeclared type is invisible until some subscriber trips on it — this
// is the one place it can be said loudly and once, at deploy time, rather
// than forever in a runner's error log. The remedy is to declare the type:
// `event X @retired` keeps old rows decodable without letting anything
// produce or subscribe to X again.
func (c *Client) checkLogTypes(ctx context.Context) error {
	rows, err := c.db.Query(ctx,
		`SELECT DISTINCT type FROM loom_events WHERE service=$1`, c.reg.Service)
	if err != nil {
		return err
	}
	defer rows.Close()
	var unknown []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return err
		}
		if c.reg.eventDef(t) == nil {
			unknown = append(unknown, t)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return fmt.Errorf("loom: %s log holds event types this build does not declare: %s — declare each one (`event %s @retired` if nothing should produce it again) and migrate again",
		c.reg.Service, strings.Join(unknown, ", "), unknown[0])
}
