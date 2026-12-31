package loom

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/go-apis/loom/internal/postgres"
	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MigrationSchema is the portable storage declaration of a registered service.
// Encode it as JSON for loom migrate. It contains no handlers or connection settings.
type MigrationSchema struct {
	Version int                 `json:"version"`
	Service string              `json:"service"`
	Tables  []migrationRelation `json:"tables"`
	Series  []migrationRelation `json:"series"`
}

type migrationRelation struct {
	Name         string        `json:"name"`
	DDL          string        `json:"ddl"`
	Columns      []TableColumn `json:"columns"`
	Indexes      []TableIndex  `json:"indexes,omitempty"`
	Time         string        `json:"time,omitempty"`
	RetainDays   int           `json:"retainDays,omitempty"`
	CompressDays int           `json:"compressDays,omitempty"`
	Rollups      []string      `json:"rollups,omitempty"`
	PartitionDDL string        `json:"partitionDDL,omitempty"`
	Mirror       bool          `json:"mirror,omitempty"`
}

// MigrationSchema captures the same registrations used by Migrate.
func (r *Registry) MigrationSchema() MigrationSchema {
	s := MigrationSchema{Version: 1, Service: r.Service, Tables: []migrationRelation{}, Series: []migrationRelation{}}
	for _, d := range r.Tables {
		s.Tables = append(s.Tables, migrationRelation{Name: d.Name, DDL: d.DDL, Columns: slices.Clone(d.Columns), Indexes: slices.Clone(d.Indexes), Mirror: r.aggregateDef(d.Entity) != nil})
	}
	for _, d := range r.Series {
		s.Series = append(s.Series, migrationRelation{Name: d.Table, DDL: d.DDL, Columns: slices.Clone(d.Columns), Time: d.Time, RetainDays: d.RetainDays, PartitionDDL: d.PartitionDDL, CompressDays: d.CompressDays, Rollups: slices.Clone(d.Rollups)})
	}
	return s
}

// MigrationPlan summarizes differences in the inspected catalog snapshot.
// Current means the documented checks matched, never that running Migrate is safe.
type MigrationPlan struct {
	Service     string            `json:"service"`
	Engine      string            `json:"engine"`
	Status      string            `json:"status"` // current, pending or review
	Changes     []MigrationChange `json:"changes"`
	Limitations []string          `json:"limitations"`
}

// MigrationChange is an observation, not an executable SQL statement.
type MigrationChange struct {
	Object string `json:"object"`
	Action string `json:"action"`
	Detail string `json:"detail"`
}

// MigrationPlan compares this registered service with the live database.
func (c *Client) MigrationPlan(ctx context.Context) (MigrationPlan, error) {
	// openSQLite treats a plain configured path as part of a file URI.
	// Refuse ambiguous URI options rather than opening a different file.
	if c.pool == nil && !strings.HasPrefix(c.sqlitePath, "file:") && (c.sqlitePath == ":memory:" || strings.ContainsAny(c.sqlitePath, "?#%")) {
		return MigrationPlan{}, fmt.Errorf("loom: inspecting this SQLite client requires an unambiguous file-backed path")
	}
	plan, err := c.inspectSchema(ctx)
	if err != nil {
		return plan, err
	}
	for _, ss := range sortedSeries(c.series) {
		if keep, ok := c.seriesRetention[ss.def.Name]; ok {
			plan.Limitations = append(plan.Limitations, fmt.Sprintf("%s: Config.SeriesRetention removes rows older than %s; affected rows unverified", ss.def.Table, keep))
		}
	}
	return plan, nil
}

func (c *Client) inspectSchema(ctx context.Context) (MigrationPlan, error) {
	if c.stepped { // it has no connections but its own storage's, which its Close waits for
		tx, err := c.beginHistory(ctx)
		if err != nil {
			return MigrationPlan{}, err
		}
		defer tx.Rollback(ctx)
		if c.pool == nil {
			return c.reg.MigrationSchema().inspectSnapshot(ctx, tx, false, true, c.sqliteListIndexes)
		}
		return c.reg.MigrationSchema().inspectPostgres(ctx, tx, c.sqliteListIndexes)
	}
	return c.reg.MigrationSchema().Plan(ctx, c.pool, c.sqlitePath, c.sqliteListIndexes)
}

// Plan inspects one existing database. Supply exactly one PostgreSQL pool or SQLite
// file path. listIndexes mirrors Config.SQLiteListIndexes. No registry SQL is executed.
func (s MigrationSchema) Plan(ctx context.Context, pool *pgxpool.Pool, sqlitePath string, listIndexes bool) (MigrationPlan, error) {
	if s.Version != 1 || s.Service == "" || s.Tables == nil || s.Series == nil {
		return MigrationPlan{}, fmt.Errorf("loom: incomplete or unsupported migration schema")
	}
	if (pool == nil) == (sqlitePath == "") {
		return MigrationPlan{}, fmt.Errorf("loom: specify exactly one database")
	}
	return s.inspect(ctx, pool, sqlitePath, listIndexes)
}

func (p *MigrationPlan) change(object, action, detail string) {
	p.Changes = append(p.Changes, MigrationChange{object, action, detail})
	if action == "review" {
		p.Status = "review"
	} else if p.Status == "current" {
		p.Status = "pending"
	}
}

func (s MigrationSchema) expected(timescale, sqlite, listIndexes bool) (migrationModel, MigrationPlan, error) {
	p := MigrationPlan{Service: s.Service, Engine: "postgres", Status: "current", Changes: []MigrationChange{}, Limitations: []string{
		"Catalog checks only. Other constraints, triggers, permissions, data compatibility, floor seeding, locking and migration cost are unverified.",
	}}
	core := postgres.DDL + dedupDDL + shredEpochDDL + pgArchiveDDL
	if sqlite {
		p.Engine = "sqlite"
		core = sqlitedialect.DDL + sqlitedialect.SnapshotShapeColumnDDL + sqlitedialect.SnapshotShapeVersionColumnDDL + sqlitedialect.KeyMintedAfterColumnDDL +
			sqlitedialect.LoopWorkerColumnDDL + sqlitedialect.LoopWorkerUntilColumnDDL +
			sqlitedialect.LoopWakeColumnDDL + sqlitedialect.LoopEventColumnDDL + sqlitedialect.LoopOutsideColumnDDL +
			sqlitedialect.LoopEventObservedColumnDDL + sqlitedialect.LoopOutsideObservedColumnDDL +
			sqlitedialect.LoopFailureColumnDDL + sqlitedialect.LoopRetryAtColumnDDL + sqlitedialect.LoopContentionColumnDDL +
			sqlitedialect.DedupEventColumnDDL + sqlitedialect.DedupDismissedColumnDDL +
			sqlitedialect.DeadLetterClaimColumnDDL + sqlitedialect.DeadLetterRedrivingColumnDDL + sqlitedialect.DeadLetterRetryKeyColumnDDL +
			sqlitedialect.DeadLetterFailureColumnDDL + sqlitedialect.AgentOfferAttemptsColumnDDL +
			sqlitedialect.AgentOfferUncertainColumnDDL + sqlitedialect.AgentOfferFailureColumnDDL + sqlitedialect.AgentOfferRetryAtColumnDDL +
			sqlitedialect.AgentTimingColumnDDL +
			sqlitedialect.LoopVersionColumnDDL + sqlitedialect.LoopHoldColumnDDL + sqlitedialect.LoopHeldIndexDDL +
			sqlitedialect.PlanVersionColumnDDL + sqlitedialect.PlanAdvancedByColumnDDL + sqlitedialect.RunAdvancedByColumnDDL + sqlitedialect.RunPolicyColumnDDL +
			sqlitedialect.EffectProviderKeyDDL + sqlitedialect.EffectIntentDDL + sqlitedialect.EffectSubmitUntilDDL + sqlitedialect.EffectVersionColumnDDL + sqlitedialect.EffectEndedColumnDDL +
			sqlitedialect.ResourceErrorDetailColumnDDL + sqlitedialect.ResourceArchiveErrorDetailColumnDDL +
			sqlitedialect.ResourceTrustedDriversColumnDDL +
			sqlitedialect.TimerClaimedByDDL + sqlitedialect.TimerClaimedUntilDDL + sqlitedialect.TimerClaimedDueDDL +
			sqlitedialect.BatchClaimedByDDL + sqlitedialect.BatchClaimedByAtDDL +
			sqlitedialect.EffectSubmitWorkerDDL + sqlitedialect.EffectSubmitWorkerUntilDDL +
			sqlitedialect.CheckpointStepTraceDDL + sqlitedialect.CheckpointStepSeqDDL + sqlitedialect.EffectTraceDDL + sqlitedialect.DeadLetterTraceDDL +
			sqlitedialect.ApprovalCommandDDL + sqlitedialect.ApprovalTransportsDDL + sqlitedialect.ApprovalNoGatewayDDL + sqlitedialect.ApprovalEvidenceDDL +
			sqlitedialect.SettingImportedAtDDL + sqlitedialect.SettingImportedByDDL +
			dedupDDL + shredEpochDDL + sqliteArchiveTableDDL + sqliteArchiveColumnDDL + ";"
		if listIndexes {
			core += sqlitedialect.ListIndexDDL
		}
	}
	expected := newMigrationModel()
	if err := expected.readDDL(core); err != nil {
		return migrationModel{}, MigrationPlan{}, err
	}
	for _, rel := range s.Tables {
		source := rel.DDL
		if sqlite {
			source = sqliteTableDDL(&TableDef{Name: rel.Name, Columns: rel.Columns})
		}
		table, err := expected.register(rel, source, sqlite, true)
		if err != nil {
			return migrationModel{}, MigrationPlan{}, err
		}
		if rel.Mirror {
			table.createDetail = "create aggregate mirror; Migrate may backfill from history"
			if err := table.column(mirrorVersionColumn+" bigint", true); err != nil {
				return migrationModel{}, MigrationPlan{}, err
			}
		}
		for _, idx := range rel.Indexes {
			source := idx.DDL
			if sqlite {
				source = reIndexNulls.ReplaceAllString(source, "")
			}
			if err := expected.index(source, idx.Name, rel.Name); err != nil {
				return migrationModel{}, MigrationPlan{}, err
			}
		}
	}
	for _, rel := range s.Series {
		table, err := expected.register(rel, rel.DDL, sqlite, false)
		if err != nil {
			return migrationModel{}, MigrationPlan{}, err
		}
		if _, ok := table.cols[rel.Time]; !ok || !identPattern.MatchString(rel.Time) {
			return migrationModel{}, MigrationPlan{}, fmt.Errorf("invalid series time column for %s", rel.Name)
		}
		if !sqlite && timescale {
			p.Limitations = append(p.Limitations, rel.Name+": TimescaleDB hypertable conversion and retention policies unverified")
			if rel.CompressDays > 0 || len(rel.Rollups) > 0 {
				p.Limitations = append(p.Limitations, rel.Name+": compression and continuous aggregates unverified")
			}
			continue
		}
		suffix, method := "_time", ""
		if !sqlite {
			suffix, method = "_brin", " USING brin"
		}
		name := rel.Name + suffix
		err = expected.index(fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s%s (%s)", name, rel.Name, method, quoteIdent(rel.Time)), name, rel.Name)
		if err != nil {
			return migrationModel{}, MigrationPlan{}, err
		}
		if rel.RetainDays > 0 {
			table.partitioned = !sqlite && rel.PartitionDDL != ""
			if table.partitioned {
				base := strings.TrimSuffix(strings.TrimSpace(rel.DDL), ";")
				want := base + " PARTITION BY RANGE (" + quoteIdent(rel.Time) + ")"
				if indexTokens(strings.TrimSuffix(strings.TrimSpace(rel.PartitionDDL), ";")) != indexTokens(want) {
					return migrationModel{}, MigrationPlan{}, fmt.Errorf("unsupported partition declaration for %s", rel.Name)
				}
			}
			table.partitionKey = "RANGE (" + quoteIdent(rel.Time) + ")"
			p.Limitations = append(p.Limitations, rel.Name+": retention may remove data; partition bounds, maintenance functions and affected rows unverified")
		}
	}
	return expected, p, nil
}

func (expected migrationModel) compare(p MigrationPlan, cat migrationCatalog, sqlite bool) MigrationPlan {
	for _, name := range slices.Sorted(maps.Keys(expected.tables)) {
		if !sqlite && len(name) > 63 {
			p.change(name, "review", "table name exceeds PostgreSQL identifier limit")
			continue
		}
		t := expected.tables[name]
		live, ok := cat.objects[name]
		if !ok {
			p.change(name, "create_table", t.createDetail)
			continue
		}
		if live.kind != "table" || t.partitioned != live.partitioned {
			p.change(name, "review", "relation kind or partitioning differs")
			continue
		}
		if t.partitioned && indexTokens(t.partitionKey) != indexTokens(live.partitionKey) {
			p.change(name, "review", "partition key differs: expected "+t.partitionKey)
		}
		if t.streamKey != "" && !live.streamUnique {
			p.change(name, "review", "missing or incompatible event stream uniqueness constraint")
		}
		if t.primary != live.primary {
			p.change(name, "review", "primary key differs: expected ("+t.primary+"), found ("+live.primary+")")
		}
		for _, col := range slices.Sorted(maps.Keys(t.cols)) {
			want := t.cols[col]
			if !sqlite && len(col) > 63 {
				p.change(name+"."+col, "review", "column name exceeds PostgreSQL identifier limit")
				continue
			}
			got, exists := live.cols[col]
			object := name + "." + col
			if !exists {
				if want.add {
					p.change(object, "add_column", "missing "+want.typ+" column")
				} else {
					p.change(object, "review", "missing column without a matching additive migration")
				}
				continue
			}
			typ := want.typ
			if !sqlite {
				typ = pgTypeName(typ)
				if typ == "int" {
					typ = "integer"
				}
			}
			if !sqlite && slices.Contains(strings.Split(t.primary, ","), col) {
				want.required = true
			}
			if !defaultMatches(want, got.defaultSQL, sqlite) {
				p.change(object, "review", "column default differs")
			}
			if (got.typ != typ && (want.alt == "" || got.typ != want.alt)) || got.required != want.required || got.special || got.identity != want.identity {
				p.change(object, "review", fmt.Sprintf("expected %s (not null %t), catalog reports %s (not null %t); check column definition", typ, want.required, got.typ, got.required))
			}
		}
		for _, col := range slices.Sorted(maps.Keys(live.cols)) {
			if _, ok := t.cols[col]; !ok {
				p.change(name+"."+col, "review", "extra column; Migrate does not remove it")
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(expected.indexes)) {
		if !sqlite && len(name) > 63 {
			p.change(name, "review", "index name exceeds PostgreSQL identifier limit; check truncated name for collisions")
			continue
		}
		idx := expected.indexes[name]
		live, ok := cat.objects[name]
		if !ok {
			p.change(name, "create_index", "index on "+idx.table)
			continue
		}
		if live.kind != "index" || live.owner != idx.table || !live.valid || !indexMatches(idx, live, sqlite) {
			p.change(name, "review", "index owner, definition or validity differs; expected index on "+idx.table)
		}
	}
	for _, name := range retiredIndexes {
		if _, ok := cat.objects[name]; ok {
			p.change(name, "review", "reserved retired index name; Migrate attempts to drop it")
		}
	}
	slices.Sort(p.Limitations)
	return p
}

func defaultMatches(want migrationColumn, live string, sqlite bool) bool {
	expected := want.defaultSQL
	if expected == "(now())" {
		expected = "now()"
	}
	if sqlite {
		return live == expected || (live == "(now())" && expected == "now()")
	}
	if strings.HasPrefix(expected, "'") {
		expected += "::" + want.typ
	}
	return live == expected
}
