package loom

import (
	"strings"
	"testing"

	"github.com/go-apis/loom/internal/postgres"
)

func TestRoadmapMigrationPostgresIndexDefinitions(t *testing.T) {
	// PostgreSQL expands IN to ANY and elides explicit default null ordering.
	// Check literal values, direction and uniqueness against independent catalog strings.
	owner := "loom_batch_items"
	idx := migrationIndex{table: owner, method: "btree", body: "(service, batch_id, seq) WHERE status IN ('pending','working')"}
	live := catalogObject{definition: "CREATE INDEX test ON public.loom_batch_items USING btree (service, batch_id, seq) WHERE (status = ANY (ARRAY['pending'::text, 'working'::text]))"}
	if !indexMatches(idx, live, false) {
		t.Fatal("equivalent partial index needs review")
	}
	idx.body = "(service, batch_id, seq) WHERE status IN ('PENDING','working')"
	if indexMatches(idx, live, false) {
		t.Fatal("accepted a different predicate")
	}
	idx.body = `("service" ASC NULLS LAST, "seq" DESC NULLS LAST)`
	live.definition = "CREATE INDEX test ON public.loom_batch_items USING btree (service, seq DESC NULLS LAST)"
	if !indexMatches(idx, live, false) {
		t.Fatal("equivalent sort order needs review")
	}
	for _, ddl := range []string{"CREATE UNIQUE INDEX test ON public.loom_batch_items USING btree (service, seq DESC NULLS LAST)", "CREATE INDEX test ON public.loom_batch_items USING btree (service, seq DESC)", "CREATE INDEX test ON public.loom_batch_items USING btree (seq DESC NULLS LAST, service)"} {
		live.definition = ddl
		if indexMatches(idx, live, false) {
			t.Fatalf("accepted incompatible index: %s", ddl)
		}
	}
}

func TestMigrationResourceDueIndexes(t *testing.T) {
	// The keys of the due queries' indexes hold an expression, which no
	// registered index may.
	pg := newMigrationModel()
	if err := pg.readDDL(postgres.DDL); err != nil {
		t.Fatal(err)
	}
	const keys = "CREATE INDEX x ON public.loom_resources USING btree (installation, service, COALESCE(retry_at, opened_at), seq) WHERE "
	const release = keys + "((desired = 'release'::text) AND (status <> 'released'::text))"
	for name, ddl := range map[string]string{
		"loom_resources_launch":  keys + "((desired = 'hold'::text) AND (status = 'requested'::text) AND (NOT uncertain_start))",
		"loom_resources_observe": keys + "((desired = 'hold'::text) AND (uncertain_start OR (status = ANY (ARRAY['starting'::text, 'running'::text, 'unknown'::text]))))",
		"loom_resources_release": release,
	} {
		if !indexMatches(pg.indexes[name], catalogObject{definition: ddl}, false) {
			t.Errorf("%s needs review: %s", name, ddl)
		}
	}
	for _, ddl := range []string{
		strings.Replace(release, "COALESCE(retry_at, opened_at)", "retry_at", 1),
		strings.Replace(release, "COALESCE(retry_at, opened_at)", "COALESCE(opened_at, retry_at)", 1),
		strings.Replace(release, " AND (status <> 'released'::text)", "", 1),
	} {
		if indexMatches(pg.indexes["loom_resources_release"], catalogObject{definition: ddl}, false) {
			t.Errorf("accepted a different index: %s", ddl)
		}
	}
	if err := pg.index("CREATE INDEX IF NOT EXISTS mine ON loom_resources (service, "+resourceDueKey+")", "mine", "loom_resources"); err == nil {
		t.Error("accepted a registered index on an expression")
	}
}

func TestMigrationTimerLaneIndex(t *testing.T) {
	pg := newMigrationModel()
	if err := pg.readDDL(postgres.DDL); err != nil {
		t.Fatal(err)
	}
	const lane = "CREATE INDEX loom_timers_lane ON public.loom_timers USING btree (hashtextextended(((((service || ' '::text) || " +
		"COALESCE((command ->> 'aggregate_id'::text), ((command -> 'event'::text) ->> 'aggregate_id'::text), ''::text)) || ' '::text) || " +
		"COALESCE((command ->> 'namespace'::text), ((command -> 'event'::text) ->> 'namespace'::text), namespace)), (0)::bigint), " +
		"COALESCE((meta ->> 'claimed_until'::text), 'waits'::text), fire_at, \"left\"(key, 100), hashtextextended(key, (0)::bigint))"
	if !indexMatches(pg.indexes["loom_timers_lane"], catalogObject{definition: lane}, false) {
		t.Errorf("needs review: %s", lane)
	}
	for _, ddl := range []string{
		strings.Replace(lane, ", namespace)", ", ''::text)", 1),
		strings.Replace(lane, "'claimed_until'", "'claimed_by'", 1),
		strings.Replace(lane, ", 100)", ", 10)", 1),
		strings.Replace(lane, ", \"left\"(key, 100)", ", key", 1),
		strings.Replace(lane, "(key, (0)", "(key, (1)", 1),
	} {
		if indexMatches(pg.indexes["loom_timers_lane"], catalogObject{definition: ddl}, false) {
			t.Errorf("accepted a different index: %s", ddl)
		}
	}
}

func TestRoadmapMigrationUnsupportedRegistration(t *testing.T) {
	if _, _, err := (&Registry{Service: "audit"}).MigrationSchema().expected(false, false, false); err != nil {
		t.Fatal(err)
	}
	s := (&Registry{Service: "audit", Series: []*SeriesDef{{Name: "Audit", Table: "audit", Time: "at", DDL: "CREATE TABLE IF NOT EXISTS audit (at timestamptz PRIMARY KEY); DROP TABLE loom_events;"}}}).MigrationSchema()
	if _, _, err := s.expected(false, false, false); err == nil {
		t.Fatal("accepted multiple registered statements")
	}
	s.Tables = []migrationRelation{{Name: "one", DDL: "CREATE TABLE IF NOT EXISTS one (id uuid PRIMARY KEY)", Indexes: []TableIndex{{Name: "idx", DDL: "CREATE INDEX IF NOT EXISTS idx ON two (id)"}}}}
	s.Series = nil
	if _, _, err := s.expected(false, false, false); err == nil {
		t.Fatal("accepted registered index on another table")
	}
}
