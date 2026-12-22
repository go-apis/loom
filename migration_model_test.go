package loom

import "testing"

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
