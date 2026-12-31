package gen_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

func ordersSchema(t *testing.T) []byte {
	t.Helper()
	src, err := os.ReadFile("../internal/e2e/orders/schema/orders.loom")
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func TestOpenAPI(t *testing.T) {
	s, err := sdl.Parse(string(ordersSchema(t)))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := gen.OpenAPI(s)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths      map[string]any `json:"paths"`
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/commands/PlaceOrder", "/entities/OrderSummary", "/entities/OrderSummary/{id}", "/aggregates/Order/{id}", "/uploads", "/files", "/series/SkuPrice", "/series/SkuPrice/buckets"} {
		if doc.Paths[path] == nil {
			t.Errorf("missing path %s", path)
		}
	}
	for _, s := range []string{"Order", "OrderSummary", "OrderItem", "PlaceOrderCommand", "FileRef", "Upload", "SkuPrice", "SeriesBucket"} {
		if doc.Components.Schemas[s] == nil {
			t.Errorf("missing component schema %s", s)
		}
	}
	// file fields render as FileRef refs
	if !strings.Contains(string(raw), `"contract": {
          "$ref": "#/components/schemas/FileRef"`) && !strings.Contains(string(raw), `"$ref": "#/components/schemas/FileRef"`) {
		t.Errorf("file field did not ref FileRef")
	}
}

func TestGraphQL(t *testing.T) {
	s, err := sdl.Parse(string(ordersSchema(t)))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := gen.GraphQL(s)
	if err != nil {
		t.Fatal(err)
	}
	out := string(raw)
	for _, want := range []string{
		"type Order {",
		"type OrderSummary {",
		"input PlaceOrderInput {",
		"aggregateId: UUID!",
		"placeOrder(input: PlaceOrderInput!): DispatchResult!",
		"orderSummarys(namespace: Namespace!, where: [FilterInput!]",
		"orderSummaryChanged(namespace: Namespace!, id: UUID!): OrderSummary\n", // null while it does not exist
		"orderSummarysChanged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int, after: String): [OrderSummary!]!",
		"orderSummarysPaged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int): OrderSummaryLivePage!",
		"type OrderSummaryLivePage {\n  page: Int!\n  rows: [OrderSummary!]!\n  more: Boolean!\n}",
		"orderSummarysDelta(namespace: Namespace!, where: [FilterInput!], limit: Int): OrderSummaryLiveDelta!",
		"type OrderSummaryLiveDelta {\n  changes: [OrderSummaryLiveChange!]!\n  more: Boolean!\n}",
		"type OrderSummaryLiveChange {\n  change: LiveChangeKind!\n  namespace: Namespace!\n  id: UUID!\n  row: OrderSummary\n}",
		"enum LiveChangeKind {\n  ADDED\n  CHANGED\n  REMOVED\n}",
		"items: [OrderItemInput!]!",
		"customerId: UUID!",
		"scalar Long",
		"totalCents: Long", // schema int is int64: money rides Long, not Int
		"priceCents: Long!",
		"type FileRef {",
		"downloadUrl: String!",
		"input FileRefInput {",
		"type UploadSession {",
		"protocol: String!",
		"contract: FileRefInput!",
		"createContractUpload(input: CreateContractUploadInput!): UploadSession!",
		"directive @role(anyOf: [String!]!) on FIELD_DEFINITION",
		`shipOrder(input: ShipOrderInput!): DispatchResult! @role(anyOf: ["owner", "shipper"])`,
		"cancelOrder(input: CancelOrderInput!): DispatchResult!\n", // ungated: no directive
		// series: nullable row type, required-marked input, range +
		// bucket queries, append + retract mutations, shared shapes
		"type SkuPrice {",
		"input SkuPriceInput {",
		"observedAt: Time!",
		"enum SeriesBucketInterval {",
		"type SeriesBucket {",
		"type SeriesAppendResult {",
		"type SeriesRetractResult {",
		"skuPrices(namespace: Namespace!, where: [FilterInput!], since: Time, until: Time, order: String, limit: Int, offset: Int): [SkuPrice!]!",
		"skuPriceBuckets(namespace: Namespace!, value: String!, bucket: SeriesBucketInterval!, by: [String!], percentiles: [Float!], where: [FilterInput!], since: Time, until: Time, limit: Int): [SeriesBucket!]!",
		"appendSkuPrices(namespace: Namespace!, rows: [SkuPriceInput!]!): SeriesAppendResult!",
		"retractSkuPrices(namespace: Namespace!, rows: [SkuPriceInput!]!): SeriesRetractResult!",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestFoldersLayout(t *testing.T) {
	s, err := sdl.Parse(string(ordersSchema(t)))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	res, err := gen.Generate(s, gen.Config{Dir: dir, Package: "orders", Module: "example.com/orders", Layout: "folders"})
	if err != nil {
		t.Fatal(err)
	}
	// stubs land in per-kind packages, registry at the root
	for _, want := range []string{
		"aggregates/order.go",
		"policies/scheduleautocancel.go",
		"processes/shiponpayment.go",
		"projections/customerspend.go", // @fold projections get stubs
		"registry.go",
	} {
		found := false
		for _, w := range res.Written {
			if strings.HasSuffix(w, want) {
				found = true
			}
		}
		if !found {
			t.Fatalf("missing %s in %v", want, res.Written)
		}
	}
	stub, err := os.ReadFile(dir + "/aggregates/order.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(stub), "package aggregates") {
		t.Fatalf("stub package: %s", stub)
	}
	reg, err := os.ReadFile(dir + "/registry.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"package orders", `"example.com/orders/aggregates"`, "&aggregates.Order{}", "&processes.ShipOnPayment{}", "&policies.ScheduleAutoCancel{}", "&projections.CustomerSpend{}"} {
		if !strings.Contains(string(reg), want) {
			t.Fatalf("registry missing %q:\n%s", want, reg)
		}
	}
}

// TestIdempotentEffect proves `@idempotent` on an effect reaches the
// generated ReactorDef, where Once consults it before declaring doubt.
func TestIdempotentEffect(t *testing.T) {
	s, err := sdl.Parse(`
service s
aggregate A {
  state { x: string }
  command C -> E
  event E { x: string }
}
process p {
  on E -> C
  effect notify @idempotent
  effect charge
}
`)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	res, err := gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s"})
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, w := range res.Written {
		raw, err := os.ReadFile(w)
		if err != nil {
			t.Fatal(err)
		}
		all.Write(raw)
	}
	// gofmt aligns the values, so compare with spaces squeezed out
	flat := strings.Join(strings.Fields(all.String()), "")
	for _, want := range []string{`Effects:[]string{"charge","notify"}`, `IdempotentEffects:[]string{"notify"}`} {
		if !strings.Contains(flat, want) {
			t.Fatalf("generated code missing %q", want)
		}
	}
}

// TestRetryPolicy proves `@retry(max, min..max)` reaches the generated
// ReactorDef as a loom.RetryPolicy, and an undeclared process gets none.
func TestRetryPolicy(t *testing.T) {
	s, err := sdl.Parse(`
service s
aggregate A {
  state { x: string }
  command C -> E
  event E { x: string }
}
process p @retry(20, 5s..5m) {
  on E -> C
}
process q {
  on E -> C
}
`)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	res, err := gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s"})
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, w := range res.Written {
		raw, err := os.ReadFile(w)
		if err != nil {
			t.Fatal(err)
		}
		all.Write(raw)
	}
	flat := strings.Join(strings.Fields(all.String()), "")
	want := `Retry:&loom.RetryPolicy{Max:20,Min:5000000000,MaxBackoff:300000000000}`
	if n := strings.Count(flat, want); n != 1 {
		t.Fatalf("generated code has %q %d times, want once", want, n)
	}
}

// TestTypeDefsCarryRequired proves a schema type's required list reaches
// the registry as a loom.TypeDef, so the gateway serves a nested input's
// optional list nullable — the SDL already says so, and the runtime must
// agree with it.
func TestTypeDefsCarryRequired(t *testing.T) {
	s, err := sdl.Parse(`
service s
type Account { id: string! }
type Scaling {
  accounts: [Account]?
  tiers: [string]!
  zones: [string]?!
}
aggregate A {
  state { x: string }
  command C { scaling: Scaling? } -> E
  event E { x: string }
}
`)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	res, err := gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s"})
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, w := range res.Written {
		raw, err := os.ReadFile(w)
		if err != nil {
			t.Fatal(err)
		}
		all.Write(raw)
	}
	flat := strings.Join(strings.Fields(all.String()), "")
	for _, want := range []string{
		`Types:[]*loom.TypeDef{`,
		`{Name:"Account",Required:[]string{"id"}},`,
		`{Name:"Scaling",Required:[]string{"tiers"}},`,
	} {
		if !strings.Contains(flat, want) {
			t.Errorf("generated registry missing %q", want)
		}
	}

	raw, err := gen.GraphQL(s)
	if err != nil {
		t.Fatal(err)
	}
	sdlOut := string(raw)
	start := strings.Index(sdlOut, "input ScalingInput {")
	if start < 0 {
		t.Fatalf("no input ScalingInput in:\n%s", sdlOut)
	}
	block := sdlOut[start : start+strings.Index(sdlOut[start:], "}")]
	// The optional list is nullable (no `!` after the list) and the
	// required list is NON_NULL. Elements are non-null in both, as for
	// every loom list: the schema has no nullable-element form.
	fieldLine := func(name string) string {
		for _, l := range strings.Split(block, "\n") {
			if l = strings.TrimSpace(l); strings.HasPrefix(l, name+":") {
				return l
			}
		}
		t.Fatalf("ScalingInput has no %s in:\n%s", name, block)
		return ""
	}
	if got := fieldLine("accounts"); !strings.HasPrefix(got, "accounts: [AccountInput") || strings.HasSuffix(got, "]!") {
		t.Errorf("optional list: got %q, want accounts: [AccountInput…] with no `!` on the list", got)
	}
	if got := fieldLine("tiers"); got != "tiers: [String!]!" {
		t.Errorf("required list: got %q, want tiers: [String!]!", got)
	}
	// present but nullable: neither the SDL nor the registry calls it NonNull
	if got := fieldLine("zones"); got != "zones: [String!]" {
		t.Errorf("required nullable list: got %q, want zones: [String!]", got)
	}
}

// TestEmitTableIndexes proves a @table entity's declared indexes
// (schema.Entity.Indexes) reach both the generated registry, as
// loom.TableIndex entries on its TableDef, and loomgen/tables_gen.sql, as
// CREATE INDEX CONCURRENTLY statements after the table's own CREATE TABLE
// — in declared order, and byte-identical across two renders (ADR 0008).
func TestEmitTableIndexes(t *testing.T) {
	src := `
service s

entity WorkItem @table {
  org_id: uuid
  status: string
  index (service, namespace, org_id, updated_at desc nulls last)
  index (status)
}
`
	s, err := sdl.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	cfg := gen.Config{Package: "s", Module: "example.com/s"}

	// a third index — the default paging index every @table entity gets
	// whether or not it declares one itself (service, namespace,
	// updated_at desc nulls last, id desc) — rides along after the two
	// declared here, since neither names that exact shape.
	wantRegistry := `Indexes:[]loom.TableIndex{` +
		`{Name:"idx_work_item_service_namespace_org_id_updated_at",DDL:` + "`" +
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_service_namespace_org_id_updated_at ON loom_t_s_work_item ("service", "namespace", "org_id", "updated_at" DESC NULLS LAST);` + "`" + `},` +
		`{Name:"idx_work_item_status",DDL:` + "`" +
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_status ON loom_t_s_work_item ("status");` + "`" + `},` +
		`{Name:"idx_work_item_service_namespace_updated_at_id",DDL:` + "`" +
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_service_namespace_updated_at_id ON loom_t_s_work_item ("service", "namespace", "updated_at" DESC NULLS LAST, "id" DESC);` + "`" + `},` +
		`},`
	wantSQL1 := `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_service_namespace_org_id_updated_at ON loom_t_s_work_item ("service", "namespace", "org_id", "updated_at" DESC NULLS LAST);`
	wantSQL2 := `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_status ON loom_t_s_work_item ("status");`
	wantRegistry = strings.Join(strings.Fields(wantRegistry), "")

	var renders [][]byte
	for i := 0; i < 2; i++ {
		dir := t.TempDir()
		cfg.Dir = dir
		res, err := gen.Generate(s, cfg)
		if err != nil {
			t.Fatal(err)
		}
		var all strings.Builder
		for _, w := range res.Written {
			raw, err := os.ReadFile(w)
			if err != nil {
				t.Fatal(err)
			}
			all.Write(raw)
		}
		renders = append(renders, []byte(all.String()))

		// the entity's TableDef is registered by the file that holds the
		// entity
		registry, err := os.ReadFile(filepath.Join(dir, "loomgen", "models_gen.go"))
		if err != nil {
			t.Fatal(err)
		}
		flat := strings.Join(strings.Fields(string(registry)), "")
		if !strings.Contains(flat, wantRegistry) {
			t.Fatalf("render %d: registry missing %q, got:\n%s", i, wantRegistry, flat)
		}

		sql, err := os.ReadFile(filepath.Join(dir, "loomgen", "tables_gen.sql"))
		if err != nil {
			t.Fatal(err)
		}
		tableAt := strings.Index(string(sql), "CREATE TABLE IF NOT EXISTS loom_t_s_work_item")
		idx1At := strings.Index(string(sql), wantSQL1)
		idx2At := strings.Index(string(sql), wantSQL2)
		if tableAt < 0 || idx1At < 0 || idx2At < 0 {
			t.Fatalf("render %d: tables_gen.sql missing table or index DDL, got:\n%s", i, sql)
		}
		if !(tableAt < idx1At && idx1At < idx2At) {
			t.Fatalf("render %d: want table then index 1 then index 2 (declared order), got positions %d, %d, %d", i, tableAt, idx1At, idx2At)
		}
	}
	if string(renders[0]) != string(renders[1]) {
		t.Fatal("rendering twice produced different bytes")
	}
}

// TestEmitQueryIndexPrefixesServiceNamespace proves a `query (...)` line
// on a @table entity renders tables_gen.sql's CREATE INDEX with
// service, namespace named ahead of the author's own filter and order
// columns — `query` prepends them automatically (amended 2026-12-01 to
// ADR 0011) — and that the same entity still carries the default paging
// index (service, namespace, updated_at desc nulls last, id desc) every
// @table entity gets, distinct from the query's own index since this one
// also filters on status.
func TestEmitQueryIndexPrefixesServiceNamespace(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		wantDDL    string
		defaultDDL string
	}{
		{
			name:       "status and updated_at",
			query:      "query (status, updated_at)",
			wantDDL:    `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_service_namespace_status_updated_at_id ON loom_t_s_work_item ("service", "namespace", "status", "updated_at", "id");`,
			defaultDDL: `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_service_namespace_updated_at_id ON loom_t_s_work_item ("service", "namespace", "updated_at" DESC NULLS LAST, "id" DESC);`,
		},
		{
			name:       "status and updated_at desc nulls last",
			query:      "query (status, updated_at desc nulls last)",
			wantDDL:    `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_service_namespace_status_updated_at_id ON loom_t_s_work_item ("service", "namespace", "status", "updated_at" DESC NULLS LAST, "id" DESC);`,
			defaultDDL: `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_work_item_service_namespace_updated_at_id ON loom_t_s_work_item ("service", "namespace", "updated_at" DESC NULLS LAST, "id" DESC);`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := `
service s

entity WorkItem @table {
  status: string
  ` + tt.query + `
}
`
			s, err := sdl.Parse(src)
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s"}); err != nil {
				t.Fatal(err)
			}
			sql, err := os.ReadFile(filepath.Join(dir, "loomgen", "tables_gen.sql"))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(sql), tt.wantDDL) {
				t.Fatalf("tables_gen.sql missing the query's index %q, got:\n%s", tt.wantDDL, sql)
			}
			if !strings.Contains(string(sql), tt.defaultDDL) {
				t.Fatalf("tables_gen.sql missing the default paging index %q, got:\n%s", tt.defaultDDL, sql)
			}
		})
	}
}

// TestEmitSupersededIndexComment proves orders.loom's declared
// `query (status, updated_at desc nulls last)` line, which the
// service/namespace auto-prefix (ADR 0011, amended 2026-12-01) renamed
// from idx_order_summary_status_updated_at_id to
// idx_order_summary_service_namespace_status_updated_at_id, renders a
// tables_gen.sql comment naming the old index as superseded by the new
// one — Migrate never drops an index it doesn't declare, so a database
// migrated before the amendment still carries the old name, and this
// comment is how a reviewer learns it is safe to drop by hand.
func TestEmitSupersededIndexComment(t *testing.T) {
	s, err := sdl.Parse(string(ordersSchema(t)))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "orders", Module: "example.com/orders"}); err != nil {
		t.Fatal(err)
	}
	sql, err := os.ReadFile(filepath.Join(dir, "loomgen", "tables_gen.sql"))
	if err != nil {
		t.Fatal(err)
	}
	const wantComment = "idx_order_summary_status_updated_at_id is superseded by idx_order_summary_service_namespace_status_updated_at_id"
	if !strings.Contains(string(sql), wantComment) {
		t.Fatalf("tables_gen.sql missing superseded-index comment %q, got:\n%s", wantComment, sql)
	}
}
