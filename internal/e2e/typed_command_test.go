package e2e_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gen"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/purchases"
	purchasesgen "github.com/go-apis/loom/internal/e2e/purchases/loomgen"
	loommcp "github.com/go-apis/loom/mcp"
	"github.com/go-apis/loom/sdl"
)

// TestProductGapG62 sends typed input to commands and hand-written fields,
// and runs a command the server prepares: values of its own, a companion
// command in the same transaction, and a typed result.
func TestProductGapG62(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := openPurchases(t, store)
		t.Run("FieldArguments", f.fieldArguments)
		t.Run("InvalidInput", f.invalidInput)
		t.Run("MapValues", f.mapValues)
		t.Run("ExactJSON", f.exactJSON)
		t.Run("ServerFields", f.serverFields)
		t.Run("Prepared", f.prepared)
		t.Run("PrepareRefused", f.prepareRefused)
		t.Run("RolledBack", f.rolledBack)
		t.Run("ConflictRetried", f.conflictRetried)
		t.Run("Concurrent", f.concurrent)
		t.Run("Repeated", f.repeated)
		t.Run("Results", f.results)
		t.Run("TransientNotStored", f.transientNotStored)
		t.Run("Planned", f.planned)
		t.Run("Failures", f.failures)
		t.Run("Transports", f.transports)
		t.Run("Declarations", f.declarations)
		t.Run("Schema", f.schema)
	})
}

type purchasesFixture struct {
	cli     *loom.Client
	store   e2e.ResourceStore
	gateway http.Handler
	public  http.Handler
	agent   *sdk.ClientSession
	stock   uuid.UUID

	mu sync.Mutex
	// what ran
	prepares, placings, reservings, quotes int
	quoted                                 map[string]any
	token                                  string // the last claim token told
	// what a case has the server do, for one request
	placing   func() error
	reserving func() error
	prepare   func(*loomgql.Write) error
}

// typedAnswer is a gateway's answer, with every number as it was written.
type typedAnswer struct {
	status int
	raw    string
	data   map[string]any
	errors []map[string]any
}

func (a typedAnswer) code() string {
	if len(a.errors) == 0 {
		return ""
	}
	ext, _ := a.errors[0]["extensions"].(map[string]any)
	code, _ := ext["code"].(string)
	return code
}

func (f *purchasesFixture) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepares, f.placings, f.reservings, f.quotes, f.quoted = 0, 0, 0, 0, nil
	f.placing, f.reserving, f.prepare = nil, nil, nil
}

func (f *purchasesFixture) ran() [4]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return [4]int{f.prepares, f.placings, f.reservings, f.quotes}
}

func openPurchases(t *testing.T, store e2e.ResourceStore) *purchasesFixture {
	t.Helper()
	f := &purchasesFixture{store: store, stock: uuid.New()}
	keys, err := loom.LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	hooks := purchases.Hooks{
		Placing: func(*purchasesgen.PlacePurchase) error {
			f.mu.Lock()
			f.placings++
			do := f.placing
			f.mu.Unlock()
			if do != nil {
				return do()
			}
			return nil
		},
		Reserving: func(*purchasesgen.ReserveStock) error {
			f.mu.Lock()
			f.reservings++
			do := f.reserving
			f.mu.Unlock()
			if do != nil {
				return do()
			}
			return nil
		},
	}
	f.cli, err = loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: purchases.NewRegistry(hooks), Keys: keys, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.cli.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.cli.Start(t.Context(), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f.setStock(t, 100)

	f.gateway, err = loomgql.New(f.config())
	if err != nil {
		t.Fatal(err)
	}
	rest, err := loomgql.REST(f.gateway)
	if err != nil {
		t.Fatal(err)
	}
	agents, err := loommcp.New(loommcp.Config{Gateway: f.gateway, Name: "purchases"})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/graphql", f.gateway)
	mux.Handle("/api/", http.StripPrefix("/api", rest))
	f.public = mux
	srv := httptest.NewServer(agents)
	t.Cleanup(srv.Close)
	f.agent, err = sdk.NewClient(&sdk.Implementation{Name: "test"}, nil).Connect(t.Context(), &sdk.StreamableClientTransport{
		Endpoint: srv.URL, HTTPClient: &http.Client{Transport: bearer{"ann"}}, DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.agent.Close() })
	return f
}

func (f *purchasesFixture) config() loomgql.Config {
	callers := map[string]loomgql.Access{}
	for token, kind := range map[string]string{"admin": "admin", "ann": "buyer", "carl": "courier", "guest": "guest"} {
		callers[token] = loomgql.Access{Namespaces: []string{"acme"}, Mutate: true, Attrs: map[string]string{"kind": kind, "user": token}}
	}
	return loomgql.Config{
		Services: []*loom.Client{f.cli},
		Auth: func(r *http.Request) (loomgql.Access, error) {
			a, ok := callers[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
			if !ok {
				return loomgql.Access{}, errors.New("bad token")
			}
			return a, nil
		},
		Inputs: []any{purchasesgen.Crate{}},
		Fields: []loomgql.Field{{On: "Query", Name: "quote", Returns: "JSON",
			Args: map[string]string{"namespace": "Namespace!", "name": "String", "names": "[String!]", "priority": "Priority", "priorities": "[Priority!]", "line": "PurchaseLineInput",
				"lines": "[PurchaseLineInput!]", "crate": "CrateInput", "purchase": "PlacePurchaseInput", "attrs": "Map", "document": "JSON", "count": "Int"},
			Resolve: func(_ context.Context, args map[string]any) (any, error) {
				f.mu.Lock()
				defer f.mu.Unlock()
				f.quotes++
				f.quoted = maps.Clone(args)
				delete(f.quoted, "namespace")
				return args["document"], nil
			}}},
		Mutations: []loomgql.Mutation{{Command: "PlacePurchase", Prepare: f.prepareAPurchase, Returns: map[string]string{"claimToken": "String", "tips": "[String!]"}},
			{Command: "ReassignPurchase", Prepare: func(_ context.Context, w *loomgql.Write) error {
				w.Command.(*purchasesgen.ReassignPurchase).Buyer = "bea"
				if f.prepare != nil {
					return f.prepare(w)
				}
				return nil
			}}},
	}
}

// prepareAPurchase writes to the store itself. Within the mutation's own
// transaction that would wait for it forever on SQLite, which has one writer.
func (f *purchasesFixture) prepareAPurchase(ctx context.Context, w *loomgql.Write) error {
	f.mu.Lock()
	f.prepares++
	f.token = "claim-" + uuid.NewString()
	token, more := f.token, f.prepare
	f.mu.Unlock()
	cmd := w.Command.(*purchasesgen.PlacePurchase)
	base := loom.CommandBase{AggregateID: uuid.New(), Namespace: "acme"}
	if err := f.cli.Dispatch(ctx, &purchasesgen.SetStock{CommandBase: base, Sku: "looked-up", OnHand: 1}); err != nil {
		return err
	}
	who, ok := loomgql.AccessFrom(ctx)
	if !ok {
		return errors.New("Prepare runs for nobody")
	}
	cmd.PriceCents, cmd.Buyer = 4200, who.Attrs["user"]
	w.Also(&purchasesgen.ReserveStock{CommandBase: loom.CommandBase{AggregateID: f.stock, Namespace: "acme"}, Quantity: 1})
	w.Return("claimToken", token)
	w.Return("tips", []string{"ring twice"})
	if more != nil {
		return more(w)
	}
	return nil
}

func (f *purchasesFixture) setStock(t *testing.T, n int64) {
	t.Helper()
	cmd := &purchasesgen.SetStock{CommandBase: loom.CommandBase{AggregateID: f.stock, Namespace: "acme"}, Sku: "bolt", OnHand: n}
	if err := f.cli.Dispatch(t.Context(), cmd); err != nil {
		t.Fatal(err)
	}
}

func (f *purchasesFixture) onHand(t *testing.T) int64 {
	t.Helper()
	got, err := f.cli.Record(t.Context(), "Stock", "acme", f.stock)
	if err != nil {
		t.Fatal(err)
	}
	return got.(*purchasesgen.Stock).OnHand
}

// stored is a purchase and the version it is at, 0 when there is none.
func (f *purchasesFixture) stored(t *testing.T, id string) (*purchasesgen.Purchase, int) {
	t.Helper()
	got, version, err := f.cli.Load(t.Context(), "Purchase", "acme", uuid.MustParse(id))
	if err != nil {
		t.Fatal(err)
	}
	return got.(*purchasesgen.Purchase), version
}

func (f *purchasesFixture) send(t *testing.T, token, path, body string, headers ...string) typedAnswer {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	f.public.ServeHTTP(w, r)
	out := typedAnswer{status: w.Code, raw: w.Body.String()}
	var res struct {
		Data   map[string]any
		Errors []map[string]any
	}
	dec := json.NewDecoder(strings.NewReader(out.raw))
	dec.UseNumber()
	if err := dec.Decode(&res); err != nil {
		t.Fatalf("%s: %v", out.raw, err)
	}
	out.data, out.errors = res.Data, res.Errors
	return out
}

// ask runs one GraphQL document. vars is its variables as JSON, "" for none.
func (f *purchasesFixture) ask(t *testing.T, token, query, vars string, headers ...string) typedAnswer {
	t.Helper()
	if vars == "" {
		vars = "{}"
	}
	q, _ := json.Marshal(query)
	return f.send(t, token, "/graphql", fmt.Sprintf(`{"query":%s,"variables":%s}`, q, vars), headers...)
}

const place = `mutation($in: PlacePurchaseInput!) { placePurchase(input: $in) { status id version claimToken tips state { title priceCents buyer version } } }`

// place runs placePurchase and answers its result. more is the rest of the
// input as JSON members.
func (f *purchasesFixture) place(t *testing.T, token, id, title, more string, headers ...string) (map[string]any, typedAnswer) {
	t.Helper()
	if more != "" {
		more = "," + more
	}
	res := f.ask(t, token, place, fmt.Sprintf(`{"in":{"aggregateId":%q,"namespace":"acme","title":%q%s}}`, id, title, more), headers...)
	got, _ := res.data["placePurchase"].(map[string]any)
	return got, res
}

func (f *purchasesFixture) mustPlace(t *testing.T, id, title string, headers ...string) map[string]any {
	t.Helper()
	got, res := f.place(t, "ann", id, title, "", headers...)
	if got == nil || len(res.errors) > 0 {
		t.Fatalf("placing %s: %s", title, res.raw)
	}
	return got
}

func num(s string) json.Number { return json.Number(s) }

func (f *purchasesFixture) fieldArguments(t *testing.T) {
	line := map[string]any{"sku": "bolt", "quantity": 2, "priority": "urgent", "ship_to": map[string]any{"street_name": "Dock 4", "door_codes": []any{"11", "12"}}}
	for _, c := range []struct {
		name, typ, literal, variable string
		want                         any
	}{
		{"names", "[String!]", `["a", "b"]`, `["a","b"]`, []any{"a", "b"}},
		{"names", "[String!]", `"a"`, `"a"`, []any{"a"}}, // GraphQL's list of one
		{"priority", "Priority", `urgent`, `"urgent"`, "urgent"},
		{"priorities", "[Priority!]", `[low, urgent]`, `["low","urgent"]`, []any{"low", "urgent"}},
		{"line", "PurchaseLineInput", `{sku: "bolt", quantity: 2, priority: urgent, shipTo: {streetName: "Dock 4", doorCodes: ["11", "12"]}}`,
			`{"sku":"bolt","quantity":2,"priority":"urgent","shipTo":{"streetName":"Dock 4","doorCodes":["11","12"]}}`, line},
		{"lines", "[PurchaseLineInput!]", `[{sku: "bolt", quantity: 2, priority: urgent, shipTo: {streetName: "Dock 4", doorCodes: ["11", "12"]}}]`,
			`[{"sku":"bolt","quantity":2,"priority":"urgent","shipTo":{"streetName":"Dock 4","doorCodes":["11","12"]}}]`, []any{line}},
		{"crate", "CrateInput", `{crateSize: 6, lines: [{sku: "nut", quantity: 1}]}`, `{"crateSize":6,"lines":[{"sku":"nut","quantity":1}]}`,
			map[string]any{"crate_size": 6, "lines": []any{map[string]any{"sku": "nut", "quantity": 1}}}},
	} {
		for how, res := range map[string]func() typedAnswer{
			"literal": func() typedAnswer {
				return f.ask(t, "ann", fmt.Sprintf(`{ quote(namespace: "acme", %s: %s) }`, c.name, c.literal), "")
			},
			"variable": func() typedAnswer {
				return f.ask(t, "ann", fmt.Sprintf(`query($v: %s) { quote(namespace: "acme", %s: $v) }`, c.typ, c.name), `{"v":`+c.variable+`}`)
			},
		} {
			f.reset()
			if got := res(); len(got.errors) > 0 {
				t.Errorf("%s %s: %s", c.typ, how, got.raw)
				continue
			}
			// compared as JSON: an int may be of any Go kind
			got, _ := json.Marshal(f.quoted[c.name])
			want, _ := json.Marshal(c.want)
			if !bytes.Equal(got, want) {
				t.Errorf("%s %s: Resolve was given %s; want %s", c.typ, how, got, want)
			}
		}
	}
	// and it is the shape the generated struct reads
	raw, _ := json.Marshal(f.quoted["crate"])
	var crate purchasesgen.Crate
	if err := json.Unmarshal(raw, &crate); err != nil || crate.CrateSize != 6 || len(crate.Lines) != 1 {
		t.Errorf("crate reads as %+v, %v", crate, err)
	}
	// a REST caller gives them too
	f.reset()
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, `/api/quote?namespace=acme&priorities=low&priorities=urgent&line=%7B%22sku%22%3A%22bolt%22%2C%22quantity%22%3A2%7D`, nil)
	r.Header.Set("Authorization", "Bearer ann")
	f.public.ServeHTTP(w, r)
	if raw, _ := json.Marshal(f.quoted); w.Code != http.StatusOK || string(raw) != `{"line":{"quantity":2,"sku":"bolt"},"priorities":["low","urgent"]}` {
		t.Errorf("over REST: %d %s; Resolve was given %s", w.Code, w.Body, raw)
	}
}

func (f *purchasesFixture) invalidInput(t *testing.T) {
	f.reset()
	id := uuid.NewString()
	before := f.onHand(t)
	for _, c := range []struct{ typ, arg, value string }{
		{"String", "name", `["a"]`}, {"String", "name", `5`}, {"String", "name", `true`}, {"String", "name", `{"a":1}`},
		{"[String!]", "names", `["a",["b"]]`}, {"[String!]", "names", `["a",7]`}, {"[String!]", "names", `["a",null]`},
		{"Int", "count", `"5"`}, {"Int", "count", `1.5`}, {"Int", "count", `[1]`}, {"Int", "count", `2147483648`}, {"Int", "count", `-2147483649`},
		{"Priority", "priority", `"soon"`}, {"[Priority!]", "priorities", `["low","soon"]`},
		{"PurchaseLineInput", "line", `{"sku":["bolt"],"quantity":1}`}, {"PurchaseLineInput", "line", `{"quantity":1}`},
		{"PurchaseLineInput", "line", `{"sku":"bolt","quantity":1,"shipTo":{"streetName":9}}`},
		{"PurchaseLineInput", "line", `{"sku":"bolt","quantity":1,"colour":"red"}`},
		{"Map", "attrs", `[1]`}, {"Map", "attrs", `"text"`},
	} {
		if res := f.ask(t, "ann", fmt.Sprintf(`query($v: %s) { quote(namespace: "acme", %s: $v) }`, c.typ, c.arg), `{"v":`+c.value+`}`); len(res.errors) == 0 {
			t.Errorf("%s took %s: %s", c.typ, c.value, res.raw)
		}
	}
	for _, literal := range []string{`name: ["a"]`, `name: 5`, `name: true`, `name: urgent`, `names: ["a", ["b"]]`, `count: "5"`, `count: 1.5`, `count: 2147483648`, `count: -2147483649`, `count: 9223372036854775808`, `priority: soon`, `priority: "low"`,
		`line: {sku: ["bolt"], quantity: 1}`, `line: {sku: "bolt", quantity: 1, colour: "red"}`, `attrs: "text"`} {
		if res := f.ask(t, "ann", `{ quote(namespace: "acme", `+literal+`) }`, ""); len(res.errors) == 0 {
			t.Errorf("quote took %s: %s", literal, res.raw)
		}
	}
	// a Map within an input object is an object too
	for _, attrs := range []string{`["b"]`, `"text"`, `5`} {
		literal := fmt.Sprintf(`{aggregateId: %q, namespace: "acme", title: "a", attrs: %s}`, id, attrs)
		if res := f.ask(t, "ann", `{ quote(namespace: "acme", purchase: `+literal+`) }`, ""); len(res.errors) == 0 {
			t.Errorf("a purchase took attrs %s: %s", attrs, res.raw)
		}
		variable := fmt.Sprintf(`{"v":{"aggregateId":%q,"namespace":"acme","title":"a","attrs":%s}}`, id, attrs)
		if res := f.ask(t, "ann", `query($v: PlacePurchaseInput) { quote(namespace: "acme", purchase: $v) }`, variable); len(res.errors) == 0 {
			t.Errorf("a purchase took attrs %s in a variable: %s", attrs, res.raw)
		}
	}
	// nor by way of a variable's default
	if res := f.ask(t, "ann", `query($v: Int = 2147483648) { quote(namespace: "acme", count: $v) }`, ""); len(res.errors) == 0 {
		t.Errorf("a variable took a default past 32 bits: %s", res.raw)
	}
	// a generated command, whose own String and nested String take no list
	for _, more := range []string{`"title":["a"]`, `"title":5`, `"title":"a","priority":"soon"`, `"title":"a","lines":[{"sku":["bolt"],"quantity":1}]`, `"title":"a","lines":[{"sku":"bolt","quantity":"many"}]`,
		`"title":"a","attrs":["b"]`, `"title":null`} {
		input := fmt.Sprintf(`{"aggregateId":%q,"namespace":"acme",%s}`, id, more)
		if res := f.ask(t, "ann", place, `{"in":`+input+`}`); len(res.errors) == 0 {
			t.Errorf("placePurchase took %s: %s", more, res.raw)
		}
		if res := f.send(t, "ann", "/api/placePurchase", input); res.status < 400 || res.status >= 500 {
			t.Errorf("REST took %s: %d %s", more, res.status, res.raw)
		}
	}
	f.requiredEnums(t, id)
	if ran := f.ran(); ran != [4]int{} {
		t.Errorf("invalid input reached Prepare, a handler or a resolver: %v", ran)
	}
	if _, version := f.stored(t, id); version != 0 || f.onHand(t) != before {
		t.Error("invalid input was written")
	}
}

// requiredEnums leaves out an enum that a nested type requires. The served
// schema has it nullable, so nothing but the checks tested here refuses it.
func (f *purchasesFixture) requiredEnums(t *testing.T, id string) {
	refused := func(how string, res typedAnswer, path string) {
		t.Helper()
		if len(res.errors) == 0 && res.status < 400 || !strings.Contains(res.raw, path) || !strings.Contains(res.raw, "Handling") {
			t.Errorf("%s: %d %s; want %s refused", how, res.status, res.raw, path)
		}
	}
	// each as a literal and as JSON
	for _, care := range [][2]string{{`{}`, `{}`}, {`{handling: null}`, `{"handling":null}`}, {`{fallback: fragile, marks: [fragile]}`, `{"fallback":"fragile","marks":["fragile"]}`}} {
		line, lineJSON := `{sku: "bolt", quantity: 1, care: `+care[0]+`}`, `{"sku":"bolt","quantity":1,"care":`+care[1]+`}`
		whole, wholeJSON := `{sku: "nut", quantity: 1, care: {handling: fragile}}`, `{"sku":"nut","quantity":1,"care":{"handling":"fragile"}}`
		address, addressJSON := fmt.Sprintf(`aggregateId: %q, namespace: "acme", title: "a"`, id), fmt.Sprintf(`"aggregateId":%q,"namespace":"acme","title":"a"`, id)
		for _, c := range []struct{ typ, arg, literal, variable string }{
			{"PurchaseLineInput", "line", line, lineJSON},
			{"[PurchaseLineInput!]", "lines", `[` + whole + `, ` + line + `]`, `[` + wholeJSON + `,` + lineJSON + `]`},
			{"CrateInput", "crate", `{crateSize: 1, lines: [` + line + `]}`, `{"crateSize":1,"lines":[` + lineJSON + `]}`},
			{"PlacePurchaseInput", "purchase", `{` + address + `, lines: [` + line + `]}`, `{` + addressJSON + `,"lines":[` + lineJSON + `]}`},
		} {
			refused("quote, a literal "+c.arg, f.ask(t, "ann", fmt.Sprintf(`{ quote(namespace: "acme", %s: %s) }`, c.arg, c.literal), ""), "handling")
			refused("quote, a variable "+c.arg, f.ask(t, "ann", fmt.Sprintf(`query($v: %s) { quote(namespace: "acme", %s: $v) }`, c.typ, c.arg), `{"v":`+c.variable+`}`), "handling")
		}
		for _, more := range [][2]string{{`lines: [` + whole + `, ` + line + `]`, `"lines":[` + wholeJSON + `,` + lineJSON + `]`}, {`packing: ` + care[0], `"packing":` + care[1]}} {
			refused("placePurchase, a literal", f.ask(t, "ann", fmt.Sprintf(`mutation { placePurchase(input: {%s, %s}) { id } }`, address, more[0]), ""), "handling")
			refused("placePurchase, a variable", f.ask(t, "ann", place, `{"in":{`+addressJSON+`,`+more[1]+`}}`), "handling")
			res := f.send(t, "ann", "/api/placePurchase", `{`+addressJSON+`,`+more[1]+`}`)
			if refused("REST", res, "handling"); res.status < 400 || res.status >= 500 {
				t.Errorf("REST answers %d", res.status)
			}
		}
	}

	// in the service's own process no gateway stands before the handler
	fragile, soon := purchasesgen.HandlingFragile, purchasesgen.Handling("soon")
	base := loom.CommandBase{AggregateID: uuid.MustParse(id), Namespace: "acme"}
	line := func(c purchasesgen.Care) []purchasesgen.PurchaseLine {
		return []purchasesgen.PurchaseLine{{Sku: "nut", Quantity: 1}, {Sku: "bolt", Quantity: 1, Care: &c}}
	}
	for want, cmd := range map[string]*purchasesgen.PlacePurchase{
		"lines[1].care.handling must be one of the Handling values": {Lines: line(purchasesgen.Care{})},
		"lines[1].care.fallback must be one of the Handling values": {Lines: line(purchasesgen.Care{Handling: fragile, Fallback: &soon})},
		"lines[1].care.marks must hold Handling values":             {Lines: line(purchasesgen.Care{Handling: fragile, Marks: []purchasesgen.Handling{soon}})},
		"lines[0].priority must be one of the Priority values":      {Lines: []purchasesgen.PurchaseLine{{Priority: "soon"}}},
		"packing.handling must be one of the Handling values":       {Packing: purchasesgen.Care{Fallback: &fragile}},
	} {
		cmd.CommandBase, cmd.Title = base, "a"
		if err := f.cli.Dispatch(context.Background(), cmd); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Dispatch answers %v; want %q", err, want)
		}
		if _, err := f.cli.Plan(context.Background(), cmd, 0); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Plan answers %v; want %q", err, want)
		}
	}
	// and nothing given is nothing missing
	for _, cmd := range []*purchasesgen.PlacePurchase{{}, {Lines: line(purchasesgen.Care{Handling: fragile}), Packing: purchasesgen.Care{Handling: fragile, Fallback: &fragile}}} {
		if err := cmd.Validate(); err != nil {
			t.Errorf("%+v is refused: %v", cmd, err)
		}
	}
}

func (f *purchasesFixture) mapValues(t *testing.T) {
	const literal = `{whole: 5, neg: -3, part: 1.5, exp: 1e3, big: 9007199254740993, text: "x", yes: true, list: [1, 2.5, "a", {in: 7}], none: null, gaps: [null, 1, {in: null}], nest: {deep: {n: 1}}}`
	const variable = `{"whole":5,"neg":-3,"part":1.5,"exp":1e3,"big":9007199254740993,"text":"x","yes":true,"list":[1,2.5,"a",{"in":7}],"none":null,"gaps":[null,1,{"in":null}],"nest":{"deep":{"n":1}}}`
	for _, c := range []struct{ typ, arg string }{{"Map", "attrs"}, {"JSON", "document"}} {
		f.reset()
		if res := f.ask(t, "ann", fmt.Sprintf(`{ quote(namespace: "acme", %s: %s) }`, c.arg, literal), ""); len(res.errors) > 0 {
			t.Fatal(res.raw)
		}
		fromLiteral := f.quoted[c.arg]
		if res := f.ask(t, "ann", fmt.Sprintf(`query($v: %s) { quote(namespace: "acme", %s: $v) }`, c.typ, c.arg), `{"v":`+variable+`}`); len(res.errors) > 0 {
			t.Fatal(res.raw)
		}
		if fromVariable := f.quoted[c.arg]; !reflect.DeepEqual(fromLiteral, fromVariable) {
			t.Errorf("%s: a literal is %#v, a variable %#v", c.typ, fromLiteral, fromVariable)
		}
	}
	// a null for a whole argument, a field of an input object or a list's item
	for _, c := range []struct{ typ, arg, literal, variable string }{
		{"Map", "attrs", `null`, `null`}, {"JSON", "document", `null`, `null`}, {"String", "name", `null`, `null`},
		{"JSON", "document", `[null]`, `[null]`},
		// whatever the query says beside the null
		{"Map", "attrs", `{none: null, text: "_nul _nu0 _nu1 _nu2 _nu3 null", _nul: "_nul"}`, `{"none":null,"text":"_nul _nu0 _nu1 _nu2 _nu3 null","_nul":"_nul"}`},
		{"Map", "attrs", `{none: null, text: "\ud83d\ude00 \uD83D\uDE00 é	\u00e9\n\"\\ud83d"}`, `{"none":null,"text":"\ud83d\ude00 \uD83D\uDE00 é\t\u00e9\n\"\\ud83d"}`},
		{"Map", "attrs", `{text: "\ud83d\ude00"}`, `{"text":"\ud83d\ude00"}`}, {"String", "name", `"\ud83d\ude00"`, `"\ud83d\ude00"`},
		{"Int", "count", `2147483647`, `2147483647`}, {"Int", "count", `-2147483648`, `-2147483648`},
		{"PurchaseLineInput", "line", `{sku: "null", quantity: 1, priority: null, shipTo: null}`, `{"sku":"null","quantity":1,"priority":null,"shipTo":null}`},
		{"CrateInput", "crate", `{crateSize: 1, lines: null}`, `{"crateSize":1,"lines":null}`},
		{"PurchaseLineInput", "line", `{sku: "a", quantity: 1, care: {handling: fragile, fallback: null}}`, `{"sku":"a","quantity":1,"care":{"handling":"fragile","fallback":null}}`},
	} {
		f.reset()
		if res := f.ask(t, "ann", fmt.Sprintf("# a null\n{ null: quote(namespace: \"acme\", %s: %s) }", c.arg, c.literal), ""); len(res.errors) > 0 {
			t.Fatal(res.raw)
		}
		fromLiteral := f.quoted
		if res := f.ask(t, "ann", fmt.Sprintf(`query($v: %s) { quote(namespace: "acme", %s: $v) }`, c.typ, c.arg), `{"v":`+c.variable+`}`); len(res.errors) > 0 {
			t.Fatal(res.raw)
		}
		if !reflect.DeepEqual(fromLiteral, f.quoted) {
			t.Errorf("%s %s: a literal is %#v, a variable %#v", c.arg, c.literal, fromLiteral, f.quoted)
		}
	}
	f.reset()
	for _, refused := range []string{`namespace: null`, `namespace: "acme", names: ["a", null]`, `namespace: "acme", line: {sku: null, quantity: 1}`, `namespace: "acme", attrs: null null`} {
		if res := f.ask(t, "ann", `{ quote(`+refused+`) }`, ""); len(res.errors) == 0 || strings.Contains(res.raw, "_nu") {
			t.Errorf("quote(%s) answers %s", refused, res.raw)
		}
	}
	if ran := f.ran(); ran != [4]int{} {
		t.Errorf("a null where none may be reached a resolver: %v", ran)
	}
	// and both are stored alike
	var states []string
	for _, how := range []string{"literal", "variable"} {
		id := uuid.NewString()
		var res typedAnswer
		if how == "literal" {
			res = f.ask(t, "ann", fmt.Sprintf(`mutation { placePurchase(input: {aggregateId: %q, namespace: "acme", title: "map", attrs: %s}) { state { attrs } } }`, id, literal), "")
		} else {
			res = f.ask(t, "ann", `mutation($in: PlacePurchaseInput!) { placePurchase(input: $in) { state { attrs } } }`, fmt.Sprintf(`{"in":{"aggregateId":%q,"namespace":"acme","title":"map","attrs":%s}}`, id, variable))
		}
		if len(res.errors) > 0 {
			t.Fatal(res.raw)
		}
		state, _ := f.stored(t, id)
		attrs, _ := json.Marshal(state.Attrs)
		states = append(states, res.raw+string(attrs))
	}
	if states[0] != states[1] {
		t.Errorf("stored from a literal: %s\nstored from a variable: %s", states[0], states[1])
	}
}

func (f *purchasesFixture) exactJSON(t *testing.T) {
	const whole, part = "12345678901234567890123", "0.12345678901234567890123"
	huge := strings.Repeat("1234567890", 40) + "1" // past any float64
	document := fmt.Sprintf(`{"id":%s,"huge":%s,"rates":[%s,9007199254740993]}`, whole, huge, part)
	// the MCP SDK refuses a call with a number past a float64, at both ends
	forMCP := strings.Replace(document, huge, "1", 1)
	exact := func(what, text string) {
		t.Helper()
		for _, n := range []string{whole, part, huge, "9007199254740993"} {
			if !strings.Contains(text, n) && (n != huge || !strings.HasPrefix(what, "MCP")) {
				t.Errorf("%s lost %s: %s", what, n, text)
			}
		}
	}
	f.reset()
	exact("a variable", f.ask(t, "ann", `query($v: JSON) { quote(namespace: "acme", document: $v) }`, `{"v":`+document+`}`).raw)
	exact("a literal", f.ask(t, "ann", fmt.Sprintf(`{ quote(namespace: "acme", document: {id: %s, huge: %s, rates: [%s, 9007199254740993]}) }`, whole, huge, part), "").raw)

	for how, run := range map[string]func(id string) string{
		"GraphQL": func(id string) string {
			return f.ask(t, "ann", `mutation($in: PlacePurchaseInput!) { placePurchase(input: $in) { state { document } } }`, fmt.Sprintf(`{"in":{"aggregateId":%q,"namespace":"acme","title":"exact","document":%s}}`, id, document)).raw
		},
		"REST": func(id string) string {
			return f.send(t, "ann", "/api/placePurchase?fields=state.document", fmt.Sprintf(`{"aggregateId":%q,"namespace":"acme","title":"exact","document":%s}`, id, document)).raw
		},
		"MCP": func(id string) string {
			return f.tool(t, "dispatch", fmt.Sprintf(`{"name":"placePurchase","fields":["state.document"],"args":{"input":{"aggregateId":%q,"namespace":"acme","title":"exact","document":%s}}}`, id, forMCP))
		},
	} {
		id := uuid.NewString()
		exact(how+"'s result", run(id))
		state, _ := f.stored(t, id)
		exact(how+"'s stored state", string(state.Document))
		exact(how+"'s later read", f.ask(t, "ann", fmt.Sprintf(`{ purchase(namespace: "acme", id: %q) { document } }`, id), "").raw)
	}
	// a tool's result has the long one whole
	held := uuid.NewString()
	if _, res := f.place(t, "ann", held, "huge", `"document":`+huge); len(res.errors) > 0 {
		t.Fatal(res.raw)
	}
	if text := f.tool(t, "get", fmt.Sprintf(`{"name":"purchase","fields":["document"],"args":{"namespace":"acme","id":%q}}`, held)); !strings.Contains(text, huge) {
		t.Errorf("MCP reads %s as %s", huge, text)
	}
	// a document need not be an object
	for _, v := range []string{`[1,2]`, `"text"`, `false`, whole, huge, "-" + huge} {
		if res := f.ask(t, "ann", `query($v: JSON) { quote(namespace: "acme", document: $v) }`, `{"v":`+v+`}`); !strings.Contains(res.raw, `"quote":`+v) {
			t.Errorf("JSON %s came back as %s", v, res.raw)
		}
	}
	// what the store has no room for is refused, and not at the write
	f.reset()
	for _, v := range []string{"1e131072", "1e-16384", "1e99999999999999999999", "[1e131071,1e131071]"} {
		in := fmt.Sprintf(`{"in":{"aggregateId":%q,"namespace":"acme","title":"exact","document":%s}}`, uuid.NewString(), v)
		if res := f.ask(t, "ann", place, in); len(res.errors) == 0 {
			t.Errorf("JSON took %s", v)
		}
	}
	if ran := f.ran(); ran != [4]int{} {
		t.Errorf("a number too large to store reached Prepare or a handler: %v", ran)
	}
}

func (f *purchasesFixture) tool(t *testing.T, name, args string) string {
	t.Helper()
	res, err := f.agent.CallTool(t.Context(), &sdk.CallToolParams{Name: name, Arguments: json.RawMessage(args)})
	if err != nil {
		t.Fatal(err)
	}
	text := ""
	for _, c := range res.Content {
		text += c.(*sdk.TextContent).Text
	}
	if res.IsError {
		raw, _ := json.Marshal(res.StructuredContent)
		return "refused: " + text + string(raw)
	}
	return text
}

func (f *purchasesFixture) serverFields(t *testing.T) {
	f.reset()
	id := uuid.NewString()
	input := fmt.Sprintf(`{"aggregateId":%q,"namespace":"acme","title":"cheap","priceCents":1}`, id)
	if res := f.ask(t, "ann", place, `{"in":`+input+`}`); len(res.errors) == 0 || !strings.Contains(res.raw, "priceCents") {
		t.Errorf("a variable supplied priceCents: %s", res.raw)
	}
	if res := f.ask(t, "admin", fmt.Sprintf(`mutation { placePurchase(input: {aggregateId: %q, namespace: "acme", title: "cheap", buyer: "bob"}) { status } }`, id), ""); len(res.errors) == 0 || !strings.Contains(res.raw, "buyer") {
		t.Errorf("a literal supplied buyer: %s", res.raw)
	}
	if res := f.send(t, "ann", "/api/placePurchase", input); res.status != http.StatusBadRequest {
		t.Errorf("REST supplied priceCents: %d %s", res.status, res.raw)
	}
	if got := f.tool(t, "dispatch", `{"name":"placePurchase","args":{"input":`+input+`}}`); !strings.HasPrefix(got, "refused") {
		t.Errorf("MCP supplied priceCents: %s", got)
	}
	if ran := f.ran(); ran != [4]int{} {
		t.Errorf("a server field reached Prepare or a handler: %v", ran)
	}
	res := f.ask(t, "ann", `{ __type(name: "PlacePurchaseInput") { inputFields { name } } }`, "")
	if len(res.errors) > 0 || strings.Contains(res.raw, "priceCents") || strings.Contains(res.raw, "buyer") || !strings.Contains(res.raw, "document") {
		t.Errorf("the input object is %s", res.raw)
	}
	if got := f.tool(t, "describe", `{"name":"PlacePurchaseInput"}`); strings.Contains(got, "priceCents") {
		t.Errorf("an agent is told of priceCents: %s", got)
	}
}

func (f *purchasesFixture) prepared(t *testing.T) {
	f.reset()
	id, before := uuid.NewString(), f.onHand(t)
	got := f.mustPlace(t, id, "chairs")
	state, version := f.stored(t, id)
	if state.PriceCents != 4200 || state.Buyer != "ann" || version != 1 {
		t.Errorf("stored %+v at %d; want the server's price and buyer", state, version)
	}
	if f.onHand(t) != before-1 {
		t.Errorf("%d on hand; want the companion to have taken 1 of %d", f.onHand(t), before)
	}
	want := map[string]any{"status": "ok", "id": id, "version": num("1"), "claimToken": f.token, "tips": []any{"ring twice"},
		"state": map[string]any{"title": "chairs", "priceCents": num("4200"), "buyer": "ann", "version": num("1")}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("answered %v; want %v", got, want)
	}
	if ran := f.ran(); ran != [4]int{1, 1, 1, 0} {
		t.Errorf("ran %v", ran)
	}
	// who may not run the command prepares nothing
	f.reset()
	if _, res := f.place(t, "guest", uuid.NewString(), "sofa", ""); len(res.errors) == 0 {
		t.Errorf("a guest placed a purchase: %s", res.raw)
	}
	res := f.ask(t, "ann", place, fmt.Sprintf(`{"in":{"aggregateId":%q,"namespace":"globex","title":"sofa"}}`, uuid.NewString()))
	if len(res.errors) == 0 {
		t.Errorf("a purchase was placed in another namespace: %s", res.raw)
	}
	if ran := f.ran(); ran != [4]int{} {
		t.Errorf("a refused caller reached Prepare or a handler: %v", ran)
	}
}

func (f *purchasesFixture) prepareRefused(t *testing.T) {
	for what, prepare := range map[string]func(*loomgql.Write) error{
		"NO_CREDIT": func(*loomgql.Write) error {
			return fmt.Errorf("asking the bank: %w", &purchases.Refusal{Code: "NO_CREDIT", Reason: "no credit"})
		},
		"left it empty": func(w *loomgql.Write) error { w.Command.(*purchasesgen.PlacePurchase).Buyer = ""; return nil },
		"does not name": func(w *loomgql.Write) error { w.Return("other", 1); return nil },
		"addresses": func(w *loomgql.Write) error {
			w.Command.(*purchasesgen.PlacePurchase).AggregateID = uuid.New()
			return nil
		},
		"in its place":     func(w *loomgql.Write) error { w.Command = &purchasesgen.RenamePurchase{}; return nil },
		"added a nil comm": func(w *loomgql.Write) error { w.Also(nil); return nil },
	} {
		f.reset()
		f.prepare = prepare
		id := uuid.NewString()
		got, res := f.place(t, "ann", id, "refused", "")
		if got != nil || !strings.Contains(res.raw, what) {
			t.Errorf("want %q refused; answered %s", what, res.raw)
		}
		if ran := f.ran(); ran != [4]int{1, 0, 0, 0} {
			t.Errorf("%s: ran %v; want no handler to", what, ran)
		}
	}
}

func (f *purchasesFixture) rolledBack(t *testing.T) {
	f.reset()
	left := f.onHand(t)
	f.setStock(t, 0)
	defer f.setStock(t, left)
	id := uuid.NewString()
	got, res := f.place(t, "ann", id, "too many", "")
	if got != nil || res.code() != "OUT_OF_STOCK" {
		t.Errorf("answered %s; want the companion's refusal", res.raw)
	}
	if ran := f.ran(); ran != [4]int{1, 1, 1, 0} {
		t.Errorf("ran %v; want the purchase handled before its companion failed", ran)
	}
	if state, version := f.stored(t, id); version != 0 {
		t.Errorf("%+v is stored at %d: the purchase outlived its companion", state, version)
	}
	// a companion after one that wrote undoes that too
	f.setStock(t, 5)
	f.prepare = func(w *loomgql.Write) error {
		w.Also(&purchasesgen.ReserveStock{CommandBase: loom.CommandBase{AggregateID: f.stock, Namespace: "acme"}, Quantity: 50})
		return nil
	}
	if got, res := f.place(t, "ann", id, "too many", ""); got != nil || f.onHand(t) != 5 {
		t.Errorf("answered %s with %d on hand; want nothing taken of 5", res.raw, f.onHand(t))
	}
}

func (f *purchasesFixture) conflictRetried(t *testing.T) {
	f.reset()
	id, before := uuid.NewString(), f.onHand(t)
	conflicts := 0
	f.reserving = func() error {
		if conflicts++; conflicts <= 2 {
			return fmt.Errorf("reserving: %w", &loom.ConflictError{})
		}
		return nil
	}
	got := f.mustPlace(t, id, "contested")
	if ran := f.ran(); ran != [4]int{1, 3, 3, 0} {
		t.Errorf("ran %v; want one Prepare and three attempts at both commands", ran)
	}
	if _, version := f.stored(t, id); version != 1 || f.onHand(t) != before-1 {
		t.Errorf("version %d and %d on hand; want each command once, from %d", version, f.onHand(t), before)
	}
	if got["status"] != "ok" || got["version"] != num("1") || got["claimToken"] != f.token {
		t.Errorf("answered %v", got)
	}
}

// concurrent has purchases compete for one stock record: whoever loses a
// race is retried, so every one takes its own.
func (f *purchasesFixture) concurrent(t *testing.T) {
	f.reset()
	before := f.onHand(t)
	var wg sync.WaitGroup
	answers := make([]string, 6)
	for i := range answers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, _ := json.Marshal(map[string]any{"query": `mutation($in: PlacePurchaseInput!) { placePurchase(input: $in) { status } }`,
				"variables": map[string]any{"in": map[string]any{"aggregateId": uuid.NewString(), "namespace": "acme", "title": "rush"}}})
			r := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
			r.Header.Set("Authorization", "Bearer ann")
			w := httptest.NewRecorder()
			f.public.ServeHTTP(w, r)
			answers[i] = w.Body.String()
		}()
	}
	wg.Wait()
	for _, a := range answers {
		if !strings.Contains(a, `"status":"ok"`) {
			t.Errorf("answered %s", a)
		}
	}
	if got := f.onHand(t); got != before-6 {
		t.Errorf("%d on hand; want 6 taken of %d", got, before)
	}
}

func (f *purchasesFixture) repeated(t *testing.T) {
	f.reset()
	id, before := uuid.NewString(), f.onHand(t)
	first := f.mustPlace(t, id, "desk", "Idempotency-Key", "one")
	again := f.mustPlace(t, id, "desk", "Idempotency-Key", "one")
	if again["status"] != "duplicate" || again["claimToken"] != nil || again["version"] != num("1") || !reflect.DeepEqual(again["state"], first["state"]) {
		t.Errorf("the repeat answered %v; want the state of %v", again, first)
	}
	if ran := f.ran(); ran != [4]int{2, 1, 1, 0} || f.onHand(t) != before-1 {
		t.Errorf("ran %v with %d on hand of %d; want the handlers once", ran, f.onHand(t), before)
	}

	// Prepare names the write itself, for a caller that sends no key
	f.prepare = func(w *loomgql.Write) error { w.IdempotencyKey = "purchase"; return nil }
	id = uuid.NewString()
	f.mustPlace(t, id, "lamp")
	if again := f.mustPlace(t, id, "lamp"); again["status"] != "duplicate" || f.onHand(t) != before-2 {
		t.Errorf("the repeat answered %v with %d on hand; want %d", again, f.onHand(t), before-2)
	}

	// without a key a handler that finds its work done says so
	f.prepare = func(w *loomgql.Write) error { return nil }
	cfg := f.config()
	cfg.Mutations[0] = loomgql.Mutation{Command: "PlacePurchase", Returns: map[string]string{"claimToken": "String"}, Prepare: func(_ context.Context, w *loomgql.Write) error {
		cmd := w.Command.(*purchasesgen.PlacePurchase)
		cmd.PriceCents, cmd.Buyer = 1, "someone else"
		w.Return("claimToken", "lost")
		return nil
	}}
	alone, err := loomgql.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	was := f.public
	f.public = alone
	defer func() { f.public = was }()
	res := f.ask(t, "ann", `mutation($in: PlacePurchaseInput!) { placePurchase(input: $in) { status version claimToken state { title priceCents buyer } } }`, fmt.Sprintf(`{"in":{"aggregateId":%q,"namespace":"acme","title":"other"}}`, id))
	want := map[string]any{"status": "unchanged", "version": num("1"), "claimToken": nil, "state": map[string]any{"title": "lamp", "priceCents": num("4200"), "buyer": "ann"}}
	if got := res.data["placePurchase"]; !reflect.DeepEqual(got, want) {
		t.Errorf("answered %s; want %v", res.raw, want)
	}
}

func (f *purchasesFixture) results(t *testing.T) {
	f.reset()
	// a courier may place a purchase and not read one: it is placed, and the
	// answer says what was left out
	id := uuid.NewString()
	got, res := f.place(t, "carl", id, "parcel", "")
	if got == nil || got["status"] != "ok" || got["id"] != id || got["state"] != nil || got["claimToken"] != f.token || res.code() != loomgql.FieldHidden {
		t.Errorf("a courier is answered %s", res.raw)
	}
	if _, version := f.stored(t, id); version != 1 {
		t.Errorf("the courier's purchase is at version %d", version)
	}
	// and so for a field of it
	const margin = `mutation($in: PlacePurchaseInput!) { placePurchase(input: $in) { status state { title margin } } }`
	in := func() string {
		return fmt.Sprintf(`{"in":{"aggregateId":%q,"namespace":"acme","title":"margin"}}`, uuid.NewString())
	}
	if res := f.ask(t, "ann", margin, in()); res.code() != loomgql.FieldHidden || !strings.Contains(res.raw, `"title":"margin"`) {
		t.Errorf("a buyer asking for the margin is answered %s", res.raw)
	}
	if res := f.ask(t, "admin", margin, in()); len(res.errors) > 0 {
		t.Errorf("an admin asking for the margin is answered %s", res.raw)
	}
	// a command nothing is said of answers as it did
	res = f.ask(t, "ann", fmt.Sprintf(`mutation { renamePurchase(input: {aggregateId: %q, namespace: "acme", title: "box"}) { __typename status } }`, id), "")
	if want := map[string]any{"__typename": "DispatchResult", "status": "ok"}; !reflect.DeepEqual(res.data["renamePurchase"], want) {
		t.Errorf("renamePurchase answered %s", res.raw)
	}
}

func (f *purchasesFixture) transientNotStored(t *testing.T) {
	f.reset()
	title := "kept-" + uuid.NewString()
	got := f.mustPlace(t, uuid.NewString(), title, "Idempotency-Key", "transient")
	token, _ := got["claimToken"].(string)
	if token == "" || token != f.token {
		t.Fatalf("answered %v", got)
	}
	if n := f.storedIn(t, title); len(n) == 0 {
		t.Fatal("the search does not find what is stored")
	}
	if n := f.storedIn(t, token); len(n) > 0 {
		t.Errorf("the claim token is stored in %v", n)
	}
}

// storedIn is every table with a row that has text somewhere in it.
func (f *purchasesFixture) storedIn(t *testing.T, text string) []string {
	t.Helper()
	tx, err := f.cli.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(t.Context()) }()
	column := func(sql string) []string {
		t.Helper()
		rows, err := tx.Query(t.Context(), sql)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	var found []string
	look := func(table, column string) {
		var n int
		sql := fmt.Sprintf(`SELECT count(*) FROM "%s" t WHERE CAST(%s AS text) LIKE '%%%s%%' OR CAST(%s AS text) LIKE '%%%s%%'`, table, column, text, column, hex.EncodeToString([]byte(text)))
		if err := tx.QueryRow(t.Context(), sql).Scan(&n); err != nil {
			t.Fatalf("%s: %v", table, err)
		}
		if n > 0 {
			found = append(found, table)
		}
	}
	if f.store.Postgres() {
		for _, table := range column(`SELECT tablename FROM pg_tables WHERE schemaname = ANY (current_schemas(false))`) {
			look(table, "t.*")
		}
		return found
	}
	for _, table := range column(`SELECT name FROM sqlite_master WHERE type = 'table'`) {
		for _, c := range column(fmt.Sprintf(`SELECT name FROM pragma_table_info('%s')`, table)) {
			look(table, `t."`+c+`"`)
		}
	}
	return found
}

// planned has a @plan command prepared before its plan is made: what the
// server supplied is held with it, and is what runs.
func (f *purchasesFixture) planned(t *testing.T) {
	f.reset()
	id := uuid.NewString()
	f.mustPlace(t, id, "planned")
	reassign := fmt.Sprintf(`mutation { reassignPurchase(input: {aggregateId: %q, namespace: "acme"}) { id } }`, id)
	res := f.ask(t, "admin", reassign, "")
	plan, _ := res.data["reassignPurchase"].(map[string]any)
	if state, _ := f.stored(t, id); plan == nil || state.Buyer != "ann" {
		t.Fatalf("the plan is %s, with %s the buyer", res.raw, state.Buyer)
	}
	if res := f.ask(t, "admin", fmt.Sprintf(`mutation { runPlan(namespace: "acme", id: %q) { status } }`, plan["id"]), ""); len(res.errors) > 0 {
		t.Fatal(res.raw)
	}
	if state, _ := f.stored(t, id); state.Buyer != "bea" {
		t.Errorf("the plan ran with %s the buyer; want the server's", state.Buyer)
	}
	f.prepare = func(w *loomgql.Write) error { w.Also(&purchasesgen.ReserveStock{}); return nil }
	if res := f.ask(t, "admin", reassign, ""); !strings.Contains(res.raw, "a plan of one command") {
		t.Errorf("a plan with a companion is %s", res.raw)
	}
}

func (f *purchasesFixture) failures(t *testing.T) {
	f.reset()
	f.placing = func() error {
		return fmt.Errorf("checking the list: %w", &purchases.Refusal{Code: "NOT_FOR_SALE", Reason: "not for sale"})
	}
	id := uuid.NewString()
	_, res := f.place(t, "ann", id, "statue", "")
	if res.code() != "NOT_FOR_SALE" || !strings.Contains(res.raw, "placing statue: checking the list: not for sale") {
		t.Errorf("GraphQL answered %s", res.raw)
	}
	if len(res.errors) == 1 && !reflect.DeepEqual(res.errors[0]["path"], []any{"placePurchase"}) {
		t.Errorf("the error's path is %v", res.errors[0]["path"])
	}
	input := fmt.Sprintf(`{"aggregateId":%q,"namespace":"acme","title":"statue"}`, id)
	if res := f.send(t, "ann", "/api/placePurchase", input); res.status < 400 || res.code() != "NOT_FOR_SALE" {
		t.Errorf("REST answered %d %s", res.status, res.raw)
	}
	if got := f.tool(t, "dispatch", `{"name":"placePurchase","args":{"input":`+input+`}}`); !strings.HasPrefix(got, "refused") || !strings.Contains(got, "not for sale") {
		t.Errorf("MCP answered %s", got)
	}
}

func (f *purchasesFixture) transports(t *testing.T) {
	f.reset()
	id := uuid.NewString()
	res := f.send(t, "ann", "/api/placePurchase", fmt.Sprintf(`{"aggregateId":%q,"namespace":"acme","title":"rest"}`, id))
	if res.status != http.StatusOK || res.data["status"] != "ok" || res.data["claimToken"] != f.token || res.data["version"] != num("1") {
		t.Errorf("REST answered %d %s", res.status, res.raw)
	}
	id = uuid.NewString()
	args := fmt.Sprintf(`{"name":"placePurchase","key":"k","fields":["status","claimToken","state.title"],"args":{"input":{"aggregateId":%q,"namespace":"acme","title":"agent"}}}`, id)
	if got := f.tool(t, "dispatch", args); !strings.Contains(got, `"ok"`) || !strings.Contains(got, f.token) || !strings.Contains(got, `"agent"`) {
		t.Errorf("MCP answered %s", got)
	}
	if got := f.tool(t, "dispatch", args); !strings.Contains(got, `"duplicate"`) || strings.Contains(got, "claim-") {
		t.Errorf("MCP answered the repeat %s", got)
	}
}

func (f *purchasesFixture) declarations(t *testing.T) {
	prepare := func(context.Context, *loomgql.Write) error { return nil }
	resolve := func(context.Context, map[string]any) (any, error) { return nil, nil }
	for want, change := range map[string]func(*loomgql.Config){
		"PlacePurchase.buyer is @server and required": func(c *loomgql.Config) { c.Mutations = nil },
		"is a @plan command": func(c *loomgql.Config) {
			c.Mutations[1].Returns = map[string]string{"extra": "String"}
		},
		"names Nothing, which is no command": func(c *loomgql.Config) { c.Mutations = append(c.Mutations, loomgql.Mutation{Command: "Nothing"}) },
		"names PlacePurchase twice":          func(c *loomgql.Config) { c.Mutations = append(c.Mutations, c.Mutations[0]) },
		"Returns names state, which every result has": func(c *loomgql.Config) {
			c.Mutations[0] = loomgql.Mutation{Command: "PlacePurchase", Prepare: prepare, Returns: map[string]string{"state": "String"}}
		},
		"Returns: extra: unknown type Nope": func(c *loomgql.Config) {
			c.Mutations[0] = loomgql.Mutation{Command: "PlacePurchase", Prepare: prepare, Returns: map[string]string{"extra": "Nope"}}
		},
		"leave out the !": func(c *loomgql.Config) {
			c.Mutations[0] = loomgql.Mutation{Command: "PlacePurchase", Prepare: prepare, Returns: map[string]string{"extra": "String!"}}
		},
		"arg a: unknown type Purchase": func(c *loomgql.Config) {
			c.Fields = []loomgql.Field{{On: "Query", Name: "q", Returns: "Int", Args: map[string]string{"a": "Purchase"}, Resolve: resolve}}
		},
		`arg a: "[String" is not a type`: func(c *loomgql.Config) {
			c.Fields = []loomgql.Field{{On: "Query", Name: "q", Returns: "Int", Args: map[string]string{"a": "[String"}, Resolve: resolve}}
		},
		"Inputs has a nil": func(c *loomgql.Config) { c.Inputs = []any{nil} },
	} {
		cfg := f.config()
		change(&cfg)
		if _, err := loomgql.New(cfg); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("New answers %v; want %q", err, want)
		}
	}
}

// schema is where @server may stand, and what is generated of it.
func (f *purchasesFixture) schema(t *testing.T) {
	const src = `service s
aggregate A {
  state { n: int %s }
  command Do %s { n: int %s  m: json } -> Did
  event Did { n: int %s }
}`
	sc, err := sdl.Parse(fmt.Sprintf(src, "", "", "@server", ""))
	if err != nil {
		t.Fatal(err)
	}
	out, err := gen.GraphQL(sc)
	if err != nil {
		t.Fatal(err)
	}
	if doc := string(out); !strings.Contains(doc, "m: JSON") || !strings.Contains(doc, "scalar JSON") || strings.Contains(doc[strings.Index(doc, "input DoInput"):], "n: Long") {
		t.Errorf("the GraphQL schema is\n%s", doc)
	}
	for what, at := range map[string][]any{
		"a state's field": {"@server", "", "", ""},
		"an event's":      {"", "", "", "@server"},
		"a rule's":        {"", "@allow(n: caller.n)", "@server", ""},
	} {
		if _, err := sdl.Parse(fmt.Sprintf(src, at...)); err == nil || !strings.Contains(err.Error(), "@server") {
			t.Errorf("@server on %s: %v; want it refused", what, err)
		}
	}
}
