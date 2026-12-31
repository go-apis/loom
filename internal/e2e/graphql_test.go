package e2e_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gen"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e/billing"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// TestGraphQLGateway drives both services through one composed graph:
// mutations dispatch commands, list queries filter read models, and a
// hand-written join field crosses the service boundary.
func TestGraphQLGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	old := orders.AutoCancelAfter
	orders.AutoCancelAfter = time.Hour
	t.Cleanup(func() { orders.AutoCancelAfter = old })

	pool := testDB(t, ctx)
	bus := loom.NewMemoryBus()
	ordersCli, err := loom.New(loom.Config{DB: pool, Bus: bus, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	billingCli, err := loom.New(loom.Config{DB: pool, Bus: bus, Registry: billing.NewRegistry(), Keys: testKeys(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := ordersCli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := billingCli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ordersCli.Start(ctx, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := billingCli.Start(ctx, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	gateway, err := loomgql.New(loomgql.Config{
		Services: []*loom.Client{ordersCli, billingCli},
		Joins: []loomgql.Join{{
			OnType: "OrderSummary", Field: "invoice", Returns: "Invoice",
			Resolve: func(ctx context.Context, src map[string]any) (any, error) {
				// the invoice reuses the order's aggregate id
				id, err := uuid.Parse(src["id"].(string))
				if err != nil {
					return nil, err
				}
				state, version, err := billingCli.Load(ctx, "Invoice", src["namespace"].(string), id)
				if err != nil || version == 0 {
					return nil, err
				}
				raw, _ := json.Marshal(state)
				doc := map[string]any{}
				_ = json.Unmarshal(raw, &doc)
				return doc, nil
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gateway)
	defer srv.Close()

	gql := func(query string, vars map[string]any) map[string]any {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"query": query, "variables": vars})
		resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out struct {
			Data   map[string]any `json:"data"`
			Errors []struct {
				Message string `json:"message"`
			} `json:"errors"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		if len(out.Errors) > 0 {
			t.Fatalf("graphql errors: %+v", out.Errors)
		}
		return out.Data
	}

	// mutation → command dispatch, nested input list included
	orderID, customerID := uuid.New(), uuid.New()
	data := gql(`mutation($in: PlaceOrderInput!) { placeOrder(input: $in) { status } }`, map[string]any{
		"in": map[string]any{
			"aggregateId": orderID.String(), "namespace": "default",
			"customerId": customerID.String(), "currency": "USD",
			"items": []any{map[string]any{"sku": "widget", "quantity": 2, "priceCents": 750}},
		},
	})
	if data["placeOrder"].(map[string]any)["status"] != "ok" {
		t.Fatalf("placeOrder: %+v", data)
	}

	// billing raised the invoice off the bus; pay it through the graph too
	waitFor(t, ctx, "invoice raised", func() bool {
		_, version, err := billingCli.Load(ctx, "Invoice", "default", orderID)
		return err == nil && version > 0
	})
	gql(`mutation($in: MarkInvoicePaidInput!) { markInvoicePaid(input: $in) { status } }`, map[string]any{
		"in": map[string]any{"aggregateId": orderID.String(), "namespace": "default"},
	})
	waitFor(t, ctx, "order shipped", func() bool {
		state, _, err := ordersCli.Load(ctx, "Order", "default", orderID)
		return err == nil && strings.Contains(toJSON(state), "shipped")
	})

	// filtered list query + camelCase fields + the cross-service join
	waitFor(t, ctx, "summary queryable through the graph", func() bool {
		data := gql(`query($ns: Namespace!) {
			orderSummarys(namespace: $ns, where: [{field: "status", op: EQ, value: "shipped"}]) {
				id totalCents status invoice { status amountCents }
			}
		}`, map[string]any{"ns": "default"})
		items, _ := data["orderSummarys"].([]any)
		if len(items) != 1 {
			return false
		}
		row := items[0].(map[string]any)
		inv, _ := row["invoice"].(map[string]any)
		return row["totalCents"] == float64(1500) && inv != nil &&
			inv["status"] == "paid" && inv["amountCents"] == float64(1500)
	})

	// schema-declared joins, all three shapes: local list
	// (CustomerSpend.orders), cross-service list (CustomerSpend.invoices),
	// cross-service single (InvoiceSummary.spend)
	waitFor(t, ctx, "declared joins resolve through the graph", func() bool {
		data := gql(`query($ns: Namespace!) {
			customerSpends(namespace: $ns) {
				id spendCents
				orders { id status }
				invoices { id amountCents }
			}
			invoiceSummarys(namespace: $ns) {
				id spend { orderCount spendCents }
			}
		}`, map[string]any{"ns": "default"})
		spends, _ := data["customerSpends"].([]any)
		invoices, _ := data["invoiceSummarys"].([]any)
		if len(spends) != 1 || len(invoices) != 1 {
			return false
		}
		spend := spends[0].(map[string]any)
		orderRows, _ := spend["orders"].([]any)
		invoiceRows, _ := spend["invoices"].([]any)
		if len(orderRows) != 1 || orderRows[0].(map[string]any)["id"] != orderID.String() ||
			len(invoiceRows) != 1 || invoiceRows[0].(map[string]any)["amountCents"] != float64(1500) {
			return false
		}
		back, _ := invoices[0].(map[string]any)["spend"].(map[string]any)
		return back != nil && back["spendCents"] == float64(1500) && back["orderCount"] == float64(1)
	})

	// joins compose recursively: every joined row carries id+namespace,
	// so the target type's own joins keep resolving — including cycles
	// (spend → invoices → spend), bounded only by the query the client
	// writes
	data = gql(`query($ns: Namespace!) {
		invoiceSummarys(namespace: $ns) {
			spend { invoices { spend { orderCount orders { status } } } }
		}
	}`, map[string]any{"ns": "default"})
	rows, _ := data["invoiceSummarys"].([]any)
	inner := rows[0].(map[string]any)["spend"].(map[string]any)["invoices"].([]any)[0].(map[string]any)["spend"].(map[string]any)
	if inner["orderCount"] != float64(1) || inner["orders"].([]any)[0].(map[string]any)["status"] != "shipped" {
		t.Fatalf("cyclic nested joins: %v", data)
	}

	// aggregate get through the graph
	data = gql(`query($ns: Namespace!, $id: UUID!) { order(namespace: $ns, id: $id) { status currency } }`,
		map[string]any{"ns": "default", "id": orderID.String()})
	ord, _ := data["order"].(map[string]any)
	if ord == nil || ord["status"] != "shipped" || ord["currency"] != "USD" {
		t.Fatalf("order query: %+v", data)
	}

	// upload mutation: session brokered through the graph, FileRef and the
	// Long-typed size come back
	data = gql(`mutation($in: CreateContractUploadInput!) {
		createContractUpload(input: $in) {
			url
			protocol
			file { id key name contentType size downloadUrl }
		}
	}`, map[string]any{
		"in": map[string]any{
			"namespace": "default", "id": orderID.String(),
			"name": "contract.pdf", "contentType": "application/pdf", "size": 4096,
		},
	})
	sess, _ := data["createContractUpload"].(map[string]any)
	file, _ := sess["file"].(map[string]any)
	if sess["url"] == "" || sess["protocol"] != loom.ProtocolGCSResumable ||
		file == nil || file["name"] != "contract.pdf" || file["size"] != float64(4096) ||
		!strings.Contains(file["key"].(string), "orders/default/"+orderID.String()+"/Contract/") ||
		!strings.HasPrefix(file["downloadUrl"].(string), "/files?key=orders%2Fdefault%2F") {
		t.Fatalf("createContractUpload: %+v", data)
	}
	// `on started` reached the domain as an event
	waitFor(t, ctx, "contract requested", func() bool {
		_, version, err := ordersCli.Load(ctx, "Order", "default", orderID)
		return err == nil && version >= 3
	})

	// introspection works (clients and IDEs depend on it)
	data = gql(`{ __schema { queryType { name } } }`, nil)
	if data["__schema"].(map[string]any)["queryType"].(map[string]any)["name"] != "Query" {
		t.Fatalf("introspection: %+v", data)
	}

	// the default depth limit rejects a wound-up cyclic join query
	// before execution (DefaultMaxDepth field levels; this one is 22)
	deep := "{ invoiceSummarys(namespace: \"default\") " +
		strings.Repeat("{ spend { invoices ", 10) + "{ id }" + strings.Repeat(" } }", 10) + " }"
	body, _ := json.Marshal(map[string]any{"query": deep})
	resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var deepOut struct {
		Errors []struct{ Message string }
	}
	json.NewDecoder(resp.Body).Decode(&deepOut)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || len(deepOut.Errors) == 0 ||
		!strings.Contains(deepOut.Errors[0].Message, "exceeds the limit") {
		t.Fatalf("expected depth rejection, got %d %+v", resp.StatusCode, deepOut)
	}

	// enums: a value outside the set is rejected — by generated
	// Validate() on direct dispatch, and by GraphQL input coercion at
	// the gateway (Priority is a real enum type there)
	if err := ordersCli.Dispatch(ctx, &ordersgen.PlaceOrder{
		CommandBase: loom.CommandBase{AggregateID: uuid.New(), Namespace: "default"},
		CustomerId:  uuid.New(), Currency: "USD", Priority: "bogus",
		Items: []ordersgen.OrderItem{{Sku: "w", Quantity: 1, PriceCents: 1}},
	}); err == nil || !strings.Contains(err.Error(), "Priority") {
		t.Fatalf("expected enum validation error, got %v", err)
	}
	body, _ = json.Marshal(map[string]any{
		"query": `mutation($in: PlaceOrderInput!) { placeOrder(input: $in) { status } }`,
		"variables": map[string]any{"in": map[string]any{
			"aggregateId": uuid.NewString(), "namespace": "default",
			"customerId": uuid.NewString(), "currency": "USD", "priority": "bogus",
			"items": []any{map[string]any{"sku": "w", "quantity": 1, "priceCents": 1}},
		}},
	})
	resp, err = http.Post(srv.URL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var enumOut struct {
		Errors []struct{ Message string }
	}
	json.NewDecoder(resp.Body).Decode(&enumOut)
	resp.Body.Close()
	if len(enumOut.Errors) == 0 {
		t.Fatalf("expected gateway enum coercion error")
	}
	// and a valid enum value dispatches fine end to end
	data = gql(`mutation($in: PlaceOrderInput!) { placeOrder(input: $in) { status } }`, map[string]any{
		"in": map[string]any{
			"aggregateId": uuid.NewString(), "namespace": "enumns",
			"customerId": uuid.NewString(), "currency": "USD", "priority": "rush",
			"items": []any{map[string]any{"sku": "w", "quantity": 1, "priceCents": 1}},
		},
	})
	if data["placeOrder"].(map[string]any)["status"] != "ok" {
		t.Fatalf("enum-valued placeOrder: %+v", data)
	}

	// batched read-model lookups: one query, many rows (@table and doc paths)
	summaries, err := ordersCli.Entities(ctx, "OrderSummary", "default", []uuid.UUID{orderID, uuid.New()})
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 1 || summaries[orderID] == nil {
		t.Fatalf("Entities @table: %+v", summaries)
	}
	spends, err := ordersCli.Entities(ctx, "CustomerSpend", "default", []uuid.UUID{customerID})
	if err != nil {
		t.Fatal(err)
	}
	if len(spends) != 1 {
		t.Fatalf("Entities doc-store: %+v", spends)
	}
}

func toJSON(v any) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}

// TestGraphQLNestedOptionalList proves the ADR 0004 fix end to end against
// the live gateway: Fulfilment's required list (windows) comes out NonNull
// and its optional list (gifts) stays nullable, both in introspection and
// in the SDL gen.GraphQL emits, and a placeOrder omitting gifts — or
// sending it null — is accepted, arriving in Go as a nil slice.
func TestGraphQLNestedOptionalList(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool := testDB(t, ctx)
	ordersCli, err := loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := ordersCli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	var seen *ordersgen.PlaceOrder
	orders.LastPlaceOrder = func(cmd *ordersgen.PlaceOrder) { seen = cmd }
	t.Cleanup(func() { orders.LastPlaceOrder = nil })

	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{ordersCli}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gateway)
	defer srv.Close()

	gql := func(query string, vars map[string]any) map[string]any {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"query": query, "variables": vars})
		resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out struct {
			Data   map[string]any `json:"data"`
			Errors []struct {
				Message string `json:"message"`
			} `json:"errors"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		if len(out.Errors) > 0 {
			t.Fatalf("graphql errors: %+v", out.Errors)
		}
		return out.Data
	}

	// introspection: the required list is NON_NULL, the optional list
	// stays a nullable LIST
	data := gql(`{ __type(name: "FulfilmentInput") {
		inputFields { name type { kind name ofType { kind name ofType { kind name ofType { kind name } } } } }
	} }`, nil)
	fields, _ := data["__type"].(map[string]any)["inputFields"].([]any)
	kinds := map[string]string{}
	served := map[string]string{}
	for _, f := range fields {
		row := f.(map[string]any)
		typ := row["type"].(map[string]any)
		kinds[row["name"].(string)] = typ["kind"].(string)
		served[row["name"].(string)] = sdlTypeRef(typ)
	}
	if kinds["windows"] != "NON_NULL" {
		t.Fatalf("windows (required list) should be NON_NULL, got %v", kinds)
	}
	if kinds["gifts"] != "LIST" {
		t.Fatalf("gifts (optional list) should be a nullable LIST, got %v", kinds)
	}

	mutation := `mutation($in: PlaceOrderInput!) { placeOrder(input: $in) { status } }`
	baseInput := func(fulfilment any) map[string]any {
		in := map[string]any{
			"aggregateId": uuid.NewString(), "namespace": "default",
			"customerId": uuid.NewString(), "currency": "USD",
			"items": []any{map[string]any{"sku": "widget", "quantity": 1, "priceCents": 100}},
		}
		if fulfilment != nil {
			in["fulfilment"] = fulfilment
		}
		return in
	}

	// (b) fulfilment carries windows and omits gifts entirely
	data = gql(mutation, map[string]any{"in": baseInput(map[string]any{
		"windows": []any{map[string]any{"startsAt": "2026-01-01T10:00:00Z"}},
	})})
	if data["placeOrder"].(map[string]any)["status"] != "ok" {
		t.Fatalf("placeOrder omitting gifts: %+v", data)
	}
	if seen == nil || seen.Fulfilment == nil {
		t.Fatal("handler did not see a Fulfilment")
	}
	if len(seen.Fulfilment.Windows) != 1 {
		t.Fatalf("Fulfilment.Windows: got %d elements, want 1", len(seen.Fulfilment.Windows))
	}
	if seen.Fulfilment.Gifts != nil {
		t.Fatalf("Fulfilment.Gifts: want nil (omitted), got %#v", seen.Fulfilment.Gifts)
	}

	// (c) fulfilment sends gifts explicitly as null
	seen = nil
	data = gql(mutation, map[string]any{"in": baseInput(map[string]any{
		"windows": []any{map[string]any{"startsAt": "2026-01-01T10:00:00Z"}},
		"gifts":   nil,
	})})
	if data["placeOrder"].(map[string]any)["status"] != "ok" {
		t.Fatalf("placeOrder with gifts: null: %+v", data)
	}
	if seen == nil || seen.Fulfilment == nil {
		t.Fatal("handler did not see a Fulfilment")
	}
	if len(seen.Fulfilment.Windows) != 1 {
		t.Fatalf("Fulfilment.Windows: got %d elements, want 1", len(seen.Fulfilment.Windows))
	}
	if seen.Fulfilment.Gifts != nil {
		t.Fatalf("Fulfilment.Gifts: want nil (explicit null), got %#v", seen.Fulfilment.Gifts)
	}

	// the generated SDL agrees with what the runtime just proved, line for
	// line inside `input FulfilmentInput`: list-level nullability follows
	// the schema (windows `!`, gifts none) and elements are NonNull in both
	// the generator and the gateway, as they are for every loom list
	raw, err := gen.GraphQL(mustParseOrdersSchema(t))
	if err != nil {
		t.Fatal(err)
	}
	block := sdlBlock(t, string(raw), "input FulfilmentInput")
	for field, want := range map[string]string{
		"windows": "[FulfilmentWindowInput!]!",
		"gifts":   "[GiftNoteInput!]",
	} {
		line := "  " + field + ": " + want
		if !slices.Contains(strings.Split(block, "\n"), line) {
			t.Errorf("input FulfilmentInput: want line %q in:\n%s", line, block)
		}
	}
	// field by field, the published block and the served input agree
	published := sdlFields(block)
	if len(published) != len(served) {
		t.Errorf("input FulfilmentInput: generated SDL has fields %v, gateway serves %v", published, served)
	}
	for field, want := range published {
		if served[field] != want {
			t.Errorf("%s: gateway serves %q, generated SDL declares %q", field, served[field], want)
		}
	}
}

// sdlFields reads the `name: Type` lines of an SDL block into a map.
func sdlFields(block string) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(block, "\n")[1:] {
		name, typ, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok || strings.HasPrefix(name, "#") {
			continue
		}
		out[name] = strings.TrimSpace(typ)
	}
	return out
}

// sdlTypeRef renders an introspected type reference ({kind name ofType})
// in SDL notation, so the served type compares directly to the emitted SDL.
func sdlTypeRef(typ map[string]any) string {
	switch typ["kind"] {
	case "NON_NULL":
		return sdlTypeRef(typ["ofType"].(map[string]any)) + "!"
	case "LIST":
		return "[" + sdlTypeRef(typ["ofType"].(map[string]any)) + "]"
	default:
		name, _ := typ["name"].(string)
		return name
	}
}

// sdlBlock returns the body of the SDL definition whose header is head
// (e.g. "input FulfilmentInput"), from its opening line to its closing brace.
func sdlBlock(t *testing.T, sdlOut, head string) string {
	t.Helper()
	start := strings.Index(sdlOut, head+" {\n")
	if start < 0 {
		t.Fatalf("generated SDL has no %q:\n%s", head, sdlOut)
	}
	end := strings.Index(sdlOut[start:], "\n}")
	if end < 0 {
		t.Fatalf("generated SDL: %q is not closed", head)
	}
	return sdlOut[start : start+end+2]
}

// mustParseOrdersSchema parses the e2e orders schema straight off disk, the
// same directory the loomgen files were generated from, so the SDL check
// and the live gateway check stay in lockstep.
func mustParseOrdersSchema(t *testing.T) *schema.Schema {
	t.Helper()
	s, err := sdl.ParseDir("orders/schema")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestGraphQLPlayground: a browser GET serves the embedded IDE; curl GET
// with ?query= still executes.
func TestGraphQLPlayground(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testDB(t, ctx)
	cli, err := loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{cli}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gateway)
	defer srv.Close()

	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	req.Header.Set("Accept", "text/html")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	page, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(page), "loom graphql") || !strings.Contains(resp.Header.Get("Content-Type"), "text/html") {
		t.Fatalf("playground: %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	resp, err = http.Get(srv.URL + "?query=" + url.QueryEscape(`{ __schema { queryType { name } } }`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `"Query"`) {
		t.Fatalf("GET query: %s", body)
	}
}

// readSSE reads one non-heartbeat SSE event (event name + data line).
func readSSE(t *testing.T, scanner *bufio.Scanner) (event, data string) {
	t.Helper()
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data:"):
			data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		case line == "" && event != "":
			return event, data
		}
	}
	t.Fatalf("stream ended early: %v", scanner.Err())
	return "", ""
}

// TestGraphQLSubscriptions: {x}Changed rides SSE on /graphql — the
// current doc immediately, then a fresh execution per change, ending
// when the client disconnects. The gateway is the only public surface.
func TestGraphQLSubscriptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testDB(t, ctx)
	cli, err := loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{cli}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gateway)
	defer srv.Close()

	orderID := uuid.New()
	place := &ordersgen.PlaceOrder{
		CommandBase: loom.CommandBase{AggregateID: orderID, Namespace: "default"},
		CustomerId:  uuid.New(),
		Items:       []ordersgen.OrderItem{{Sku: "widget", Quantity: 2, PriceCents: 750}},
		Currency:    "USD",
	}
	if err := cli.Dispatch(ctx, place); err != nil {
		t.Fatal(err)
	}

	vars, _ := json.Marshal(map[string]any{"ns": "default", "id": orderID.String()})
	q := `subscription($ns: Namespace!, $id: UUID!) { orderChanged(namespace: $ns, id: $id) { status totalCents } }`
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		srv.URL+"?query="+url.QueryEscape(q)+"&variables="+url.QueryEscape(string(vars)), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type: %q", ct)
	}
	scanner := bufio.NewScanner(resp.Body)

	next := func() map[string]any {
		event, data := readSSE(t, scanner)
		if event != "next" {
			t.Fatalf("want next, got %q: %s", event, data)
		}
		var res struct {
			Data   map[string]any `json:"data"`
			Errors []any          `json:"errors"`
		}
		if err := json.Unmarshal([]byte(data), &res); err != nil || len(res.Errors) > 0 {
			t.Fatalf("bad result %s (err=%v)", data, err)
		}
		doc, _ := res.Data["orderChanged"].(map[string]any)
		if doc == nil {
			t.Fatalf("no orderChanged in %s", data)
		}
		return doc
	}

	// the current state arrives without waiting for a change
	if doc := next(); doc["status"] != "placed" || doc["totalCents"] != float64(1500) {
		t.Fatalf("initial: %+v", doc)
	}
	// a dispatch wakes the watch and re-executes the selection
	if err := cli.Dispatch(ctx, &ordersgen.ShipOrder{CommandBase: loom.CommandBase{AggregateID: orderID, Namespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	if doc := next(); doc["status"] != "shipped" {
		t.Fatalf("after ship: %+v", doc)
	}
}

// TestGatewayStreams: the raw SSE watch passthrough serves entity and
// aggregate streams by service; everything else on the service surface
// stays unreachable through it.
func TestGatewayStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testDB(t, ctx)
	cli, err := loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(loomgql.Streams(cli))
	defer srv.Close()

	orderID := uuid.New()
	if err := cli.Dispatch(ctx, &ordersgen.PlaceOrder{
		CommandBase: loom.CommandBase{AggregateID: orderID, Namespace: "default"},
		CustomerId:  uuid.New(),
		Items:       []ordersgen.OrderItem{{Sku: "widget", Quantity: 1, PriceCents: 100}},
		Currency:    "USD",
	}); err != nil {
		t.Fatal(err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		srv.URL+"/orders/aggregates/Order/"+orderID.String()+"/stream?namespace=default", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	event, data := readSSE(t, bufio.NewScanner(resp.Body))
	if event != "change" || !strings.Contains(data, `"placed"`) {
		t.Fatalf("watch stream: %s %s", event, data)
	}

	// ops endpoints don't pass through
	for _, path := range []string{"/orders/events", "/orders/stats", "/orders/console", "/nope/entities/X/1/stream"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s: status %d, want 404", path, resp.StatusCode)
		}
	}
}
