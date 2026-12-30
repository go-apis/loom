package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/orders"
)

// TestProductGapG42: a gateway published under a path prefix, with two
// issuers and some operations selected as tools of their own. The 401 and
// the sign-in document are at the configured address, the document names
// both issuers, and a selected tool answers to the rules the generic tools
// answer to and refuses in the same way.
func TestProductGapG42(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: orders.NewRegistry(),
			Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local"), Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		if err := cli.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		access := map[string]loomgql.Access{
			"owner":  {Namespaces: []string{"acme"}, Mutate: true, Roles: map[string]string{"acme": "owner"}, Actor: "user:owner"},
			"member": {Namespaces: []string{"acme"}, Mutate: true, Roles: map[string]string{"acme": "member"}, Actor: "user:member"},
			"free":   {Namespaces: []string{"acme"}, Mutate: true, Actor: "user:free"},
			"busy":   {Namespaces: []string{"acme"}, Mutate: true, Actor: "user:busy"},
		}
		gateway := func(set func(*loomgql.Config)) (http.Handler, error) {
			cfg := loomgql.Config{
				Services: []*loom.Client{cli},
				Auth: func(r *http.Request) (loomgql.Access, error) {
					a, ok := access[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
					if !ok {
						return loomgql.Access{}, errors.New("bad token")
					}
					return a, nil
				},
				Policy: func(ctx context.Context, d loomgql.Decision) error {
					if a, _ := loomgql.AccessFrom(ctx); a.Actor == "user:free" && d.Field == "placeOrder" && !d.Probe {
						return &refusal{"placing orders needs the pro plan"}
					}
					return loomgql.DefaultPolicy(d)
				},
				Limits: loomgql.Limits{Throttle: func(_ context.Context, tenant string) error {
					if tenant == "actor:user:busy" {
						return &loomgql.ThrottledError{RetryAfter: 3 * time.Second}
					}
					return nil
				}},
			}
			set(&cfg)
			return loomgql.New(cfg)
		}
		// serve publishes the gateway set describes, given its own origin
		serve := func(t *testing.T, mount func(http.Handler) http.Handler, set func(origin string, cfg *loomgql.Config)) string {
			t.Helper()
			var h http.Handler
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { h.ServeHTTP(w, r) }))
			t.Cleanup(srv.Close)
			g, err := gateway(func(cfg *loomgql.Config) { set(srv.URL, cfg) })
			if err != nil {
				t.Fatal(err)
			}
			h = mount(g)
			return srv.URL
		}
		whole := func(h http.Handler) http.Handler { return h }
		stripped := func(h http.Handler) http.Handler { return http.StripPrefix("/platform", h) }

		// challenged is the sign-in document's address as a 401 names it
		challenged := func(t *testing.T, endpoint string) string {
			t.Helper()
			resp, _ := post(t, endpoint, "", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
			c, err := oauthex.ParseWWWAuthenticate(resp.Header.Values("WWW-Authenticate"))
			if resp.StatusCode != http.StatusUnauthorized || err != nil || len(c) != 1 {
				t.Fatalf("no token: status %d, challenges %+v, %v; want one 401 challenge", resp.StatusCode, c, err)
			}
			return c[0].Params["resource_metadata"]
		}
		document := func(t *testing.T, at, resource string, issuers ...string) {
			t.Helper()
			resp, err := http.Get(at)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			var doc oauthex.ProtectedResourceMetadata
			err = json.NewDecoder(resp.Body).Decode(&doc)
			if err != nil || resp.StatusCode != http.StatusOK || doc.Resource != resource || !reflect.DeepEqual(doc.AuthorizationServers, issuers) {
				t.Errorf("%s: status %d, %+v, %v; want %s with issuers %v", at, resp.StatusCode, doc, err, resource, issuers)
			}
		}
		connect := func(t *testing.T, endpoint, token string) *sdk.ClientSession {
			t.Helper()
			cs, err := sdk.NewClient(&sdk.Implementation{Name: "test"}, nil).Connect(t.Context(), &sdk.StreamableClientTransport{
				Endpoint: endpoint, HTTPClient: &http.Client{Transport: bearer{token}}, DisableStandaloneSSE: true}, nil)
			if err != nil {
				t.Fatalf("connect as %s: %v", token, err)
			}
			t.Cleanup(func() { cs.Close() })
			return cs
		}
		tools := func(t *testing.T, cs *sdk.ClientSession) (string, *sdk.ListToolsResult) {
			t.Helper()
			res, err := cs.ListTools(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, tool := range res.Tools {
				names = append(names, tool.Name)
			}
			return strings.Join(names, " "), res
		}
		call := func(t *testing.T, cs *sdk.ClientSession, tool string, args map[string]any) *sdk.CallToolResult {
			t.Helper()
			res, err := cs.CallTool(t.Context(), &sdk.CallToolParams{Name: tool, Arguments: args})
			if err != nil {
				t.Fatalf("%s: %v", tool, err)
			}
			return res
		}
		text := func(res *sdk.CallToolResult) string { return res.Content[0].(*sdk.TextContent).Text }
		order := func(id string) map[string]any {
			return map[string]any{"input": map[string]any{
				"aggregateId": id, "namespace": "acme", "customerId": uuid.NewString(), "currency": "USD",
				"items": []any{map[string]any{"sku": "widget", "quantity": 1, "priceCents": 100}},
			}}
		}

		const one, two = "https://auth.example.test", "https://login.example.test"
		platform := func(operations ...string) func(string, *loomgql.Config) {
			return func(origin string, cfg *loomgql.Config) {
				cfg.Issuers = []string{one, two}
				cfg.MCP = loomgql.MCPOptions{
					Resource:    origin + "/platform/mcp",
					MetadataURL: origin + "/platform/.well-known/oauth-protected-resource/mcp",
					Operations:  operations,
				}
			}
		}

		t.Run("discovery", func(t *testing.T) {
			for name, mount := range map[string]func(http.Handler) http.Handler{"prefix kept": whole, "prefix stripped": stripped} {
				t.Run(name, func(t *testing.T) {
					at := serve(t, mount, platform())
					want := at + "/platform/.well-known/oauth-protected-resource/mcp"
					if got := challenged(t, at+"/platform/mcp"); got != want {
						t.Errorf("challenge names %q; want %q", got, want)
					}
					document(t, want, at+"/platform/mcp", one, two)
				})
			}
			t.Run("any path", func(t *testing.T) {
				at := serve(t, whole, func(origin string, cfg *loomgql.Config) {
					platform()(origin, cfg)
					cfg.MCP.MetadataURL = origin + "/platform/sign-in.json"
				})
				if got := challenged(t, at+"/platform/mcp"); got != at+"/platform/sign-in.json" {
					t.Errorf("challenge names %q", got)
				}
				document(t, at+"/platform/sign-in.json", at+"/platform/mcp", one, two)
			})
		})

		t.Run("issuers", func(t *testing.T) {
			for name, tc := range map[string]struct {
				issuer  string
				issuers []string
				want    []string
			}{
				"Issuer alone":     {one, nil, []string{one}},
				"Issuers alone":    {"", []string{one, two}, []string{one, two}},
				"both":             {one, []string{two, one, ""}, []string{one, two}},
				"Issuer not first": {two, []string{one}, []string{two, one}},
			} {
				t.Run(name, func(t *testing.T) {
					at := serve(t, whole, func(_ string, cfg *loomgql.Config) { cfg.Issuer, cfg.Issuers = tc.issuer, tc.issuers })
					want := at + "/.well-known/oauth-protected-resource/mcp"
					if got := challenged(t, at+"/mcp"); got != want {
						t.Errorf("challenge names %q; want %q", got, want)
					}
					document(t, want, at+"/mcp", tc.want...)
				})
			}
		})

		t.Run("tools", func(t *testing.T) {
			at := serve(t, whole, platform("placeOrder")) + "/platform/mcp"
			owner := connect(t, at, "owner")
			names, res := tools(t, owner)
			if names != "describe dispatch get list placeOrder search" {
				t.Fatalf("tools = %q; want the five and placeOrder", names)
			}
			if res.CacheScope != "private" {
				t.Errorf("a list made for one caller has cache scope %q", res.CacheScope)
			}
			for _, tool := range res.Tools {
				if tool.Name != "placeOrder" {
					continue
				}
				raw, _ := json.Marshal(tool.InputSchema)
				var schema struct {
					Required   []string
					Properties map[string]struct {
						Properties map[string]map[string]any
						Required   []string
					}
					Defs map[string]struct {
						Properties map[string]map[string]any
						Required   []string
					} `json:"$defs"`
				}
				if err := json.Unmarshal(raw, &schema); err != nil {
					t.Fatal(err)
				}
				input := schema.Defs["PlaceOrderInput"]
				if !reflect.DeepEqual(schema.Required, []string{"args"}) || schema.Properties["args"].Properties["input"]["$ref"] != "#/$defs/PlaceOrderInput" ||
					input.Properties["items"]["type"] != "array" || !slices.Contains(input.Required, "currency") || !slices.IsSorted(input.Required) ||
					!reflect.DeepEqual(input.Properties["priority"]["enum"], []any{"rush", "standard"}) {
					t.Errorf("placeOrder's schema = %s", raw)
				}
				if !strings.Contains(tool.Description, "Place a new order") || tool.Annotations == nil || tool.Annotations.ReadOnlyHint {
					t.Errorf("placeOrder's tool = %+v", tool)
				}
			}

			// another gateway over the same schema lists the same tools
			_, again := tools(t, connect(t, serve(t, whole, platform("placeOrder"))+"/platform/mcp", "owner"))
			first, _ := json.Marshal(res.Tools)
			if second, _ := json.Marshal(again.Tools); string(first) != string(second) {
				t.Errorf("two gateways list different tools:\n%s\n%s", first, second)
			}

			// it runs the command, and a repeat under one key does nothing
			id := uuid.NewString()
			place := map[string]any{"args": order(id), "key": "k-" + id}
			if res := call(t, owner, "placeOrder", place); res.IsError || !strings.Contains(text(res), `"status":"ok"`) {
				t.Fatalf("placeOrder = %s", text(res))
			}
			if res := call(t, owner, "placeOrder", place); res.IsError || !strings.Contains(text(res), `"status":"duplicate"`) {
				t.Errorf("placeOrder again under its key = %s", text(res))
			}
			// and the generic tools still reach what is and is not selected
			if res := call(t, owner, "get", map[string]any{"name": "order", "args": map[string]any{"namespace": "acme", "id": id}}); res.IsError || !strings.Contains(text(res), "placed") {
				t.Errorf("get order = %s", text(res))
			}
			if res := call(t, owner, "dispatch", map[string]any{"name": "placeOrder", "args": order(uuid.NewString())}); res.IsError {
				t.Errorf("dispatch placeOrder = %s", text(res))
			}
			if _, err := owner.CallTool(t.Context(), &sdk.CallToolParams{Name: "shipOrder", Arguments: map[string]any{}}); err == nil {
				t.Error("shipOrder, not selected, answered as a tool")
			}
			if res := call(t, owner, "placeOrder", map[string]any{"name": "shipOrder", "args": order(id)}); !res.IsError {
				t.Errorf("placeOrder took another operation's name: %s", text(res))
			}
		})

		t.Run("reads", func(t *testing.T) {
			at := serve(t, whole, platform("order", "orderSummarys")) + "/platform/mcp"
			owner := connect(t, at, "owner")
			if names, _ := tools(t, owner); names != "describe dispatch get list order orderSummarys search" {
				t.Fatalf("tools = %q", names)
			}
			id := uuid.NewString()
			call(t, owner, "dispatch", map[string]any{"name": "placeOrder", "args": order(id)})
			if res := call(t, owner, "order", map[string]any{"args": map[string]any{"namespace": "acme", "id": id}, "fields": []string{"status"}}); res.IsError || text(res) != `{"status":"placed"}` {
				t.Errorf("order = %s", text(res))
			}
			if res := call(t, owner, "orderSummarys", map[string]any{"args": map[string]any{"namespace": "acme"}}); res.IsError || !strings.HasPrefix(text(res), "[") {
				t.Errorf("orderSummarys = %s", text(res))
			}
		})

		t.Run("refusals", func(t *testing.T) {
			origin := serve(t, whole, platform("placeOrder", "shipOrder"))
			at := origin + "/platform/mcp"
			placeQuery := `mutation($input: PlaceOrderInput!) { placeOrder(input: $input) { status } }`
			shipQuery := `mutation($input: ShipOrderInput!) { shipOrder(input: $input) { status } }`
			ship := map[string]any{"input": map[string]any{"aggregateId": uuid.NewString(), "namespace": "acme"}}
			elsewhere := order(uuid.NewString())
			elsewhere["input"].(map[string]any)["namespace"] = "globex"
			for _, tc := range []struct {
				name, token, op, query string
				args                   map[string]any
				code                   any
			}{
				{"a Policy's own", "free", "placeOrder", placeQuery, order(uuid.NewString()), "PLAN_REQUIRED"},
				{"the throttle", "busy", "placeOrder", placeQuery, order(uuid.NewString()), loomgql.RateLimited},
				{"a role", "member", "shipOrder", shipQuery, ship, nil},
				{"a namespace", "owner", "placeOrder", placeQuery, elsewhere, nil},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cs := connect(t, at, tc.token)
					generic := call(t, cs, "dispatch", map[string]any{"name": tc.op, "args": tc.args})
					own := call(t, cs, tc.op, map[string]any{"args": tc.args})
					if !own.IsError || !generic.IsError || text(own) != text(generic) {
						t.Fatalf("%s = %q (refused %v); dispatch says %q (refused %v)", tc.op, text(own), own.IsError, text(generic), generic.IsError)
					}
					type refused struct {
						Errors []struct {
							Message    string
							Extensions map[string]any
						}
					}
					read := func(v any) (out refused) {
						raw, _ := json.Marshal(v)
						if err := json.Unmarshal(raw, &out); err != nil || len(out.Errors) != 1 {
							t.Fatalf("want one error, not %s", raw)
						}
						return out
					}
					body, _ := json.Marshal(map[string]any{"query": tc.query, "variables": tc.args})
					_, raw := post(t, origin+"/graphql", tc.token, string(body))
					want := read(json.RawMessage(raw))
					if got := read(own.StructuredContent); !reflect.DeepEqual(got, want) {
						t.Errorf("%s refused with %+v; GraphQL with %+v", tc.op, got, want)
					}
					if got := read(generic.StructuredContent); !reflect.DeepEqual(got, want) {
						t.Errorf("dispatch refused with %+v; GraphQL with %+v", got, want)
					}
					if got := want.Errors[0].Extensions["code"]; got != tc.code {
						t.Errorf("code = %v; want %v", got, tc.code)
					}
				})
			}
			// a caller is listed only the tools it could ever run
			if names, _ := tools(t, connect(t, at, "member")); names != "describe dispatch get list placeOrder search" {
				t.Errorf("a member is listed %q", names)
			}
			if names, _ := tools(t, connect(t, at, "owner")); names != "describe dispatch get list placeOrder search shipOrder" {
				t.Errorf("an owner is listed %q", names)
			}
		})

		t.Run("bad configuration", func(t *testing.T) {
			const resource, meta = "https://api.example.test/platform/mcp", "https://api.example.test/platform/.well-known/oauth-protected-resource/mcp"
			for name, tc := range map[string]struct {
				issuers []string
				opts    loomgql.MCPOptions
			}{
				"no operation of that name": {nil, loomgql.MCPOptions{Operations: []string{"placeOrders"}}},
				"an operation twice":        {nil, loomgql.MCPOptions{Operations: []string{"placeOrder", "placeOrder"}}},
				"a relative metadata URL":   {[]string{one}, loomgql.MCPOptions{Resource: resource, MetadataURL: "/platform/meta"}},
				"a metadata URL, no path":   {[]string{one}, loomgql.MCPOptions{Resource: resource, MetadataURL: "https://api.example.test/"}},
				"a metadata URL's query":    {[]string{one}, loomgql.MCPOptions{Resource: resource, MetadataURL: meta + "?a=b"}},
				"the endpoint's own path":   {[]string{one}, loomgql.MCPOptions{Resource: resource, MetadataURL: resource}},
				"a metadata URL, no issuer": {nil, loomgql.MCPOptions{Resource: resource, MetadataURL: meta}},
				"a metadata URL alone":      {[]string{one}, loomgql.MCPOptions{MetadataURL: meta}},
			} {
				if _, err := gateway(func(cfg *loomgql.Config) { cfg.Issuers, cfg.MCP = tc.issuers, tc.opts }); err == nil {
					t.Errorf("%s: New took it", name)
				}
			}
		})
	})
}
