package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/depots"
)

// apiDoc is an OpenAPI document as a reader finds its way in it.
type apiDoc struct {
	raw  []byte
	root map[string]any
}

// at follows keys down the document: nil when one is not there.
func (d apiDoc) at(keys ...string) any {
	var v any = d.root
	for _, k := range keys {
		m, _ := v.(map[string]any)
		v = m[k]
	}
	return v
}

func (d apiDoc) keys(keys ...string) []string {
	m, _ := d.at(keys...).(map[string]any)
	out := []string{}
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (d apiDoc) says(t *testing.T, want string, keys ...string) {
	t.Helper()
	if got, _ := d.at(keys...).(string); !strings.Contains(got, want) {
		t.Errorf("%s is %q, want it to say %q", strings.Join(keys, " "), got, want)
	}
}

func (d apiDoc) is(t *testing.T, want string, keys ...string) {
	t.Helper()
	got, _ := json.Marshal(d.at(keys...))
	var a, b any
	if err := errors.Join(json.Unmarshal(got, &a), json.Unmarshal([]byte(want), &b)); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Errorf("%s is %s, want %s", strings.Join(keys, " "), got, want)
	}
}

// listed is the entry of that name in one of the document's lists.
func (d apiDoc) listed(name string, keys ...string) apiDoc {
	all, _ := d.at(keys...).([]any)
	for _, v := range all {
		if m, _ := v.(map[string]any); m["name"] == name {
			return apiDoc{root: m}
		}
	}
	return apiDoc{}
}

type openAPI struct {
	*restAPI
	gateway http.Handler
	rest    http.Handler
	tokens  map[string]loomgql.Access
}

func newOpenAPI(t *testing.T, store e2e.ResourceStore) *openAPI {
	t.Helper()
	a := &openAPI{restAPI: newRestAPI(t, store)}
	acme := func(kind string, mutate bool, role string) loomgql.Access {
		return loomgql.Access{Namespaces: []string{"acme"}, Mutate: mutate, Actor: "user:" + kind, Roles: map[string]string{"acme": role},
			Attrs: map[string]string{"kind": kind, "depot": a.depot}}
	}
	a.tokens = map[string]loomgql.Access{
		"admin":   acme("admin", true, "manager"),
		"courier": acme("courier", true, "member"),
		"reader":  acme("courier", false, "member"),
		"visitor": acme("visitor", true, "member"),
		"god":     {All: true, Mutate: true, Actor: "user:god"},
	}
	var err error
	a.gateway, err = loomgql.New(loomgql.Config{
		Services: []*loom.Client{a.cli}, Status: true, Fork: true, Operations: true,
		Auth: func(r *http.Request) (loomgql.Access, error) {
			access, ok := a.tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
			if !ok {
				return loomgql.Access{}, errors.New("bad token")
			}
			return access, nil
		},
		Policy: func(_ context.Context, d loomgql.Decision) error {
			if d.Field == "whoami" {
				return nil
			}
			return loomgql.DefaultPolicy(d)
		},
		Joins: []loomgql.Join{{OnType: "Parcel", Field: "twin", Returns: "Parcel", Doc: "The parcel sent with it.",
			Resolve: func(context.Context, map[string]any) (any, error) { return nil, nil }}},
		Fields: []loomgql.Field{
			{On: "Query", Name: "whoami", Doc: "Who the caller is.", Returns: "Map",
				Args: map[string]string{"times": "Int", "extra": "Map"}, ArgDocs: map[string]string{"times": "How often it was asked."},
				Resolve: func(ctx context.Context, args map[string]any) (any, error) {
					access, _ := loomgql.AccessFrom(ctx)
					return map[string]any{"actor": access.Actor, "args": args}, nil
				}},
			{On: "Query", Name: "parcelDigest", Doc: "What the nightly job counts.", Returns: "Long", Args: map[string]string{"namespace": "Namespace!"},
				Resolve: func(context.Context, map[string]any) (any, error) { return 1, nil }},
			{On: "Mutation", Name: "noteParcel", Doc: "Leave a note.", Returns: "String", Roles: []string{"manager"},
				Args:    map[string]string{"namespace": "Namespace!", "note": "String!"},
				Resolve: func(_ context.Context, args map[string]any) (any, error) { return args["note"], nil }},
			{On: "Subscription", Name: "parcelNews", Doc: "What happens to parcels.", Returns: "String", Roles: []string{"member", "manager"},
				Args: map[string]string{"namespace": "Namespace!"}, ArgDocs: map[string]string{"namespace": "Whose parcels."},
				Subscribe: func(_ context.Context, _ map[string]any, emit func(any) error) error { return emit("a box came") }},
			{On: "Subscription", Name: "jobNews", Doc: "What the jobs do.", Returns: "String",
				Subscribe: func(context.Context, map[string]any, func(any) error) error { return nil }},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	a.rest = a.serve(t)
	mux := http.NewServeMux()
	mux.Handle("/graphql", a.gateway)
	mux.Handle("/api/", http.StripPrefix("/api", a.rest))
	a.public = mux
	return a
}

// serve is the REST handler with what is the service's own kept off it.
func (a *openAPI) serve(t *testing.T) http.Handler {
	t.Helper()
	rest, err := loomgql.REST(a.gateway, loomgql.Internal("relabelParcel", "parcelDigest"), loomgql.Internal("jobNews"))
	if err != nil {
		t.Fatal(err)
	}
	return rest
}

// document is the public document, or what token's caller is given.
func (a *openAPI) document(t *testing.T, rest http.Handler, token string) apiDoc {
	t.Helper()
	opts := loomgql.OpenAPIOptions{Title: "Parcels", Version: "2.1.0", Server: "/api", GraphQL: "/graphql"}
	if token != "" {
		access := a.tokens[token]
		opts.For = &access
	}
	raw, err := loomgql.OpenAPI(rest, opts)
	if err != nil {
		t.Fatal(err)
	}
	d := apiDoc{raw: raw}
	if err := json.Unmarshal(raw, &d.root); err != nil {
		t.Fatal(err)
	}
	return d
}

// The document has the operations served, each with who may run it, and the
// fields a caller is answered. What is the service's own is in neither.
func TestProductGapG43(t *testing.T) {
	if _, err := loomgql.OpenAPI(http.NotFoundHandler(), loomgql.OpenAPIOptions{}); err == nil {
		t.Error("OpenAPI took a handler that is not REST's")
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		a := newOpenAPI(t, store)
		if _, err := loomgql.REST(a.gateway, loomgql.Internal("relabelParcle")); err == nil || !strings.Contains(err.Error(), "relabelParcle") {
			t.Errorf("a misspelt internal operation: %v", err)
		}
		t.Run("well formed", a.wellFormed)
		t.Run("the served routes", a.routes)
		t.Run("internal operations", a.internal)
		t.Run("custom read", a.customRead)
		t.Run("roles and rules", a.gates)
		t.Run("rules on the row", func(t *testing.T) { rowRuleDocs(t, store) })
		t.Run("protected field", a.protected)
		t.Run("one caller's document", a.callers)
		t.Run("descriptions", a.descriptions)
		t.Run("streams", a.streams)
	})
}

func (a *openAPI) wellFormed(t *testing.T) {
	doc := a.document(t, a.rest, "")
	doc.is(t, `"3.1.0"`, "openapi")
	doc.is(t, `{"title": "Parcels", "version": "2.1.0"}`, "info")
	doc.is(t, `[{"url": "/api"}]`, "servers")
	ids := map[any]bool{}
	refs := map[string]bool{}
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case []any:
			for _, e := range v {
				walk(e)
			}
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				refs[ref] = true
				if doc.at(strings.Split(strings.TrimPrefix(ref, "#/"), "/")...) == nil {
					t.Errorf("%s is nowhere", ref)
				}
			}
			if id, ok := v["operationId"].(string); ok {
				if ids[id] {
					t.Errorf("two operations are %s", id)
				}
				ids[id] = true
			}
			for _, e := range v {
				walk(e)
			}
		}
	}
	walk(doc.root)
	for _, name := range doc.keys("components", "schemas") {
		if !refs["#/components/schemas/"+name] {
			t.Errorf("nothing has a %s", name)
		}
	}
	for range 3 {
		if again := a.document(t, a.serve(t), ""); !bytes.Equal(again.raw, doc.raw) {
			t.Fatal("the same gateway gave another document")
		}
	}
}

// roots is the names of the gateway's own root fields.
func (a *openAPI) roots(t *testing.T, of string) []string {
	t.Helper()
	res := a.send(t, a.public, "god", http.MethodPost, "/graphql", map[string]any{"query": `{ __schema { ` + of + ` { fields { name } } } }`})
	var out []string
	fields, _ := (apiDoc{root: res.Data.(map[string]any)}).at("__schema", of, "fields").([]any)
	for _, f := range fields {
		out = append(out, f.(map[string]any)["name"].(string))
	}
	if len(out) == 0 {
		t.Fatalf("no %s: %+v", of, res)
	}
	return out
}

// Called with no arguments, a route served answers anything but 404 and 405:
// by every method OpenAPI can describe, that is what the document says.
func (a *openAPI) routes(t *testing.T) {
	doc := a.document(t, a.rest, "")
	served := func(method, path string) bool {
		var body any
		if method == http.MethodPost {
			body = map[string]any{}
		}
		got := a.send(t, a.public, "god", method, "/api"+strings.ReplaceAll(path, "{id}", uuid.NewString()), body)
		return got.Status != http.StatusNotFound && got.Status != http.StatusMethodNotAllowed
	}
	names := append(append(a.roots(t, "queryType"), a.roots(t, "mutationType")...), a.roots(t, "subscriptionType")...)
	known := map[string]bool{}
	for _, name := range names {
		for _, path := range []string{"/" + name, "/" + name + "/{id}"} {
			known[path] = true
			for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions, http.MethodTrace} {
				documented := doc.at("paths", path, strings.ToLower(method)) != nil
				if served(method, path) != documented {
					t.Errorf("%s %s: documented %t, and served the other way", method, path, documented)
				}
			}
		}
	}
	for _, path := range doc.keys("paths") {
		if !known[path] {
			t.Errorf("%s is no operation of the gateway", path)
		}
	}
	for _, path := range []string{"/parcels", "/parcel", "/parcel/{id}", "/registerParcel", "/settings", "/answerApproval", "/whoami", "/noteParcel"} {
		if doc.at("paths", path) == nil {
			t.Errorf("%s is not documented", path)
		}
	}
	// a HEAD is asked as its GET is, and answered with no body
	doc.is(t, `"parcel.byId.head"`, "paths", "/parcel/{id}", "head", "operationId")
	if get, head := doc.at("paths", "/parcels", "get", "parameters"), doc.at("paths", "/parcels", "head", "parameters"); !reflect.DeepEqual(get, head) {
		t.Errorf("GET takes %v, and HEAD %v", get, head)
	}
	if get, head := doc.keys("paths", "/parcels", "get", "responses"), doc.keys("paths", "/parcels", "head", "responses"); !slices.Equal(get, head) {
		t.Errorf("GET answers %v, and HEAD %v", get, head)
	}
	doc.is(t, `{"description": "The answer, without its body."}`, "paths", "/parcels", "head", "responses", "200")
	// the body is the input itself, or a mutation's several arguments
	doc.is(t, `{"$ref": "#/components/schemas/RegisterParcelInput"}`, "paths", "/registerParcel", "post", "requestBody", "content", "application/json", "schema")
	doc.is(t, `["namespace", "note"]`, "paths", "/noteParcel", "post", "requestBody", "content", "application/json", "schema", "required")
	id := doc.listed("id", "paths", "/parcel/{id}", "get", "parameters")
	id.is(t, `"path"`, "in")
	id.is(t, `true`, "required")
}

func (a *openAPI) internal(t *testing.T) {
	doc := a.document(t, a.rest, "")
	for _, name := range []string{"relabelParcel", "RelabelParcel", "parcelDigest", "jobNews", "serviceStatus", "forkStream", "compareFork"} {
		if bytes.Contains(doc.raw, []byte(name)) {
			t.Errorf("the document mentions %s", name)
		}
	}
	id := a.parcel(t, "box", a.depot, 1)
	relabel := map[string]any{"aggregateId": id, "namespace": "acme", "label": "crate"}
	if got := a.post(t, "god", "relabelParcel", relabel); got.Status != http.StatusNotFound {
		t.Errorf("the internal command over REST: %+v", got)
	}
	if got := a.get(t, "god", "/parcelDigest?namespace=acme"); got.Status != http.StatusNotFound {
		t.Errorf("the internal read over REST: %+v", got)
	}
	// it is internal, not gone
	const query = `mutation($in: RelabelParcelInput!) { relabelParcel(input: $in) { status } }`
	if got := a.graphql(t, "god", query, map[string]any{"in": relabel}); len(got.Errors) > 0 {
		t.Errorf("the internal command over GraphQL: %+v", got)
	}
}

func (a *openAPI) customRead(t *testing.T) {
	doc := a.document(t, a.rest, "")
	doc.is(t, `"Who the caller is."`, "paths", "/whoami", "get", "description")
	times := doc.listed("times", "paths", "/whoami", "get", "parameters")
	times.is(t, `{"name": "times", "in": "query", "description": "How often it was asked.", "schema": {"type": "integer", "format": "int32"}}`)
	doc.listed("extra", "paths", "/whoami", "get", "parameters").is(t, `{"application/json": {"schema": {}}}`, "content")
	got := a.get(t, "courier", `/whoami?times=2&extra={"a":1}`)
	want := map[string]any{"actor": "user:courier", "args": map[string]any{"times": 2.0, "extra": map[string]any{"a": 1.0}}}
	if got.Status != http.StatusOK || !reflect.DeepEqual(got.Data, want) {
		t.Errorf("asked as documented: %+v", got)
	}
}

const (
	adminRule   = `{"when": "kind is admin", "caller": {"kind": "admin"}}`
	courierRule = `{"when": "kind is courier and its depot_id is the caller's depot", "caller": {"kind": "courier"}, "own": {"depot_id": "depot"}}`
)

func (a *openAPI) gates(t *testing.T) {
	doc := a.document(t, a.rest, "")
	both := "[" + adminRule + "," + courierRule + "]"
	doc.is(t, both, "paths", "/parcels", "get", "x-loom-allow")
	doc.is(t, both, "paths", "/parcel/{id}", "get", "x-loom-allow")
	doc.is(t, both, "paths", "/registerParcel", "post", "x-loom-allow")
	doc.is(t, both, "paths", "/createParcelPhotoUpload", "post", "x-loom-allow")
	doc.is(t, `["manager"]`, "paths", "/signRelease", "post", "x-loom-roles")
	doc.is(t, `["manager"]`, "paths", "/noteParcel", "post", "x-loom-roles")
	doc.is(t, `null`, "paths", "/fileRelease", "post", "x-loom-roles")
	doc.is(t, `null`, "paths", "/whoami", "get", "x-loom-allow")
}

// rowRuleDocs reads the document of the depots service, whose rules compare
// the row and ask for related ones: each condition is there whole.
func rowRuleDocs(t *testing.T, store e2e.ResourceStore) {
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: depots.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{cli}})
	if err != nil {
		t.Fatal(err)
	}
	rest, err := loomgql.REST(gateway)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := loomgql.OpenAPI(rest, loomgql.OpenAPIOptions{})
	if err != nil {
		t.Fatal(err)
	}
	doc := apiDoc{raw: raw}
	if err := json.Unmarshal(raw, &doc.root); err != nil {
		t.Fatal(err)
	}
	const shipments = `[` + adminRule + `, {
		"when": "kind is one of agent, lead and a Grant is related to it and no Hold is related to it and its region is one of the caller's regions and its closed_at is blank and its status is open or moving",
		"callerIn": {"kind": ["agent", "lead"]},
		"where": [
			{"related": "Grant", "on": {"depot_id": "depot_id"}, "where": [
				{"field": "status", "op": "eq", "values": ["active"]},
				{"field": "members", "op": "contains", "callerAttr": "user"}]},
			{"not": true, "related": "Hold", "on": {"shipment_id": "id"}},
			{"field": "region", "op": "in", "callerList": "regions"},
			{"field": "closed_at", "op": "blank"},
			{"field": "status", "op": "in", "values": ["open", "moving"]}]}]`
	doc.is(t, shipments, "paths", "/shipments", "get", "x-loom-allow")
	doc.is(t, shipments, "paths", "/shipment/{id}", "head", "x-loom-allow")
	changed := doc.listed("shipmentChanged", "x-loom-streams")
	changed.is(t, shipments, "x-loom-allow")
	doc.is(t, `[
		{"when": "kind is one of admin, lead", "callerIn": {"kind": ["admin", "lead"]}},
		{"when": "kind is agent and its tags contains shared", "caller": {"kind": "agent"}, "where": [{"field": "tags", "op": "contains", "values": ["shared"]}]}
	]`, "components", "schemas", "Shipment", "properties", "valueCents", "x-loom-allow")
}

// plain is a type's documented fields that a read answers unasked.
func (d apiDoc) plain(typ string) []string {
	out := []string{}
	for _, f := range d.keys("components", "schemas", typ, "properties") {
		if d.at("components", "schemas", typ, "properties", f, "anyOf") == nil {
			out = append(out, f)
		}
	}
	return out
}

func (a *openAPI) protected(t *testing.T) {
	doc := a.document(t, a.rest, "")
	field := []string{"components", "schemas", "Parcel", "properties", "insuredCents"}
	doc.is(t, "["+adminRule+"]", append(field, "x-loom-allow")...)
	doc.is(t, `"Shown when kind is admin."`, append(field, "description")...)
	doc.is(t, `null`, "components", "schemas", "Parcel", "properties", "label", "x-loom-allow")

	id := a.parcel(t, "box", a.depot, 900)
	for token, shown := range map[string]bool{"admin": true, "god": true, "courier": false, "reader": false} {
		mine := a.document(t, a.rest, token)
		if (mine.at(field...) != nil) != shown {
			t.Errorf("%s's document: insuredCents is there %t, want %t", token, !shown, shown)
		}
		got := a.get(t, token, "/parcel/"+id+"?namespace=acme")
		record, _ := got.Data.(map[string]any)
		if served := (apiDoc{root: record}).keys(); got.Status != http.StatusOK || !slices.Equal(served, mine.plain("Parcel")) {
			t.Errorf("%s is served %v (%d), and told of %v", token, served, got.Status, mine.plain("Parcel"))
		}
		want := map[bool]int{true: http.StatusOK, false: http.StatusForbidden}[shown]
		if got := a.get(t, token, "/parcels?namespace=acme&fields=insuredCents"); got.Status != want {
			t.Errorf("%s asking for the field: %+v", token, got)
		}
	}
}

func (a *openAPI) callers(t *testing.T) {
	id := a.parcel(t, "box", a.depot, 1)
	register := func() map[string]any {
		return map[string]any{"aggregateId": uuid.NewString(), "namespace": "acme", "depotId": a.depot, "label": "new"}
	}
	for token := range a.tokens {
		doc := a.document(t, a.rest, token)
		for path, got := range map[string]restAnswer{
			"/parcels":        a.get(t, token, "/parcels?namespace=acme"),
			"/parcel/{id}":    a.get(t, token, "/parcel/"+id+"?namespace=acme"),
			"/settings":       a.get(t, token, "/settings?namespace=acme"),
			"/whoami":         a.get(t, token, "/whoami"),
			"/registerParcel": a.post(t, token, "registerParcel", register()),
			"/noteParcel":     a.post(t, token, "noteParcel", map[string]any{"namespace": "acme", "note": "x"}),
			"/relabelParcel":  a.post(t, token, "relabelParcel", map[string]any{"aggregateId": id, "namespace": "acme", "label": "x"}),
		} {
			if documented := doc.at("paths", path) != nil; documented != (got.Status == http.StatusOK) {
				t.Errorf("%s: %s is documented %t, and answers %+v", token, path, documented, got)
			}
		}
	}
	// nor is a type it could not reach described to it
	visitor := a.document(t, a.rest, "visitor")
	if bytes.Contains(visitor.raw, []byte("arcelPhoto")) || visitor.at("components", "schemas", "Parcel") != nil || visitor.listed("parcelsChanged", "x-loom-streams").root != nil {
		t.Errorf("the visitor is told of parcels: %v", visitor.keys("components", "schemas"))
	}
}

func (a *openAPI) descriptions(t *testing.T) {
	doc := a.document(t, a.rest, "")
	for _, path := range doc.keys("paths") {
		for _, method := range doc.keys("paths", path) {
			doc.says(t, " ", "paths", path, method, "description")
		}
	}
	// custom fields
	doc.is(t, `"Leave a note."`, "paths", "/noteParcel", "post", "description")
	doc.is(t, `"The parcel sent with it."`, "components", "schemas", "Parcel", "properties", "twin", "description")
	// settings: the operations, and what each setting is
	doc.says(t, "Every setting", "paths", "/settings", "get", "description")
	body := []string{"requestBody", "content", "application/json", "schema", "properties"}
	doc.says(t, "Why.", append(append([]string{"paths", "/setSetting", "post"}, body...), "reason", "description")...)
	doc.is(t, `[{"service": "orders", "name": "parcel_cap", "type": "int", "default": 3, "description": "How many parcels a courier carries."}]`, "x-loom-settings")
	doc.listed("settings", "tags").says(t, "`parcel_cap` of orders (int; 3 by default): How many parcels a courier carries.", "description")
	// approvals
	doc.says(t, "Approvals in a namespace", "paths", "/approvals", "get", "description")
	doc.says(t, "yes or no", "paths", "/answerApproval", "post", "description")
	doc.says(t, "false rejects it", append(append([]string{"paths", "/answerApproval", "post"}, body...), "approve", "description")...)
	doc.says(t, "The role that may answer", "components", "schemas", "Approval", "properties", "role", "description")
	doc.listed("approvals", "tags").says(t, "waited on", "description")
}

// open runs a stream's own document until it ends or a second has gone.
func (a *openAPI) open(t *testing.T, stream apiDoc, vars map[string]any) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{"query": stream.at("query"), "variables": vars})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	r := httptest.NewRequestWithContext(ctx, stream.at("method").(string), stream.at("url").(string), bytes.NewReader(body))
	r.Header.Set("Accept", stream.at("accept").(string))
	r.Header.Set("Authorization", "Bearer courier")
	w := httptest.NewRecorder()
	a.public.ServeHTTP(w, r)
	return w.Body.String()
}

func (a *openAPI) streams(t *testing.T) {
	doc := a.document(t, a.rest, "")
	for _, name := range a.roots(t, "subscriptionType") {
		if stream := doc.listed(name, "x-loom-streams"); name != "jobNews" {
			stream.says(t, " ", "description")
		} else if stream.root != nil {
			t.Errorf("the internal stream: %v", stream.root)
		}
	}
	news := doc.listed("parcelNews", "x-loom-streams")
	news.is(t, `"What happens to parcels."`, "description")
	news.is(t, `["member", "manager"]`, "x-loom-roles")
	news.is(t, `"Whose parcels."`, "variables", "properties", "namespace", "description")
	if got := a.open(t, news, map[string]any{"namespace": "acme"}); !strings.Contains(got, `{"parcelNews":"a box came"}`) || !strings.Contains(got, "event: complete") {
		t.Errorf("the custom stream, opened as documented: %q", got)
	}
	changed := doc.listed("parcelChanged", "x-loom-streams")
	changed.is(t, "["+adminRule+","+courierRule+"]", "x-loom-allow")
	changed.is(t, `{"anyOf": [{"$ref": "#/components/schemas/Parcel"}, {"type": "null"}]}`, "events", "next", "payload")
	id := a.parcel(t, "drum", a.depot, 5)
	if got := a.open(t, changed, map[string]any{"namespace": "acme", "id": id}); !strings.Contains(got, `"label":"drum"`) || strings.Contains(got, "errors") {
		t.Errorf("the generated stream, opened as documented: %q", got)
	}
}
