package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gen"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/passes"
	passesgen "github.com/go-apis/loom/internal/e2e/passes/loomgen"
	loommcp "github.com/go-apis/loom/mcp"
	"github.com/go-apis/loom/sdl"
)

// TestProductGapG46 serves reads declared in the schema: a card made of two
// records, and a retained feed. Each is asked for over GraphQL, REST and MCP,
// by callers who may see different rows and fields.
func TestProductGapG46(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := openReads(t, store)
		t.Run("Card", f.card)
		t.Run("Aggregate", f.aggregate)
		t.Run("Missing", f.missing)
		t.Run("Arguments", f.arguments)
		t.Run("Policy", f.policy)
		t.Run("ScalarJoin", f.scalarJoin)
		t.Run("Pages", f.pages)
		t.Run("Predicates", f.predicates)
		t.Run("HiddenPredicates", f.hiddenPredicates)
		t.Run("Limits", f.limits)
		t.Run("ExpiredCursor", f.expired)
		t.Run("ComposedSDL", f.composed)
		t.Run("GeneratedClient", f.generatedClient)
		t.Run("OpenAPI", f.openAPI)
	})
}

type readsFixture struct {
	*restAPI
	gateway http.Handler
	rest    http.Handler
	mcp     map[string]*sdk.ClientSession
	// permits, by their codes
	permits map[string]string
	now     time.Time
	gate    string // the aggregate g0 went through
}

func openReads(t *testing.T, store e2e.ResourceStore) *readsFixture {
	t.Helper()
	keys, err := loom.LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: passes.NewRegistry(), Keys: keys, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(t.Context(), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f := &readsFixture{mcp: map[string]*sdk.ClientSession{}, permits: map[string]string{}, now: time.Now().UTC().Truncate(time.Microsecond)}
	do := func(ns string, cmd loom.Command, base *loom.CommandBase) uuid.UUID {
		t.Helper()
		*base = loom.CommandBase{AggregateID: uuid.New(), Namespace: ns}
		if err := cli.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
		return base.AggregateID
	}
	ada := &passesgen.SaveHolder{Name: "Ada", Desk: "D4"}
	adaID := do("acme", ada, &ada.CommandBase)
	for _, p := range []*passesgen.SavePermit{
		{Code: "A1", Keeper: "ann", HolderId: adaID, Zones: []passesgen.Zone{"staff", "plant"}, Pin: "4711", Seal: "wax",
			Layout: map[string]any{"doors": []any{map[string]any{"n": 1.0, "open": true}}, "site": "north"}},
		{Code: "A2", Keeper: "ann"},
		{Code: "B1", Keeper: "bob", HolderId: adaID, Pin: "0815"},
	} {
		f.permits[p.Code] = do("acme", p, &p.CommandBase).String()
	}
	day := 24 * time.Hour
	for _, p := range []*passesgen.Pass{
		{At: f.now.Add(-40 * day), Gate: "g0", Keeper: "ann", Zone: "public"},
		{At: f.now.Add(-35 * day), Gate: "g1", Keeper: "ann", Zone: "public"},
		{At: f.now.Add(-5 * day), Gate: "g2", Keeper: "ann", Zone: "public", Tags: []string{"vip", "late"}, Note: "tall", HolderId: adaID},
		{At: f.now.Add(-4 * day), Gate: "g3", Keeper: "bob", Zone: "staff", Note: "short", Relief: "ann", Tip: "knock"},
		{At: f.now.Add(-3 * day), Gate: "g4", Keeper: "ann", Zone: "staff", Tags: []string{"late"}, Relief: "ann", Tip: "knock"},
		{At: f.now.Add(-3 * day), Gate: "g5", Keeper: "ann", Zone: "plant", Note: "tall", Relief: "bob", Tip: "knock"},
		{At: f.now.Add(-1 * day), Gate: "g6", Keeper: "ann", Zone: "plant", Tags: []string{"vip"}},
	} {
		if id := do("acme", p, &p.CommandBase); p.Gate == "g0" {
			f.gate = id.String()
		}
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		rows, err := cli.QueryEntities(t.Context(), "Passage", loom.Query{Namespace: "acme"})
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 7 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d passages projected; want 7", len(rows))
		}
	}

	callers := map[string]loomgql.Access{}
	for token, who := range map[string][3]string{"admin": {"admin", "root", "acme"}, "ann": {"keeper", "ann", "acme"}, "bob": {"keeper", "bob", "acme"}, "guest": {"guest", "g", "acme"}, "outsider": {"admin", "o", "globex"}} {
		callers[token] = loomgql.Access{Namespaces: []string{who[2]}, Mutate: true, Attrs: map[string]string{"kind": who[0], "user": who[1]}}
	}
	f.gateway, err = loomgql.New(loomgql.Config{
		Services: []*loom.Client{cli},
		Auth: func(r *http.Request) (loomgql.Access, error) {
			a, ok := callers[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
			if !ok {
				return loomgql.Access{}, errors.New("bad token")
			}
			return a, nil
		},
		Joins: []loomgql.Join{
			{OnType: "PermitCard", Field: "zoneCount", Returns: "Int", Doc: "How many zones it opens.", Resolve: func(_ context.Context, source map[string]any) (any, error) {
				return len(source["zones"].([]any)), nil
			}},
			{OnType: "PassageLine", Field: "words", Returns: "String", List: true, Resolve: func(_ context.Context, source map[string]any) (any, error) {
				return strings.Split(source["label"].(string), "/"), nil
			}},
			{OnType: "PermitCard", Field: "source", Returns: "String", Resolve: func(_ context.Context, source map[string]any) (any, error) {
				return fmt.Sprint(source["namespace"], "/", source["id"]), nil
			}},
		},
		Fields: []loomgql.Field{{On: "Query", Name: "gateHouse", Returns: "Map", Doc: "Who is at the gate now.", Args: map[string]string{"namespace": "Namespace!", "shift": "Int"},
			ArgDocs: map[string]string{"shift": "Which shift, from 1."},
			Resolve: func(context.Context, map[string]any) (any, error) { return map[string]any{"open": true}, nil }}},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.rest, err = loomgql.REST(f.gateway)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/graphql", f.gateway)
	mux.Handle("/api/", http.StripPrefix("/api", f.rest))
	f.restAPI = &restAPI{cli: cli, public: mux}
	agents, err := loommcp.New(loommcp.Config{Gateway: f.gateway, Name: "passes"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(agents)
	t.Cleanup(srv.Close)
	for token := range callers {
		cs, err := sdk.NewClient(&sdk.Implementation{Name: "test"}, nil).Connect(t.Context(), &sdk.StreamableClientTransport{
			Endpoint: srv.URL, HTTPClient: &http.Client{Transport: bearer{token}}, DisableStandaloneSSE: true}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cs.Close() })
		f.mcp[token] = cs
	}
	return f
}

// readAnswer is what a transport says of a read. Text is all of a refusal,
// extensions included.
type readAnswer struct {
	data   any
	text   string
	code   string
	status int
	more   map[string]any
}

func (a readAnswer) field(t *testing.T, path ...string) any {
	t.Helper()
	v := a.data
	for _, p := range path {
		m, ok := v.(map[string]any)
		if !ok {
			t.Fatalf("no %v in %+v", path, a)
		}
		v = m[p]
	}
	return v
}

// column is one field of every row of a page.
func (a readAnswer) column(t *testing.T, field string) []any {
	t.Helper()
	rows, ok := a.data.([]any)
	if !ok {
		t.Fatalf("not a page: %+v", a)
	}
	out := []any{}
	for _, r := range rows {
		out = append(out, r.(map[string]any)[field])
	}
	return out
}

func readRefusal(res restAnswer) readAnswer {
	out := readAnswer{data: res.Data, text: res.refusal(), status: res.Status}
	if len(res.Errors) > 0 {
		out.more = res.Errors[0].Extensions
		out.code, _ = out.more["code"].(string)
	}
	return out
}

// argTypes are the GraphQL types of the arguments these tests give.
var argTypes = map[string]string{"namespace": "Namespace!", "id": "UUID", "key": "PermitNaturalKey", "locale": "String!", "zone": "Zone",
	"where": "[FilterInput!]", "anyOf": "[ReadGroup!]", "limit": "Int", "after": "String", "order": "String", "prefix": "String"}

// fieldPaths is a selection as REST and MCP take one: "holder.name".
func fieldPaths(selection string) []string {
	var out, in []string
	for _, word := range strings.Fields(selection) {
		switch word {
		case "{":
			in, out = append(in, out[len(out)-1]+"."), out[:len(out)-1]
		case "}":
			in = in[:len(in)-1]
		default:
			if len(in) > 0 {
				word = in[len(in)-1] + word
			}
			out = append(out, word)
		}
	}
	return out
}

// read asks for a read over one transport. fields is a GraphQL selection.
func (f *readsFixture) read(t *testing.T, over, token, name, fields string, args map[string]any) readAnswer {
	t.Helper()
	all := map[string]any{"namespace": "acme"}
	for k, v := range args {
		all[k] = v
	}
	switch over {
	case "graphql":
		var decl, use []string
		for k := range all {
			typ := argTypes[k]
			if name == "gateLine" && k == "id" {
				typ = "UUID!" // a Gate has no key to give in its place
			}
			decl, use = append(decl, "$"+k+": "+typ), append(use, k+": $"+k)
		}
		return readRefusal(f.graphql(t, token, fmt.Sprintf("query(%s) { %s(%s) { %s } }", strings.Join(decl, ", "), name, strings.Join(use, ", "), fields), all))
	case "rest":
		query, path := url.Values{}, "/"+name
		if fields != "" {
			query.Set("fields", strings.Join(fieldPaths(fields), ","))
		}
		for k, v := range all {
			switch v := v.(type) {
			case string:
				query.Set(k, v)
			default:
				raw, _ := json.Marshal(v)
				query.Set(k, string(raw))
			}
		}
		if id := query.Get("id"); id != "" {
			query.Del("id")
			path += "/" + id
		}
		return readRefusal(f.get(t, token, path+"?"+query.Encode()))
	}
	in := map[string]any{"name": name, "args": all}
	if fields != "" {
		in["fields"] = fieldPaths(fields)
	}
	tool := "get"
	if strings.HasSuffix(name, "s") || name == "passageFeed" {
		tool = "list"
	}
	res, err := f.mcp[token].CallTool(t.Context(), &sdk.CallToolParams{Name: tool, Arguments: in})
	if err != nil || len(res.Content) == 0 {
		t.Fatalf("%s: %+v, %v", name, res, err)
	}
	out := readAnswer{}
	for _, c := range res.Content {
		out.text += c.(*sdk.TextContent).Text
	}
	if !res.IsError {
		if err := json.Unmarshal([]byte(out.text), &out.data); err != nil {
			t.Fatalf("%s: %s", name, out.text)
		}
		out.text = ""
	}
	if raw, err := json.Marshal(res.StructuredContent); res.IsError && err == nil {
		out.text += string(raw)
	}
	return out
}

func overEach(t *testing.T, check func(t *testing.T, over string)) {
	for _, over := range transports {
		t.Run(over, func(t *testing.T) { check(t, over) })
	}
}

// refused checks a refusal's code where the transport gives it apart, and
// that it is said where it does not.
func refused(t *testing.T, over string, got readAnswer, code string, status int) {
	t.Helper()
	if got.text == "" || got.data != nil {
		t.Fatalf("answered %+v; want %s", got, code)
	}
	if over == "mcp" {
		if !strings.Contains(got.text, code) {
			t.Errorf("refused with %s; want %s", got.text, code)
		}
	} else if got.code != code || over == "rest" && got.status != status {
		t.Errorf("refused with %+v; want %s, %d", got, code, status)
	}
}

const cardFields = "code greeting holder { name desk } zones layout pin withheld"

func (f *readsFixture) card(t *testing.T) {
	want := map[string]any{"code": "A1", "greeting": "Hallo, Ada", "holder": map[string]any{"name": "Ada", "desk": "D4"}, "zones": []any{"staff", "plant"},
		"layout": map[string]any{"doors": []any{map[string]any{"n": 1.0, "open": true}}, "site": "north"}, "pin": "4711", "withheld": []any{}}
	overEach(t, func(t *testing.T, over string) {
		key := map[string]any{"code": "A1"}
		for what, args := range map[string]map[string]any{"id": {"id": f.permits["A1"]}, "key": {"key": key}, "both": {"id": f.permits["A1"], "key": key}} {
			args["locale"] = "nl"
			for _, name := range []string{"permitCard", "card", "permitOf"} {
				if got := f.read(t, over, "admin", name, cardFields, args); !reflect.DeepEqual(got.data, any(want)) {
					t.Errorf("%s by %s: %+v; want %+v", name, what, got, want)
				}
			}
		}
		if got := f.read(t, over, "admin", "permitCard", cardFields, map[string]any{"locale": "nl", "id": f.permits["A2"], "key": key}); !strings.Contains(got.text, "do not name the same Permit") {
			t.Errorf("an id and another's key: %+v", got)
		}
		// nothing is set on A2: the objects are null and the lists are empty
		got := f.read(t, over, "admin", "permitCard", cardFields, map[string]any{"locale": "en", "key": map[string]any{"code": "A2"}})
		bare := map[string]any{"code": "A2", "greeting": "Hello", "holder": nil, "zones": []any{}, "layout": nil, "pin": nil, "withheld": []any{}}
		if !reflect.DeepEqual(got.data, any(bare)) {
			t.Errorf("a permit with nothing set: %+v; want %+v", got, bare)
		}
		if over != "graphql" {
			// with no fields asked for, the leaves are given
			if got := f.read(t, over, "admin", "permitCard", "", map[string]any{"locale": "nl", "id": f.permits["A1"]}); got.field(t, "layout", "site") != "north" {
				t.Errorf("by default: %+v", got)
			}
		}
	})
}

// aggregate: a read may start at an aggregate too, whose version it is given.
func (f *readsFixture) aggregate(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		got := f.read(t, over, "admin", "gateLine", "gate version", map[string]any{"id": f.gate})
		if got.field(t, "gate") != "g0" || fmt.Sprint(got.field(t, "version")) != "1" {
			t.Errorf("one gate: %+v", got)
		}
		page := f.read(t, over, "admin", "gateLines", "gate version", map[string]any{"order": "gate"})
		if !slices.Equal(page.column(t, "gate"), []any{"g0", "g1", "g2", "g3", "g4", "g5", "g6"}) || fmt.Sprint(page.column(t, "version")[0]) != "1" {
			t.Errorf("the gates: %+v", page)
		}
		if got := f.read(t, over, "ann", "gateLine", "gate", map[string]any{"id": f.gate}); got.text == "" {
			t.Errorf("ann reads an admin's gate: %+v", got)
		}
	})
}

func (f *readsFixture) missing(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		for what, args := range map[string]map[string]any{"id": {"id": uuid.NewString()}, "key": {"key": map[string]any{"code": "Z9"}}} {
			refused(t, over, f.read(t, over, "admin", "permitCardStrict", "code", args), loomgql.NotFound, http.StatusNotFound)
			args["locale"] = "en"
			got := f.read(t, over, "admin", "permitCard", "code", args)
			if got.data != nil || over != "rest" && got.text != "" || over == "rest" && (got.status != http.StatusNotFound || got.code == loomgql.NotFound) {
				t.Errorf("no such %s: %+v; want null", what, got)
			}
			// what is not there is no more than what is not theirs
			none := f.read(t, over, "ann", "permitCardStrict", "code", map[string]any{what: args[what]})
			theirs := f.read(t, over, "ann", "permitCardStrict", "code", map[string]any{what: map[string]any{"id": f.permits["B1"], "key": map[string]any{"code": "B1"}}[what]})
			if none.text == "" || none.text != theirs.text || none.code != theirs.code || none.code == loomgql.NotFound {
				t.Errorf("ann is told %+v of a permit that is not there and %+v of bob's", none, theirs)
			}
		}
		// the read itself found nothing to say
		if got := f.read(t, over, "admin", "permitCard", "code", map[string]any{"locale": "en", "zone": "public", "id": f.permits["A1"]}); got.data != nil || over != "rest" && got.text != "" {
			t.Errorf("a card for another zone: %+v; want null", got)
		}
	})
}

func (f *readsFixture) arguments(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		for what, args := range map[string]map[string]any{"no locale": {}, "no such zone": {"locale": "en", "zone": "moon"}} {
			args["id"] = f.permits["A1"]
			if got := f.read(t, over, "admin", "permitCard", "code", args); got.text == "" || got.data != nil {
				t.Errorf("%s: %+v; want a refusal", what, got)
			}
		}
		if got := f.read(t, over, "admin", "permitCard", "code", map[string]any{"locale": "en", "zone": "staff", "id": f.permits["A1"]}); got.field(t, "code") != "A1" {
			t.Errorf("a card for its zone: %+v", got)
		}
	})
}

func (f *readsFixture) policy(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		// ann's own, without the field that is an admin's
		got := f.read(t, over, "ann", "permitCard", cardFields, map[string]any{"locale": "en", "id": f.permits["A1"]})
		if got.field(t, "code") != "A1" || got.field(t, "pin") != nil || !reflect.DeepEqual(got.field(t, "withheld"), any([]any{"pin"})) || got.field(t, "holder", "name") != "Ada" {
			t.Errorf("ann's card: %+v", got)
		}
		for what, got := range map[string]readAnswer{
			"bob's":                f.read(t, over, "ann", "permitCard", "code", map[string]any{"locale": "en", "id": f.permits["B1"]}),
			"a guest's":            f.read(t, over, "guest", "permitCard", "code", map[string]any{"locale": "en", "id": f.permits["A1"]}),
			"another tenant's":     f.read(t, over, "outsider", "permitCard", "code", map[string]any{"locale": "en", "id": f.permits["A1"]}),
			"the admins' read":     f.read(t, over, "ann", "permitCards", "code", nil),
			"an alias as a guest":  f.read(t, over, "guest", "card", "code", map[string]any{"locale": "en", "id": f.permits["A1"]}),
			"the feed for a guest": f.read(t, over, "guest", "recentPassages", "gate", nil),
			"the feed elsewhere":   f.read(t, over, "outsider", "passageFeed", "gate", nil),
		} {
			if got.text == "" || got.data != nil {
				t.Errorf("%s: %+v; want a refusal", what, got)
			}
		}
		if got := f.read(t, over, "admin", "permitCards", "code pin withheld", nil).column(t, "code"); len(got) != 3 {
			t.Errorf("an admin's cards: %v; want three", got)
		}
		// a list is narrowed to the caller's rows
		for token, want := range map[string][]any{"ann": {"g2", "g4", "g5"}, "bob": {"g3"}} {
			got := f.read(t, over, token, "recentPassages", "gate", nil).column(t, "gate")
			if len(got) != len(want) || got[0] != want[0] || slices.ContainsFunc(got, func(g any) bool { return !slices.Contains(want, g) }) {
				t.Errorf("%s's feed: %v; want %v", token, got, want)
			}
		}
		if got := f.read(t, over, "bob", "recentPassages", "note", nil).column(t, "note"); !slices.Equal(got, []any{nil}) {
			t.Errorf("bob is shown the note: %v", got)
		}
		if got := f.read(t, over, "admin", "recentPassages", "note", nil).column(t, "note"); len(got) != 3 || !slices.Equal(got[:2], []any{"tall", "short"}) {
			t.Errorf("an admin's notes: %v", got)
		}
	})
}

func (f *readsFixture) scalarJoin(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		got := f.read(t, over, "ann", "permitCard", "zoneCount source", map[string]any{"locale": "en", "id": f.permits["A1"]})
		if fmt.Sprint(got.field(t, "zoneCount")) != "2" || got.field(t, "source") != "acme/"+f.permits["A1"] {
			t.Errorf("joined: %+v", got)
		}
		words := f.read(t, over, "bob", "recentPassages", "words", nil).column(t, "words")
		if !reflect.DeepEqual(words, []any{[]any{"g3", "staff"}}) {
			t.Errorf("a list joined: %v", words)
		}
	})
}

const lineFields = "at gate zone label note holder { name } tags cursor"

func (f *readsFixture) pages(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		for _, name := range []string{"recentPassages", "passageFeed"} {
			var gates []any
			args := map[string]any{"limit": 2, "prefix": "> "}
			for range 10 {
				page := f.read(t, over, "admin", name, lineFields, args)
				got := page.column(t, "gate")
				if len(got) == 0 {
					break
				}
				gates = append(gates, got...)
				first := page.data.([]any)[0].(map[string]any)
				if first["label"] != fmt.Sprintf("> %s/%s", first["gate"], first["zone"]) || first["tags"] == nil {
					t.Errorf("a line: %+v", first)
				}
				cursors := page.column(t, "cursor")
				args["after"] = cursors[len(cursors)-1]
			}
			// g4 and g5 were at one moment: their ids tell which is first
			if len(gates) == 5 && gates[2] == "g5" {
				gates[2], gates[3] = gates[3], gates[2]
			}
			if !slices.Equal(gates, []any{"g2", "g3", "g4", "g5", "g6"}) {
				t.Errorf("%s pages through %v", name, gates)
			}
		}
	})
}

func cond(field, op string, values ...string) map[string]any {
	return map[string]any{"field": field, "op": op, "values": values}
}

func allOf(conds ...any) map[string]any { return map[string]any{"all": conds} }

func (f *readsFixture) predicates(t *testing.T) {
	not := cond("zone", "EQ", "plant")
	not["not"] = true
	overEach(t, func(t *testing.T, over string) {
		for what, c := range map[string]struct {
			token string
			anyOf []any
			where []any
			want  []any
		}{
			"HAS":                 {token: "admin", anyOf: []any{allOf(cond("tags", "HAS", "vip"))}, want: []any{"g2", "g6"}},
			"HAS any of":          {token: "admin", anyOf: []any{allOf(cond("tags", "HAS", "vip", "late"))}, want: []any{"g2", "g4", "g6"}},
			"IN":                  {token: "admin", anyOf: []any{allOf(cond("gate", "IN", "g3", "g6", "g1"))}, want: []any{"g3", "g6"}},
			"a group is all":      {token: "admin", anyOf: []any{allOf(cond("tags", "HAS", "late"), cond("zone", "EQ", "staff"))}, want: []any{"g4"}},
			"groups are any":      {token: "admin", anyOf: []any{allOf(cond("tags", "HAS", "vip"), cond("zone", "EQ", "plant")), allOf(cond("gate", "IN", "g2", "g3"))}, want: []any{"g2", "g3", "g6"}},
			"not":                 {token: "admin", anyOf: []any{allOf(not, cond("gate", "IN", "g2", "g6"))}, want: []any{"g2"}},
			"where besides":       {token: "admin", anyOf: []any{allOf(cond("tags", "HAS", "vip")), allOf(cond("gate", "EQ", "g3"))}, where: []any{map[string]any{"field": "zone", "op": "EQ", "value": "staff"}}, want: []any{"g3"}},
			"never another's row": {token: "ann", anyOf: []any{allOf(cond("tags", "HAS", "vip")), allOf(cond("keeper", "EQ", "bob"))}, want: []any{"g2", "g6"}},
		} {
			args := map[string]any{"anyOf": c.anyOf}
			if c.where != nil {
				args["where"] = c.where
			}
			if got := f.read(t, over, c.token, "recentPassages", "gate", args); got.text != "" || !slices.Equal(got.column(t, "gate"), c.want) {
				t.Errorf("%s: %+v; want %v", what, got, c.want)
			}
		}
		// a page of what a predicate picks goes on within it
		anyOf := []any{allOf(cond("tags", "HAS", "late")), allOf(cond("gate", "EQ", "g6"))}
		first := f.read(t, over, "admin", "recentPassages", "gate cursor", map[string]any{"anyOf": anyOf, "limit": 2})
		rest := f.read(t, over, "admin", "recentPassages", "gate cursor", map[string]any{"anyOf": anyOf, "limit": 2, "after": first.column(t, "cursor")[1]})
		if !slices.Equal(first.column(t, "gate"), []any{"g2", "g4"}) || !slices.Equal(rest.column(t, "gate"), []any{"g6"}) {
			t.Errorf("paged: %v then %v", first, rest)
		}
		many := make([]string, 1001)
		for i := range many {
			many[i] = "g"
		}
		for what, anyOf := range map[string][]any{"no groups": {}, "an empty group": {allOf()}, "no such field": {allOf(cond("colour", "EQ", "red"))},
			"no values": {allOf(cond("gate", "IN"))}, "two for EQ": {allOf(cond("gate", "EQ", "g1", "g2"))}, "too many": {allOf(cond("gate", "IN", many...))}} {
			if got := f.read(t, over, "admin", "recentPassages", "gate", map[string]any{"anyOf": anyOf}); got.text == "" || !strings.Contains(got.text, "anyOf") {
				t.Errorf("%s: %+v; want a refusal", what, got)
			}
		}
	})
}

// A caller cannot find out by a predicate what a field they are not shown is.
func (f *readsFixture) hiddenPredicates(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		anyOf := []any{allOf(cond("note", "EQ", "tall"))}
		if got := f.read(t, over, "ann", "recentPassages", "gate", map[string]any{"anyOf": anyOf}); got.text == "" || got.data != nil {
			t.Errorf("ann by the notes: %+v; want a refusal", got)
		}
		if got := f.read(t, over, "admin", "recentPassages", "gate", map[string]any{"anyOf": anyOf}).column(t, "gate"); !slices.Equal(got, []any{"g2", "g5"}) {
			t.Errorf("an admin by the notes: %v", got)
		}
		// ann is told the tips of the rows she relieves: g5 has the same one,
		// and nothing she asks says so
		knock := cond("tip", "EQ", "knock")
		not := map[string]any{"field": "tip", "op": "EQ", "values": []string{"knock"}, "not": true}
		for what, c := range map[string]struct {
			anyOf []any
			want  []any
		}{
			"by the tip":            {[]any{allOf(knock)}, []any{"g4"}},
			"by another":            {[]any{allOf(cond("tip", "EQ", "shout"))}, []any{}},
			"by not the tip":        {[]any{allOf(not)}, []any{}},
			"twice in a group":      {[]any{allOf(knock, cond("tip", "IN", "knock", "shout"))}, []any{"g4"}},
			"in one group of two":   {[]any{allOf(knock), allOf(cond("gate", "EQ", "g5"))}, []any{"g4", "g5"}},
			"beside what is hidden": {[]any{allOf(knock, cond("gate", "EQ", "g5"))}, []any{}},
		} {
			got := f.read(t, over, "ann", "recentPassages", "gate tip", map[string]any{"anyOf": c.anyOf})
			gates := got.column(t, "gate")
			// g4 and g5 were at one moment
			sorted := slices.SortedFunc(slices.Values(gates), func(a, b any) int { return strings.Compare(a.(string), b.(string)) })
			if got.text != "" || !slices.Equal(sorted, c.want) {
				t.Errorf("ann %s: %+v; want %v", what, got, c.want)
				continue
			}
			for i, gate := range gates {
				if tip := got.column(t, "tip")[i]; (tip == "knock") != (gate == "g4") {
					t.Errorf("ann %s is told %v of %s", what, tip, gate)
				}
			}
		}
	})
}

func (f *readsFixture) limits(t *testing.T) {
	overEach(t, func(t *testing.T, over string) {
		got := f.read(t, over, "admin", "recentPassages", "gate", map[string]any{"limit": 4})
		refused(t, over, got, loomgql.LimitExceeded, http.StatusBadRequest)
		if over != "mcp" && fmt.Sprint(got.more["max"]) != "3" {
			t.Errorf("not told the most it may ask for: %+v", got)
		}
		for limit, want := range map[int]int{3: 3, 0: 3} {
			args := map[string]any{"limit": limit}
			if limit == 0 {
				args = nil
			}
			if got := f.read(t, over, "admin", "recentPassages", "gate", args).column(t, "gate"); len(got) != want {
				t.Errorf("limit %d: %v", limit, got)
			}
		}
		// a read that does not say so is cut short as other lists are
		if got := f.read(t, over, "admin", "permitCards", "code", map[string]any{"limit": 100000}).column(t, "code"); len(got) != 3 {
			t.Errorf("without @max: %v", got)
		}
	})
}

func (f *readsFixture) expired(t *testing.T) {
	// the cursor a client kept from when g1 was still in the feed
	old := f.graphql(t, "admin", `{ passages(namespace: "acme", order: "at") { gate cursor } }`, nil).Data.([]any)[1].(map[string]any)
	if old["gate"] != "g1" {
		t.Fatalf("the second passage is %+v", old)
	}
	overEach(t, func(t *testing.T, over string) {
		got := f.read(t, over, "admin", "recentPassages", "gate", map[string]any{"after": old["cursor"]})
		refused(t, over, got, loomgql.CursorExpired, http.StatusGone)
		restart, _ := got.more["restart"].(string)
		if over == "mcp" {
			if m := regexp.MustCompile(`restart\W+([A-Za-z0-9_=+/-]+)`).FindAllStringSubmatch(got.text, -1); m != nil {
				restart = m[len(m)-1][1]
			}
		} else if at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(got.more["retainedFrom"])); err != nil || time.Since(at) < 30*24*time.Hour || time.Since(at) > 31*24*time.Hour {
			t.Errorf("kept from %v, %v", got.more, err)
		}
		if restart == "" {
			t.Fatalf("no place to start again: %+v", got)
		}
		page := f.read(t, over, "admin", "recentPassages", "gate cursor", map[string]any{"after": restart, "limit": 2})
		if gates := page.column(t, "gate"); !slices.Equal(gates, []any{"g2", "g3"}) {
			t.Errorf("started again at %v", gates)
		}
		if got := f.read(t, over, "admin", "recentPassages", "gate", map[string]any{"after": "nonsense"}); got.text == "" || strings.Contains(got.text, loomgql.CursorExpired) {
			t.Errorf("no cursor at all: %+v", got)
		}
	})
}

// documented is an SDL's object types, by name.
func documented(t *testing.T, raw []byte) map[string]*ast.ObjectDefinition {
	t.Helper()
	doc, err := parser.Parse(parser.ParseParams{Source: string(raw)})
	if err != nil {
		t.Fatalf("%v in\n%s", err, raw)
	}
	out := map[string]*ast.ObjectDefinition{}
	for _, d := range doc.Definitions {
		if o, ok := d.(*ast.ObjectDefinition); ok {
			out[o.Name.Value] = o
		}
	}
	return out
}

func sdlField(o *ast.ObjectDefinition, name string) *ast.FieldDefinition {
	if o != nil {
		for _, f := range o.Fields {
			if f.Name.Value == name {
				return f
			}
		}
	}
	return nil
}

// sdlType is a type as it is written, and its name inside.
func sdlType(t ast.Type) (string, string) {
	switch t := t.(type) {
	case *ast.NonNull:
		s, n := sdlType(t.Type)
		return s + "!", n
	case *ast.List:
		s, n := sdlType(t.Type)
		return "[" + s + "]", n
	}
	n := t.(*ast.Named).Name.Value
	return n, n
}

func (f *readsFixture) composed(t *testing.T) {
	raw, err := loomgql.SDL(f.gateway)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := loomgql.SDL(f.gateway); err != nil || string(again) != string(raw) {
		t.Errorf("another export differs (%v)", err)
	}
	if _, err := loomgql.SDL(http.NotFoundHandler()); err == nil {
		t.Error("exported a handler that is no gateway")
	}
	types := documented(t, raw)
	query := types["Query"]
	for name, doc := range map[string]string{
		"gateHouse":      "Who is at the gate now.",
		"permitCard":     "A permit and who holds it, as the gate shows them.",
		"card":           "Another name of permitCard.",
		"permitOf":       "Another name of permitCard.",
		"recentPassages": "Who went through which gate in the last 30 days, oldest first.",
		"passageFeed":    "Another name of recentPassages.",
	} {
		if d := sdlField(query, name); d == nil || d.Description == nil || !strings.HasPrefix(d.Description.Value, doc) {
			t.Errorf("Query.%s is %+v; want it described as %q", name, d, doc)
		}
	}
	args := map[string]string{}
	for _, a := range sdlField(query, "permitCard").Arguments {
		args[a.Name.Value], _ = sdlType(a.Type)
	}
	if want := map[string]string{"namespace": "Namespace!", "id": "UUID", "key": "PermitNaturalKey", "locale": "String!", "zone": "Zone"}; !reflect.DeepEqual(args, want) {
		t.Errorf("permitCard takes %v; want %v", args, want)
	}
	for _, want := range []string{"The language of the greeting.", "Which shift, from 1.", "The desk to ask for them at.", "How many zones it opens.", "enum Zone {", "enum ReadOp {", "input ReadGroup {", "scalar Map", "shift: Int"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("the SDL has no %q", want)
		}
	}
	if strings.Contains(string(raw), "__Schema") {
		t.Error("the SDL has introspection's own types")
	}

	// what `loom graphql` writes of the reads is what is served
	src, err := os.ReadFile(filepath.Join("passes", "schema", "passes.loom"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := sdl.Parse(string(src))
	if err != nil {
		t.Fatal(err)
	}
	written, err := gen.GraphQL(s)
	if err != nil {
		t.Fatal(err)
	}
	fragment := documented(t, written)
	for _, name := range []string{"PermitCard", "HolderCard", "PassageLine"} {
		if fragment[name] == nil || types[name] == nil {
			t.Fatalf("%s is %v in the fragment and %v composed", name, fragment[name], types[name])
		}
		for _, field := range fragment[name].Fields {
			served := sdlField(types[name], field.Name.Value)
			if served == nil {
				t.Errorf("%s.%s is not served", name, field.Name.Value)
				continue
			}
			want, _ := sdlType(field.Type)
			if got, _ := sdlType(served.Type); got != want {
				t.Errorf("%s.%s is served as %s; the fragment says %s", name, field.Name.Value, got, want)
			}
		}
	}
	for _, name := range []string{"permitCard", "card", "permitCardStrict", "recentPassages", "passageFeed", "permitCards"} {
		describe := func(o *ast.ObjectDefinition) string {
			d := sdlField(o, name)
			if d == nil {
				return "nothing"
			}
			out, _ := sdlType(d.Type)
			var args []string
			for _, a := range d.Arguments {
				typ, _ := sdlType(a.Type)
				args = append(args, a.Name.Value+": "+typ)
			}
			slices.Sort(args)
			return strings.Join(args, ", ") + " -> " + out
		}
		if got, want := describe(query), describe(fragment["Query"]); got != want {
			t.Errorf("%s is served as %s; the fragment says %s", name, got, want)
		}
	}
}

// generatedClient selects every field the exported SDL documents, as a client
// generated from it does.
func (f *readsFixture) generatedClient(t *testing.T) {
	raw, err := loomgql.SDL(f.gateway)
	if err != nil {
		t.Fatal(err)
	}
	types := documented(t, raw)
	var everything func(typ string) string
	everything = func(typ string) string {
		var out []string
		for _, field := range types[typ].Fields {
			one := field.Name.Value
			if _, inner := sdlType(field.Type); types[inner] != nil {
				one += " { " + everything(inner) + " }"
			}
			out = append(out, one)
		}
		return strings.Join(out, " ")
	}
	overEach(t, func(t *testing.T, over string) {
		card := f.read(t, over, "admin", "permitCard", everything("PermitCard"), map[string]any{"locale": "en", "id": f.permits["A1"]})
		if card.text != "" || len(card.data.(map[string]any)) != len(types["PermitCard"].Fields) || card.field(t, "holder", "desk") != "D4" {
			t.Errorf("the whole card: %+v", card)
		}
		page := f.read(t, over, "admin", "recentPassages", everything("PassageLine"), nil)
		if page.text != "" || len(page.data.([]any)[0].(map[string]any)) != len(types["PassageLine"].Fields) {
			t.Errorf("the whole feed: %+v", page)
		}
	})
}

func (f *readsFixture) openAPI(t *testing.T) {
	raw, err := loomgql.OpenAPI(f.rest, loomgql.OpenAPIOptions{Title: "passes", Version: "1"})
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths map[string]map[string]struct {
			Description string
			Summary     string
			Parameters  []struct {
				Name        string
				Required    bool
				Description string
			}
			Responses map[string]any
			Also      []any `json:"x-loom-also"`
		}
		Components struct{ Schemas map[string]any }
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/permitCard/{id}", "/card/{id}", "/permitOf/{id}", "/permitCardStrict/{id}", "/recentPassages", "/passageFeed", "/permitCards", "/gateHouse"} {
		if doc.Paths[path]["get"].Responses["200"] == nil {
			t.Errorf("no GET %s among %d paths", path, len(doc.Paths))
		}
	}
	feed, cards := doc.Paths["/recentPassages"]["get"], doc.Paths["/permitCards"]["get"]
	if feed.Responses["410"] == nil || cards.Responses["410"] != nil {
		t.Errorf("410 is declared of %v and %v; want the retained feed's alone", feed.Responses, cards.Responses)
	}
	if len(cards.Also) != 1 || len(feed.Also) != 0 {
		t.Errorf("the reads' own gates: %v and %v", cards.Also, feed.Also)
	}
	found := map[string]string{}
	for _, p := range feed.Parameters {
		found[p.Name] = p.Description
	}
	if _, ordered := found["order"]; ordered || found["prefix"] != "Put in front of each label." || !strings.Contains(found["limit"], "More than 3 is refused") || !strings.Contains(found["after"], "30 days") {
		t.Errorf("the feed's parameters: %v", found)
	}
	for _, name := range []string{"PermitCard", "HolderCard", "PassageLine"} {
		if doc.Components.Schemas[name] == nil {
			t.Errorf("no schema %s", name)
		}
	}
}
