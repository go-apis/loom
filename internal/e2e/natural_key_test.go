package e2e_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gen"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/doors"
	doorsgen "github.com/go-apis/loom/internal/e2e/doors/loomgen"
	loommcp "github.com/go-apis/loom/mcp"
	"github.com/go-apis/loom/sdl"
)

// TestProductGapG45 addresses the same record and the same aggregate by the
// parts of their keys and by their ids, over REST, GraphQL and MCP: each finds
// the same thing, refuses an identity that contradicts itself, and tells a
// caller nothing of a row that is not theirs.
func TestProductGapG45(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := openKeys(t, store)
		t.Run("ReadsAgree", f.readsAgree)
		t.Run("CommandsAgree", f.commandsAgree)
		t.Run("ContradictionsRefused", f.contradictions)
		t.Run("IncompleteRefused", f.incomplete)
		t.Run("ScopedBeforeExistence", f.scoped)
		t.Run("Subscriptions", f.subscriptions)
		t.Run("PlanByKey", f.plan)
		t.Run("Published", f.published)
		t.Run("Client", f.client)
		t.Run("Ambiguous", f.ambiguous) // last: it gives a key away twice
	})
}

// addressable is one type with a @key and what the test does to it.
type addressable struct {
	read, command string
	field         string // what the command sets
	// mine is ann's key in acme, and in globex that of another thing of hers;
	// theirs is bob's in acme; nobodys is a key nothing has
	mine, theirs, nobodys map[string]any
	id, theirID, abroad   string
}

func (a addressable) root() string { return strings.ToUpper(a.read[:1]) + a.read[1:] }

type keysFixture struct {
	*restAPI
	rows   *rowsFixture
	things []*addressable
	mcp    map[string]*sdk.ClientSession
	http   http.Handler
}

func openKeys(t *testing.T, store e2e.ResourceStore) *keysFixture {
	t.Helper()
	open := func(reg *loom.Registry) *loom.Client {
		cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: reg, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		if err := cli.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		return cli
	}
	// the rows are there before the schema gives them a key
	unkeyed := doors.NewRegistry()
	for _, a := range unkeyed.Aggregates {
		a.Key = nil
	}
	for _, r := range unkeyed.Records {
		r.Key = nil
	}
	for _, td := range unkeyed.Tables {
		td.Indexes = nil
	}
	before := open(unkeyed)

	id := func() uuid.UUID { return uuid.New() }
	at := func(ns string, id uuid.UUID) loom.CommandBase {
		return loom.CommandBase{AggregateID: id, Namespace: ns}
	}
	sites, hung, badges, permits := []uuid.UUID{id(), id(), id()}, []uuid.UUID{id(), id(), id()}, []uuid.UUID{id(), id(), id()}, []uuid.UUID{id(), id(), id()}
	for i, r := range []struct{ ns, keeper string }{{"acme", "ann"}, {"acme", "bob"}, {"globex", "ann"}} {
		// text that reads as a number is still text
		code, night, number := "007", false, int64(7)
		if r.keeper == "bob" {
			code, night, number = "7", true, 8
		}
		for _, cmd := range []loom.Command{
			&doorsgen.OpenSite{CommandBase: at(r.ns, sites[i]), Slug: code, Keeper: r.keeper, Title: "first"},
			&doorsgen.HangDoor{CommandBase: at(r.ns, hung[i]), Site: "007", DoorNumber: number, Keeper: r.keeper, Label: "first"},
			&doorsgen.SaveBadge{CommandBase: at(r.ns, badges[i]), Code: code, Keeper: r.keeper, Note: "first"},
			&doorsgen.SavePermit{CommandBase: at(r.ns, permits[i]), DoorId: hung[0], Zone: doorsgen.ZoneStaff, Night: night, Keeper: r.keeper, Note: "first"},
		} {
			if err := before.Dispatch(t.Context(), cmd); err != nil {
				t.Fatal(err)
			}
		}
	}

	cli := open(doors.NewRegistry())
	if err := cli.Start(t.Context(), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f := &keysFixture{mcp: map[string]*sdk.ClientSession{}, rows: &rowsFixture{ctx: t.Context(), store: store, cli: cli}}
	key := func(kv ...any) map[string]any {
		out := map[string]any{}
		for i := 0; i < len(kv); i += 2 {
			out[kv[i].(string)] = kv[i+1]
		}
		return out
	}
	door := strings.ToUpper(hung[0].String()) // a uuid part is a uuid, not its spelling
	thing := func(read, command, field string, ids []uuid.UUID, mine, theirs, nobodys map[string]any) {
		f.things = append(f.things, &addressable{read, command, field, mine, theirs, nobodys, ids[0].String(), ids[1].String(), ids[2].String()})
	}
	thing("site", "renameSite", "title", sites, key("slug", "007"), key("slug", "7"), key("slug", "07"))
	thing("door", "labelDoor", "label", hung, key("site", "007", "doorNumber", 7), key("site", "007", "doorNumber", 8), key("site", "7", "doorNumber", 7))
	thing("badge", "noteBadge", "note", badges, key("code", "007"), key("code", "7"), key("code", "07"))
	thing("permit", "notePermit", "note", permits, key("doorId", door, "zone", "staff", "night", false), key("doorId", door, "zone", "staff", "night", true), key("doorId", door, "zone", "plant", "night", false))

	who := func(kind, user string, namespaces ...string) loomgql.Access {
		return loomgql.Access{Namespaces: namespaces, Mutate: true, Attrs: map[string]string{"kind": kind, "user": user}}
	}
	callers := map[string]loomgql.Access{
		"admin":    who("admin", "root", "acme", "globex"),
		"ann":      who("keeper", "ann", "acme"),
		"bob":      who("keeper", "bob", "acme"),
		"outsider": who("admin", "out", "globex"),
	}
	config := loomgql.Config{Services: []*loom.Client{cli}, Auth: func(r *http.Request) (loomgql.Access, error) {
		a, ok := callers[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
		if !ok {
			return loomgql.Access{}, errors.New("bad token")
		}
		return a, nil
	}}
	gateway, err := loomgql.New(config)
	if err != nil {
		t.Fatal(err)
	}
	config.Final = func(context.Context, loomgql.Following) (bool, error) { return true, nil }
	if f.rows.gateway, err = loomgql.New(config); err != nil {
		t.Fatal(err)
	}
	if f.http, err = loomgql.REST(gateway); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/graphql", gateway)
	mux.Handle("/api/", http.StripPrefix("/api", f.http))
	f.restAPI = &restAPI{cli: cli, public: mux}

	agents, err := loommcp.New(loommcp.Config{Gateway: gateway, Name: "doors"})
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

// said is what a transport answered: the value, or why not. Status is REST's.
type said struct {
	value   any
	refusal string
	status  int
}

func (s said) get(field string) any {
	m, _ := s.value.(map[string]any)
	return m[field]
}

var transports = []string{"graphql", "rest", "mcp"}

// each runs a check for every type over every transport.
func (f *keysFixture) each(t *testing.T, check func(t *testing.T, over string, a *addressable)) {
	for _, over := range transports {
		for _, a := range f.things {
			t.Run(over+"/"+a.read, func(t *testing.T) { check(t, over, a) })
		}
	}
}

// identity is a call's arguments: a namespace, and an id and a key unless
// they are "" and nil.
func identity(ns, idArg, id string, key map[string]any) map[string]any {
	out := map[string]any{"namespace": ns}
	if id != "" {
		out[idArg] = id
	}
	if key != nil {
		out["key"] = key
	}
	return out
}

func (f *keysFixture) get(t *testing.T, over, token string, a *addressable, ns, id string, key map[string]any) said {
	t.Helper()
	return f.getArgs(t, over, token, a, identity(ns, "id", id, key))
}

func (f *keysFixture) getArgs(t *testing.T, over, token string, a *addressable, args map[string]any) said {
	t.Helper()
	switch over {
	case "rest":
		path, query := "/"+a.read, url.Values{}
		for name, v := range args {
			switch {
			case name == "id":
				path += "/" + url.PathEscape(v.(string))
			case name == "key":
				raw, _ := json.Marshal(v)
				query.Set("key", string(raw))
			default:
				query.Set(name, fmt.Sprint(v))
			}
		}
		res := f.restAPI.get(t, token, path+"?"+query.Encode())
		return said{res.Data, res.refusal(), res.Status}
	case "mcp":
		return f.tool(t, token, "get", map[string]any{"name": a.read, "args": args})
	}
	res := f.graphql(t, token, fmt.Sprintf(`query($namespace: Namespace!, $id: UUID, $key: %sNaturalKey) { %s(namespace: $namespace, id: $id, key: $key) { id namespace %s } }`,
		a.root(), a.read, a.field), args)
	return said{value: res.Data, refusal: res.refusal()}
}

func (f *keysFixture) run(t *testing.T, over, token, command string, input map[string]any) said {
	t.Helper()
	switch over {
	case "rest":
		res := f.post(t, token, command, input)
		return said{res.Data, res.refusal(), res.Status}
	case "mcp":
		return f.tool(t, token, "dispatch", map[string]any{"name": command, "args": map[string]any{"input": input}})
	}
	res := f.graphql(t, token, fmt.Sprintf(`mutation($in: %sInput!) { %s(input: $in) { status } }`, strings.ToUpper(command[:1])+command[1:], command), map[string]any{"in": input})
	return said{value: res.Data, refusal: res.refusal()}
}

func (f *keysFixture) tool(t *testing.T, token, tool string, args map[string]any) said {
	t.Helper()
	res, err := f.mcp[token].CallTool(t.Context(), &sdk.CallToolParams{Name: tool, Arguments: args})
	if err != nil || len(res.Content) == 0 {
		t.Fatalf("%s: %+v, %v", tool, res, err)
	}
	text := res.Content[0].(*sdk.TextContent).Text
	if res.IsError {
		return said{refusal: text}
	}
	var v any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		t.Fatalf("%s: %s", tool, text)
	}
	return said{value: v}
}

func (f *keysFixture) stored(t *testing.T, a *addressable, ns, id string) any {
	t.Helper()
	res := f.get(t, "graphql", "admin", a, ns, id, nil)
	if res.refusal != "" {
		t.Fatal(res.refusal)
	}
	return res.get(a.field)
}

func (f *keysFixture) readsAgree(t *testing.T) {
	f.each(t, func(t *testing.T, over string, a *addressable) {
		byID := f.get(t, over, "ann", a, "acme", a.id, nil)
		if byID.refusal != "" || byID.get("id") != a.id {
			t.Fatalf("by id: %+v", byID)
		}
		for what, got := range map[string]said{
			"by key":          f.get(t, over, "ann", a, "acme", "", a.mine),
			"by both":         f.get(t, over, "ann", a, "acme", a.id, a.mine),
			"by key as admin": f.get(t, over, "admin", a, "acme", "", a.mine),
		} {
			if fmt.Sprint(got) != fmt.Sprint(byID) {
				t.Errorf("%s: %+v; want %+v", what, got, byID)
			}
		}
		// the same key elsewhere, and the key that reads as the same number
		if got := f.get(t, over, "admin", a, "globex", "", a.mine); got.get("id") != a.abroad {
			t.Errorf("in globex: %+v; want %s", got, a.abroad)
		}
		if got := f.get(t, over, "admin", a, "acme", "", a.theirs); got.get("id") != a.theirID {
			t.Errorf("bob's: %+v; want %s", got, a.theirID)
		}
		none := f.get(t, over, "admin", a, "acme", "", a.nobodys)
		if over == "rest" {
			if none.status != http.StatusNotFound {
				t.Errorf("a key nothing has: %+v; want 404", none)
			}
		} else if none.refusal != "" || none.value != nil {
			t.Errorf("a key nothing has: %+v; want null", none)
		}
	})
}

func (f *keysFixture) commandsAgree(t *testing.T) {
	f.each(t, func(t *testing.T, over string, a *addressable) {
		others := []any{f.stored(t, a, "acme", a.theirID), f.stored(t, a, "globex", a.abroad)}
		for what, in := range map[string]map[string]any{
			"key":  identity("acme", "aggregateId", "", a.mine),
			"id":   identity("acme", "aggregateId", a.id, nil),
			"both": identity("acme", "aggregateId", a.id, a.mine),
		} {
			in[a.field] = over + " by " + what
			if got := f.run(t, over, "ann", a.command, in); got.refusal != "" || got.get("status") != "ok" {
				t.Fatalf("by %s: %+v", what, got)
			}
			if got := f.get(t, over, "ann", a, "acme", a.id, nil).get(a.field); got != in[a.field] {
				t.Errorf("by %s: the %s is %v; want %v", what, a.read, got, in[a.field])
			}
		}
		if got := []any{f.stored(t, a, "acme", a.theirID), f.stored(t, a, "globex", a.abroad)}; !slices.Equal(got, others) {
			t.Errorf("the others were changed too: %v; want %v", got, others)
		}
		// a key names what there is, and makes nothing
		in := identity("acme", "aggregateId", "", a.nobodys)
		in[a.field] = "new"
		if got := f.run(t, over, "admin", a.command, in); got.refusal != "no "+a.root()+" has this key" || over == "rest" && got.status != http.StatusUnprocessableEntity {
			t.Errorf("a command by a key nothing has: %+v", got)
		}
	})
}

func (f *keysFixture) contradictions(t *testing.T) {
	f.each(t, func(t *testing.T, over string, a *addressable) {
		want := "the id and the key do not name the same " + a.root()
		was := []any{f.stored(t, a, "acme", a.id), f.stored(t, a, "acme", a.theirID)}
		for _, token := range []string{"ann", "admin"} {
			// in the same words, whether the key is another's or nobody's
			for what, key := range map[string]map[string]any{"bob's": a.theirs, "nobody's": a.nobodys} {
				if got := f.get(t, over, token, a, "acme", a.id, key); got.refusal != want || got.value != nil || over == "rest" && got.status != http.StatusBadRequest {
					t.Errorf("%s reads their id with %s key: %+v; want %q", token, what, got, want)
				}
				in := identity("acme", "aggregateId", a.id, key)
				in[a.field] = "contradicted"
				if got := f.run(t, over, token, a.command, in); got.refusal != want || over == "rest" && got.status != http.StatusUnprocessableEntity {
					t.Errorf("%s commands their id with %s key: %+v; want %q", token, what, got, want)
				}
			}
		}
		// another namespace's id is no better
		if got := f.get(t, over, "admin", a, "acme", a.abroad, a.mine); got.refusal != want {
			t.Errorf("globex's id with acme's key: %+v; want %q", got, want)
		}
		if got := []any{f.stored(t, a, "acme", a.id), f.stored(t, a, "acme", a.theirID)}; !slices.Equal(got, was) {
			t.Errorf("a refused command wrote: %v; want %v", got, was)
		}
	})
}

func (f *keysFixture) incomplete(t *testing.T) {
	f.each(t, func(t *testing.T, over string, a *addressable) {
		for _, token := range []string{"ann", "admin"} {
			short, blank, extra := maps.Clone(a.mine), maps.Clone(a.mine), maps.Clone(a.mine)
			extra["colour"] = "red"
			for name, v := range a.mine {
				if _, text := v.(string); text && name != "zone" {
					delete(short, name)
					blank[name] = ""
					if name == "doorId" {
						blank[name] = uuid.Nil.String()
					}
				}
			}
			for what, key := range map[string]map[string]any{"no": nil, "part of a": short, "a blank": blank, "more than a": extra} {
				if got := f.get(t, over, token, a, "acme", "", key); got.refusal == "" || got.value != nil {
					t.Errorf("%s reads by %s key: %+v; want a refusal", token, what, got)
				}
				in := identity("acme", "aggregateId", "", key)
				in[a.field] = "incomplete"
				if got := f.run(t, over, token, a.command, in); got.refusal == "" {
					t.Errorf("%s commands by %s key: %+v; want a refusal", token, what, got)
				}
			}
		}
		if got := f.stored(t, a, "acme", a.id); got == "incomplete" {
			t.Error("a command with half an identity wrote")
		}
	})
}

// scoped: what is not the caller's and what is not there are answered alike,
// to the letter, however either is asked for.
func (f *keysFixture) scoped(t *testing.T) {
	f.each(t, func(t *testing.T, over string, a *addressable) {
		alike := func(what string, answers ...said) {
			t.Helper()
			for _, got := range answers {
				if got != answers[0] || !strings.Contains(got.refusal, "access denied") || got.value != nil || over == "rest" && got.status != http.StatusForbidden {
					t.Errorf("%s: answers differ or disclose: %+v", what, answers)
					return
				}
			}
		}
		nowhere := uuid.NewString()
		alike("ann reads",
			f.get(t, over, "ann", a, "acme", "", a.nobodys),
			f.get(t, over, "ann", a, "acme", "", a.theirs),
			f.get(t, over, "ann", a, "acme", a.theirID, nil),
			f.get(t, over, "ann", a, "acme", nowhere, nil),
			// the key that goes with a hidden id is not confirmed either
			f.get(t, over, "ann", a, "acme", a.theirID, a.theirs),
			f.get(t, over, "ann", a, "acme", a.theirID, a.mine),
			f.get(t, over, "ann", a, "acme", nowhere, a.theirs))
		run := func(token, id string, key map[string]any) said {
			in := identity("acme", "aggregateId", id, key)
			// the payload claims the thing: that is worth something only
			// for one yet to be made, by its id
			in[a.field], in["keeper"] = "stolen", "ann"
			return f.run(t, over, token, a.command, in)
		}
		alike("ann commands",
			run("ann", "", a.nobodys), run("ann", "", a.theirs), run("ann", a.theirID, nil),
			run("ann", a.theirID, a.theirs), run("ann", a.theirID, a.mine), run("ann", nowhere, a.theirs), run("ann", nowhere, a.nobodys))
		// and a caller with no business in the namespace
		alike("an outsider reads",
			f.get(t, over, "outsider", a, "acme", "", a.nobodys),
			f.get(t, over, "outsider", a, "acme", "", a.mine),
			f.get(t, over, "outsider", a, "acme", a.id, a.mine),
			f.get(t, over, "outsider", a, "acme", a.id, a.theirs))
		alike("an outsider commands",
			run("outsider", "", a.nobodys), run("outsider", "", a.mine), run("outsider", a.id, a.mine), run("outsider", a.id, a.theirs))
		if got := f.stored(t, a, "acme", a.theirID); got == "stolen" {
			t.Error("a refused command wrote")
		}
		// it is the row that is refused, not the way it is asked for
		if got := f.get(t, over, "bob", a, "acme", "", a.theirs); got.get("id") != a.theirID {
			t.Errorf("bob reads his own by key: %+v", got)
		}
	})
}

func (f *keysFixture) subscriptions(t *testing.T) {
	follow := func(token, identity string) (string, string) {
		t.Helper()
		got, refusal := f.rows.subscribe(t, f.rows.gateway, token, `{ doorChanged(namespace: "acme", `+identity+`) { id label } }`)
		return fmt.Sprint(got), refusal
	}
	id := f.things[1].id
	byID, refusal := follow("ann", `id: "`+id+`"`)
	if refusal != "" || !strings.Contains(byID, id) {
		t.Fatalf("by id: %s %s", byID, refusal)
	}
	if byKey, refusal := follow("ann", `key: {site: "007", doorNumber: 7}`); refusal != "" || byKey != byID {
		t.Errorf("by key: %s %s; want %s", byKey, refusal, byID)
	}
	if _, refusal := follow("ann", `id: "`+id+`", key: {site: "007", doorNumber: 8}`); refusal != "the id and the key do not name the same Door" {
		t.Errorf("an id and another's key: %q", refusal)
	}
	_, theirs := follow("ann", `key: {site: "007", doorNumber: 8}`)
	_, nobodys := follow("ann", `key: {site: "007", doorNumber: 9}`)
	if theirs != nobodys || !strings.Contains(theirs, "access denied") {
		t.Errorf("bob's door: %q, no door: %q; want the same refusal", theirs, nobodys)
	}
	if _, refusal := follow("admin", `key: {site: "007", doorNumber: 9}`); refusal != "no Door has this key" {
		t.Errorf("a key nothing has: %q", refusal)
	}
}

func (f *keysFixture) plan(t *testing.T) {
	door := f.things[1]
	res := f.graphql(t, "ann", `mutation($in: RemoveLabelInput!) { removeLabel(input: $in) { id targetId } }`, map[string]any{"in": identity("acme", "aggregateId", "", door.mine)})
	plan, _ := res.Data.(map[string]any)
	if res.refusal() != "" || plan["targetId"] != door.id {
		t.Fatalf("planned by key: %+v; want target %s", res, door.id)
	}
	if res := f.graphql(t, "ann", `mutation($id: UUID!) { runPlan(namespace: "acme", id: $id) { status } }`, map[string]any{"id": plan["id"]}); res.refusal() != "" {
		t.Fatal(res.refusal())
	}
	if got := f.stored(t, door, "acme", door.id); got != "" {
		t.Errorf("the plan ran, and the label is %q", got)
	}
}

// published: the schema loom generate writes is the one the gateway serves,
// and the REST document says how a key is given.
func (f *keysFixture) published(t *testing.T) {
	s, err := sdl.ParseDir("doors/schema")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := gen.GraphQL(s)
	if err != nil {
		t.Fatal(err)
	}
	const typeRef = `type { kind name ofType { kind name ofType { kind name ofType { kind name } } } }`
	inputs := []string{"SiteNaturalKey", "DoorNaturalKey", "BadgeNaturalKey", "PermitNaturalKey", "RenameSiteInput", "HangDoorInput", "NoteBadgeInput", "NotePermitInput"}
	for _, name := range inputs {
		res := f.graphql(t, "admin", `{ __type(name: "`+name+`") { inputFields { name `+typeRef+` } } }`, nil)
		served := map[string]string{}
		for _, v := range res.Data.(map[string]any)["inputFields"].([]any) {
			field := v.(map[string]any)
			served[field["name"].(string)] = sdlTypeRef(field["type"].(map[string]any))
		}
		if want := sdlFields(sdlBlock(t, string(raw), "input "+name)); !maps.Equal(served, want) {
			t.Errorf("%s: the gateway serves %v, the generated SDL has %v", name, served, want)
		}
	}
	for _, line := range []string{
		"  door(namespace: Namespace!, id: UUID, key: DoorNaturalKey): Door",
		"  doorChanged(namespace: Namespace!, id: UUID, key: DoorNaturalKey): Door",
		"  permit(namespace: Namespace!, id: UUID, key: PermitNaturalKey): Permit",
	} {
		if !slices.Contains(strings.Split(string(raw), "\n"), line) {
			t.Errorf("the generated SDL lacks %q", line)
		}
	}

	out, err := loomgql.OpenAPI(f.http, loomgql.OpenAPIOptions{Title: "doors", Version: "1"})
	if err != nil {
		t.Fatal(err)
	}
	var api struct {
		Paths map[string]map[string]struct {
			Parameters []struct {
				Name, In string
				Required bool
			}
		}
	}
	if err := json.Unmarshal(out, &api); err != nil {
		t.Fatal(err)
	}
	params := func(path string) (out []string) {
		for _, p := range api.Paths[path]["get"].Parameters {
			out = append(out, fmt.Sprint(p.In, " ", p.Name, " ", p.Required))
		}
		slices.Sort(out)
		return out
	}
	if got := params("/door"); !slices.Contains(got, "query key false") || !slices.Contains(got, "query id false") {
		t.Errorf("GET /door takes %v; want an optional id and key", got)
	}
	if got := params("/door/{id}"); !slices.Contains(got, "path id true") || slices.Contains(got, "query key false") {
		t.Errorf("GET /door/{id} takes %v; want the id alone", got)
	}
	if !strings.Contains(string(out), "#/components/schemas/DoorNaturalKey") {
		t.Error("the document does not describe a door's key")
	}
}

func (f *keysFixture) client(t *testing.T) {
	for typ, key := range map[string]map[string]any{"Door": {"site": "007", "door_number": 7}, "Badge": {"code": "007"}} {
		i := map[string]int{"Door": 1, "Badge": 2}[typ]
		id, err := f.cli.ResolveKey(t.Context(), typ, "acme", key)
		if err != nil || id.String() != f.things[i].id {
			t.Errorf("%s: %s, %v; want %s", typ, id, err, f.things[i].id)
		}
		var bad *loom.BadKeyError
		if _, err := f.cli.ResolveKey(t.Context(), typ, "acme", nil); !errors.As(err, &bad) {
			t.Errorf("%s with no parts: %v", typ, err)
		}
	}
	// Migrate gave the table that was there already the key's index
	const index = "loom_key_door_site_door_number"
	var n int
	var err error
	if f.rows.store.DB != nil {
		err = f.rows.store.DB.QueryRow(t.Context(), `SELECT count(*) FROM pg_indexes WHERE indexname=$1`, index).Scan(&n)
	} else {
		var db *sql.DB
		if db, err = sql.Open("sqlite", f.rows.store.SQLitePath+"?_pragma=busy_timeout(30000)"); err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		err = db.QueryRowContext(t.Context(), `SELECT count(*) FROM sqlite_master WHERE type='index' AND name=?`, index).Scan(&n)
	}
	if err != nil || n != 1 {
		t.Errorf("%d indexes named %s, %v; want one", n, index, err)
	}
}

// ambiguous: two rows with one key are told apart by id alone, and a caller
// who may not see them is not told there are two.
func (f *keysFixture) ambiguous(t *testing.T) {
	ann := func() loom.CommandBase { return loom.CommandBase{AggregateID: uuid.New(), Namespace: "acme"} }
	door := uuid.MustParse(f.things[1].id)
	for _, cmd := range []loom.Command{
		&doorsgen.OpenSite{CommandBase: ann(), Slug: "7", Keeper: "bob", Title: "twin"},
		&doorsgen.HangDoor{CommandBase: ann(), Site: "007", DoorNumber: 8, Keeper: "bob", Label: "twin"},
		&doorsgen.SaveBadge{CommandBase: ann(), Code: "7", Keeper: "bob", Note: "twin"},
		&doorsgen.SavePermit{CommandBase: ann(), DoorId: door, Zone: doorsgen.ZoneStaff, Night: true, Keeper: "bob", Note: "twin"},
	} {
		if err := f.cli.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
	}
	f.each(t, func(t *testing.T, over string, a *addressable) {
		if got := f.get(t, over, "admin", a, "acme", "", a.theirs); !strings.Contains(got.refusal, "more than one "+a.root()) {
			t.Errorf("admin reads the key two have: %+v", got)
		}
		in := identity("acme", "aggregateId", "", a.theirs)
		in[a.field] = "either"
		if got := f.run(t, over, "admin", a.command, in); !strings.Contains(got.refusal, "more than one "+a.root()) {
			t.Errorf("admin commands the key two have: %+v", got)
		}
		if got, none := f.get(t, over, "ann", a, "acme", "", a.theirs), f.get(t, over, "ann", a, "acme", "", a.nobodys); got != none || got.refusal == "" {
			t.Errorf("ann is told of two: %+v; want %+v", got, none)
		}
		if got := f.get(t, over, "bob", a, "acme", a.theirID, a.theirs); got.get("id") != a.theirID {
			t.Errorf("bob reads his by id and key: %+v", got)
		}
	})
}
