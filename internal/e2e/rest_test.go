package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/orders"
)

type restFile struct {
	loom.CommandBase
	Project string `json:"project"`
}

func (*restFile) LoomCommand() string { return "FileRelease" }

type restFiled struct {
	Project string `json:"project"`
}

func (*restFiled) LoomEvent() string { return "ReleaseFiled" }

type restRelease struct {
	Project string `json:"project"`
}

func (s *restRelease) Fold(_ string, data any) error {
	s.Project = data.(*restFiled).Project
	return nil
}

// restRegistry is the orders service with a setting, and a Release whose
// approvals the managers answer.
func restRegistry() *loom.Registry {
	reg := orders.NewRegistry()
	command := func(name string, roles ...string) *loom.CommandDef {
		return &loom.CommandDef{Name: name, Roles: roles, New: func() loom.Command { return &restFile{} }, Emits: []string{"ReleaseFiled"},
			Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
				return []any{&restFiled{Project: cmd.(*restFile).Project}}, nil
			}}
	}
	reg.Aggregates = append(reg.Aggregates, &loom.AggregateDef{Name: "Release",
		Look:     func(context.Context) ([]loom.Command, error) { return nil, nil },
		NewState: func() loom.AggregateState { return &restRelease{} },
		Commands: []*loom.CommandDef{command("FileRelease"), command("SignRelease", "manager")}})
	reg.Events = append(reg.Events, &loom.EventDef{Name: "ReleaseFiled", SchemaVersion: 1, New: func() any { return &restFiled{} }})
	reg.Settings = append(reg.Settings, &loom.SettingDef{Name: "parcel_cap", Type: "int", Default: int64(3), Doc: "How many parcels a courier carries."})
	return reg
}

type restAnswer struct {
	Status int
	Header http.Header
	Data   any
	Hidden []string
	Errors []struct {
		Message    string
		Extensions map[string]any
	}
}

func (a restAnswer) refusal() string {
	if len(a.Errors) == 0 {
		return ""
	}
	return a.Errors[0].Message
}

// restAPI is one public mux: the gateway at /graphql and REST over it at
// /api, with the operator routes apart on their own.
type restAPI struct {
	cli    *loom.Client
	public http.Handler
	ops    http.Handler
	depot  string
}

func (a *restAPI) send(t *testing.T, h http.Handler, token, method, path string, body any, headers ...string) restAnswer {
	t.Helper()
	var in io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		in = strings.NewReader(string(raw))
	}
	r := httptest.NewRequest(method, path, in)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	out := restAnswer{Status: w.Code, Header: w.Header()}
	if strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
		var res struct {
			Data   any
			Hidden []string
			Errors json.RawMessage
		}
		// an operator route may answer a bare list, or its own error
		if json.Unmarshal(w.Body.Bytes(), &res) == nil {
			out.Data, out.Hidden = res.Data, res.Hidden
			_ = json.Unmarshal(res.Errors, &out.Errors)
		}
	}
	return out
}

func (a *restAPI) get(t *testing.T, token, path string) restAnswer {
	t.Helper()
	return a.send(t, a.public, token, http.MethodGet, "/api"+path, nil)
}

func (a *restAPI) post(t *testing.T, token, name string, body map[string]any, headers ...string) restAnswer {
	t.Helper()
	return a.send(t, a.public, token, http.MethodPost, "/api/"+name, body, headers...)
}

// graphql runs a query with one root field and answers that field's value.
func (a *restAPI) graphql(t *testing.T, token, query string, vars map[string]any) restAnswer {
	t.Helper()
	res := a.send(t, a.public, token, http.MethodPost, "/graphql", map[string]any{"query": query, "variables": vars})
	data, _ := res.Data.(map[string]any)
	res.Data = nil
	for _, v := range data {
		res.Data = v
	}
	return res
}

func (a *restAPI) parcel(t *testing.T, label string, depot string, cents int) string {
	t.Helper()
	id := uuid.NewString()
	if res := a.post(t, "admin", "registerParcel", map[string]any{"aggregateId": id, "namespace": "acme", "depotId": depot, "label": label, "insuredCents": cents}); res.Status != http.StatusOK {
		t.Fatalf("registering %s: %+v", label, res)
	}
	return id
}

func (a *restAPI) last(t *testing.T, id, eventType string) loom.LogEntry {
	t.Helper()
	log, err := a.cli.QueryLog(t.Context(), loom.LogQuery{Namespace: "acme", AggregateID: id, Type: eventType, Limit: 1})
	if err != nil || len(log) != 1 {
		t.Fatalf("%s in the log: %+v, %v", eventType, log, err)
	}
	return log[0]
}

func newRestAPI(t *testing.T, store e2e.ResourceStore) *restAPI {
	t.Helper()
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: restRegistry(),
		Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local"), Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	a := &restAPI{cli: cli, depot: uuid.NewString()}
	acme := func(kind, depot string, mutate bool, role string) loomgql.Access {
		return loomgql.Access{Namespaces: []string{"acme"}, Mutate: mutate, Actor: "user:" + kind, Roles: map[string]string{"acme": role},
			Attrs: map[string]string{"kind": kind, "depot": depot}}
	}
	tokens := map[string]loomgql.Access{
		"admin":    acme("admin", "", true, "manager"),
		"courier":  acme("courier", a.depot, true, "member"),
		"stranger": acme("courier", uuid.NewString(), true, "member"),
		"reader":   acme("courier", a.depot, false, "member"),
		"visitor":  acme("visitor", "", true, "member"),
		"outsider": {Namespaces: []string{"globex"}, Mutate: true, Actor: "user:outsider", Attrs: map[string]string{"kind": "admin"}},
		"god":      {All: true, Mutate: true, Actor: "user:god"},
		"expired":  {All: true, Mutate: true, ExpiresAt: time.Now().Add(-time.Minute)},
	}
	gateway, err := loomgql.New(loomgql.Config{
		Services: []*loom.Client{cli},
		// the gateway's own administration is on, and still not on REST
		Status: true, Fork: true,
		Auth: func(r *http.Request) (loomgql.Access, error) {
			access, ok := tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
			if !ok {
				return loomgql.Access{}, errors.New("bad token")
			}
			return access, nil
		},
		Policy: func(ctx context.Context, d loomgql.Decision) error {
			switch {
			case d.Field == "whoami", d.Field == "noteParcel" && d.Access.Attrs["kind"] == "courier":
				return nil
			case d.Field == "relabelParcel" && strings.Contains(fmt.Sprint(d.Args), "forbidden word"):
				return errors.New("policy: that label is not allowed")
			}
			return loomgql.DefaultPolicy(d)
		},
		Fields: []loomgql.Field{
			{On: "Query", Name: "whoami", Returns: "Map", Args: map[string]string{"times": "Int", "loud": "Boolean", "extra": "Map"},
				Resolve: func(ctx context.Context, args map[string]any) (any, error) {
					access, _ := loomgql.AccessFrom(ctx)
					return map[string]any{"actor": access.Actor, "args": args}, nil
				}},
			{On: "Mutation", Name: "noteParcel", Returns: "String", Args: map[string]string{"namespace": "Namespace!", "note": "String!"},
				Resolve: func(ctx context.Context, args map[string]any) (any, error) {
					return loom.MetaFrom(ctx).Actor + " noted " + args["note"].(string), nil
				}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rest, err := loomgql.REST(gateway)
	if err != nil {
		t.Fatal(err)
	}
	public := http.NewServeMux()
	public.Handle("/graphql", gateway)
	public.Handle("/api/", http.StripPrefix("/api", rest))
	a.public = public
	ops := http.NewServeMux()
	operator := cli.OperatorHandler()
	ops.Handle("/ops/", http.StripPrefix("/ops", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer operator" {
			http.Error(w, "operators only", http.StatusUnauthorized)
			return
		}
		operator.ServeHTTP(w, r)
	})))
	a.ops = ops
	return a
}

// REST answers a caller what the gateway answers it over GraphQL, takes the
// writes it takes and refuses those it refuses, under the identity Auth gave.
// What administers the service is on a handler of its own.
func TestProductGapG38(t *testing.T) {
	if _, err := loomgql.REST(http.NotFoundHandler()); err == nil {
		t.Error("REST took a handler that is no gateway")
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		a := newRestAPI(t, store)
		t.Run("reads", a.reads)
		t.Run("writes", a.writes)
		t.Run("identity", a.identity)
		t.Run("custom operations", a.custom)
		t.Run("settings", a.settings)
		t.Run("approvals", a.approvals)
		t.Run("requests", a.requests)
		t.Run("administration", a.administration)
	})
}

func (a *restAPI) reads(t *testing.T) {
	other := uuid.NewString()
	mine := a.parcel(t, "box", a.depot, 125000)
	a.parcel(t, "crate", a.depot, 500)
	theirs := a.parcel(t, "drum", other, 900)

	// the same rows, in the same order, for each caller
	const list = `query($where: [FilterInput!], $order: String) { parcels(namespace: "acme", where: $where, order: $order) { id label depotId } }`
	where := func(field, op, value string) []any {
		return []any{map[string]any{"field": field, "op": op, "value": value}}
	}
	rows := map[string]int{"admin": 3, "courier": 2, "reader": 2, "stranger": 0, "visitor": -1, "outsider": -1, "god": 3}
	for token, want := range rows {
		for query, vars := range map[string]map[string]any{
			"":                           {},
			"&order=-label":              {"order": "-label"},
			"&label=box":                 {"where": where("label", "EQ", "box")},
			"&label.like=%25r%25":        {"where": where("label", "LIKE", "%r%")},
			"&insured_cents.gte=1000":    {"where": where("insured_cents", "GTE", "1000")},
			"&order=insured_cents":       {"order": "insured_cents"},
			"&depot_id=" + other:         {"where": where("depot_id", "EQ", other)},
			"&label.ne=box&label.gt=cra": {"where": append(where("label", "NE", "box"), where("label", "GT", "cra")...)},
		} {
			got := a.get(t, token, "/parcels?namespace=acme&fields=id,label,depotId"+query)
			same := a.graphql(t, token, list, vars)
			if !reflect.DeepEqual(got.Data, same.Data) || got.refusal() != same.refusal() || (got.Status == http.StatusOK) != (len(same.Errors) == 0) {
				t.Errorf("%s listing %q: REST %+v, GraphQL %+v", token, query, got, same)
			}
			if query != "" {
				continue
			}
			if n, _ := got.Data.([]any); want >= 0 && len(n) != want || want < 0 && got.Status != http.StatusForbidden {
				t.Errorf("%s lists %d parcels (%d), want %d", token, len(n), got.Status, want)
			}
		}
	}

	// one record, its hidden field told as hidden
	const one = `query($id: UUID!) { parcel(namespace: "acme", id: $id) { id label insuredCents } }`
	for token, want := range map[string]map[string]int{
		"admin":    {mine: 200, theirs: 200},
		"god":      {mine: 200, theirs: 200},
		"courier":  {mine: 200, theirs: 403},
		"reader":   {mine: 200, theirs: 403},
		"stranger": {mine: 403, theirs: 403},
		"visitor":  {mine: 403, theirs: 403},
		"outsider": {mine: 403, theirs: 403},
	} {
		for id, status := range want {
			got := a.get(t, token, "/parcel/"+id+"?namespace=acme")
			same := a.graphql(t, token, one, map[string]any{"id": id})
			record, _ := got.Data.(map[string]any)
			visible, _ := same.Data.(map[string]any)
			if got.Status != status || (record == nil) != (visible == nil) {
				t.Errorf("%s reading %s: REST %+v, GraphQL %+v", token, id, got, same)
				continue
			}
			if record == nil {
				if got.refusal() != same.refusal() {
					t.Errorf("%s is refused %q over REST, %q over GraphQL", token, got.refusal(), same.refusal())
				}
				continue
			}
			if record["label"] != visible["label"] || record["insuredCents"] != visible["insuredCents"] {
				t.Errorf("%s reads %v over REST, %v over GraphQL", token, record, visible)
			}
			_, shown := record["insuredCents"]
			sees := token == "admin" || token == "god"
			if shown != sees || (len(same.Errors) == 0) != sees || slices.Contains(got.Hidden, "Parcel.insuredCents (shown when kind is admin)") == sees {
				t.Errorf("%s: insuredCents shown=%t, hidden %q; GraphQL errors %+v", token, shown, got.Hidden, same.Errors)
			}
		}
	}

	// the hidden field asked for, filtered or ordered by, is refused
	for _, query := range []string{"&fields=label,insuredCents", "&insured_cents.gte=1", "&order=-insured_cents"} {
		if got := a.get(t, "courier", "/parcels?namespace=acme"+query); got.Status != http.StatusForbidden || got.Data != nil || !strings.Contains(got.refusal(), "hidden from") {
			t.Errorf("the courier listing with %s: %+v", query, got)
		}
		if got := a.get(t, "admin", "/parcels?namespace=acme"+query); got.Status != http.StatusOK || len(got.Data.([]any)) == 0 {
			t.Errorf("the admin listing with %s: %+v", query, got)
		}
	}

	if got := a.get(t, "courier", "/parcel/"+mine+"?namespace=acme&fields=insuredCents"); got.Status != http.StatusForbidden || got.Errors[0].Extensions["code"] != loomgql.FieldHidden {
		t.Errorf("the courier naming the hidden field: %+v", got)
	}

	if got := a.get(t, "admin", "/parcel/"+uuid.NewString()+"?namespace=acme"); got.Status != http.StatusNotFound {
		t.Errorf("a parcel that is not there: %+v", got)
	}
}

func (a *restAPI) writes(t *testing.T) {
	const relabel = `mutation($in: RelabelParcelInput!) { relabelParcel(input: $in) { status } }`
	const register = `mutation($in: RegisterParcelInput!) { registerParcel(input: $in) { status } }`
	const discard = `mutation($in: DiscardParcelInput!) { discardParcel(input: $in) { id command } }`
	label := func(id string) string {
		t.Helper()
		return a.get(t, "god", "/parcel/"+id+"?namespace=acme").Data.(map[string]any)["label"].(string)
	}
	permitted := map[string]bool{"admin": true, "courier": true, "god": true}
	for _, token := range []string{"admin", "courier", "god", "stranger", "reader", "visitor", "outsider"} {
		want := http.StatusForbidden
		if permitted[token] {
			want = http.StatusOK
		}
		// each surface on a parcel of its own
		over, under := a.parcel(t, "box", a.depot, 1), a.parcel(t, "box", a.depot, 1)
		in := func(id string, more map[string]any) map[string]any {
			body := map[string]any{"aggregateId": id, "namespace": "acme"}
			for k, v := range more {
				body[k] = v
			}
			return body
		}
		agree := func(what string, status int, got, same restAnswer) {
			t.Helper()
			if got.Status != status || got.refusal() != same.refusal() || (status == http.StatusOK) != (len(same.Errors) == 0) {
				t.Errorf("%s, %s: want %d, REST %+v, GraphQL %+v", token, what, status, got, same)
			}
		}
		named := map[string]any{"label": "crate"}
		agree("relabel", want, a.post(t, token, "relabelParcel", in(over, named)), a.graphql(t, token, relabel, map[string]any{"in": in(under, named)}))
		if rest, gql := label(over), label(under); rest != gql || (rest == "crate") != permitted[token] {
			t.Errorf("%s left the labels %q over REST, %q over GraphQL", token, rest, gql)
		}
		// Policy sees the arguments of both
		named = map[string]any{"label": "forbidden word"}
		agree("a label Policy refuses", http.StatusForbidden, a.post(t, token, "relabelParcel", in(over, named)), a.graphql(t, token, relabel, map[string]any{"in": in(under, named)}))
		// a create's rule reads its input
		parcel := map[string]any{"depotId": a.depot, "label": "new", "insuredCents": 5}
		agree("register", want, a.post(t, token, "registerParcel", in(uuid.NewString(), parcel)), a.graphql(t, token, register, map[string]any{"in": in(uuid.NewString(), parcel)}))
		// @plan holds the command until runPlan
		planned := a.post(t, token, "discardParcel", in(over, nil))
		agree("discard", want, planned, a.graphql(t, token, discard, map[string]any{"in": in(under, nil)}))
		if permitted[token] {
			plan := planned.Data.(map[string]any)["id"]
			if got := a.post(t, token, "runPlan", map[string]any{"namespace": "acme", "id": plan}); got.Status != http.StatusOK {
				t.Errorf("%s running the plan: %+v", token, got)
			}
			// what the command itself rejects is no refusal of the caller
			if got := a.post(t, token, "discardParcel", in(over, nil)); got.Status != http.StatusUnprocessableEntity || !strings.Contains(got.refusal(), "already discarded") {
				t.Errorf("%s discarding it again: %+v", token, got)
			}
		}
	}
}

func (a *restAPI) identity(t *testing.T) {
	spoof := []string{"X-Actor", "user:admin", "X-User", "user:admin", "X-Correlation-Id", "forged", "X-Namespace", "globex", "X-Forwarded-User", "user:admin"}
	id := uuid.NewString()
	parcel := map[string]any{"aggregateId": id, "namespace": "acme", "depotId": a.depot, "label": "box"}
	if got := a.post(t, "courier", "registerParcel", parcel, spoof...); got.Status != http.StatusOK {
		t.Fatalf("registering: %+v", got)
	}
	if got := a.last(t, id, "ParcelRegistered"); got.Actor != "user:courier" || got.CorrelationID == "forged" {
		t.Errorf("recorded as %q, correlation %q; want user:courier's", got.Actor, got.CorrelationID)
	}
	// nor do they give a caller what it has not
	if got := a.post(t, "stranger", "relabelParcel", map[string]any{"aggregateId": id, "namespace": "acme", "label": "taken"}, spoof...); got.Status != http.StatusForbidden {
		t.Errorf("a stranger naming the admin in its headers: %+v", got)
	}
	for _, path := range []string{"/parcels?namespace=acme", "/serviceStatus", "/nothing"} {
		for _, token := range []string{"", "forged"} {
			if got := a.send(t, a.public, token, http.MethodGet, "/api"+path, nil, spoof...); got.Status != http.StatusUnauthorized || got.Data != nil {
				t.Errorf("token %q on %s: %+v", token, path, got)
			}
		}
	}
	if got := a.get(t, "expired", "/parcels?namespace=acme"); got.Status != http.StatusUnauthorized || got.Errors[0].Extensions["code"] != loomgql.AccessExpired {
		t.Errorf("an expired grant: %+v", got)
	}

	// a repeat under one key runs once
	relabel := map[string]any{"aggregateId": id, "namespace": "acme", "label": "crate"}
	for _, want := range []string{"ok", "duplicate"} {
		if got := a.post(t, "courier", "relabelParcel", relabel, loomgql.IdempotencyHeader, "relabel-"+id); got.Status != http.StatusOK || got.Data.(map[string]any)["status"] != want {
			t.Errorf("want %s: %+v", want, got)
		}
	}
}

func (a *restAPI) custom(t *testing.T) {
	got := a.get(t, "courier", `/whoami?times=2&loud=true&extra={"a":[1]}`)
	want := map[string]any{"actor": "user:courier", "args": map[string]any{"times": 2.0, "loud": true, "extra": map[string]any{"a": []any{1.0}}}}
	if got.Status != http.StatusOK || !reflect.DeepEqual(got.Data, want) {
		t.Errorf("the custom query: %+v, want %v", got, want)
	}
	note := map[string]any{"namespace": "acme", "note": "fragile"}
	const query = `mutation($namespace: Namespace!, $note: String!) { noteParcel(namespace: $namespace, note: $note) }`
	for token, status := range map[string]int{"courier": http.StatusOK, "outsider": http.StatusForbidden} {
		got, same := a.post(t, token, "noteParcel", note, "X-Actor", "user:admin"), a.graphql(t, token, query, note)
		if got.Status != status || got.Data != same.Data || got.refusal() != same.refusal() {
			t.Errorf("%s noting: REST %+v, GraphQL %+v", token, got, same)
		}
		if status == http.StatusOK && got.Data != "user:courier noted fragile" {
			t.Errorf("the note is %v", got.Data)
		}
	}
}

func (a *restAPI) settings(t *testing.T) {
	read := func(token string) restAnswer { return a.get(t, token, "/settings?namespace=acme") }
	if got := read("reader"); got.Status != http.StatusOK || got.Data.([]any)[0].(map[string]any)["value"] != "3" {
		t.Fatalf("the settings: %+v", got)
	}
	change := func(value string, revision int) map[string]any {
		return map[string]any{"namespace": "acme", "name": "parcel_cap", "value": value, "reason": "rush", "expectedRevision": revision}
	}
	const set = `mutation($namespace: Namespace!, $name: String!, $value: String!, $reason: String!, $expectedRevision: Long) {
		setSetting(namespace: $namespace, name: $name, value: $value, reason: $reason, expectedRevision: $expectedRevision) { value } }`
	for _, token := range []string{"reader", "outsider"} {
		got, same := a.post(t, token, "setSetting", change("9", 0)), a.graphql(t, token, set, change("9", 0))
		if got.Status != http.StatusForbidden || got.refusal() != same.refusal() {
			t.Errorf("%s changing a setting: REST %+v, GraphQL %+v", token, got, same)
		}
	}
	if got := read("outsider"); got.Status != http.StatusForbidden {
		t.Errorf("an outsider reading the settings: %+v", got)
	}
	got := a.post(t, "courier", "setSetting", change("5", 0), "X-Actor", "user:admin")
	if s, _ := got.Data.(map[string]any); got.Status != http.StatusOK || s["value"] != "5" || s["actor"] != "user:courier" {
		t.Errorf("changing a setting: %+v", got)
	}
	if got := a.post(t, "courier", "setSetting", change("6", 0)); got.Status != http.StatusConflict || got.Errors[0].Extensions["code"] != loomgql.SettingConflict {
		t.Errorf("a change that lost the race: %+v", got)
	}
	if got := a.get(t, "courier", "/settingHistory?namespace=acme&name=parcel_cap&limit=5"); got.Status != http.StatusOK || len(got.Data.([]any)) != 1 {
		t.Errorf("the history: %+v", got)
	}
	if got := a.post(t, "courier", "resetSetting", map[string]any{"namespace": "acme", "name": "parcel_cap", "reason": "done"}); got.Status != http.StatusOK || got.Data.(map[string]any)["value"] != "3" {
		t.Errorf("the reset: %+v", got)
	}
}

func (a *restAPI) approvals(t *testing.T) {
	const answer = `mutation($namespace: Namespace!, $aggregate: String!, $id: UUID!, $name: String!, $approve: Boolean!) {
		answerApproval(namespace: $namespace, aggregate: $aggregate, id: $id, name: $name, approve: $approve) { status } }`
	for name, tc := range map[string]struct {
		set    func(*loom.Approval)
		token  string
		status int
	}{
		"who holds the command's role":   {func(*loom.Approval) {}, "admin", 200},
		"who does not":                   {func(*loom.Approval) {}, "courier", 403},
		"all access without the role":    {func(*loom.Approval) {}, "god", 403},
		"who may not write":              {func(*loom.Approval) {}, "reader", 403},
		"another namespace":              {func(*loom.Approval) {}, "outsider", 403},
		"one that takes GraphQL":         {func(ap *loom.Approval) { ap.Transports = []string{loom.TransportGraphQL} }, "admin", 200},
		"one that takes MCP alone":       {func(ap *loom.Approval) { ap.Transports = []string{loom.TransportMCP} }, "admin", 403},
		"one kept from the gateway":      {func(ap *loom.Approval) { ap.NoGateway = true }, "admin", 403},
		"one with a role and no command": {func(ap *loom.Approval) { ap.Command, ap.Role = "", "member" }, "courier", 200},
	} {
		t.Run(name, func(t *testing.T) {
			var refused [2]string
			for i, send := range []func(map[string]any) restAnswer{
				func(args map[string]any) restAnswer { return a.post(t, tc.token, "answerApproval", args) },
				func(args map[string]any) restAnswer { return a.graphql(t, tc.token, answer, args) },
			} {
				id := uuid.New()
				if err := a.cli.Dispatch(t.Context(), &restFile{CommandBase: loom.CommandBase{Namespace: "acme", AggregateID: id}, Project: "red"}); err != nil {
					t.Fatal(err)
				}
				ap := loom.Approval{Name: "ship", What: "ship it", Command: "SignRelease", Deadline: time.Now().Add(time.Hour), AtDeadline: loom.AtDeadlineExpire}
				tc.set(&ap)
				if err := a.cli.AskApproval(t.Context(), "Release", "acme", id, ap); err != nil {
					t.Fatal(err)
				}
				got := send(map[string]any{"namespace": "acme", "aggregate": "Release", "id": id.String(), "name": "ship", "approve": true})
				if i == 0 && got.Status != tc.status || (tc.status == 200) != (len(got.Errors) == 0) {
					t.Errorf("answering: %+v, want %d", got, tc.status)
				}
				refused[i] = strings.ReplaceAll(got.refusal(), id.String(), "")
				// it stands as answered, or open, to whoever may see it
				want := map[bool]string{true: loom.ApprovalApproved, false: loom.ApprovalOpen}[tc.status == 200]
				one := a.get(t, "reader", "/approval/"+id.String()+"?namespace=acme&aggregate=Release&name=ship")
				record, _ := one.Data.(map[string]any)
				if record["status"] != want || want == loom.ApprovalApproved && record["answeredBy"] != "user:"+tc.token {
					t.Errorf("the approval is %+v, want %s", one, want)
				}
			}
			if refused[0] != refused[1] {
				t.Errorf("refused %q over REST, %q over GraphQL", refused[0], refused[1])
			}
		})
	}
	got, same := a.get(t, "reader", "/approvals?namespace=acme&fields=id,status"), a.graphql(t, "reader", `{ approvals(namespace: "acme") { id status } }`, nil)
	if got.Status != http.StatusOK || len(got.Data.([]any)) == 0 || !reflect.DeepEqual(got.Data, same.Data) {
		t.Errorf("the open approvals: REST %+v, GraphQL %+v", got, same)
	}
}

func (a *restAPI) requests(t *testing.T) {
	for name, tc := range map[string]struct {
		method, path string
		body         any
		status       int
	}{
		"a read is not posted":        {"POST", "/parcels", map[string]any{}, 405},
		"a command is not got":        {"GET", "/registerParcel", nil, 405},
		"an unknown method":           {"T", "/registerParcel", nil, 405},
		"no such operation":           {"GET", "/nothing", nil, 404},
		"a list has no id":            {"GET", "/parcels/x", nil, 404},
		"the id twice":                {"GET", "/parcel/x?id=y&namespace=acme", nil, 400},
		"an argument missing":         {"GET", "/parcels", nil, 400},
		"an argument twice":           {"GET", "/parcels?namespace=acme&limit=1&limit=2", nil, 400},
		"an ill-typed argument":       {"GET", "/parcels?namespace=acme&limit=few", nil, 400},
		"an unknown comparison":       {"GET", "/parcels?namespace=acme&label.near=box", nil, 400},
		"an unknown column":           {"GET", "/parcels?namespace=acme&colour=red", nil, 400},
		"an unknown argument":         {"GET", "/whoami?colour=red", nil, 400},
		"an unknown field":            {"GET", "/parcels?namespace=acme&fields=colour", nil, 400},
		"an input the schema refuses": {"POST", "/relabelParcel", map[string]any{"namespace": "acme", "colour": "red"}, 400},
		"a body that is no object":    {"POST", "/relabelParcel", []any{1}, 400},
		"arguments in a post's query": {"POST", "/relabelParcel?namespace=acme", map[string]any{}, 400},
	} {
		if got := a.send(t, a.public, "admin", tc.method, "/api"+tc.path, tc.body); got.Status != tc.status || got.refusal() == "" {
			t.Errorf("%s: %+v, want %d", name, got, tc.status)
		} else if tc.status == 405 && got.Header.Get("Allow") == "" {
			t.Errorf("%s names no method to use", name)
		}
	}
}

func (a *restAPI) administration(t *testing.T) {
	// nothing that administers is on REST, whoever asks and however
	for _, path := range []string{"serviceStatus", "forkStream", "compareFork", "events", "events/stats", "events/stream", "stats", "dedup", "effects", "effects/resolve",
		"dead_letters", "dead_letters/1/redrive", "shred", "projections/x/rebuild", "runners", "runners/x/skip", "processes/x/replay", "streams/delete", "reset", "console",
		"registry", "health", "readiness", "diagnostics", "perf", "retention", "retention/archive", "resources", "timers", "batches", "commands/RegisterParcel", "graphql", "mcp", "__schema"} {
		for _, method := range []string{"GET", "POST"} {
			if got := a.send(t, a.public, "god", method, "/api/"+path, map[string]any{}); got.Status != http.StatusNotFound {
				t.Errorf("%s %s on the public API: %+v", method, path, got)
			}
		}
	}
	// the operators' mount serves it, to operators
	for _, path := range []string{"stats", "events", "health", "registry", "runners", "dead_letters", "console", "diagnostics"} {
		if got := a.send(t, a.ops, "operator", http.MethodGet, "/ops/"+path, nil); got.Status != http.StatusOK {
			t.Errorf("an operator on %s: %+v", path, got)
		}
		if got := a.send(t, a.ops, "god", http.MethodGet, "/ops/"+path, nil); got.Status != http.StatusUnauthorized {
			t.Errorf("a caller of the API on %s: %+v", path, got)
		}
	}
	// and none of what callers do
	id := uuid.NewString()
	for _, path := range []string{"commands/RegisterParcel", "uploads", "series/x", "batches"} {
		got := a.send(t, a.ops, "operator", http.MethodPost, "/ops/"+path, map[string]any{"aggregate_id": id, "namespace": "acme", "depot_id": a.depot, "label": "box"})
		if got.Status != http.StatusNotFound && got.Status != http.StatusMethodNotAllowed {
			t.Errorf("POST %s on the operators' handler: %+v", path, got)
		}
	}
	// the whole service's handler still has both
	whole := a.cli.HTTPHandler()
	if got := a.send(t, whole, "", http.MethodPost, "/commands/RegisterParcel", map[string]any{"aggregate_id": id, "namespace": "acme", "depot_id": a.depot, "label": "box"}); got.Status != http.StatusAccepted {
		t.Errorf("HTTPHandler dispatching: %+v", got)
	}
	if got := a.send(t, whole, "", http.MethodGet, "/stats", nil); got.Status != http.StatusOK {
		t.Errorf("HTTPHandler's stats: %+v", got)
	}
}
