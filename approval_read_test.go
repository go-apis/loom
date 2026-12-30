package loom_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

type g27File struct {
	loom.CommandBase
	Project string `json:"project"`
}

func (*g27File) LoomCommand() string { return "FileReport" }

type g27Filed struct {
	Project string `json:"project"`
}

func (*g27Filed) LoomEvent() string { return "ReportFiled" }

type g27Report struct {
	Project string `json:"project"`
}

func (s *g27Report) Fold(_ string, data any) error {
	s.Project = data.(*g27Filed).Project
	return nil
}

// g27Client serves a Report, read by an admin or a member of its project,
// and an Audit, read by an auditor. On the same store, later is a build of it
// whose schema has no Audit, and other is another service, which has one.
func g27Client(t *testing.T, store string) (c, later, other *loom.Client) {
	t.Helper()
	look := func(context.Context) ([]loom.Command, error) { return nil, nil }
	state := func() loom.AggregateState { return &g27Report{} }
	cfg := loom.Config{Logger: slog.New(slog.DiscardHandler), Generation: -1, Registry: &loom.Registry{
		Service: "approval_reads",
		Aggregates: []*loom.AggregateDef{
			{Name: "Report", Look: look, NewState: state,
				ReadAllow: []loom.Rule{{Caller: map[string]string{"kind": "admin"}}, {Own: map[string]string{"project": "project"}}},
				Commands: []*loom.CommandDef{{Name: "FileReport", New: func() loom.Command { return &g27File{} }, Emits: []string{"ReportFiled"},
					Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
						return []any{&g27Filed{Project: cmd.(*g27File).Project}}, nil
					}}}},
			{Name: "Audit", Look: look, NewState: state, ReadRoles: []string{"auditor"}},
		},
		Events: []*loom.EventDef{{Name: "ReportFiled", SchemaVersion: 1, New: func() any { return &g27Filed{} }}},
	}}
	if store == "sqlite" {
		cfg.SQLitePath = loomtest.SQLitePath(t)
	} else {
		cfg.DB = loomtest.Postgres(t)
	}
	c, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	reg := *cfg.Registry
	reg.Aggregates = reg.Aggregates[:1]
	cfg.Registry = &reg
	if later, err = loom.New(cfg); err != nil {
		t.Fatal(err)
	}
	otherReg := *c.Registry()
	otherReg.Service, otherReg.Aggregates, otherReg.Events = "audits", otherReg.Aggregates[1:], nil
	cfg.Registry = &otherReg
	if other, err = loom.New(cfg); err != nil {
		t.Fatal(err)
	}
	return c, later, other
}

// An approval is read by whoever may read the instance that asks, one at a
// time and in a list, and a page is counted in the approvals its caller sees.
func TestProductGapG27(t *testing.T) {
	stores := []string{"postgres", "sqlite"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = stores[1:]
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) {
			c, later, other := g27Client(t, store)
			g27Reads(t, c, later, other)
		})
	}
}

func g27Reads(t *testing.T, c, later, other *loom.Client) {
	const ns = "ns"
	ctx := t.Context()
	deadline := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	names := map[uuid.UUID]string{}
	var asked []loom.ApprovalRecord
	ask := func(name, aggregate, project string, id uuid.UUID, deadline time.Time) {
		t.Helper()
		if project != "" {
			if err := c.Dispatch(ctx, &g27File{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: id}, Project: project}); err != nil {
				t.Fatal(err)
			}
		}
		a := loom.Approval{Name: "ship", What: "ship " + name, Role: "owner", Deadline: deadline, AtDeadline: loom.AtDeadlineExpire}
		if err := c.AskApproval(ctx, aggregate, ns, id, a); err != nil {
			t.Fatal(err)
		}
		names[id] = name
		asked = append(asked, loom.ApprovalRecord{Approval: a, Aggregate: aggregate, Namespace: ns, ID: id})
	}
	// each page boundary falls among approvals of other instances, some with
	// the very same deadline; "unfiled" asks before its report has any state
	for i := range 3 {
		at := deadline.Add(time.Duration(i) * time.Minute)
		ask(fmt.Sprint("red", i), "Report", "red", uuid.New(), at)
		ask(fmt.Sprint("audit", i), "Audit", "", uuid.New(), at)
		ask(fmt.Sprint("blue", i), "Report", "blue", uuid.New(), at)
	}
	ask("unfiled", "Report", "", uuid.New(), deadline.Add(-time.Minute))

	callers := map[string]struct {
		access *loomgql.Access // nil on an open mount
		want   []string
	}{
		"red":     {&loomgql.Access{Namespaces: []string{ns}, Attrs: map[string]string{"project": "red"}}, []string{"red0", "red1", "red2"}},
		"blue":    {&loomgql.Access{Namespaces: []string{ns}, Attrs: map[string]string{"project": "blue"}}, []string{"blue0", "blue1", "blue2"}},
		"auditor": {&loomgql.Access{Namespaces: []string{ns}, Roles: map[string]string{ns: "auditor"}}, []string{"audit0", "audit1", "audit2"}},
		"admin":   {&loomgql.Access{Namespaces: []string{ns}, Attrs: map[string]string{"kind": "admin"}}, []string{"blue0", "blue1", "blue2", "red0", "red1", "red2", "unfiled"}},
		"scoped":  {&loomgql.Access{Namespaces: []string{ns}, Roles: map[string]string{ns: "owner"}}, nil},
		"all":     {&loomgql.Access{All: true}, []string{"audit0", "audit1", "audit2", "blue0", "blue1", "blue2", "red0", "red1", "red2", "unfiled"}},
		"open":    {nil, []string{"audit0", "audit1", "audit2", "blue0", "blue1", "blue2", "red0", "red1", "red2", "unfiled"}},
	}
	gateway := func(t *testing.T, cfg loomgql.Config) loomgql.Executor {
		t.Helper()
		if cfg.Services == nil {
			cfg.Services = []*loom.Client{c}
		}
		h, err := loomgql.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ex, _ := loomgql.AsExecutor(h)
		return ex
	}
	as := func(t *testing.T, ex loomgql.Executor, access *loomgql.Access) context.Context {
		t.Helper()
		ctx := ctx
		if access != nil {
			ctx = loomgql.WithAccess(ctx, *access)
		}
		r, err := ex.Authenticate(httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx))
		if err != nil {
			t.Fatal(err)
		}
		return r.Context()
	}
	// list is what the caller is listed, in the order listed.
	list := func(t *testing.T, ex loomgql.Executor, ctx context.Context, limit int) []string {
		t.Helper()
		res := ex.Exec(ctx, `query($limit: Int) { approvals(namespace: "ns", limit: $limit) { id } }`, map[string]any{"limit": limit})
		if len(res.Errors) != 0 {
			t.Fatal(res.Errors)
		}
		raw, _ := json.Marshal(res.Data["approvals"])
		var rows []struct{ ID uuid.UUID }
		if err := json.Unmarshal(raw, &rows); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range rows {
			out = append(out, names[r.ID])
		}
		return out
	}
	// get is whether the caller is given one approval.
	get := func(t *testing.T, ex loomgql.Executor, ctx context.Context, a loom.ApprovalRecord) bool {
		t.Helper()
		res := ex.Exec(ctx, `query($aggregate: String!, $id: UUID!) { approval(namespace: "ns", aggregate: $aggregate, id: $id, name: "ship") { what } }`,
			map[string]any{"aggregate": a.Aggregate, "id": a.ID.String()})
		if len(res.Errors) != 0 {
			t.Fatal(res.Errors)
		}
		raw, _ := json.Marshal(res.Data["approval"])
		if string(raw) != "null" && string(raw) != `{"what":"`+a.What+`"}` {
			t.Errorf("got %s for %q", raw, a.What)
		}
		return string(raw) != "null"
	}
	// agrees checks that the list, every shorter page of it and the get show
	// the caller the same approvals.
	agrees := func(t *testing.T, ex loomgql.Executor, access *loomgql.Access, want []string) {
		t.Helper()
		ctx := as(t, ex, access)
		all := list(t, ex, ctx, 100)
		if sorted := slices.Sorted(slices.Values(all)); !slices.Equal(sorted, want) {
			t.Errorf("listed %v, want %v", sorted, want)
		}
		for limit := 1; limit <= len(all); limit++ {
			if page := list(t, ex, ctx, limit); !slices.Equal(page, all[:limit]) {
				t.Errorf("the first %d are %v, want %v", limit, page, all[:limit])
			}
		}
		for _, a := range asked {
			if got, listed := get(t, ex, ctx, a), slices.Contains(all, names[a.ID]); got != listed {
				t.Errorf("%s: got=%t, listed=%t", names[a.ID], got, listed)
			}
		}
	}
	for name, caller := range callers {
		t.Run("read rules/"+name, func(t *testing.T) {
			agrees(t, gateway(t, loomgql.Config{}), caller.access, caller.want)
		})
	}

	t.Run("policy", func(t *testing.T) {
		// a Policy rules on the read of each asking instance, by its own field
		ex := gateway(t, loomgql.Config{Policy: func(_ context.Context, d loomgql.Decision) error {
			if d.Field == "report" && d.Args["id"] == asked[0].ID.String() {
				return errors.New("sealed")
			}
			return loomgql.DefaultPolicy(d)
		}})
		agrees(t, ex, callers["red"].access, []string{"red1", "red2"})
	})

	t.Run("explicit predicate", func(t *testing.T) {
		// it stands in place of the read rules, and is told the caller
		ex := gateway(t, loomgql.Config{ApprovalVisible: func(ctx context.Context, r loom.ApprovalRecord) (bool, error) {
			a, _ := loomgql.AccessFrom(ctx)
			return r.Role == a.Roles[r.Namespace] && r.Aggregate == "Audit", nil
		}})
		agrees(t, ex, callers["scoped"].access, []string{"audit0", "audit1", "audit2"})
		agrees(t, ex, callers["admin"].access, nil)
		// the namespace is still asked for first
		away := as(t, ex, &loomgql.Access{Namespaces: []string{"elsewhere"}, Roles: map[string]string{ns: "owner"}})
		for _, q := range []string{`{ approvals(namespace: "ns") { id } }`, `{ approval(namespace: "ns", aggregate: "Audit", id: "` + asked[1].ID.String() + `", name: "ship") { id } }`} {
			if res := ex.Exec(away, q, nil); len(res.Errors) == 0 {
				t.Errorf("read from outside the namespace: %v", res.Data)
			}
		}
	})

	t.Run("aggregate left the schema", func(t *testing.T) {
		// its approvals are kept: with its read rules gone nobody is shown
		// them, unless an explicit predicate says so
		services := []*loom.Client{later}
		agrees(t, gateway(t, loomgql.Config{Services: services}), callers["all"].access, []string{"blue0", "blue1", "blue2", "red0", "red1", "red2", "unfiled"})
		agrees(t, gateway(t, loomgql.Config{Services: services, ApprovalVisible: func(_ context.Context, r loom.ApprovalRecord) (bool, error) {
			return r.Aggregate == "Audit", nil
		}}), callers["scoped"].access, []string{"audit0", "audit1", "audit2"})
	})

	t.Run("aggregate of another service", func(t *testing.T) {
		// the rules of another service's Audit open its own approvals, not
		// those kept by the service whose Audit left the schema
		moved := loom.ApprovalRecord{Approval: asked[1].Approval, Aggregate: "Audit", ID: uuid.New()}
		if err := other.AskApproval(ctx, moved.Aggregate, ns, moved.ID, moved.Approval); err != nil {
			t.Fatal(err)
		}
		names[moved.ID] = "moved"
		for _, services := range [][]*loom.Client{{later, other}, {other, later}} {
			ex := gateway(t, loomgql.Config{Services: services})
			agrees(t, ex, callers["auditor"].access, []string{"moved"})
			if !get(t, ex, as(t, ex, callers["auditor"].access), moved) {
				t.Error("the auditor is not given the other service's approval")
			}
		}
	})

	t.Run("client", func(t *testing.T) {
		// one more pair, alike but for the aggregate that asks
		twin := uuid.New()
		for _, aggregate := range []string{"Report", "Audit"} {
			ask("twin", aggregate, "", twin, deadline)
		}
		reports := func(ctx context.Context, r loom.ApprovalRecord) (bool, error) {
			// it may read the store, whatever connections the list holds
			_, _, err := c.Load(ctx, r.Aggregate, r.Namespace, r.ID)
			return r.Aggregate == "Report", err
		}
		for name, visible := range map[string]loom.ApprovalVisibility{"some": reports, "all": nil} {
			all, err := c.Approvals(ctx, loom.ApprovalQuery{Namespace: ns, Visible: visible})
			if err != nil {
				t.Fatal(err)
			}
			listed := 0
			for _, a := range asked {
				want := visible == nil || a.Aggregate == "Report"
				got, err := c.VisibleApproval(ctx, a.Aggregate, ns, a.ID, a.Name, visible)
				if err != nil || (got != nil) != want {
					t.Errorf("%s: got %+v (%v), want=%t", a.What, got, err, want)
				}
				if slices.ContainsFunc(all, func(r loom.ApprovalRecord) bool { return r.Aggregate == a.Aggregate && r.ID == a.ID }) != want {
					t.Errorf("%s: want listed=%t", a.What, want)
				}
				if want {
					listed++
				}
			}
			if len(all) != listed {
				t.Errorf("%s: listed %d approvals, want %d", name, len(all), listed)
			}
			for limit := 1; limit <= 4; limit++ {
				var paged []loom.ApprovalRecord
				q := loom.ApprovalQuery{Namespace: ns, Visible: visible, Limit: limit}
				for {
					page, err := c.Approvals(ctx, q)
					if err != nil {
						t.Fatal(err)
					}
					paged = append(paged, page...)
					if len(page) < limit {
						break // only the last page may fall short
					}
					q.After = &page[limit-1]
				}
				if !slices.EqualFunc(paged, all, func(a, b loom.ApprovalRecord) bool { return a.Aggregate == b.Aggregate && a.ID == b.ID }) {
					t.Errorf("%s: pages of %d read %+v, want %+v", name, limit, paged, all)
				}
			}
		}
		broken := errors.New("grants are down")
		fail := func(context.Context, loom.ApprovalRecord) (bool, error) { return true, broken }
		if got, err := c.Approvals(ctx, loom.ApprovalQuery{Namespace: ns, Visible: fail}); !errors.Is(err, broken) || got != nil {
			t.Errorf("a list nobody could decide: %v %v", got, err)
		}
		if got, err := c.VisibleApproval(ctx, "Audit", ns, asked[1].ID, "ship", fail); !errors.Is(err, broken) || got != nil {
			t.Errorf("a get nobody could decide: %v %v", got, err)
		}
	})
}
