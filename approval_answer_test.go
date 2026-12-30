package loom_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/loomtest"
	loommcp "github.com/go-apis/loom/mcp"
	"github.com/google/uuid"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type g28File struct {
	loom.CommandBase
	Project string `json:"project"`
}

func (*g28File) LoomCommand() string { return "FileRelease" }

type g28Filed struct {
	Project string `json:"project"`
}

func (*g28Filed) LoomEvent() string { return "ReleaseFiled" }

type g28Release struct {
	Project string `json:"project"`
}

func (s *g28Release) Fold(_ string, data any) error {
	s.Project = data.(*g28Filed).Project
	return nil
}

func g28Registry() *loom.Registry {
	command := func(name string, roles []string, allow ...loom.Rule) *loom.CommandDef {
		return &loom.CommandDef{Name: name, Roles: roles, Allow: allow, New: func() loom.Command { return &g28File{} }, Emits: []string{"ReleaseFiled"},
			Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
				return []any{&g28Filed{Project: cmd.(*g28File).Project}}, nil
			}}
	}
	own := loom.Rule{Own: map[string]string{"project": "project"}}
	return &loom.Registry{
		Service: "approval_answers",
		Aggregates: []*loom.AggregateDef{{Name: "Release",
			Look:     func(context.Context) ([]loom.Command, error) { return nil, nil },
			NewState: func() loom.AggregateState { return &g28Release{} },
			Commands: []*loom.CommandDef{
				command("FileRelease", nil),
				command("SignRelease", []string{"manager", "director"}),
				command("OwnRelease", nil, loom.Rule{Caller: map[string]string{"kind": "admin"}}, own),
				command("ShipRelease", []string{"manager"}, own),
			}}},
		Events: []*loom.EventDef{{Name: "ReleaseFiled", SchemaVersion: 1, New: func() any { return &g28Filed{} }}},
	}
}

// g28Client is a client on a store whose approvals were kept before they
// could say who may answer beyond a role; old is one asked then.
func g28Client(t *testing.T, store string) (c *loom.Client, old uuid.UUID) {
	t.Helper()
	cfg := loom.Config{Logger: slog.New(slog.DiscardHandler), Generation: -1, Registry: g28Registry()}
	var exec func(string) error
	if store == "sqlite" {
		cfg.SQLitePath = loomtest.SQLitePath(t)
		db, err := sql.Open("sqlite", cfg.SQLitePath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		exec = func(q string) error { _, err := db.ExecContext(t.Context(), q); return err }
	} else {
		cfg.DB = loomtest.Postgres(t)
		exec = func(q string) error { _, err := cfg.DB.Exec(t.Context(), q); return err }
	}
	c, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	old = uuid.New()
	if err := c.AskApproval(t.Context(), "Release", "ns", old, g28Approval(func(a *loom.Approval) { a.Role = "owner" })); err != nil {
		t.Fatal(err)
	}
	for _, column := range []string{"command", "transports", "no_gateway"} {
		if err := exec(`ALTER TABLE loom_approvals DROP COLUMN ` + column); err != nil {
			t.Fatal(err)
		}
	}
	plan, err := c.MigrationPlan(t.Context())
	if err != nil || len(plan.Changes) != 3 || !slices.ContainsFunc(plan.Changes, func(change loom.MigrationChange) bool {
		return change.Object == "loom_approvals.command" && change.Action == "add_column"
	}) {
		t.Fatalf("the plan is %+v (%v)", plan, err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c, old
}

func g28Approval(set func(*loom.Approval)) loom.Approval {
	a := loom.Approval{Name: "ship", What: "ship it", Deadline: time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond), AtDeadline: loom.AtDeadlineExpire}
	set(&a)
	return a
}

const g28Answer = `mutation($namespace: Namespace!, $aggregate: String!, $id: UUID!, $name: String!, $approve: Boolean!) {
	answerApproval(namespace: $namespace, aggregate: $aggregate, id: $id, name: $name, approve: $approve) { status } }`

// g28Surfaces answers an approval through each gateway as a caller, nil on an
// open mount, and says how it was refused.
var g28Surfaces = map[string]func(t *testing.T, h http.Handler, access *loomgql.Access, field, query string, args map[string]any) string{
	"graphql": func(t *testing.T, h http.Handler, access *loomgql.Access, _, query string, args map[string]any) string {
		body, _ := json.Marshal(map[string]any{"query": query, "variables": args})
		w := httptest.NewRecorder()
		g28As(h, access).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body)))
		var res struct{ Errors []struct{ Message string } }
		if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
			t.Fatalf("%v: %s", err, w.Body)
		}
		if len(res.Errors) > 0 {
			return res.Errors[0].Message
		}
		return ""
	},
	"exec": func(t *testing.T, h http.Handler, access *loomgql.Access, _, query string, args map[string]any) string {
		ex, _ := loomgql.AsExecutor(h)
		ctx := t.Context()
		if access != nil {
			ctx = loomgql.WithAccess(ctx, *access)
		}
		return strings.Join(ex.Exec(ctx, query, args).Errors, "\n")
	},
	"mcp": func(t *testing.T, h http.Handler, access *loomgql.Access, field, _ string, args map[string]any) string {
		tools, err := loommcp.New(loommcp.Config{Gateway: h})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(g28As(tools, access))
		defer srv.Close()
		cs, err := sdk.NewClient(&sdk.Implementation{Name: "test"}, nil).Connect(t.Context(), &sdk.StreamableClientTransport{Endpoint: srv.URL, DisableStandaloneSSE: true}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer cs.Close()
		res, err := cs.CallTool(t.Context(), &sdk.CallToolParams{Name: "dispatch", Arguments: map[string]any{"name": field, "args": args}})
		if err != nil {
			t.Fatal(err)
		}
		if res.IsError {
			return res.Content[0].(*sdk.TextContent).Text
		}
		return ""
	},
}

func g28As(h http.Handler, access *loomgql.Access) http.Handler {
	if access == nil {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(loomgql.WithAccess(r.Context(), *access)))
	})
}

// An approval that names a command is answered only by a caller who holds what
// its @role and @allow ask for, whatever else they may do, and one that limits
// how it is answered only that way.
func TestProductGapG28(t *testing.T) {
	stores := []string{"postgres", "sqlite"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = stores[1:]
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) {
			c, old := g28Client(t, store)
			g28Answers(t, c, old)
		})
	}
}

func g28Answers(t *testing.T, c *loom.Client, old uuid.UUID) {
	const ns = "ns"
	ctx := t.Context()
	// ask asks for an approval on a new release of the red project.
	ask := func(t *testing.T, set func(*loom.Approval)) uuid.UUID {
		t.Helper()
		id := uuid.New()
		if err := c.Dispatch(ctx, &g28File{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: id}, Project: "red"}); err != nil {
			t.Fatal(err)
		}
		if err := c.AskApproval(ctx, "Release", ns, id, g28Approval(set)); err != nil {
			t.Fatal(err)
		}
		return id
	}
	stands := func(t *testing.T, id uuid.UUID, status string) {
		t.Helper()
		if r, err := c.Approval(ctx, "Release", ns, id, "ship"); err != nil || r == nil || r.Status != status {
			t.Errorf("the approval is %+v (%v), want %s", r, err, status)
		}
	}
	gateway := func(t *testing.T, cfg loomgql.Config) http.Handler {
		t.Helper()
		cfg.Services = []*loom.Client{c}
		h, err := loomgql.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	args := func(id uuid.UUID) map[string]any {
		return map[string]any{"namespace": ns, "aggregate": "Release", "id": id.String(), "name": "ship", "approve": true}
	}
	answer := func(id uuid.UUID, a loom.ApprovalAnswer) error {
		a.Approve = true
		_, err := c.AnswerApproval(ctx, "Release", ns, id, "ship", a)
		return err
	}
	caller := func(role string, attrs map[string]string) *loomgql.Access {
		return &loomgql.Access{Namespaces: []string{ns}, Mutate: true, Roles: map[string]string{ns: role}, Attrs: attrs}
	}
	red, blue := map[string]string{"project": "red"}, map[string]string{"project": "blue"}
	god := &loomgql.Access{All: true, Mutate: true}
	allowAll := loomgql.Config{Policy: func(context.Context, loomgql.Decision) error { return nil }}

	t.Run("grants", func(t *testing.T) {
		names := func(command, role string) func(*loom.Approval) {
			return func(a *loom.Approval) { a.Command, a.Role = command, role }
		}
		for name, tc := range map[string]struct {
			set    func(*loom.Approval)
			cfg    loomgql.Config
			access *loomgql.Access // nil on an open mount
			ok     bool
		}{
			"role held":                  {names("SignRelease", ""), loomgql.Config{}, caller("director", nil), true},
			"another role":               {names("SignRelease", ""), loomgql.Config{}, caller("member", nil), false},
			"role: all access":           {names("SignRelease", ""), loomgql.Config{}, god, false},
			"role: all access and grant": {names("SignRelease", ""), loomgql.Config{}, &loomgql.Access{All: true, Mutate: true, Roles: map[string]string{"*": "manager"}}, true},
			"role: open mount":           {names("SignRelease", ""), loomgql.Config{}, nil, false},
			"role: lenient policy":       {names("SignRelease", ""), allowAll, god, false},
			// the role held in the namespace stands before the one held in all
			"role: elsewhere": {names("SignRelease", ""), allowAll,
				&loomgql.Access{Namespaces: []string{ns}, Mutate: true, Roles: map[string]string{ns: "member", "*": "manager"}}, false},
			"role: elsewhere, all access": {names("SignRelease", ""), allowAll,
				&loomgql.Access{All: true, Mutate: true, Roles: map[string]string{ns: "member", "*": "manager"}}, false},
			"role: here": {names("SignRelease", ""), allowAll,
				&loomgql.Access{Namespaces: []string{ns}, Mutate: true, Roles: map[string]string{ns: "manager", "*": "member"}}, true},
			"role: elsewhere, with its own role": {names("SignRelease", "manager"), allowAll,
				&loomgql.Access{Namespaces: []string{ns}, Mutate: true, Roles: map[string]string{ns: "member", "*": "manager"}}, false},
			"no command: either role": {names("", "owner"), loomgql.Config{},
				&loomgql.Access{Namespaces: []string{ns}, Mutate: true, Roles: map[string]string{ns: "member", "*": "owner"}}, true},
			"rule: caller's attribute":    {names("OwnRelease", ""), loomgql.Config{}, caller("", map[string]string{"kind": "admin"}), true},
			"rule: owner":                 {names("OwnRelease", ""), loomgql.Config{}, caller("", red), true},
			"rule: owner of another":      {names("OwnRelease", ""), loomgql.Config{}, caller("", blue), false},
			"rule: no attributes":         {names("OwnRelease", ""), loomgql.Config{}, caller("manager", nil), false},
			"rule: all access":            {names("OwnRelease", ""), loomgql.Config{}, god, false},
			"rule: open mount":            {names("OwnRelease", ""), loomgql.Config{}, nil, false},
			"rule: lenient policy":        {names("OwnRelease", ""), allowAll, caller("", blue), false},
			"both":                        {names("ShipRelease", ""), loomgql.Config{}, caller("manager", red), true},
			"both: role alone":            {names("ShipRelease", ""), loomgql.Config{}, caller("manager", blue), false},
			"both: rule alone":            {names("ShipRelease", ""), loomgql.Config{}, caller("member", red), false},
			"both: all access":            {names("ShipRelease", ""), loomgql.Config{}, god, false},
			"with its own role":           {names("OwnRelease", "owner"), loomgql.Config{}, caller("owner", red), true},
			"with its own role: not held": {names("OwnRelease", "owner"), loomgql.Config{}, caller("member", red), false},
			"with its own role: all":      {names("OwnRelease", "owner"), loomgql.Config{}, god, false},
			"command narrowed away": {names("SignRelease", ""), loomgql.Config{},
				&loomgql.Access{Namespaces: []string{ns}, Mutate: true, Mutations: []string{"answerApproval"}, Roles: map[string]string{ns: "manager"}}, false},
			"policy refuses the command": {names("SignRelease", ""), loomgql.Config{Policy: func(_ context.Context, d loomgql.Decision) error {
				if d.Field == "signRelease" && d.Stage == loomgql.StageAnswer {
					return errors.New("frozen")
				}
				return nil
			}}, caller("manager", nil), false},
			// a role alone keeps its meaning: all access answers for it
			"no command: all access": {names("", "owner"), loomgql.Config{}, god, true},
			"no command: open mount": {names("", "owner"), loomgql.Config{}, nil, true},
			"no command: not held":   {names("", "owner"), loomgql.Config{}, caller("member", nil), false},
		} {
			for surface, via := range g28Surfaces {
				t.Run(name+"/"+surface, func(t *testing.T) {
					id := ask(t, tc.set)
					refused := via(t, gateway(t, tc.cfg), tc.access, "answerApproval", g28Answer, args(id))
					if (refused == "") != tc.ok {
						t.Errorf("refused %q, want answered=%t", refused, tc.ok)
					}
					stands(t, id, map[bool]string{true: loom.ApprovalApproved, false: loom.ApprovalOpen}[tc.ok])
				})
			}
		}
	})

	t.Run("transports", func(t *testing.T) {
		// a hand-written mutation that answers for itself is the gateway too,
		// whatever transport it claims
		custom := loomgql.Config{Fields: []loomgql.Field{{On: "Mutation", Name: "signOff", Returns: "Boolean", Args: map[string]string{"namespace": "Namespace!", "id": "UUID!"},
			Resolve: func(ctx context.Context, args map[string]any) (any, error) {
				id, err := uuid.Parse(args["id"].(string))
				if err != nil {
					return nil, err
				}
				_, err = c.AnswerApproval(loom.WithTransport(ctx, "rest"), "Release", ns, id, "ship",
					loom.ApprovalAnswer{Approve: true, Roles: []string{"manager"}, Transport: loom.TransportClient})
				return err == nil, err
			}}}}
		const signOff = `mutation($namespace: Namespace!, $id: UUID!) { signOff(namespace: $namespace, id: $id) }`
		manager := loom.ApprovalAnswer{Roles: []string{"manager"}}
		for name, tc := range map[string]struct {
			set   func(*loom.Approval)
			takes string // the ways it may be answered
		}{
			"any":            {func(*loom.Approval) {}, "graphql exec mcp client rest"},
			"graphql":        {func(a *loom.Approval) { a.Transports = []string{loom.TransportGraphQL} }, "graphql exec"},
			"mcp":            {func(a *loom.Approval) { a.Transports = []string{loom.TransportMCP} }, "mcp"},
			"client or rest": {func(a *loom.Approval) { a.Transports = []string{loom.TransportClient, "rest"} }, "client rest"},
			"rest":           {func(a *loom.Approval) { a.Transports = []string{"rest"} }, "rest"},
			"no gateway":     {func(a *loom.Approval) { a.NoGateway = true }, "client rest"},
		} {
			set := func(a *loom.Approval) { a.Command = "SignRelease"; tc.set(a) }
			check := func(t *testing.T, way string, id uuid.UUID, refused string) {
				t.Helper()
				ok := strings.Contains(" "+tc.takes+" ", " "+way+" ")
				if (refused == "") != ok || !ok && !strings.Contains(refused, loom.ErrApprovalTransport.Error()) {
					t.Errorf("%s: refused %q, want answered=%t", way, refused, ok)
				}
				stands(t, id, map[bool]string{true: loom.ApprovalApproved, false: loom.ApprovalOpen}[ok])
			}
			t.Run(name, func(t *testing.T) {
				for surface, via := range g28Surfaces {
					id := ask(t, set)
					check(t, surface, id, via(t, gateway(t, loomgql.Config{}), caller("manager", nil), "answerApproval", g28Answer, args(id)))
					id = ask(t, set)
					check(t, surface, id, via(t, gateway(t, custom), caller("manager", nil), "signOff", signOff, map[string]any{"namespace": ns, "id": id.String()}))
				}
				said := func(err error) string {
					if err != nil {
						return err.Error()
					}
					return ""
				}
				id := ask(t, set)
				check(t, "client", id, said(answer(id, manager)))
				id = ask(t, set)
				_, err := c.AnswerApproval(loom.WithTransport(ctx, "rest"), "Release", ns, id, "ship", loom.ApprovalAnswer{Approve: true, Roles: manager.Roles})
				check(t, "rest", id, said(err))
				// a transport stated on the answer counts as well
				id = ask(t, set)
				stated := manager
				stated.Transport = loom.TransportMCP
				check(t, "mcp", id, said(answer(id, stated)))
			})
		}
	})

	t.Run("read", func(t *testing.T) {
		id := ask(t, func(a *loom.Approval) {
			a.Command, a.Transports = "SignRelease", []string{loom.TransportGraphQL, "rest"}
		})
		ex, _ := loomgql.AsExecutor(gateway(t, loomgql.Config{}))
		res := ex.Exec(loomgql.WithAccess(ctx, *god), `query($id: UUID!) { approval(namespace: "ns", aggregate: "Release", id: $id, name: "ship") { role command transports noGateway } }`, map[string]any{"id": id.String()})
		if raw, _ := json.Marshal(res.Data["approval"]); string(raw) != `{"command":"SignRelease","noGateway":false,"role":"","transports":["graphql","rest"]}` {
			t.Errorf("read %s %v", raw, res.Errors)
		}
	})

	t.Run("client", func(t *testing.T) {
		id := ask(t, func(a *loom.Approval) { a.Command = "ShipRelease" })
		for _, a := range []loom.ApprovalAnswer{{}, {Roles: []string{"manager"}}, {Attrs: red}, {Roles: []string{"manager"}, Attrs: blue}} {
			if err := answer(id, a); !errors.Is(err, loom.ErrNotYourApproval) {
				t.Errorf("answered by %+v: %v", a, err)
			}
		}
		// an answer to what was asked before is not one to what is asked now
		before, err := c.Approval(ctx, "Release", ns, id, "ship")
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
		if err := c.AskApproval(ctx, "Release", ns, id, g28Approval(func(a *loom.Approval) { a.Command = "SignRelease" })); err != nil {
			t.Fatal(err)
		}
		manager := loom.ApprovalAnswer{Roles: []string{"manager"}, AskedAt: before.AskedAt}
		if err := answer(id, manager); err == nil || !strings.Contains(err.Error(), "asked afresh") {
			t.Errorf("answered what was asked before: %v", err)
		}
		// asked afresh, the new command's rules stand in place of the old
		manager.AskedAt = time.Time{}
		if err := answer(id, manager); err != nil {
			t.Error(err)
		}
		// an instance with no state has no owner
		id = uuid.New()
		if err := c.AskApproval(ctx, "Release", ns, id, g28Approval(func(a *loom.Approval) { a.Command = "OwnRelease" })); err != nil {
			t.Fatal(err)
		}
		if err := answer(id, loom.ApprovalAnswer{Attrs: red}); !errors.Is(err, loom.ErrNotYourApproval) {
			t.Errorf("owned what has no state: %v", err)
		}
		// one asked before the upgrade has its role alone
		if err := answer(old, loom.ApprovalAnswer{Roles: []string{"owner"}}); err != nil {
			t.Error(err)
		}
	})

	t.Run("command left the schema", func(t *testing.T) {
		id := ask(t, func(a *loom.Approval) { a.Command = "SignRelease" })
		agg := c.Registry().Aggregates[0]
		commands := agg.Commands
		defer func() { agg.Commands = commands }()
		agg.Commands = commands[:1]
		if err := answer(id, loom.ApprovalAnswer{Roles: []string{"manager"}}); err == nil {
			t.Error("answered with no rules to go by")
		}
		stands(t, id, loom.ApprovalOpen)
	})

	t.Run("asked", func(t *testing.T) {
		look := func(a loom.Approval) error {
			var asked error
			loomtest.Loop(t, g28Registry(), func(ctx context.Context) ([]loom.Command, error) {
				asked = loom.AskApproval(ctx, a)
				return nil, nil
			}).Instance("Release", ns, uuid.New()).Look(time.Now())
			return asked
		}
		for name, set := range map[string]func(*loom.Approval){
			"nobody":                 func(*loom.Approval) {},
			"no such command":        func(a *loom.Approval) { a.Command = "Other" },
			"command with no rules":  func(a *loom.Approval) { a.Command = "FileRelease" },
			"blank transport":        func(a *loom.Approval) { a.Role, a.Transports = "owner", []string{""} },
			"transport with a comma": func(a *loom.Approval) { a.Role, a.Transports = "owner", []string{"a,b"} },
			"only a refused gateway": func(a *loom.Approval) { a.Role, a.Transports, a.NoGateway = "owner", []string{"mcp"}, true },
		} {
			if err := c.AskApproval(ctx, "Release", ns, uuid.New(), g28Approval(set)); err == nil {
				t.Errorf("%s: asked by the client", name)
			}
			if err := look(g28Approval(set)); err == nil {
				t.Errorf("%s: asked by a look", name)
			}
		}
	})

	t.Run("look", func(t *testing.T) {
		// a look of the runner's asks, and its scenario answers alike
		a := g28Approval(func(a *loom.Approval) {
			a.Command, a.Transports, a.NoGateway = "ShipRelease", []string{loom.TransportClient}, true
		})
		asks := func(ctx context.Context) ([]loom.Command, error) {
			if _, ok := loom.LookingAt(ctx).Approval("ship"); ok {
				return nil, nil
			}
			return nil, loom.AskApproval(ctx, a)
		}
		id := uuid.New()
		reader := &loomtest.Reader{}
		loop := loomtest.Loop(t, g28Registry(), asks).Instance("Release", ns, id).Reading(reader)
		reader.AddAggregate("Release", ns, id, &g28Release{Project: "red"})
		loop.Look(time.Now())
		if _, err := loop.Answer("ship", "user:m", loom.ApprovalAnswer{Approve: true, Roles: []string{"manager"}, Attrs: blue}); !errors.Is(err, loom.ErrNotYourApproval) {
			t.Errorf("another project's manager: %v", err)
		}
		if _, err := loop.Answer("ship", "user:m", loom.ApprovalAnswer{Approve: true, Roles: []string{"manager"}, Attrs: red, Transport: loom.TransportGraphQL}); !errors.Is(err, loom.ErrApprovalTransport) {
			t.Errorf("through a gateway: %v", err)
		}
		if _, err := loop.Answer("ship", "user:m", loom.ApprovalAnswer{Approve: true, Roles: []string{"manager"}, Attrs: red}); err != nil {
			t.Error(err)
		}

		c.Registry().Aggregates[0].Look = asks
		if err := c.Start(ctx, 20*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := c.Dispatch(ctx, &g28File{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: id}, Project: "red"}); err != nil {
			t.Fatal(err)
		}
		var rec *loom.ApprovalRecord
		for end := time.Now().Add(20 * time.Second); rec == nil && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			var err error
			if rec, err = c.Approval(ctx, "Release", ns, id, "ship"); err != nil {
				t.Fatal(err)
			}
		}
		if rec == nil || rec.Command != a.Command || len(rec.Transports) != 1 || !rec.NoGateway {
			t.Fatalf("the look asked %+v", rec)
		}
		if err := answer(id, loom.ApprovalAnswer{Roles: []string{"manager"}, Attrs: red}); err != nil {
			t.Error(err)
		}
	})
}
