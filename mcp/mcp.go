// Package mcp serves a loom gateway to agents over the Model Context
// Protocol: five tools that reach every command and every read the
// composed GraphQL schema has, and nothing it has not. Config.Operations
// gives the few an agent uses most a tool each, beside the five.
//
// The gateway graphql.New returns serves this at /mcp itself (see
// graphql.MCPOptions); New and Mount are for mounting it by hand:
//
//	gateway, _ := graphql.New(graphql.Config{Services: ..., Auth: ..., Policy: ...})
//	agents, _ := mcp.New(mcp.Config{Gateway: gateway, Name: "orders"})
//	mux.Handle("/graphql", gateway)
//	mux.Handle("/mcp", agents)
//
// The tools are the same for every schema — search, describe, dispatch,
// get, list — so a service with seven hundred commands gives an agent
// five tools, not seven hundred. An agent finds an operation by name
// (search), reads what it takes (describe), then calls it. search and
// describe show a caller only what it could run: each operation is
// probed through the gateway's own Policy (graphql.Executor.Allowed).
//
// Nothing here decides who may do what. Every call becomes one GraphQL
// operation run in-process through the gateway (graphql.Executor), so it
// meets the gateway's Auth, its Policy, its @role gates, its depth limit
// and its redaction exactly as an HTTP caller's does. A hand-written
// graphql.Field is reachable the same way as a generated one.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-apis/loom/internal/gateway"
	"github.com/go-apis/loom/internal/jsondoc"
)

// Config mounts the tools over one gateway.
type Config struct {
	// Gateway is the handler graphql.New returned.
	Gateway http.Handler
	// Name and Version are what the server tells a client it is.
	// Name defaults to "loom".
	Name    string
	Version string
	// SignIn, when set, tells a client with no usable token how to get
	// one: the 401 names the sign-in document (SignIn.Metadata), which
	// names the authorization servers. Mount serves both.
	SignIn *SignIn
	// Unauthenticated answers a request the gateway's Auth refused, in
	// place of the 401 SignIn (or, without one, a bare Bearer challenge)
	// gives.
	Unauthenticated func(w http.ResponseWriter, r *http.Request)
	// TrustedHosts are the public names a proxy on this machine may pass
	// on as the request's Host. A request that arrives over loopback is
	// otherwise answered 403 unless its Host is a loopback one, so that a
	// web page cannot reach a local server through a name of its own (DNS
	// rebinding). Each is a host, trusted on any port, or a host:port,
	// trusted on that port alone; there are no wildcards. Only Host is
	// read, never X-Forwarded-Host.
	TrustedHosts []string
	// Operations are the commands and reads that get a tool of their own,
	// named after them, beside the generic five. Such a tool states its
	// arguments' types, so an agent calls it without search and describe.
	// It is otherwise dispatch, get or list with the name filled in: the
	// same rules decide a call and a refusal reads the same. tools/list
	// shows it only to a caller that could run it. New fails on a name the
	// schema has not, or one named twice.
	Operations []string
}

// New is the MCP endpoint for the gateway (streamable HTTP, stateless:
// each request is authenticated on its own and no session is kept).
func New(cfg Config) (http.Handler, error) {
	ex, ok := cfg.Gateway.(gateway.Executor)
	if !ok {
		return nil, fmt.Errorf("mcp: Gateway is not a handler graphql.New returned")
	}
	schema, err := ex.Introspect()
	if err != nil {
		return nil, err
	}
	cat, err := gateway.NewCatalogue(schema)
	if err != nil {
		return nil, err
	}
	hosts, err := newTrustedHosts(cfg.TrustedHosts)
	if err != nil {
		return nil, err
	}
	own, err := ownTools(cat, cfg.Operations)
	if err != nil {
		return nil, err
	}
	s := &server{ex: ex, cat: cat, own: own, hosts: hosts, impl: &sdk.Implementation{Name: cfg.Name, Version: cfg.Version}, refuse: cfg.Unauthenticated}
	if s.impl.Name == "" {
		s.impl.Name = "loom"
	}
	if s.refuse == nil {
		challenge := "Bearer"
		if cfg.SignIn != nil {
			if challenge, err = cfg.SignIn.Challenge(); err != nil {
				return nil, err
			}
		}
		s.refuse = func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("WWW-Authenticate", challenge)
			http.Error(w, `{"error":"unauthenticated"}`, http.StatusUnauthorized)
		}
	}
	// a server per request, its tools closed over that request's
	// context: the Access the gateway resolved rides it into every call
	serverFor := func(r *http.Request) *sdk.Server { return s.serverFor(r.Context()) }
	s.http = sdk.NewStreamableHTTPHandler(serverFor, &sdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	// the SDK's localhost protection is all or nothing, so a trusted Host
	// has a handler without it and every other Host keeps it
	s.trusted = sdk.NewStreamableHTTPHandler(serverFor, &sdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true, DisableLocalhostProtection: true})
	return s, nil
}

type server struct {
	ex      gateway.Executor
	cat     *gateway.Catalogue
	own     []ownTool
	impl    *sdk.Implementation
	refuse  func(w http.ResponseWriter, r *http.Request)
	hosts   trustedHosts
	http    http.Handler
	trusted http.Handler // answers a Host in hosts
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	authed, err := s.ex.Authenticate(r)
	if err != nil {
		s.refuse(w, r)
		return
	}
	if s.hosts.trusts(r.Host) {
		s.trusted.ServeHTTP(w, authed)
		return
	}
	s.http.ServeHTTP(w, authed)
}

type searchIn struct {
	Query string `json:"query" jsonschema:"words to look for in operation names and descriptions; all must match. Empty lists everything"`
	Kind  string `json:"kind,omitempty" jsonschema:"command (changes something) or read; omit for both"`
	Limit int    `json:"limit,omitempty" jsonschema:"how many to return, 20 unless given, 100 at most"`
}

type describeIn struct {
	Name string `json:"name" jsonschema:"an operation name from search, or a type name from an earlier describe"`
}

type dispatchIn struct {
	callIn
	Key string `json:"key,omitempty" jsonschema:"optional: a key of your own naming this one thing you mean to do. Send the same key if you send the command again (after a timeout, or not knowing whether it ran) and it will not run twice: the repeat answers status duplicate"`
}

type callIn struct {
	Name   string         `json:"name" jsonschema:"the operation's name, as search and describe give it"`
	Args   map[string]any `json:"args,omitempty" jsonschema:"the operation's arguments by name, as describe lists them"`
	Fields []string       `json:"fields,omitempty" jsonschema:"which fields of the result to return, dotted for nested ones (lines.sku); omit for every plain field"`
}

// exact reads the arguments again as they were sent: the SDK decodes a
// tool's input with every number a float64, which rounds a large one.
func (in *callIn) exact(req *sdk.CallToolRequest) {
	var sent struct {
		Args map[string]any `json:"args"`
	}
	if err := jsondoc.Unmarshal(req.Params.Arguments, &sent); err == nil {
		in.Args = sent.Args
	}
}

func (s *server) serverFor(ctx context.Context) *sdk.Server {
	// tools, and nothing else: they never change while the server
	// runs, so there is no list change to listen for, and no log is
	// sent to a client (Logging is deprecated as of MCP 2026-07-28)
	srv := sdk.NewServer(s.impl, &sdk.ServerOptions{Capabilities: &sdk.ServerCapabilities{Tools: &sdk.ToolCapabilities{}}})
	yes, no := true, false
	readOnly := &sdk.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: &no}
	sdk.AddTool(srv, &sdk.Tool{
		Name:        "search",
		Description: "Find operations by name or description. Start here: it answers each match's name, whether it is a command (changes something) or a read, and a one-line summary. Then describe the one you want.",
		Annotations: readOnly,
	}, func(_ context.Context, _ *sdk.CallToolRequest, in searchIn) (*sdk.CallToolResult, any, error) {
		return s.search(ctx, in), nil, nil
	})
	sdk.AddTool(srv, &sdk.Tool{
		Name:        "describe",
		Description: "What one operation takes and returns: its arguments with their types (input objects expanded, enums with their values) and the fields of its result. Also describes a type by name.",
		Annotations: readOnly,
	}, func(_ context.Context, _ *sdk.CallToolRequest, in describeIn) (*sdk.CallToolResult, any, error) {
		return s.describe(ctx, in), nil, nil
	})
	sdk.AddTool(srv, &sdk.Tool{
		Name:        "dispatch",
		Description: "Run a command: an operation that changes something. Refused when the caller may not run it, exactly as the API refuses it. Some commands do not run at once: they answer a plan of what they would do, with an id. Show the plan, then run it with the runPlan command (args: namespace, id).",
		Annotations: &sdk.ToolAnnotations{DestructiveHint: &yes, OpenWorldHint: &no},
	}, func(_ context.Context, req *sdk.CallToolRequest, in dispatchIn) (*sdk.CallToolResult, any, error) {
		in.exact(req)
		return s.dispatch(ctx, in), nil, nil
	})
	sdk.AddTool(srv, &sdk.Tool{
		Name:        "get",
		Description: "Run a read that answers one record.",
		Annotations: readOnly,
	}, func(_ context.Context, req *sdk.CallToolRequest, in callIn) (*sdk.CallToolResult, any, error) {
		in.exact(req)
		return s.call(ctx, in, gateway.KindRead, false), nil, nil
	})
	sdk.AddTool(srv, &sdk.Tool{
		Name:        "list",
		Description: "Run a read that answers a list of records.",
		Annotations: readOnly,
	}, func(_ context.Context, req *sdk.CallToolRequest, in callIn) (*sdk.CallToolResult, any, error) {
		in.exact(req)
		return s.call(ctx, in, gateway.KindRead, true), nil, nil
	})
	s.addOwn(ctx, srv)
	return srv
}

func (s *server) search(ctx context.Context, in searchIn) *sdk.CallToolResult {
	if in.Kind != "" && in.Kind != gateway.KindCommand && in.Kind != gateway.KindRead {
		return refused(fmt.Sprintf("kind is %q or %q, not %q", gateway.KindCommand, gateway.KindRead, in.Kind))
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 20
	}
	limit = min(limit, 100)
	found := []map[string]any{}
	visible := func(op *gateway.Operation) bool { return s.ex.Allowed(ctx, op.Name) }
	for _, op := range s.cat.Search(in.Query, in.Kind, limit, visible) {
		hit := map[string]any{"name": op.Name, "kind": op.Kind, "tool": s.toolFor(op)}
		if op.Doc != "" {
			hit["summary"] = firstLine(op.Doc)
		}
		found = append(found, hit)
	}
	return answer(map[string]any{"operations": found})
}

func (s *server) describe(ctx context.Context, in describeIn) *sdk.CallToolResult {
	op := s.cat.Ops[in.Name]
	// an operation the caller could never run is not there for it
	if op != nil && !s.ex.Allowed(ctx, op.Name) {
		return refused(fmt.Sprintf("no operation or type is named %q; search for it", in.Name))
	}
	if op == nil {
		if t := s.cat.DescribeType(in.Name, 3, s.ex.Hidden(ctx, in.Name)); t != nil {
			return answer(t)
		}
		return refused(fmt.Sprintf("no operation or type is named %q; search for it", in.Name))
	}
	out := map[string]any{"name": op.Name, "kind": op.Kind, "tool": s.toolFor(op)}
	if op.Doc != "" {
		out["description"] = op.Doc
	}
	out["args"] = s.cat.DescribeFields(op.Args, true, 3, nil)
	returns := map[string]any{"type": op.Type.Text}
	if td := s.cat.Types[op.Type.Name]; td != nil && !s.cat.Leaf(op.Type) {
		returns["fields"] = s.cat.DescribeFields(td.Fields, false, 0, s.ex.Hidden(ctx, td.Name))
	}
	out["returns"] = returns
	return answer(out)
}

// toolFor names the tool that calls op.
func (s *server) toolFor(op *gateway.Operation) string {
	switch {
	case op.Kind == gateway.KindCommand:
		return "dispatch"
	case op.Type.List:
		return "list"
	default:
		return "get"
	}
}

func (s *server) dispatch(ctx context.Context, in dispatchIn) *sdk.CallToolResult {
	if in.Key != "" {
		ctx = gateway.WithIdempotencyKey(ctx, in.Key)
	}
	return s.call(ctx, in.callIn, gateway.KindCommand, false)
}

func (s *server) call(ctx context.Context, in callIn, kind string, wantList bool) *sdk.CallToolResult {
	op := s.cat.Ops[in.Name]
	if op == nil {
		return refused(fmt.Sprintf("no operation is named %q; search for it", in.Name))
	}
	if tool := s.toolFor(op); op.Kind != kind || (kind == gateway.KindRead && op.Type.List != wantList) {
		return refused(fmt.Sprintf("%s is a %s: call it with the %s tool", op.Name, op.Kind, tool))
	}
	v := &gateway.View{Hidden: func(typ string) map[string]string { return s.ex.Hidden(ctx, typ) }}
	doc, err := s.cat.Document(op, in.Args, in.Fields, v)
	if err != nil {
		no := refusal{Message: err.Error()}
		var hidden *gateway.HiddenError
		if errors.As(err, &hidden) {
			no.Extensions = hidden.Extensions()
		}
		return refusedWith(no)
	}
	res := s.ex.Exec(gateway.WithMCP(ctx), doc, in.Args)
	var refusals []refusal
	for i, msg := range res.Errors {
		if !slices.Contains(res.Hidden, msg) {
			refusals = append(refusals, refusal{Message: msg, Extensions: res.Extensions[i]})
		}
	}
	if len(refusals) > 0 {
		return refusedWith(refusals...)
	}
	out := answer(res.Data[op.Name])
	// the data is as asked; what was left out because it is not this
	// caller's to see is said beside it, so an absent field is never
	// read as an empty one
	if len(v.Left) > 0 && !out.IsError {
		out.Content = append(out.Content, &sdk.TextContent{Text: "Left out because hidden from you: " + strings.Join(v.Left, "; ")})
	}
	if len(res.Hidden) > 0 && !out.IsError {
		out.Content = append(out.Content, &sdk.TextContent{Text: "Null on some of these because hidden from you: " + strings.Join(res.Hidden, "; ")})
	}
	return out
}

func answer(v any) *sdk.CallToolResult {
	raw, err := json.Marshal(v)
	if err != nil {
		return refused(err.Error())
	}
	return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: string(raw)}}}
}

// refusal is one error of a refused call, as a GraphQL client is sent it.
type refusal struct {
	Message    string         `json:"message"`
	Extensions map[string]any `json:"extensions,omitempty"`
}

func refused(msg string) *sdk.CallToolResult { return refusedWith(refusal{Message: msg}) }

// refusedWith is every refusal: the messages as text for the agent to
// read, and the errors whole, with their extensions, as structured
// content for a program.
func refusedWith(errs ...refusal) *sdk.CallToolResult {
	said := make([]string, len(errs))
	for i, e := range errs {
		said[i] = e.Message
	}
	return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: strings.Join(said, "\n")}},
		StructuredContent: map[string]any{"errors": errs}}
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return line
}
