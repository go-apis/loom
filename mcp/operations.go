package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-apis/loom/internal/gateway"
)

// generic are the tools every server has.
var generic = []string{"search", "describe", "dispatch", "get", "list"}

// ownTool is an operation with a tool of its own (Config.Operations).
type ownTool struct {
	op   *gateway.Operation
	tool *sdk.Tool
}

func ownTools(cat *gateway.Catalogue, names []string) ([]ownTool, error) {
	var out []ownTool
	for i, name := range names {
		op := cat.Ops[name]
		switch {
		case op == nil:
			return nil, fmt.Errorf("mcp: Operations names %q, and the schema has no such command or read", name)
		case slices.Contains(generic, name):
			return nil, fmt.Errorf("mcp: Operations names %q, which is a generic tool's name", name)
		case slices.Contains(names[:i], name):
			return nil, fmt.Errorf("mcp: Operations names %q twice", name)
		}
		yes, no := true, false
		hints := &sdk.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: &no}
		if op.Kind == gateway.KindCommand {
			hints = &sdk.ToolAnnotations{DestructiveHint: &yes, OpenWorldHint: &no}
		}
		doc := op.Doc
		if doc == "" {
			doc = fmt.Sprintf("Run the %s %s.", op.Name, op.Kind)
		}
		out = append(out, ownTool{op, &sdk.Tool{Name: op.Name, Description: doc, Annotations: hints, InputSchema: inputSchema(cat, op)}})
	}
	return out, nil
}

// addOwn adds the selected operations' tools to srv, and leaves the ones
// the caller could never run out of what it is listed. Such a tool can
// still be called: the call is refused as dispatch's is, and says why.
func (s *server) addOwn(ctx context.Context, srv *sdk.Server) {
	if len(s.own) == 0 {
		return
	}
	for _, o := range s.own {
		srv.AddTool(o.tool, func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return s.callOwn(ctx, o.op, req.Params.Arguments), nil
		})
	}
	srv.AddReceivingMiddleware(func(next sdk.MethodHandler) sdk.MethodHandler {
		return func(reqCtx context.Context, method string, req sdk.Request) (sdk.Result, error) {
			res, err := next(reqCtx, method, req)
			if list, ok := res.(*sdk.ListToolsResult); ok && err == nil {
				list.Tools = slices.DeleteFunc(list.Tools, func(t *sdk.Tool) bool {
					return !slices.Contains(generic, t.Name) && !s.ex.Allowed(ctx, t.Name)
				})
				// one caller's list is not another's
				list.CacheScope = "private"
			}
			return res, err
		}
	})
}

// callOwn is the generic tool for op with its name filled in.
func (s *server) callOwn(ctx context.Context, op *gateway.Operation, raw json.RawMessage) *sdk.CallToolResult {
	var in struct {
		Args   map[string]any `json:"args"`
		Fields []string       `json:"fields"`
		Key    string         `json:"key"`
	}
	if len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		dec.UseNumber()
		if err := dec.Decode(&in); err != nil {
			return refused(fmt.Sprintf("%s takes args, fields and, for a command, key: %v", op.Name, err))
		}
	}
	call := callIn{Name: op.Name, Args: in.Args, Fields: in.Fields}
	if op.Kind == gateway.KindCommand {
		return s.dispatch(ctx, dispatchIn{callIn: call, Key: in.Key})
	}
	if in.Key != "" {
		return refused(op.Name + " is a read and takes no key")
	}
	return s.call(ctx, call, gateway.KindRead, op.Type.List)
}

// inputSchema is what op's own tool takes, as JSON Schema: the generic
// tool's input without the name, its args typed. Input objects are $defs,
// since one may hold itself. Names are sorted: introspection gives them in
// no fixed order, and a client is sent the same schema by every server.
func inputSchema(cat *gateway.Catalogue, op *gateway.Operation) map[string]any {
	w := &schemaWriter{cat: cat, defs: map[string]any{}}
	args := w.object(op.Args)
	args["description"] = "the operation's arguments"
	props := map[string]any{
		"args": args,
		"fields": map[string]any{"type": "array", "items": map[string]any{"type": "string"},
			"description": "which fields of the result to return, dotted for nested ones (lines.sku); omit for every plain field"},
	}
	if op.Kind == gateway.KindCommand {
		props["key"] = map[string]any{"type": "string",
			"description": "optional: a key of your own naming this one thing you mean to do. Send the same key if you send the command again and it will not run twice: the repeat answers status duplicate"}
	}
	out := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if args["required"] != nil {
		out["required"] = []string{"args"}
	}
	if len(w.defs) > 0 {
		out["$defs"] = w.defs
	}
	return out
}

type schemaWriter struct {
	cat  *gateway.Catalogue
	defs map[string]any
}

func (w *schemaWriter) object(fields []gateway.Field) map[string]any {
	props := map[string]any{}
	var required []string
	for _, f := range fields {
		p := w.ref(f.Type.Text)
		if f.Doc != "" {
			p["description"] = f.Doc
		}
		props[f.Name] = p
		if f.Type.Required {
			required = append(required, f.Name)
		}
	}
	out := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		slices.Sort(required)
		out["required"] = required
	}
	return out
}

// ref is the schema of a type reference as GraphQL writes it: "[Line!]!".
func (w *schemaWriter) ref(text string) map[string]any {
	text = strings.TrimSuffix(text, "!")
	if inner, ok := strings.CutPrefix(text, "["); ok {
		return map[string]any{"type": "array", "items": w.ref(strings.TrimSuffix(inner, "]"))}
	}
	td := w.cat.Types[text]
	if td == nil {
		return map[string]any{}
	}
	switch td.Kind {
	case "ENUM":
		return map[string]any{"type": "string", "enum": slices.Sorted(slices.Values(td.Values))}
	case "INPUT_OBJECT":
		if w.defs[td.Name] == nil {
			w.defs[td.Name] = true // before its fields, which may refer to it
			def := w.object(td.Fields)
			if td.Doc != "" {
				def["description"] = td.Doc
			}
			w.defs[td.Name] = def
		}
		return map[string]any{"$ref": "#/$defs/" + td.Name}
	}
	switch td.Name {
	case "Int", "Long":
		return map[string]any{"type": "integer"}
	case "Float":
		return map[string]any{"type": "number"}
	case "Boolean":
		return map[string]any{"type": "boolean"}
	case "String", "ID", "UUID", "Time", "Namespace":
		return map[string]any{"type": "string"}
	default: // Map, JSON, or a hand-written field's own scalar: any JSON
		return map[string]any{}
	}
}
