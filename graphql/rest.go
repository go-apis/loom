package graphql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/graphql-go/graphql/gqlerrors"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/gateway"
	"github.com/go-apis/loom/internal/jsondoc"
)

// The gateway over REST. Each request is written as one GraphQL operation
// and run by the gateway itself, as the MCP server's calls are. So the two
// agree on who the caller is, which rows and fields it sees and what it may
// change: there is no second set of rules to keep in step.

type rest struct {
	h   *handler
	cat *gateway.Catalogue
}

// RESTOption changes what REST serves.
type RESTOption func(*restConfig)

type restConfig struct{ internal []string }

// Internal keeps commands and reads off REST that the gateway still has: a
// request for one is answered 404 whoever asks, and OpenAPI does not mention
// it. GraphQL and MCP are as they were, so keep those off the public edge, or
// refuse the operation in Policy, if the public may not have it at all. A
// subscription can be named too: REST serves none, and the document then
// leaves it out. runPlan still runs a plan that was made over GraphQL.
func Internal(operations ...string) RESTOption {
	return func(c *restConfig) { c.internal = append(c.internal, operations...) }
}

// REST serves a gateway New returned as a REST API, for callers that do not
// speak GraphQL. Mount it beside the gateway:
//
//	api, err := graphql.REST(gateway)
//	mux.Handle("/api/", http.StripPrefix("/api", api))
//
// Routes are named as the schema names its root fields, hand-written ones
// (Field), settings and approvals included:
//
//	GET  /parcels?namespace=acme&label=box&insured_cents.gte=100&order=-label&limit=20
//	GET  /parcel/{id}?namespace=acme      a read that takes an id; 404 when there is none
//	GET  /badge?namespace=acme&key={"code":"b7"}   one of a type with a @key, by it; 404 likewise
//	POST /registerParcel                  the command's input as JSON
//	POST /setSetting                      a mutation of several arguments: them as JSON
//
// A read's arguments are query parameters: a list's values are repeated, and
// a Map or an input object is JSON. A parameter that a filtered list does not
// take as an argument filters by the column of that name: field, or
// field.eq, .ne, .gt, .gte, .lt, .lte or .like. `fields=label,lines.sku`
// chooses the fields of the answer; without it a read answers every plain one.
//
// The answer is {"data": …}. `hidden` beside it says which fields were left
// out as hidden from the caller, and `errors` what went wrong inside data that
// is otherwise whole. A refusal is {"errors": [{"message", "extensions"}]}, as
// over GraphQL: 400 for a request that is wrong, 401 with no usable
// credentials, 403 when Policy, a rule or an approval refuses the caller, 404,
// 405, 409 for a write that lost a race, 410 for a cursor older than what a read
// keeps, 422 for a command that rejected, and 429 with Retry-After when throttled.
//
// The gateway's Auth says who the caller is, or the Access its middleware put
// on the context; no other header does, X-Actor included. An open gateway is
// open here too. Config.Policy, Limits and the Idempotency-Key header apply as
// they do to GraphQL, and an approval limited by its Transports takes an answer
// here if it takes one over GraphQL.
//
// The gateway's own administration (Config.Status, Config.Fork) is not served,
// whoever asks. Nor is a service's: mount Client.OperatorHandler apart, behind
// the operators' authentication. Subscriptions, Files and Streams keep the
// mounts they have. Internal keeps back more. OpenAPI describes what is left.
func REST(gatewayHandler http.Handler, opts ...RESTOption) (http.Handler, error) {
	h, ok := gatewayHandler.(*handler)
	if !ok {
		return nil, fmt.Errorf("graphql: REST takes the handler New returned")
	}
	schema, err := h.Introspect()
	if err != nil {
		return nil, err
	}
	cat, err := gateway.NewCatalogue(schema)
	if err != nil {
		return nil, err
	}
	for name := range h.operator {
		delete(cat.Ops, name)
	}
	var cfg restConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	for _, name := range cfg.internal {
		_, stream := cat.Streams[name]
		if cat.Ops[name] == nil && !stream && !h.operator[name] {
			return nil, fmt.Errorf("graphql: Internal names %q, and the gateway has no such operation", name)
		}
	}
	for _, name := range cfg.internal {
		delete(cat.Ops, name)
		delete(cat.Streams, name)
	}
	return &rest{h: h, cat: cat}, nil
}

func (s *rest) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// an answer is this caller's alone
	w.Header().Set("Cache-Control", "no-store")
	r, err := s.h.Authenticate(r)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "unauthenticated", errorExtensions(err))
		return
	}
	// split as it was sent, so that an id may hold an escaped slash
	name, id, byID := strings.Cut(strings.Trim(r.URL.EscapedPath(), "/"), "/")
	id, err = url.PathUnescape(id)
	op := s.cat.Ops[name]
	if op == nil || err != nil || byID && (op.Kind != gateway.KindRead || argOf(op, "id") == nil) {
		writeError(w, http.StatusNotFound, "not found", nil)
		return
	}
	allow, allowed := http.MethodPost, r.Method == http.MethodPost
	if op.Kind == gateway.KindRead {
		allow, allowed = "GET, HEAD", r.Method == http.MethodGet || r.Method == http.MethodHead
	}
	if !allowed {
		w.Header().Set("Allow", allow)
		writeError(w, http.StatusMethodNotAllowed, fmt.Sprintf("%s is a %s: use %s", name, op.Kind, allow), nil)
		return
	}
	args, fields, err := s.request(op, r)
	if err == nil && byID {
		if _, twice := args["id"]; twice {
			err = errors.New("id is in the path and the query: give it once")
		}
		args["id"] = id
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), nil)
		return
	}

	ctx := context.WithValue(r.Context(), remoteAddrKey{}, r.RemoteAddr)
	ctx = context.WithValue(ctx, originKey{}, r.Header.Get("Origin"))
	view := &gateway.View{Hidden: func(typ string) map[string]string { return s.h.Hidden(ctx, typ) }}
	doc, err := s.cat.Document(op, args, fields, view)
	if err != nil {
		var hidden *gateway.HiddenError
		if errors.As(err, &hidden) {
			writeError(w, http.StatusForbidden, err.Error(), hidden.Extensions())
			return
		}
		writeError(w, http.StatusBadRequest, err.Error(), nil)
		return
	}
	res, refused := s.h.run(ctx, doc, args)
	if refused != nil {
		writeBudgetError(w, refused)
		return
	}
	data, _ := res.Data.(map[string]any)
	value := data[name]
	if value == nil && len(res.Errors) > 0 {
		status := restStatus(res.Errors[0], op.Kind)
		first := publicErrors(res.Errors)[0]
		writeError(w, status, first.Message, first.Extensions)
		return
	}
	if value == nil && op.Kind == gateway.KindRead && namesOne(op, args) {
		writeError(w, http.StatusNotFound, "not found", nil)
		return
	}
	out := map[string]any{"data": value}
	if len(view.Left) > 0 {
		out["hidden"] = view.Left
	}
	if len(res.Errors) > 0 {
		out["errors"] = publicErrors(res.Errors)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "unencodable result", nil)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

// restStatus is the HTTP answer for the error an operation failed with.
func restStatus(e gqlerrors.FormattedError, kind string) int {
	err := raised(e)
	var refusal *deniedError
	var hidden *hiddenError
	var conflict *loom.ConflictError
	code, _ := errorExtensions(err)["code"].(string)
	switch {
	case code == AccessExpired:
		return http.StatusUnauthorized
	case errors.As(err, &refusal), errors.As(err, &hidden),
		errors.Is(err, loom.ErrNotYourApproval), errors.Is(err, loom.ErrApprovalTransport):
		return http.StatusForbidden
	case errors.As(err, &conflict), code == SettingConflict:
		return http.StatusConflict
	case code == NotFound:
		return http.StatusNotFound
	case code == CursorExpired:
		return http.StatusGone
	case kind == gateway.KindCommand && len(e.Path) > 0:
		return http.StatusUnprocessableEntity
	}
	return http.StatusBadRequest // a read's, or arguments the schema refuses
}

// raised is the error a resolver returned, out of what graphql-go wraps it in.
func raised(err error) error {
	for {
		var formatted gqlerrors.FormattedError
		var located *gqlerrors.Error
		var inner error
		switch {
		case errors.As(err, &formatted):
			inner = formatted.OriginalError()
		case errors.As(err, &located):
			inner = located.OriginalError
		}
		if inner == nil {
			return err
		}
		err = inner
	}
}

// request reads an operation's arguments, and the fields asked for.
func (s *rest) request(op *gateway.Operation, r *http.Request) (args map[string]any, fields []string, err error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, nil, fmt.Errorf("bad query string: %w", err)
	}
	if op.Kind == gateway.KindRead && argOf(op, "fields") != nil {
		args, err = s.queryArgs(op, query)
		return args, nil, err
	}
	for _, v := range query["fields"] {
		fields = append(fields, strings.Split(v, ",")...)
	}
	delete(query, "fields")
	if op.Kind == gateway.KindRead {
		args, err = s.queryArgs(op, query)
		return args, fields, err
	}
	for name := range query {
		return nil, nil, fmt.Errorf("%s takes its arguments in the body, not %q in the query", op.Name, name)
	}
	args, err = s.bodyArgs(op, r.Body)
	return args, fields, err
}

// bodyArgs reads a command's arguments. A command that takes only `input` is
// given the input itself.
func (s *rest) bodyArgs(op *gateway.Operation, body io.Reader) (map[string]any, error) {
	args := map[string]any{}
	dec := json.NewDecoder(body)
	dec.UseNumber()
	if err := dec.Decode(&args); err != nil && err != io.EOF {
		return nil, fmt.Errorf("bad request body: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("bad request body: more than one JSON value")
	}
	if args == nil { // the body was null
		args = map[string]any{}
	}
	if _, alone := s.soleInput(op); alone {
		return map[string]any{"input": args}, nil
	}
	return args, nil
}

// soleInput is the `input` of a command that takes nothing else.
func (s *rest) soleInput(op *gateway.Operation) (gateway.Field, bool) {
	if len(op.Args) == 1 && op.Args[0].Name == "input" && s.kindOf(op.Args[0]) == "INPUT_OBJECT" {
		return op.Args[0], true
	}
	return gateway.Field{}, false
}

// filterOps is a filter parameter's suffix → FilterOp.
var filterOps = map[string]string{"": "EQ", "eq": "EQ", "ne": "NE", "gt": "GT", "gte": "GTE", "lt": "LT", "lte": "LTE", "like": "LIKE"}

// queryArgs reads a read's arguments. Where it takes filters, a parameter
// that is no argument is one.
func (s *rest) queryArgs(op *gateway.Operation, query url.Values) (map[string]any, error) {
	names := make([]string, 0, len(query))
	for name := range query {
		names = append(names, name)
	}
	sort.Strings(names)
	args := map[string]any{}
	var filters []any
	where := argOf(op, "where")
	filtered := where != nil && where.Type.Name == filterInput.Name()
	for _, name := range names {
		if arg := argOf(op, name); arg != nil {
			v, err := s.argument(*arg, query[name])
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			args[name] = v
			continue
		}
		if !filtered {
			return nil, fmt.Errorf("%s takes no argument %q", op.Name, name)
		}
		field, suffix, _ := strings.Cut(name, ".")
		by, ok := filterOps[suffix]
		if !ok {
			return nil, fmt.Errorf("%s: a filter compares by eq, ne, gt, gte, lt, lte or like, not %q", name, suffix)
		}
		for _, v := range query[name] {
			filters = append(filters, map[string]any{"field": field, "op": by, "value": v})
		}
	}
	if len(filters) > 0 {
		given, _ := args["where"].([]any)
		args["where"] = append(given, filters...)
	}
	return args, nil
}

// argument reads one argument out of its query parameter.
func (s *rest) argument(arg gateway.Field, values []string) (any, error) {
	kind := s.kindOf(arg)
	if arg.Type.List && kind != "INPUT_OBJECT" {
		out := make([]any, len(values))
		for i, v := range values {
			parsed, err := scalar(arg.Type.Name, v)
			if err != nil {
				return nil, err
			}
			out[i] = parsed
		}
		return out, nil
	}
	if len(values) != 1 {
		return nil, errors.New("given more than once")
	}
	if kind != "INPUT_OBJECT" {
		return scalar(arg.Type.Name, values[0])
	}
	var v any
	if err := jsondoc.Unmarshal([]byte(values[0]), &v); err != nil {
		return nil, fmt.Errorf("want %s as JSON: %w", arg.Type.Text, err)
	}
	if _, isList := v.([]any); arg.Type.List && !isList {
		v = []any{v}
	}
	return v, nil
}

// scalar reads a query parameter as the scalar type named; one that is text
// on the wire, and an enum's value, stays as it is.
func scalar(typ, text string) (v any, err error) {
	switch typ {
	case "Int":
		v, err = strconv.Atoi(text)
	case "Long":
		v, err = strconv.ParseInt(text, 10, 64)
	case "Float":
		v, err = strconv.ParseFloat(text, 64)
	case "Boolean":
		v, err = strconv.ParseBool(text)
	case "Map", "JSON":
		err = jsondoc.Unmarshal([]byte(text), &v)
	default:
		return text, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%q is not a %s", text, typ)
	}
	return v, nil
}

func (s *rest) kindOf(arg gateway.Field) string {
	if td := s.cat.Types[arg.Type.Name]; td != nil {
		return td.Kind
	}
	return ""
}

func argOf(op *gateway.Operation, name string) *gateway.Field {
	for i := range op.Args {
		if op.Args[i].Name == name {
			return &op.Args[i]
		}
	}
	return nil
}
