package graphql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

// Limits bounds the work one request may ask of the gateway, on top of
// Config.MaxDepth. Every bound is optional: the zero value adds none.
// All of them are checked before any resolver runs — a rejected request
// reads nothing — on the HTTP endpoint, SSE subscriptions and the
// in-process Executor (MCP) alike. Introspection fields (__schema,
// __type, __typename) are free, so GraphiQL and schema tooling keep
// working under tight budgets.
type Limits struct {
	// MaxFields bounds the selected fields in the operation, counting
	// each fragment once per place it is spread and each alias as its own
	// field. Zero means unbounded.
	MaxFields int
	// MaxCost bounds the operation's fan-out: a field costs 1, and a list
	// field's selection costs its expected size times over — the field's
	// `limit` (or `first`/`last`) argument, literal or variable, else
	// DefaultListSize. So a list of 100 rows, each joining a list of 100
	// rows, costs ~10 000. A subscription is charged for one payload: of
	// {x}sPaged, one page, and of {x}sDelta, `limit` changes. Zero means unbounded.
	MaxCost int
	// DefaultListSize is the size a list field without a limit argument
	// is assumed to return. Zero means 100.
	DefaultListSize int
	// MaxSubscriptions bounds the subscriptions one tenant holds open at
	// once (SSE streams on this gateway instance). Zero means unbounded.
	MaxSubscriptions int
	// Throttle, when set, admits or refuses each request for its tenant
	// before it is parsed: an error answers 429 (Retry-After when the
	// error carries one, as *ThrottledError does). RateLimit builds a
	// per-tenant token bucket; a deployment with a shared limiter (Redis,
	// the ingress) hooks it in here instead.
	Throttle Throttle
	// Tenant names whom a request is charged to, for Throttle and
	// MaxSubscriptions. Nil means DefaultTenant.
	Tenant func(ctx context.Context) string
}

// Throttle admits one request for tenant, or refuses it with an error.
type Throttle func(ctx context.Context, tenant string) error

// ThrottledError is a refusal a client may retry after RetryAfter.
type ThrottledError struct{ RetryAfter time.Duration }

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("rate limit exceeded: retry in %s", e.RetryAfter.Round(time.Millisecond))
}

// Extensions puts the code and the wait, in seconds, on the GraphQL error.
func (e *ThrottledError) Extensions() map[string]any {
	return map[string]any{"code": RateLimited, "retryAfter": math.Ceil(e.RetryAfter.Seconds())}
}

// DefaultTenant charges a request to its caller: Access.Actor, else its
// namespaces (or "*" for All access), else — on an open gateway — the
// client address the HTTP request came from.
func DefaultTenant(ctx context.Context) string {
	if a, ok := AccessFrom(ctx); ok {
		switch {
		case a.Actor != "":
			return "actor:" + a.Actor
		case a.All:
			return "ns:*"
		case len(a.Namespaces) > 0:
			ns := append([]string(nil), a.Namespaces...)
			sort.Strings(ns)
			return "ns:" + strings.Join(ns, ",")
		}
	}
	if addr, _ := ctx.Value(remoteAddrKey{}).(string); addr != "" {
		if host, _, err := net.SplitHostPort(addr); err == nil {
			addr = host
		}
		return "addr:" + addr
	}
	return ""
}

type remoteAddrKey struct{}

// RateLimit is a built-in Throttle: a token bucket per tenant refilling
// perSecond tokens a second up to burst, one token per request. It is
// local to this process — behind several gateway replicas each enforces
// its own share. Idle tenants' buckets are dropped once full again.
func RateLimit(perSecond float64, burst int) Throttle {
	if burst < 1 {
		burst = 1
	}
	l := &rateLimiter{rate: perSecond, burst: float64(burst), buckets: map[string]*bucket{}, now: time.Now}
	return l.take
}

type bucket struct {
	tokens float64
	at     time.Time
}

type rateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]*bucket
	now     func() time.Time
}

func (l *rateLimiter) take(_ context.Context, tenant string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b := l.buckets[tenant]
	if b == nil {
		if len(l.buckets) >= 4096 {
			l.sweep(now)
		}
		b = &bucket{tokens: l.burst, at: now}
		l.buckets[tenant] = b
	}
	if l.rate > 0 {
		b.tokens = math.Min(l.burst, b.tokens+now.Sub(b.at).Seconds()*l.rate)
	}
	b.at = now
	if b.tokens >= 1 {
		b.tokens--
		return nil
	}
	wait := time.Hour
	if l.rate > 0 {
		wait = time.Duration((1 - b.tokens) / l.rate * float64(time.Second))
	}
	return &ThrottledError{RetryAfter: wait}
}

// sweep drops buckets that have refilled: forgetting them changes nothing.
func (l *rateLimiter) sweep(now time.Time) {
	for k, b := range l.buckets {
		if l.rate > 0 && b.tokens+now.Sub(b.at).Seconds()*l.rate >= l.burst {
			delete(l.buckets, k)
		}
	}
}

// budgetError is a request refused before execution: status is the HTTP
// answer, retry the Retry-After a throttle asked for.
type budgetError struct {
	status int
	msg    string
	retry  time.Duration
	// extensions are those of the error behind the refusal, if it had any
	extensions map[string]any
}

func (e *budgetError) Error() string { return e.msg }

func (h *handler) tenant(ctx context.Context) string {
	if h.limits.Tenant != nil {
		return h.limits.Tenant(ctx)
	}
	return DefaultTenant(ctx)
}

// admit runs every pre-execution bound on one request: the tenant's
// throttle, then depth, field count and cost. nil admits it.
func (h *handler) admit(ctx context.Context, query string, vars map[string]any, opName string) *budgetError {
	if h.limits.Throttle != nil {
		if err := h.limits.Throttle(ctx, h.tenant(ctx)); err != nil {
			be := &budgetError{status: http.StatusTooManyRequests, msg: err.Error(), extensions: errorExtensions(err)}
			var te *ThrottledError
			if errors.As(err, &te) {
				be.retry = te.RetryAfter
			}
			return be
		}
	}
	if h.maxDepth <= 0 && h.limits.MaxFields <= 0 && h.limits.MaxCost <= 0 {
		return nil
	}
	doc := parseQuery(query)
	if doc == nil {
		return nil // the executor reports syntax errors
	}
	if h.maxDepth > 0 {
		if d := docDepth(doc); d > h.maxDepth {
			return &budgetError{status: http.StatusBadRequest, msg: fmt.Sprintf("query depth %d exceeds the limit of %d", d, h.maxDepth)}
		}
	}
	if h.limits.MaxFields <= 0 && h.limits.MaxCost <= 0 {
		return nil
	}
	fields, cost := h.measure(doc, vars, opName)
	if h.limits.MaxFields > 0 && fields > int64(h.limits.MaxFields) {
		return &budgetError{status: http.StatusBadRequest, msg: fmt.Sprintf("query selects %d fields, exceeding the limit of %d", fields, h.limits.MaxFields)}
	}
	if h.limits.MaxCost > 0 && cost > int64(h.limits.MaxCost) {
		return &budgetError{status: http.StatusBadRequest, msg: fmt.Sprintf("query cost %d exceeds the limit of %d", cost, h.limits.MaxCost)}
	}
	return nil
}

// openSubscription takes one of the tenant's subscription slots; the
// returned func gives it back.
func (h *handler) openSubscription(ctx context.Context) (func(), *budgetError) {
	if h.limits.MaxSubscriptions <= 0 {
		return func() {}, nil
	}
	key := h.tenant(ctx)
	h.subsMu.Lock()
	defer h.subsMu.Unlock()
	if h.subsOpen[key] >= h.limits.MaxSubscriptions {
		return nil, &budgetError{status: http.StatusTooManyRequests, msg: fmt.Sprintf("too many open subscriptions: the limit is %d", h.limits.MaxSubscriptions)}
	}
	if h.subsOpen == nil {
		h.subsOpen = map[string]int{}
	}
	h.subsOpen[key]++
	var once sync.Once
	return func() {
		once.Do(func() {
			h.subsMu.Lock()
			defer h.subsMu.Unlock()
			if h.subsOpen[key]--; h.subsOpen[key] <= 0 {
				delete(h.subsOpen, key)
			}
		})
	}, nil
}

func writeBudgetError(w http.ResponseWriter, e *budgetError) {
	if e.retry > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(e.retry.Seconds()))))
	}
	writeError(w, e.status, e.msg, e.extensions)
}

// operations is the operation opName names, or every operation when
// opName is empty (validation later insists there is just one).
func operations(doc *ast.Document, opName string) []*ast.OperationDefinition {
	var ops []*ast.OperationDefinition
	for _, def := range doc.Definitions {
		op, ok := def.(*ast.OperationDefinition)
		if !ok {
			continue
		}
		if opName != "" && (op.Name == nil || op.Name.Value != opName) {
			continue
		}
		ops = append(ops, op)
	}
	return ops
}

// costCap saturates the arithmetic: a cost past it is over any budget.
const costCap = int64(1) << 50

func satAdd(a, b int64) int64 {
	if a+b > costCap {
		return costCap
	}
	return a + b
}

func satMul(a, b int64) int64 {
	if a != 0 && b > costCap/a {
		return costCap
	}
	if a*b > costCap {
		return costCap
	}
	return a * b
}

// measure counts the fields the operation selects and its fan-out cost
// against the schema. Fragments are measured once and charged per spread,
// so a fragment bomb costs what it expands to without being expanded.
func (h *handler) measure(doc *ast.Document, vars map[string]any, opName string) (fields, cost int64) {
	frags := map[string]*ast.FragmentDefinition{}
	for _, def := range doc.Definitions {
		if f, ok := def.(*ast.FragmentDefinition); ok && f.Name != nil {
			frags[f.Name.Value] = f
		}
	}
	defSize := int64(h.limits.DefaultListSize)
	if defSize <= 0 {
		defSize = 100
	}
	for _, op := range operations(doc, opName) {
		m := &measurer{schema: h.schema, pagedSubs: h.pagedSubs, frags: frags, vars: vars, defSize: defSize,
			memo: map[string][2]int64{}, visiting: map[string]bool{}, defaults: map[string]ast.Value{}}
		for _, vd := range op.VariableDefinitions {
			if vd.Variable != nil && vd.Variable.Name != nil && vd.DefaultValue != nil {
				m.defaults[vd.Variable.Name.Value] = vd.DefaultValue
			}
		}
		var root gql.Type
		switch op.Operation {
		case ast.OperationTypeMutation:
			if t := h.schema.MutationType(); t != nil {
				root = t
			}
		case ast.OperationTypeSubscription:
			if t := h.schema.SubscriptionType(); t != nil {
				root = t
			}
		default:
			root = h.schema.QueryType()
		}
		f, c := m.set(op.SelectionSet, root)
		if f > fields {
			fields = f
		}
		if c > cost {
			cost = c
		}
	}
	return fields, cost
}

type measurer struct {
	schema   gql.Schema
	frags    map[string]*ast.FragmentDefinition
	vars     map[string]any
	defaults map[string]ast.Value
	defSize  int64
	memo     map[string][2]int64
	visiting map[string]bool
	// pagedSubs is handler.pagedSubs. The `limit` of one is the size of its
	// payload's list: paged is that payload's type, and pageSize the limit.
	pagedSubs map[string][]string
	paged     gql.Type
	pageSize  int64
}

func (m *measurer) set(ss *ast.SelectionSet, parent gql.Type) (fields, cost int64) {
	if ss == nil {
		return 0, 0
	}
	for _, sel := range ss.Selections {
		var f, c int64
		switch s := sel.(type) {
		case *ast.Field:
			f, c = m.field(s, parent)
		case *ast.InlineFragment:
			t := parent
			if s.TypeCondition != nil && s.TypeCondition.Name != nil {
				t = m.schema.Type(s.TypeCondition.Name.Value)
			}
			f, c = m.set(s.SelectionSet, t)
		case *ast.FragmentSpread:
			if s.Name == nil {
				continue
			}
			f, c = m.fragment(s.Name.Value)
		}
		fields, cost = satAdd(fields, f), satAdd(cost, c)
	}
	return fields, cost
}

func (m *measurer) fragment(name string) (int64, int64) {
	if r, ok := m.memo[name]; ok {
		return r[0], r[1]
	}
	fd := m.frags[name]
	if fd == nil || m.visiting[name] {
		return 0, 0 // unknown or cyclic: validation rejects it
	}
	m.visiting[name] = true
	var t gql.Type
	if fd.TypeCondition != nil && fd.TypeCondition.Name != nil {
		t = m.schema.Type(fd.TypeCondition.Name.Value)
	}
	f, c := m.set(fd.SelectionSet, t)
	delete(m.visiting, name)
	m.memo[name] = [2]int64{f, c}
	return f, c
}

func (m *measurer) field(s *ast.Field, parent gql.Type) (int64, int64) {
	if s.Name == nil || strings.HasPrefix(s.Name.Value, "__") {
		return 0, 0 // introspection is free
	}
	var def *gql.FieldDefinition
	switch p := parent.(type) {
	case *gql.Object:
		def = p.Fields()[s.Name.Value]
	case *gql.Interface:
		def = p.Fields()[s.Name.Value]
	}
	var child gql.Type
	mult := int64(1)
	if def != nil {
		t := def.Type
		list := false
		for {
			switch w := t.(type) {
			case *gql.NonNull:
				t = w.OfType
				continue
			case *gql.List:
				list = true
				t = w.OfType
				continue
			}
			break
		}
		child = t
		switch {
		case list && m.paged != nil && parent == m.paged:
			mult = m.pageSize
		case list:
			mult = m.listSize(s)
		case m.pagedSubs[s.Name.Value] != nil && parent == gql.Type(m.schema.SubscriptionType()):
			m.paged, m.pageSize = t, m.listSize(s)
		}
	}
	f, c := m.set(s.SelectionSet, child)
	return satAdd(1, f), satAdd(1, satMul(mult, c))
}

// listSize is the size a list field asked for: its limit/first/last
// argument as a literal or variable, else the default.
func (m *measurer) listSize(s *ast.Field) int64 {
	for _, a := range s.Arguments {
		if a.Name == nil {
			continue
		}
		switch a.Name.Value {
		case "limit", "first", "last":
		default:
			continue
		}
		if n, ok := m.intValue(a.Value); ok && n > 0 {
			return n
		}
	}
	return m.defSize
}

func (m *measurer) intValue(v ast.Value) (int64, bool) {
	switch x := v.(type) {
	case *ast.IntValue:
		n, err := strconv.ParseInt(x.Value, 10, 64)
		return n, err == nil
	case *ast.Variable:
		if x.Name == nil {
			return 0, false
		}
		if raw, ok := m.vars[x.Name.Value]; ok && raw != nil {
			switch n := raw.(type) {
			case int:
				return int64(n), true
			case int32:
				return int64(n), true
			case int64:
				return n, true
			case float64:
				return int64(n), true
			case json.Number:
				if i, err := n.Int64(); err == nil {
					return i, true
				}
				f, err := n.Float64() // 1000.0 is an Int too
				return int64(f), err == nil && f < float64(costCap)
			}
			return 0, false
		}
		if d, ok := m.defaults[x.Name.Value]; ok {
			return m.intValue(d)
		}
	}
	return 0, false
}
