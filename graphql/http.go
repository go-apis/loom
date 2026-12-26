package graphql

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

type originKey struct{}

func originFrom(ctx context.Context) string {
	s, _ := ctx.Value(originKey{}).(string)
	return s
}

// --- http ---

//go:embed playground.html
var playgroundHTML []byte

type handler struct {
	filterIntrospection bool
	fieldRules          map[string]map[string][]loom.Rule
	gates               map[string]rootGate
	schema              gql.Schema
	auth                Auth
	policy              Policy
	maxDepth            int
	limits              Limits
	// subsOpen counts each tenant's open subscriptions (Limits.MaxSubscriptions)
	subsMu   sync.Mutex
	subsOpen map[string]int
	// agents is the MCP server and its sign-in document (mcp.go); nil
	// when the service opted out
	agents *agents
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.serveMCP(w, r) {
		return
	}
	h.serveGraphQL(w, r)
}

func (h *handler) serveGraphQL(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Query         string         `json:"query"`
		Variables     map[string]any `json:"variables"`
		OperationName string         `json:"operationName"`
	}
	switch r.Method {
	case http.MethodPost:
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"errors":[{"message":"bad request body"}]}`, http.StatusBadRequest)
			return
		}
	case http.MethodGet:
		p := r.URL.Query()
		req.Query = p.Get("query")
		req.OperationName = p.Get("operationName")
		if v := p.Get("variables"); v != "" {
			_ = json.Unmarshal([]byte(v), &req.Variables)
		}
		// a browser landing here gets the playground; ?query= still works
		// for quick curl checks
		if req.Query == "" && strings.Contains(r.Header.Get("Accept"), "text/html") {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			_, _ = w.Write(playgroundHTML)
			return
		}
	default:
		http.Error(w, `{"errors":[{"message":"POST a query"}]}`, http.StatusMethodNotAllowed)
		return
	}
	// resolve access before anything executes (the static playground page
	// above is exempt — its queries land back here and are enforced); a
	// context Access set by the deployment's own middleware wins
	r, err := h.Authenticate(r)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"errors":[{"message":"unauthenticated"}]}`))
		return
	}
	if h.policy != nil {
		r = r.WithContext(withPolicy(r.Context(), h.policy))
	}
	// throttle, depth, field and cost budgets: all before any resolver
	r = r.WithContext(context.WithValue(r.Context(), remoteAddrKey{}, r.RemoteAddr))
	if e := h.admit(r.Context(), req.Query, req.Variables, req.OperationName); e != nil {
		writeBudgetError(w, e)
		return
	}
	if h.filterIntrospection {
		w.Header().Set("Cache-Control", "private, no-store")
	}
	schema, err := h.requestSchema(r.Context(), req.Query)
	if err != nil {
		http.Error(w, `{"errors":[{"message":"schema unavailable"}]}`, http.StatusInternalServerError)
		return
	}
	params := gql.Params{
		Schema:         schema,
		RequestString:  req.Query,
		VariableValues: req.Variables,
		OperationName:  req.OperationName,
		// the browser origin rides the context so upload sessions can be
		// CORS-bound to it
		Context: context.WithValue(r.Context(), originKey{}, r.Header.Get("Origin")),
	}
	// subscriptions ride SSE on this same endpoint (graphql-sse shape:
	// `next` events carrying execution results, `complete` at the end) —
	// browser-native EventSource, no websocket stack
	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		// every open stream holds a tenant's subscription slot until it ends
		release, e := h.openSubscription(r.Context())
		if e != nil {
			writeBudgetError(w, e)
			return
		}
		defer release()
		h.serveSSE(w, r, params)
		return
	}
	// one join loader per execution: dedupes repeated entity lookups
	// (cyclic joins, shared foreign keys) within this request only.
	// Subscriptions skip it — their context outlives one execution and
	// a memo would serve stale rows across ticks.
	params.Context = withLoader(params.Context)
	result := gql.Do(params)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

func (h *handler) serveSSE(w http.ResponseWriter, r *http.Request, params gql.Params) {
	ctx, cancel := context.WithCancel(params.Context)
	defer cancel()
	params.Context = ctx
	_, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, `{"errors":[{"message":"streaming unsupported"}]}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := http.NewResponseController(w).Flush(); err != nil {
		return
	}

	results := gql.Subscribe(params)
	defer func() {
		cancel()
		// graphql-go v0.8.1 forwards results with an unguarded send. Consume
		// a result already pending when an HTTP write failed so its forwarding
		// goroutine can observe cancellation and exit.
		// A user resolver can ignore cancellation. Do not hold the HTTP
		// connection or Server.Shutdown hostage while waiting for it.
		go func() {
			for range results {
			}
		}()
	}()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
		case res, more := <-results:
			if !more {
				if _, err := fmt.Fprint(w, "event: complete\ndata:\n\n"); err != nil {
					return
				}
				_ = http.NewResponseController(w).Flush()
				return
			}
			raw, err := json.Marshal(res)
			if err != nil {
				raw = []byte(`{"errors":[{"message":"unencodable result"}]}`)
			}
			if _, err := fmt.Fprintf(w, "event: next\ndata: %s\n\n", raw); err != nil {
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
		}
	}
}
