package graphql

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/jsondoc"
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
	fieldRules map[string]map[string][]loom.Rule
	gates      map[string]rootGate
	subGates   map[string]rootGate
	pagedSubs  map[string][]string // builder.pagedSubs
	operator   map[string]bool     // builder.operator
	settings   []declaredSetting
	schema     gql.Schema
	auth       Auth
	policy     Policy
	maxDepth   int
	limits     Limits
	// subsOpen counts each tenant's open subscriptions (Limits.MaxSubscriptions)
	subsMu   sync.Mutex
	subsOpen map[string]int
	// agents is the MCP server and its sign-in document (mcp.go); nil
	// when the service opted out
	agents *agents
	// issuers are Config.Issuer and Config.Issuers, each once
	issuers []string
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
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if err := dec.Decode(&req); err != nil {
			http.Error(w, `{"errors":[{"message":"bad request body"}]}`, http.StatusBadRequest)
			return
		}
	case http.MethodGet:
		p := r.URL.Query()
		req.Query = p.Get("query")
		req.OperationName = p.Get("operationName")
		if v := p.Get("variables"); v != "" {
			_ = jsondoc.Unmarshal([]byte(v), &req.Variables)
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
	authed, err := h.Authenticate(r)
	if err != nil {
		h.challenge(w, r)
		writeError(w, http.StatusUnauthorized, "unauthenticated", errorExtensions(err))
		return
	}
	r = authed
	if h.policy != nil {
		r = r.WithContext(withPolicy(r.Context(), h.policy))
	}
	r = r.WithContext(loom.WithTransport(r.Context(), loom.TransportGraphQL))
	// throttle, depth, field and cost budgets: all before any resolver
	r = r.WithContext(context.WithValue(r.Context(), remoteAddrKey{}, r.RemoteAddr))
	if e := h.admit(r.Context(), req.Query, req.Variables, req.OperationName); e != nil {
		writeBudgetError(w, e)
		return
	}
	vars, invalid := h.variables(req.Query, req.OperationName, req.Variables)
	params := gql.Params{
		Schema:         h.schema,
		RequestString:  req.Query,
		VariableValues: vars,
		OperationName:  req.OperationName,
		// the browser origin rides the context so upload sessions can be
		// CORS-bound to it
		Context: context.WithValue(r.Context(), originKey{}, r.Header.Get("Origin")),
	}
	// subscriptions ride SSE on this same endpoint (graphql-sse shape:
	// `next` events carrying execution results, `complete` once there will
	// be no more) — browser-native EventSource, no websocket stack
	stream, status, refused := streams(r, req.Query, req.OperationName)
	if refused != nil {
		writeError(w, status, refused.msg, refused.Extensions())
		return
	}
	if stream {
		if invalid != nil { // told before the stream opens
			writeError(w, http.StatusBadRequest, invalid.Error(), nil)
			return
		}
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
	var result *gql.Result
	if invalid != nil {
		result = &gql.Result{Errors: gqlerrors.FormatErrors(invalid)}
	} else {
		result = do(params)
	}
	result.Errors = publicErrors(result.Errors)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

// serveSSE runs one subscription. `complete` says that everything was
// delivered and there will be no more, so a stream that ends for any other
// reason ends without it: the last `next` then carries the error alone.
// Errors beside data, as of a field refused to the caller, are part of a
// result: the stream goes on, but has not succeeded when it finishes, and
// the errors of the last such result take the place of `complete`.
func (h *handler) serveSSE(w http.ResponseWriter, r *http.Request, params gql.Params) {
	_, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported", map[string]any{"code": SubscriptionUnsupported})
		return
	}
	end := &streamEnd{}
	ctx, cancel := untilExpiry(context.WithValue(params.Context, streamEndKey{}, end))
	defer cancel()
	params.Context = ctx
	w.Header().Set("Content-Type", mediaStream)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := http.NewResponseController(w).Flush(); err != nil {
		return
	}
	lw, done := leased(ctx, w)
	defer done()
	// Encoding or writing can outlast the grant: lw is what stops them.
	next := func(w io.Writer, res *gql.Result) bool {
		raw, err := json.Marshal(res)
		if err != nil {
			raw, res = []byte(`{"data":null,"errors":[{"message":"unencodable result"}]}`), &gql.Result{Errors: publicError(err)}
		}
		_, err = fmt.Fprintf(w, "event: next\ndata: %s\n\n", raw)
		return err == nil && (res.Data != nil || len(res.Errors) == 0)
	}
	fail := func(err error) {
		next(w, &gql.Result{Errors: publicError(err)})
		_ = http.NewResponseController(w).Flush()
	}

	results := subscribe(params)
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
	var partial []gqlerrors.FormattedError
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ctx.Done():
			if err := accessExpired(ctx); err != nil {
				fail(err)
			}
			return
		case <-heartbeat.C:
			if _, err := io.WriteString(lw, ": ping\n\n"); err != nil && accessExpired(ctx) == nil {
				return
			}
		case res, more := <-results:
			// a result can be ready at the moment the grant runs out
			if err := accessExpired(ctx); err != nil {
				fail(err)
				return
			}
			if more {
				res.Errors = publicErrors(res.Errors)
				if !next(lw, res) {
					if err := accessExpired(ctx); err != nil {
						fail(err)
					}
					return
				}
				if len(res.Errors) > 0 {
					partial = res.Errors
				}
				continue
			}
			if err := end.err(); err != nil {
				fail(err)
			} else if ctx.Err() != nil {
				return
			} else if partial != nil {
				next(lw, &gql.Result{Errors: partial})
				if err := accessExpired(ctx); err != nil {
					fail(err)
				}
			} else if _, err := io.WriteString(lw, "event: complete\ndata:\n\n"); err == errAccessExpired {
				fail(err)
			}
			return
		}
	}
}
