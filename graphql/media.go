package graphql

import (
	"net/http"
	"slices"
	"strings"

	"github.com/go-apis/loom"
)

// Streams exposes the services' watch endpoints (entity/aggregate SSE,
// resumable via Last-Event-ID) at the gateway, routed by service — the
// raw-EventSource sibling of the GraphQL subscriptions. Only the
// read-model watch paths pass through; ops surfaces (events log, stats,
// console) stay private.
//
// A watch sends whole states and tests no @allow rule. One of a type whose
// read or field rules depend on the row (loom.Rule.Where) or on a set of
// callers (CallerIn) is therefore refused to a caller those rules bind: use
// the {x}Changed subscription, which keeps to them.
//
//	mux.Handle("/streams/", http.StripPrefix("/streams", loomgraphql.Streams(recipientsCli, filingsCli)))
//	// → GET /streams/{service}/entities/{Name}/{id}/stream?namespace=…
//	// → GET /streams/{service}/aggregates/{Name}/{id}/stream?namespace=…
func Streams(services ...*loom.Client) http.Handler {
	byName := make(map[string]http.Handler, len(services))
	ruled := map[string]map[string]bool{}
	for _, cli := range services {
		byName[cli.Registry().Service] = cli.HTTPHandler()
		ruled[cli.Registry().Service] = unwatchable(cli.Registry())
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		service, rest, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		h := byName[service]
		if !ok || h == nil {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		rest = "/" + rest
		watch := (strings.HasPrefix(rest, "/entities/") || strings.HasPrefix(rest, "/aggregates/")) &&
			strings.HasSuffix(rest, "/stream")
		if r.Method != http.MethodGet || !watch {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		// under Protect/ProtectWith, the watch's namespace must be readable
		if err := decide(r.Context(), Decision{Kind: "stream", Namespace: r.URL.Query().Get("namespace")}); err != nil {
			http.Error(w, `{"error":"access denied"}`, http.StatusForbidden)
			return
		}
		name, _, _ := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(rest, "/entities/"), "/aggregates/"), "/")
		if a, has := AccessFrom(r.Context()); has && !a.unruled() && ruled[service][name] {
			http.Error(w, `{"error":"access denied"}`, http.StatusForbidden)
			return
		}
		// the watch ends with the grant it was opened under
		ctx, cancel := untilExpiry(r.Context())
		defer cancel()
		r2 := r.Clone(ctx)
		r2.URL.Path = rest
		if _, ok := w.(http.Flusher); ok {
			lw, done := leased(ctx, w)
			defer done()
			w = lw
		}
		h.ServeHTTP(w, r2)
	})
}

// unwatchable is the types whose rules a raw watch cannot keep to.
func unwatchable(reg *loom.Registry) map[string]bool {
	out := map[string]bool{}
	add := func(name string, read []loom.Rule, fields map[string][]loom.Rule) {
		bound := func(r loom.Rule) bool { return len(r.Where)+len(r.CallerIn) > 0 }
		out[name] = out[name] || slices.ContainsFunc(read, bound)
		for _, rules := range fields {
			out[name] = out[name] || slices.ContainsFunc(rules, bound)
		}
	}
	for _, a := range reg.Aggregates {
		add(a.Name, a.ReadAllow, a.FieldAllow)
	}
	for _, r := range reg.Records {
		add(r.Name, r.ReadAllow, r.FieldAllow)
	}
	for _, p := range reg.Projections {
		add(p.Entity, p.EntityReadAllow, p.EntityFieldAllow)
	}
	return out
}

// Files serves file downloads at the gateway, so the services' own HTTP
// surfaces can stay private: object keys are service-prefixed, and the
// gateway reaches storage through the owning service's client. Mount it
// beside the graph — it is the path FileRef.downloadUrl points at:
//
//	mux.Handle("/graphql", gateway)
//	mux.Handle("/files", loomgraphql.Files(recipientsCli, filingsCli))
func Files(services ...*loom.Client) http.Handler {
	byName := make(map[string]*loom.Client, len(services))
	for _, cli := range services {
		byName[cli.Registry().Service] = cli
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, `{"error":"GET only"}`, http.StatusMethodNotAllowed)
			return
		}
		key := r.URL.Query().Get("key")
		service, _, ok := strings.Cut(key, "/")
		cli := byName[service]
		if !ok || cli == nil {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		// under Protect/ProtectWith, the key's namespace segment must be readable
		if err := decide(r.Context(), Decision{Kind: "file", Namespace: namespaceOfKey(key)}); err != nil {
			http.Error(w, `{"error":"access denied"}`, http.StatusForbidden)
			return
		}
		cli.ServeFile(w, r, key)
	})
}
