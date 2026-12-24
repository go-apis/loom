package graphql

import (
	"net/http"
	"strings"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/opprofile"
)

// Streams exposes the services' watch endpoints (entity/aggregate SSE,
// resumable via Last-Event-ID) at the gateway, routed by service — the
// raw-EventSource sibling of the GraphQL subscriptions. Only the
// read-model watch paths pass through; ops surfaces (events log, stats,
// console) stay private.
//
//	mux.Handle("/streams/", http.StripPrefix("/streams", loomgraphql.Streams(recipientsCli, filingsCli)))
//	// → GET /streams/{service}/entities/{Name}/{id}/stream?namespace=…
//	// → GET /streams/{service}/aggregates/{Name}/{id}/stream?namespace=…
func Streams(services ...*loom.Client) http.Handler {
	byName := make(map[string]http.Handler, len(services))
	for _, cli := range services {
		byName[cli.Registry().Service] = cli.HTTPHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := opprofile.Check(r.Context(), "stream", "", false); err != nil {
			http.Error(w, `{"error":"access denied"}`, http.StatusForbidden)
			return
		}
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
		r2 := r.Clone(r.Context())
		r2.URL.Path = rest
		h.ServeHTTP(w, r2)
	})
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
		if err := opprofile.Check(r.Context(), "file", "", false); err != nil {
			http.Error(w, `{"error":"access denied"}`, http.StatusForbidden)
			return
		}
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
