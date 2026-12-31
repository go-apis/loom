package e2e_test

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/oauthex"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/orders"
)

// TestProductGapG65: a client that GraphQL refuses with a 401 is told where
// to read how to sign in, by the challenge the MCP endpoint answers with.
func TestProductGapG65(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: orders.NewRegistry(),
			Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local"), Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		const issuer, origin = "https://auth.example.test", "http://api.example.test"
		gateway := func(t *testing.T, set func(*loomgql.Config)) http.Handler {
			t.Helper()
			cfg := loomgql.Config{Services: []*loom.Client{cli}, Auth: func(r *http.Request) (loomgql.Access, error) {
				switch r.Header.Get("Authorization") {
				case "Bearer good":
					return loomgql.Access{All: true}, nil
				case "Bearer old":
					return loomgql.Access{All: true, ExpiresAt: time.Now().Add(-time.Minute)}, nil
				}
				return loomgql.Access{}, errors.New("bad token")
			}}
			set(&cfg)
			h, err := loomgql.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			return h
		}
		send := func(h http.Handler, method, target, token string) *httptest.ResponseRecorder {
			body := `{"query":"{ __typename }"}`
			if method == http.MethodGet {
				target, body = target+"?query="+url.QueryEscape("{ __typename }"), ""
			}
			r := httptest.NewRequest(method, origin+target, strings.NewReader(body))
			if token != "" {
				r.Header.Set("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			return w
		}

		proxied := loomgql.MCPOptions{Resource: "https://public.example.test/platform/mcp", Scopes: []string{"orders", "stock"},
			MetadataURL: "https://public.example.test/platform/sign-in.json"}
		for name, tc := range map[string]struct {
			opts         loomgql.MCPOptions
			at, mcp      string
			want, readAt string // readAt is where the document reaches the gateway
		}{
			"defaults":       {loomgql.MCPOptions{}, "/graphql", "/mcp", origin + "/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-protected-resource/mcp"},
			"at the root":    {loomgql.MCPOptions{}, "/", "/mcp", origin + "/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-protected-resource/mcp"},
			"under a prefix": {loomgql.MCPOptions{}, "/platform/graphql", "/platform/mcp", origin + "/.well-known/oauth-protected-resource/platform/mcp", "/.well-known/oauth-protected-resource/platform/mcp"},
			"Resource":       {loomgql.MCPOptions{Resource: "https://public.example.test/mcp"}, "/graphql", "/mcp", "https://public.example.test/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-protected-resource/mcp"},
			"MetadataURL":    {proxied, "/platform/graphql", "/platform/mcp", proxied.MetadataURL, "/platform/sign-in.json"},
		} {
			t.Run(name, func(t *testing.T) {
				h := gateway(t, func(cfg *loomgql.Config) { cfg.Issuer, cfg.MCP = issuer, tc.opts })
				mcp := send(h, http.MethodPost, tc.mcp, "").Header().Get("WWW-Authenticate")
				for _, method := range []string{http.MethodPost, http.MethodGet} {
					for _, token := range []string{"", "bad", "old"} {
						w := send(h, method, tc.at, token)
						got, err := oauthex.ParseWWWAuthenticate(w.Header().Values("WWW-Authenticate"))
						if w.Code != http.StatusUnauthorized || err != nil || len(got) != 1 || got[0].Params["resource_metadata"] != tc.want {
							t.Fatalf("%s with token %q: status %d, challenges %+v, %v; want a 401 naming %s", method, token, w.Code, got, err, tc.want)
						}
						if c := w.Header().Get("WWW-Authenticate"); c != mcp {
							t.Errorf("%s with token %q: challenge %s; MCP's is %s", method, token, c, mcp)
						}
						if !strings.Contains(w.Body.String(), `"message":"unauthenticated"`) {
							t.Errorf("%s with token %q: body %s", method, token, w.Body)
						}
					}
				}
				var doc oauthex.ProtectedResourceMetadata
				if w := send(h, http.MethodGet, tc.readAt, ""); json.Unmarshal(w.Body.Bytes(), &doc) != nil || len(doc.AuthorizationServers) != 1 || doc.AuthorizationServers[0] != issuer {
					t.Errorf("the document: %d %s", w.Code, w.Body)
				}
				if w := send(h, http.MethodPost, tc.at, "good"); w.Code != http.StatusOK || w.Header().Get("WWW-Authenticate") != "" {
					t.Errorf("a good token: %d, %v", w.Code, w.Header())
				}
			})
		}

		// what is not served is not named
		for name, tc := range map[string]struct {
			set  func(*loomgql.Config)
			want string
		}{
			"Issuers":   {func(cfg *loomgql.Config) { cfg.Issuers = []string{issuer} }, `Bearer resource_metadata="` + origin + `/.well-known/oauth-protected-resource/mcp"`},
			"MCP off":   {func(cfg *loomgql.Config) { cfg.Issuer, cfg.MCP.Off = issuer, true }, "Bearer"},
			"no issuer": {func(*loomgql.Config) {}, ""},
		} {
			t.Run(name, func(t *testing.T) {
				w := send(gateway(t, tc.set), http.MethodPost, "/graphql", "")
				if got := w.Header().Get("WWW-Authenticate"); w.Code != http.StatusUnauthorized || got != tc.want {
					t.Errorf("status %d, challenge %q; want 401 and %q", w.Code, got, tc.want)
				}
			})
		}
	})
}
