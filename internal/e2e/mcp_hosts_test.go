package e2e_test

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/orders"
)

// TestProductGapG41: behind a proxy on the same machine that keeps the
// public Host, /mcp answers the hosts MCPOptions.TrustedHosts lists and
// refuses every other, as it refuses all of them without the list.
func TestProductGapG41(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: orders.NewRegistry(),
			Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local"), Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		if err := cli.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		gateway := func(hosts ...string) (http.Handler, error) {
			return loomgql.New(loomgql.Config{
				Services: []*loom.Client{cli},
				MCP:      loomgql.MCPOptions{TrustedHosts: hosts},
				Auth: func(r *http.Request) (loomgql.Access, error) {
					if r.Header.Get("Authorization") != "Bearer owner" {
						return loomgql.Access{}, errors.New("bad token")
					}
					return loomgql.Access{Namespaces: []string{"acme"}, Mutate: true, Actor: "user:owner"}, nil
				},
			})
		}
		// proxied is the address of a proxy before a gateway that listens
		// on loopback
		proxied := func(t *testing.T, hosts ...string) string {
			t.Helper()
			h, err := gateway(hosts...)
			if err != nil {
				t.Fatal(err)
			}
			upstream := httptest.NewServer(h)
			t.Cleanup(upstream.Close)
			to, err := url.Parse(upstream.URL)
			if err != nil {
				t.Fatal(err)
			}
			proxy := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
				r.SetURL(to)
				r.SetXForwarded()
				r.Out.Host = r.In.Host
				if claimed := r.In.Header.Get("X-Forwarded-Host"); claimed != "" {
					r.Out.Header.Set("X-Forwarded-Host", claimed)
				}
			}})
			t.Cleanup(proxy.Close)
			return proxy.URL
		}
		call := func(t *testing.T, at, host, token string, header ...string) (int, string) {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, at+"/mcp",
				strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"placeOrder"}}}`))
			if err != nil {
				t.Fatal(err)
			}
			if host != "" {
				req.Host = host
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set("Authorization", "Bearer "+token)
			for i := 0; i < len(header); i += 2 {
				req.Header.Set(header[i], header[i+1])
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			raw, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			return resp.StatusCode, string(raw)
		}
		answered := func(t *testing.T, at, host string) {
			t.Helper()
			if status, raw := call(t, at, host, "owner"); status != http.StatusOK || !strings.Contains(raw, "placeOrder") || strings.Contains(raw, `"isError":true`) {
				t.Errorf("Host %q: %d %s; want the search's answer", host, status, raw)
			}
		}
		refused := func(t *testing.T, at, host string, header ...string) {
			t.Helper()
			if status, raw := call(t, at, host, "owner", header...); status != http.StatusForbidden || !strings.Contains(raw, "invalid Host header") {
				t.Errorf("Host %q: %d %s; want 403 for its Host", host, status, raw)
			}
		}

		t.Run("listed", func(t *testing.T) {
			at := proxied(t, "api.example.com", "Tools.example.com:8443", "[2001:db8::1]")
			for _, host := range []string{"api.example.com", "API.example.com", "api.example.com:8080", "tools.example.com:8443", "[2001:db8::1]:443", "", "localhost"} {
				answered(t, at, host)
			}
			// a trusted host still answers to the gateway's Auth
			if status, _ := call(t, at, "api.example.com", "nobody"); status != http.StatusUnauthorized {
				t.Errorf("a bad token on a trusted host: %d; want 401", status)
			}
			for _, host := range []string{"evil.example.net", "example.com", "x.api.example.com", "api.example.com.evil.net", "tools.example.com", "tools.example.com:9000"} {
				refused(t, at, host)
			}
			refused(t, at, "evil.example.net", "X-Forwarded-Host", "api.example.com")
		})
		t.Run("default", func(t *testing.T) {
			at := proxied(t)
			answered(t, at, "")
			refused(t, at, "api.example.com")
		})
		t.Run("not a host", func(t *testing.T) {
			for _, entry := range []string{"", "*", "*.example.com", "https://api.example.com", "api.example.com/mcp", "api.example.com:", "api.example.com:https", "me@api.example.com", "a.example.com,b.example.com", " api.example.com"} {
				if _, err := gateway(entry); err == nil {
					t.Errorf("TrustedHosts took %q", entry)
				}
			}
		})
	})
}
