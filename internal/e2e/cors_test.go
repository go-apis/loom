package e2e_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cors"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e/orders"
)

// A page calls a service of another origin by the rules of the Fetch standard:
// fetch(url, {credentials: "include"}) if cookies is set.
type page struct {
	origin  string
	cookies bool
}

var (
	errPreflight  = errors.New("the preflight does not let the page ask")
	errUnreadable = errors.New("the page may not read the answer")
)

// mayRead is the standard's CORS check.
func (p page) mayRead(h http.Header) bool {
	allow := h.Values("Access-Control-Allow-Origin")
	if len(allow) != 1 {
		return false
	}
	if p.cookies {
		return allow[0] == p.origin && strings.Join(h.Values("Access-Control-Allow-Credentials"), ", ") == "true"
	}
	return allow[0] == p.origin || allow[0] == "*"
}

// listed is the members of a header that is a list.
func listed(h http.Header, name string) []string {
	var out []string
	for _, v := range strings.Split(strings.Join(h.Values(name), ","), ",") {
		out = append(out, strings.TrimSpace(v))
	}
	return out
}

// A browser checks each step of a redirect, which this does not: none is
// expected, and one is handed back as it is.
var browser = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (p page) fetch(r *http.Request) (*http.Response, error) {
	var ask []string // what a page may not send without asking
	for name, v := range r.Header {
		switch {
		case name == "Accept", name == "Range" && regexp.MustCompile(`^bytes=\d+-\d*$`).MatchString(v[0]),
			name == "Content-Type" && strings.HasPrefix(v[0], "text/plain"):
		default:
			ask = append(ask, strings.ToLower(name))
		}
	}
	slices.Sort(ask)
	simple := r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodPost
	if !simple || len(ask) > 0 {
		pre, err := http.NewRequestWithContext(r.Context(), http.MethodOptions, r.URL.String(), nil)
		if err != nil {
			return nil, err
		}
		pre.Header.Set("Origin", p.origin)
		pre.Header.Set("Access-Control-Request-Method", r.Method)
		pre.Header.Set("Access-Control-Request-Headers", strings.Join(ask, ","))
		resp, err := browser.Do(pre)
		if err != nil {
			return nil, err
		}
		resp.Body.Close()
		if resp.StatusCode/100 != 2 || !p.mayRead(resp.Header) {
			return nil, errPreflight
		}
		if methods := listed(resp.Header, "Access-Control-Allow-Methods"); !simple && !slices.Contains(methods, r.Method) {
			return nil, fmt.Errorf("%w: method %s", errPreflight, r.Method)
		}
		headers := listed(resp.Header, "Access-Control-Allow-Headers")
		for _, name := range ask {
			if !slices.ContainsFunc(headers, func(h string) bool { return strings.EqualFold(h, name) }) {
				return nil, fmt.Errorf("%w: header %s", errPreflight, name)
			}
		}
	}
	r.Header.Set("Origin", p.origin)
	if p.cookies {
		r.AddCookie(&http.Cookie{Name: "session", Value: "good"})
	}
	resp, err := browser.Do(r)
	if err != nil {
		return nil, err
	}
	if !p.mayRead(resp.Header) {
		resp.Body.Close()
		return nil, errUnreadable
	}
	// the page sees only these, and those that every answer shows
	shown := append(listed(resp.Header, "Access-Control-Expose-Headers"),
		"cache-control", "content-language", "content-length", "content-type", "expires", "last-modified", "pragma")
	for name := range resp.Header {
		if !slices.ContainsFunc(shown, func(s string) bool { return strings.EqualFold(s, name) }) {
			resp.Header.Del(name)
		}
	}
	return resp, nil
}

// originStore remembers the origin that the last upload was opened for.
type originStore struct {
	*loom.DirBlobStore
	origin atomic.Value
}

func (s *originStore) CreateUpload(ctx context.Context, init loom.UploadInit) (*loom.UploadSession, error) {
	s.origin.Store(init.Origin)
	return s.DirBlobStore.CreateUpload(ctx, init)
}

// TestCORSOnEverySurface: one cors.New around the mux lets a browser app of a
// named origin use each surface with the headers that it needs there, and read
// why it was refused without a token. A page of any other origin reads nothing
// but what Loom gives everybody.
func TestCORSOnEverySurface(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The server begins without its handler, since the store needs its address.
	mux := http.NewServeMux()
	h, err := cors.New(cors.Config{Origins: []string{"https://app.example.com"}}, mux)
	if err != nil {
		t.Fatal(err)
	}
	withCookies, err := cors.New(cors.Config{Origins: []string{"https://app.example.com"}, Credentials: true}, mux)
	if err != nil {
		t.Fatal(err)
	}
	srv, cookieSrv := httptest.NewServer(h), httptest.NewServer(withCookies)
	t.Cleanup(srv.Close)
	t.Cleanup(cookieSrv.Close)

	store := &originStore{DirBlobStore: loom.NewDirBlobStore(t.TempDir(), srv.URL+"/blobs")}
	cli, err := loom.New(loom.Config{DB: testDB(t, ctx), Registry: orders.NewRegistry(), Blobs: store})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	order := uuid.New()
	placeOrder(t, ctx, cli, order, uuid.New(), 100)

	log, err := cli.QueryLog(ctx, loom.LogQuery{Limit: 1, Ascending: true})
	if err != nil || len(log) != 1 || log[0].Type != "OrderPlaced" {
		t.Fatalf("the log begins with %+v, %v", log, err)
	}
	first := strconv.FormatInt(log[0].GlobalSeq, 10)

	auth := func(r *http.Request) (loomgql.Access, error) {
		session, _ := r.Cookie("session")
		if r.Header.Get("Authorization") != "Bearer good" && (session == nil || session.Value != "good") {
			return loomgql.Access{}, errors.New("not signed in")
		}
		return loomgql.Access{All: true, Mutate: true}, nil
	}
	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{cli}, Auth: auth, Issuer: "https://id.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	mux.Handle("/", gateway)
	mux.Handle("/api/", http.StripPrefix("/api", loomgql.Protect(auth, cli.HTTPHandler())))
	mux.Handle("/files", loomgql.Protect(auth, loomgql.Files(cli)))
	mux.Handle("/blobs/", http.StripPrefix("/blobs", store))

	app, other := page{origin: "https://app.example.com"}, page{origin: "https://other.example.com"}
	request := func(method, url, body string, header ...string) *http.Request {
		r, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(header); i += 2 {
			r.Header.Set(header[i], header[i+1])
		}
		return r
	}
	const stream = "text/event-stream"
	// what the page gets: the status, the headers it may read, and the body, of
	// a stream the name and the data of the first event
	get := func(t *testing.T, p page, r *http.Request) (int, http.Header, string) {
		t.Helper()
		resp, err := p.fetch(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.Header.Get("Content-Type") == stream {
			event, data := readSSE(t, bufio.NewScanner(resp.Body))
			return resp.StatusCode, resp.Header, event + " " + data
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, resp.Header, string(body)
	}

	// Each way that a page opens an upload gives the store its origin. The one
	// by REST is sent in two parts, the first of which says how far it got.
	signedIn := []string{"Authorization", "Bearer good", "Content-Type", "application/json"}
	code, _, body := get(t, app, request("POST", srv.URL+"/graphql", `{"query":"mutation($in: CreateContractUploadInput!) { createContractUpload(input: $in) { url } }",`+
		`"variables":{"in":{"namespace":"default","id":"`+order.String()+`","name":"other.txt","contentType":"text/plain","size":8}}}`, signedIn...))
	if code != 200 || !strings.Contains(body, srv.URL+"/blobs/") || store.origin.Load() != app.origin {
		t.Fatalf("an upload by GraphQL: status %d, for origin %v: %s", code, store.origin.Load(), body)
	}
	store.origin.Store("")
	code, _, body = get(t, app, request("POST", srv.URL+"/api/uploads",
		`{"upload":"Contract","namespace":"default","id":"`+order.String()+`","name":"contract.txt","content_type":"text/plain","size":8}`, signedIn...))
	var file loom.Upload
	if err := json.Unmarshal([]byte(body), &file); err != nil || code != 201 || store.origin.Load() != app.origin {
		t.Fatalf("an upload by REST: status %d, for origin %v, %v: %s", code, store.origin.Load(), err, body)
	}
	code, head, _ := get(t, app, request("PUT", file.URL, "sign", "Content-Range", "bytes 0-3/8"))
	if code != 308 || head.Get("Range") != "bytes=0-3" {
		t.Fatalf("first part: status %d, Range %q", code, head.Get("Range"))
	}
	if code, _, _ = get(t, app, request("PUT", file.URL, "here", "Content-Range", "bytes 4-7/8")); code != 200 {
		t.Fatalf("second part: status %d", code)
	}

	subscription := `subscription { orderChanged(namespace: "default", id: "` + order.String() + `") { totalCents } }`
	graphql := func(query string) string { return fmt.Sprintf(`{"query":%q}`, query) }
	aggregate := "/api/aggregates/Order/" + order.String()
	for _, c := range []struct {
		name, method, path, body string
		header                   []string
		code                     int
		answer                   string            // is in the body, or in the first event
		shown                    map[string]string // what the page reads of the headers
	}{
		{"query", "POST", "/graphql", graphql("{ __typename }"),
			[]string{"Idempotency-Key", "one"}, 200, `"__typename":"Query"`, nil},
		{"subscription", "POST", "/graphql", graphql(subscription), []string{"Accept", stream}, 200, `next {"data":{"orderChanged":{"totalCents":100}}}`, nil},
		{"MCP", "POST", "/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"place order"},"_meta":{` +
			`"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"page","version":"1"}}}}`,
			[]string{"Accept", "application/json, " + stream, "Mcp-Protocol-Version", "2026-07-28", "Mcp-Method", "tools/call", "Mcp-Name", "search"}, 200, `placeOrder`, nil},
		{"REST", "GET", aggregate + "?namespace=default", "", []string{"X-Correlation-Id", uuid.NewString()}, 200, `"total_cents":100`, nil},
		{"REST stream", "GET", aggregate + "/stream?namespace=default", "", []string{"Accept", stream}, 200, `"total_cents":100`, nil},
		{"log from the first event on", "GET", "/api/events/stream", "", []string{"Accept", stream, "Last-Event-ID", "0"}, 200, `OrderPlaced {`, nil},
		{"log after the first event", "GET", "/api/events/stream", "", []string{"Accept", stream, "Last-Event-ID", first}, 200, "other.txt", nil},
		{"wrong method", "DELETE", "/mcp", "", nil, 405, "", map[string]string{"Allow": "POST"}},
		{"part of a file", "GET", "/files?key=" + file.File.Key, "", []string{"Range", "bytes=4-7"}, 206, "here",
			map[string]string{"Content-Range": "bytes 4-7/8", "Accept-Ranges": "bytes", "Content-Disposition": `attachment; filename="contract.txt"`}},
		{"file with a condition", "GET", "/files?key=" + file.File.Key, "", []string{"Range", "bytes=4-7", "If-Range", `"old"`}, 200, "signhere", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			send := func(extra ...string) *http.Request {
				return request(c.method, srv.URL+c.path, c.body, slices.Concat(c.header, []string{"Content-Type", "application/json"}, extra)...)
			}
			code, head, body := get(t, app, send("Authorization", "Bearer good"))
			if slices.Contains(c.header, stream) != (head.Get("Content-Type") == stream) {
				t.Errorf("the answer is %s", head.Get("Content-Type"))
			}
			if code != c.code || !strings.Contains(body, c.answer) || strings.Contains(body, `"isError":true`) ||
				c.name == "REST stream" && !strings.HasPrefix(body, "change ") {
				t.Errorf("status %d, want %d with %s in: %s", code, c.code, c.answer, body)
			}
			for name, want := range c.shown {
				if got := head.Get(name); got != want {
					t.Errorf("the page reads %s as %q, want %q", name, got, want)
				}
			}
			if code, head, _ = get(t, app, send()); code != 401 {
				t.Errorf("without a token: status %d, want 401", code)
			}
			if c.name == "MCP" && !strings.Contains(head.Get("WWW-Authenticate"), "resource_metadata") {
				t.Errorf("the page does not read where to sign in, only %v", head)
			}
			for _, p := range []page{other, {origin: "null"}} {
				if _, err := p.fetch(send("Authorization", "Bearer good")); !errors.Is(err, errPreflight) {
					t.Errorf("a page of %s: %v, want %v", p.origin, err, errPreflight)
				}
			}
		})
	}

	// A page may send a simple request without asking. It does not read the answer.
	simple := func(url string) *http.Request { return request("GET", url+"/graphql?query=%7B__typename%7D", "") }
	t.Run("cookies", func(t *testing.T) {
		withCookie := page{origin: app.origin, cookies: true}
		if code, _, body := get(t, withCookie, simple(cookieSrv.URL)); code != 200 || !strings.Contains(body, "Query") {
			t.Errorf("status %d: %s", code, body)
		}
		if code, _, _ := get(t, withCookie, request("POST", cookieSrv.URL+"/graphql", graphql("{ __typename }"), "Content-Type", "application/json")); code != 200 {
			t.Errorf("with a preflight: status %d", code)
		}
		for name, c := range map[string]struct {
			p   page
			url string
		}{
			"another origin with cookies":         {page{other.origin, true}, cookieSrv.URL},
			"another origin":                      {other, srv.URL},
			"null":                                {page{origin: "null"}, srv.URL},
			"cookies where the service allows no": {withCookie, srv.URL},
		} {
			if _, err := c.p.fetch(simple(c.url)); !errors.Is(err, errUnreadable) {
				t.Errorf("%s: %v, want %v", name, err, errUnreadable)
			}
		}
	})

	// These two are for everybody, so a page calls them without cookies.
	t.Run("public", func(t *testing.T) {
		for path, want := range map[string]string{
			"/.well-known/oauth-protected-resource/mcp": "https://id.example.com", "/blobs/o/" + file.File.Key: "signhere"} {
			for _, p := range []page{app, other} {
				if code, _, body := get(t, p, request("GET", cookieSrv.URL+path, "")); code != 200 || !strings.Contains(body, want) {
					t.Errorf("%s for %s: status %d: %s", path, p.origin, code, body)
				}
				p.cookies = true
				if _, err := p.fetch(request("GET", cookieSrv.URL+path, "")); !errors.Is(err, errUnreadable) {
					t.Errorf("%s for %s with cookies: %v, want %v", path, p.origin, err, errUnreadable)
				}
			}
		}
	})
}
