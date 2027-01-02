package cors_test

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/cors"
)

const app, other = "https://app.example.com", "https://other.example.com"

// served answers 401 as a gateway does without a token, and says whether it
// was reached.
func served(reached *bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*reached = true
		w.WriteHeader(http.StatusUnauthorized)
	})
}

func ask(t *testing.T, cfg cors.Config, method string, header ...string) (got *http.Response, reached bool) {
	t.Helper()
	h, err := cors.New(cfg, served(&reached))
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(method, "/graphql", nil)
	for i := 0; i < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Result(), reached
}

// TestCORSAnswersTheOrigins: which request is answered, with what, and which
// goes on to the service.
func TestCORSAnswersTheOrigins(t *testing.T) {
	const asks = "Access-Control-Request-Method"
	two := cors.Config{Origins: []string{app, "http://localhost:5173"}}
	cookies := cors.Config{Origins: []string{app}, Credentials: true}
	every := cors.Config{Origins: []string{"*"}}
	for _, c := range []struct {
		name        string
		cfg         cors.Config
		method      string
		header      []string
		status      int
		reached     bool
		allow       string
		credentials string
		vary        string
	}{
		{"preflight", two, "OPTIONS", []string{"Origin", app, asks, "POST"}, 204, false, app, "", "Origin"},
		{"preflight of the second origin", two, "OPTIONS", []string{"Origin", "http://localhost:5173", asks, "PUT"}, 204, false, "http://localhost:5173", "", "Origin"},
		{"preflight of another origin", two, "OPTIONS", []string{"Origin", other, asks, "POST"}, 401, true, "", "", "Origin"},
		{"preflight of an origin that only begins alike", two, "OPTIONS", []string{"Origin", app + ".evil.example", asks, "POST"}, 401, true, "", "", "Origin"},
		{"preflight of no page", two, "OPTIONS", []string{"Origin", "null", asks, "POST"}, 401, true, "", "", "Origin"},
		{"preflight with cookies", cookies, "OPTIONS", []string{"Origin", app, asks, "POST"}, 204, false, app, "true", "Origin"},
		{"preflight where every origin may", every, "OPTIONS", []string{"Origin", other, asks, "POST"}, 204, false, "*", "", ""},
		{"a request where every origin may", every, "GET", []string{"Origin", other}, 401, true, "*", "", ""},
		{"a request of no page where every origin may", every, "GET", []string{"Origin", "null"}, 401, true, "*", "", ""},
		{"OPTIONS that is no preflight", two, "OPTIONS", []string{"Origin", app}, 401, true, app, "", "Origin"},
		{"OPTIONS of no browser", every, "OPTIONS", []string{asks, "POST"}, 401, true, "*", "", ""},
		{"a refusal that the app can read", two, "POST", []string{"Origin", app}, 401, true, app, "", "Origin"},
		{"with cookies", cookies, "POST", []string{"Origin", app}, 401, true, app, "true", "Origin"},
		{"another origin with cookies", cookies, "POST", []string{"Origin", other}, 401, true, "", "", "Origin"},
		{"another origin", two, "POST", []string{"Origin", other}, 401, true, "", "", "Origin"},
		{"no browser", two, "POST", nil, 401, true, "", "", "Origin"},
		{"no origins", cors.Config{}, "OPTIONS", []string{"Origin", app, asks, "POST"}, 401, true, "", "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, reached := ask(t, c.cfg, c.method, c.header...)
			if got.StatusCode != c.status || reached != c.reached {
				t.Errorf("status %d, service reached %v; want %d, %v", got.StatusCode, reached, c.status, c.reached)
			}
			for name, want := range map[string]string{
				"Access-Control-Allow-Origin":      c.allow,
				"Access-Control-Allow-Credentials": c.credentials,
				"Vary":                             c.vary,
			} {
				if v := strings.Join(got.Header.Values(name), ", "); v != want {
					t.Errorf("%s is %q, want %q", name, v, want)
				}
			}
			// what the service alone would have said, and nothing more
			if c.allow == "" {
				for name := range got.Header {
					if strings.HasPrefix(name, "Access-Control-") {
						t.Errorf("an origin that is not allowed was told %s", name)
					}
				}
			}
			if preflight := c.status == 204; preflight != (got.Header.Get("Access-Control-Allow-Methods") != "") {
				t.Errorf("the allowed methods are %q", got.Header.Get("Access-Control-Allow-Methods"))
			}
		})
	}
}

// TestCORSNamesWhatLoomUses: the methods that Loom serves, the headers that it
// reads and those that it answers with. A service's own headers stand beside
// them, and X-Actor is allowed only if the service asks for it.
func TestCORSNamesWhatLoomUses(t *testing.T) {
	says := func(method, header string, own ...string) []string {
		got, _ := ask(t, cors.Config{Origins: []string{app}, Headers: own}, method, "Origin", app, "Access-Control-Request-Method", "POST")
		list := strings.Split(got.Header.Get(header), ", ")
		if header != "Access-Control-Allow-Methods" { // the names of methods keep their case
			list = strings.Split(strings.ToLower(got.Header.Get(header)), ", ")
		}
		slices.Sort(list)
		return list
	}
	reads := strings.Fields("accept authorization content-range content-type idempotency-key if-match if-modified-since if-none-match " +
		"if-range if-unmodified-since last-event-id mcp-method mcp-name mcp-protocol-version mcp-session-id range x-correlation-id")
	answers := strings.Fields("accept-ranges allow content-disposition content-range mcp-session-id range retry-after www-authenticate")
	for name, c := range map[string]struct{ got, want []string }{
		"methods":              {says("OPTIONS", "Access-Control-Allow-Methods"), strings.Fields("DELETE GET HEAD PATCH POST PUT")},
		"what Loom reads":      {says("OPTIONS", "Access-Control-Allow-Headers"), reads},
		"and the service":      {says("OPTIONS", "Access-Control-Allow-Headers", "X-Tenant.ID", "X-Actor"), append(slices.Clone(reads), "x-actor", "x-tenant.id")},
		"what Loom answers":    {says("GET", "Access-Control-Expose-Headers"), answers},
		"nothing of a request": {says("GET", "Access-Control-Allow-Headers"), []string{""}},
	} {
		slices.Sort(c.want)
		if !slices.Equal(c.got, c.want) {
			t.Errorf("%s: %v, want %v", name, c.got, c.want)
		}
	}
}

// TestCORSRefusesWhatCannotWork: an origin that no browser sends would match
// nothing in silence, and no browser takes "*" for a request with cookies.
func TestCORSRefusesWhatCannotWork(t *testing.T) {
	next := http.NotFoundHandler()
	for _, c := range []struct {
		name string
		cfg  cors.Config
		says string
	}{
		{"a slash at the end", cors.Config{Origins: []string{app + "/"}}, `a browser sends "https://app.example.com"`},
		{"a path", cors.Config{Origins: []string{app + "/console"}}, `a browser sends "https://app.example.com"`},
		{"capitals", cors.Config{Origins: []string{"https://App.Example.com"}}, `a browser sends "https://app.example.com"`},
		{"the usual port of https", cors.Config{Origins: []string{app + ":443"}}, `a browser sends "https://app.example.com"`},
		{"the usual port of http", cors.Config{Origins: []string{"http://localhost:80"}}, `a browser sends "http://localhost"`},
		{"no port after the colon", cors.Config{Origins: []string{app + ":"}}, `a browser sends "https://app.example.com"`},
		{"a user", cors.Config{Origins: []string{"https://me@app.example.com"}}, `a browser sends "https://app.example.com"`},
		{"a host in letters that no browser sends", cors.Config{Origins: []string{"https://bücher.example"}}, "xn--"},
		{"a port with a zero before it", cors.Config{Origins: []string{app + ":08443"}}, `a browser sends "https://app.example.com:8443"`},
		{"a port that is none", cors.Config{Origins: []string{"http://localhost:99999"}}, "its port is none"},
		{"a short IPv4 address", cors.Config{Origins: []string{"http://127.1:5173"}}, "no address as a browser writes it"},
		{"a long IPv6 address", cors.Config{Origins: []string{"http://[0:0:0:0:0:0:0:1]:8080"}}, `a browser sends "http://[::1]:8080"`},
		{"an IPv4 address with a dot at the end", cors.Config{Origins: []string{"http://127.0.0.1.:5173"}}, "no address as a browser writes it"},
		{"an IPv4 address in hex", cors.Config{Origins: []string{"http://0x7f000001:5173"}}, "no address as a browser writes it"},
		{"an IPv4 address within IPv6", cors.Config{Origins: []string{"http://[::ffff:127.0.0.1]:5173"}}, `a browser sends "http://[::ffff:7f00:1]:5173"`},
		{"a file", cors.Config{Origins: []string{"file://localhost"}}, "is not one origin"},
		{"no scheme", cors.Config{Origins: []string{"app.example.com"}}, "is not one origin"},
		{"no scheme, with a port", cors.Config{Origins: []string{"localhost:5173"}}, "is not one origin"},
		{"two in one", cors.Config{Origins: []string{app + "," + other}}, "is not one origin"},
		{"a space before it", cors.Config{Origins: []string{" " + app}}, "is not one origin"},
		{"a pattern", cors.Config{Origins: []string{"https://*.example.com"}}, "is not one origin"},
		{"a name to be filled in", cors.Config{Origins: []string{"https://<host>:5173"}}, "is not one origin"},
		{"a bracket left over", cors.Config{Origins: []string{app + "]"}}, "never matches"},
		{"null", cors.Config{Origins: []string{"null"}}, "is not one origin"},
		{"an empty one", cors.Config{Origins: []string{""}}, "is not one origin"},
		{"every origin and one more", cors.Config{Origins: []string{app, "*"}}, "stands alone"},
		{"every origin with cookies", cors.Config{Origins: []string{"*"}, Credentials: true}, "name the origins"},
		{"a header that is none", cors.Config{Origins: []string{app}, Headers: []string{"X-A, X-B"}}, "not the name of a header"},
		{"every header", cors.Config{Origins: []string{app}, Headers: []string{"*"}}, "not the name of a header"},
		{"an empty header", cors.Config{Origins: []string{app}, Headers: []string{""}}, "not the name of a header"},
	} {
		if h, err := cors.New(c.cfg, next); err == nil || h != nil || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%s: handler %v, error %v; want one that says %q", c.name, h != nil, err, c.says)
		}
	}
	if _, err := cors.New(cors.Config{}, nil); err == nil {
		t.Error("New wrapped no handler")
	}
	for _, o := range []string{app, "http://localhost:5173", "http://[::1]:8080", "http://127.0.0.1:5173", "http://[::ffff:7f00:1]:5173", "http://0xcafe.example", "http://app1:3000", "https://app.example.com:8443", "capacitor://localhost", "*"} {
		if _, err := cors.New(cors.Config{Origins: []string{o}}, next); err != nil {
			t.Errorf("%s was refused: %v", o, err)
		}
	}
}
