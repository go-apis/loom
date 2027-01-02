// Package cors lets browser apps of other origins call a service: its
// GraphQL gateway, subscriptions, MCP server, files and REST API alike.
// It wraps whatever serves them, outside the authentication:
//
//	h, err := cors.New(cors.Config{Origins: []string{"https://app.example.com"}}, mux)
//
// An app served from the service's own origin needs none of this.
package cors

import (
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

// Config says which browser apps may call the service.
type Config struct {
	// Origins are the apps' origins as the browser sends them, such as
	// https://app.example.com, http://localhost:5173 or the
	// capacitor://localhost of an app in a shell. "*", alone, is every origin. Without any, New changes nothing.
	Origins []string
	// Credentials lets the apps' requests carry cookies. Leave it off
	// when callers show a bearer token, which the app adds itself. It is
	// refused together with "*".
	Credentials bool
	// Headers are request headers of the service's own that the apps may
	// send, beside those that Loom reads from a browser app.
	Headers []string
}

const methods = "GET, HEAD, POST, PUT, PATCH, DELETE"

// requestHeaders are what Loom's surfaces read from a browser app. X-Actor is
// not among them: it says who did something, in the caller's own words.
const requestHeaders = "Accept, Authorization, Content-Type, Idempotency-Key, X-Correlation-Id, " +
	"Last-Event-ID, Range, Content-Range, " +
	"If-Range, If-Match, If-None-Match, If-Modified-Since, If-Unmodified-Since, " +
	"Mcp-Session-Id, Mcp-Protocol-Version, Mcp-Method, Mcp-Name"

// responseHeaders are what an app may read of an answer, beside the few that
// a browser always shows.
const responseHeaders = "Accept-Ranges, Allow, Content-Disposition, Content-Range, Mcp-Session-Id, Range, Retry-After, WWW-Authenticate"

// New lets browser apps of the origins in cfg call next, and adds nothing for
// any other. Serve the handler it returns. It refuses "*" with Credentials, and the usual
// mistakes in an origin, such as a path or a slash at its end, so check the error
// where the service starts.
//
// Put it outside the authentication: before most requests a browser asks
// whether it may send them (the preflight), and that question carries no token.
// For the origins in cfg the handler answers it and next never sees it. An
// answer that refuses the caller needs the headers too, or the app cannot read
// it.
func New(cfg Config, next http.Handler) (http.Handler, error) {
	if next == nil {
		return nil, errors.New("cors: no handler to wrap")
	}
	allowed := make(map[string]bool, len(cfg.Origins))
	for _, o := range cfg.Origins {
		if err := checkOrigin(o); err != nil {
			return nil, err
		}
		allowed[o] = true
	}
	every := allowed["*"]
	switch {
	case every && len(allowed) > 1:
		return nil, errors.New(`cors: "*" is every origin, so it stands alone`)
	case every && cfg.Credentials:
		return nil, errors.New(`cors: "*" with Credentials does not work in a browser: name the origins`)
	}
	accepted := requestHeaders
	for _, h := range cfg.Headers {
		if !isHeaderName(h) {
			return nil, fmt.Errorf("cors: %q is not the name of a header", h)
		}
		accepted += ", " + h
	}
	if len(allowed) == 0 {
		return next, nil
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		origin := r.Header.Get("Origin")
		if every {
			h.Set("Access-Control-Allow-Origin", "*")
		} else {
			// A cache must not give one origin the answer to another.
			h.Add("Vary", "Origin")
			if !allowed[origin] {
				next.ServeHTTP(w, r)
				return
			}
			h.Set("Access-Control-Allow-Origin", origin)
			if cfg.Credentials {
				h.Set("Access-Control-Allow-Credentials", "true")
			}
		}
		if r.Method == http.MethodOptions && origin != "" && r.Header.Get("Access-Control-Request-Method") != "" {
			h.Set("Access-Control-Allow-Methods", methods)
			h.Set("Access-Control-Allow-Headers", accepted)
			h.Set("Access-Control-Max-Age", "600")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		h.Set("Access-Control-Expose-Headers", responseHeaders)
		next.ServeHTTP(w, r)
	}), nil
}

// checkOrigin refuses what no browser sends as an Origin, since it would
// match nothing and nobody would know why.
func checkOrigin(o string) error {
	if o == "*" {
		return nil
	}
	u, err := url.Parse(o)
	if err != nil || u.Scheme == "" || u.Scheme == "file" || u.Hostname() == "" || strings.ContainsAny(o, "*, <>") {
		return fmt.Errorf(`cors: origin %q is not one origin such as https://app.example.com, nor "*"`, o)
	}
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if strings.ContainsAny(host, "[]") {
		return fmt.Errorf("cors: origin %q never matches: no host has a bracket in it", o)
	}
	for _, c := range host {
		if c > 0x7e {
			return fmt.Errorf("cors: origin %q never matches: a browser sends the host in its xn-- form", o)
		}
	}
	ip, err := netip.ParseAddr(host)
	switch {
	case err == nil && ip.Is4In6(): // netip writes the end of it as an IPv4 address
		b := ip.As16()
		host = fmt.Sprintf("::ffff:%x:%x", uint16(b[12])<<8|uint16(b[13]), uint16(b[14])<<8|uint16(b[15]))
	case err == nil:
		host = ip.String()
	case strings.Contains(host, ":"), endsInNumber(host):
		return fmt.Errorf("cors: origin %q never matches: its host is no address as a browser writes it", o)
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n > 65535 {
			return fmt.Errorf("cors: origin %q never matches: its port is none", o)
		}
		if usual := u.Scheme == "https" && n == 443 || u.Scheme == "http" && n == 80; !usual {
			host += ":" + strconv.Itoa(n)
		}
	}
	if sent := u.Scheme + "://" + host; o != sent {
		return fmt.Errorf("cors: origin %q never matches: a browser sends %q", o, sent)
	}
	return nil
}

// endsInNumber reports whether a browser takes a host for an IPv4 address, as
// 127.1, 0x7f000001 and 127.0.0.1. with a dot at the end are (URL standard, "ends
// in a number").
func endsInNumber(host string) bool {
	host = strings.TrimSuffix(host, ".")
	last := host[strings.LastIndex(host, ".")+1:]
	if hex, ok := strings.CutPrefix(last, "0x"); ok {
		return strings.Trim(hex, "0123456789abcdef") == ""
	}
	return last != "" && strings.Trim(last, "0123456789") == ""
}

// isHeaderName reports whether s is a token (RFC 9110, 5.6.2), and not the "*"
// that stands for every header.
func isHeaderName(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') && !strings.ContainsRune("!#$%&'*+-.^_`|~", c) {
			return false
		}
	}
	return s != "" && s != "*"
}
