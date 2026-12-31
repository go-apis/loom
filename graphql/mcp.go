package graphql

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/go-apis/loom/mcp"
)

// The gateway serves its MCP server itself. A request whose path ends
// in /mcp reaches the generated MCP server (package mcp: search,
// describe, dispatch, get, list, and MCPOptions.Operations), each call
// run as one operation of this gateway under the caller's Auth, Policy,
// @role and @allow gates; a request under
// /.well-known/oauth-protected-resource, or at the path of
// MCPOptions.MetadataURL, reads the sign-in document naming
// Config.Issuer and Config.Issuers (RFC 9728). Every other path is
// GraphQL, as before. Mount the gateway at the root (or a prefix) for
// /mcp to reach it: mux.Handle("/", gateway).

// MCPPath is where the gateway serves its MCP server.
const MCPPath = "/mcp"

const wellKnownResource = "/.well-known/oauth-protected-resource"

// MCPOptions shapes the MCP server the gateway serves at /mcp.
type MCPOptions struct {
	// Off opts out: the gateway serves no MCP server, and /mcp and the
	// sign-in document answer 404.
	Off bool
	// Name and Version are what the server tells a client it is. Name
	// defaults to the first composed service's name.
	Name    string
	Version string
	// Resource is the endpoint's public URL, when it is not the
	// request's own origin and path — behind a proxy that rewrites
	// either: https://api.example.com/mcp.
	Resource string
	// MetadataURL is the sign-in document's public URL, when it is not at
	// the well-known path of Resource's origin — behind a proxy that
	// gives the service only the paths under a prefix:
	// https://api.example.com/platform/.well-known/oauth-protected-resource/mcp.
	// A 401 of MCP or GraphQL names it, and the gateway answers the
	// document at its path. A proxy that takes the prefix off must leave a
	// path under /.well-known/oauth-protected-resource. It needs Resource,
	// which cannot be told from the request there, and an issuer.
	MetadataURL string
	// Operations are commands and reads that get a tool of their own,
	// beside the generic five: "placeOrder". Such a tool takes the
	// operation's arguments under a schema of their own, runs as dispatch,
	// get or list would run it, and is listed only to a caller that could
	// run it (see mcp.Config.Operations).
	Operations []string
	// Scopes are the scopes a client should ask an issuer for, if it
	// uses them.
	Scopes []string
	// TrustedHosts are the public names a proxy on this machine may pass
	// on as the request's Host: "api.example.com" on any port, or
	// "api.example.com:8443" on that port alone. Over loopback any other
	// Host but a loopback one is answered 403, as every one is without
	// this list (see mcp.Config.TrustedHosts).
	TrustedHosts []string
}

type agents struct {
	mcp     http.Handler
	issuers []string
	opts    MCPOptions
	// metadata is the path of MCPOptions.MetadataURL
	metadata string
}

func (h *handler) mountMCP(cfg Config) error {
	for _, issuer := range append([]string{cfg.Issuer}, cfg.Issuers...) {
		if issuer != "" && !slices.Contains(h.issuers, issuer) {
			h.issuers = append(h.issuers, issuer)
		}
	}
	if cfg.MCP.Off {
		return nil
	}
	a := &agents{opts: cfg.MCP, issuers: h.issuers}
	if cfg.MCP.MetadataURL != "" {
		if err := a.placeMetadata(); err != nil {
			return err
		}
	}
	name := cfg.MCP.Name
	if name == "" {
		name = cfg.Services[0].Registry().Service
	}
	srv, err := mcp.New(mcp.Config{Gateway: h, Name: name, Version: cfg.MCP.Version, Unauthenticated: a.refuse,
		TrustedHosts: cfg.MCP.TrustedHosts, Operations: cfg.MCP.Operations})
	if err != nil {
		return err
	}
	a.mcp = srv
	h.agents = a
	return nil
}

// placeMetadata takes the sign-in document's path from
// MCPOptions.MetadataURL.
func (a *agents) placeMetadata() error {
	if a.opts.Resource == "" {
		return fmt.Errorf("graphql: MCPOptions.MetadataURL needs MCPOptions.Resource: the endpoint's own public URL")
	}
	in := a.signIn(nil, "")
	path, err := in.MetadataPath()
	if err != nil {
		return fmt.Errorf("graphql: MCPOptions.MetadataURL: %w", err)
	}
	// Resource parsed, or MetadataPath would have failed
	resource, _ := url.Parse(a.opts.Resource)
	if path == resource.Path || (strings.HasSuffix(path, MCPPath) && !strings.Contains(path, wellKnownResource)) {
		return fmt.Errorf("graphql: MCPOptions.MetadataURL %q is where the MCP endpoint itself is", a.opts.MetadataURL)
	}
	a.metadata = path
	return nil
}

// serveMCP answers the MCP endpoint and its sign-in document, and
// reports whether r was one of them.
func (h *handler) serveMCP(w http.ResponseWriter, r *http.Request) bool {
	path := r.URL.Path
	switch {
	case strings.Contains(path, wellKnownResource), h.agents != nil && h.agents.metadata != "" && path == h.agents.metadata:
		if h.agents == nil || len(h.agents.issuers) == 0 {
			http.NotFound(w, r)
			return true
		}
		_, at, _ := strings.Cut(path, wellKnownResource)
		if at == "" {
			at = MCPPath
		}
		meta, err := h.agents.signIn(r, at).Metadata()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return true
		}
		meta.ServeHTTP(w, r)
		return true
	case strings.HasSuffix(path, MCPPath):
		if h.agents == nil {
			http.NotFound(w, r)
			return true
		}
		h.agents.mcp.ServeHTTP(w, r)
		return true
	}
	return false
}

// signIn is the sign-in document for the MCP endpoint at path on r's
// origin, or at MCPOptions.Resource.
func (a *agents) signIn(r *http.Request, path string) mcp.SignIn {
	resource := a.opts.Resource
	if resource == "" {
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		if p := r.Header.Get("X-Forwarded-Proto"); p != "" {
			scheme, _, _ = strings.Cut(p, ",")
		}
		resource = strings.TrimSpace(scheme) + "://" + r.Host + path
	}
	return mcp.SignIn{Resource: resource, AuthorizationServers: a.issuers, Scopes: a.opts.Scopes, DocumentURL: a.opts.MetadataURL}
}

// refuse answers an MCP request the gateway's Auth refused: 401, and
// with an issuer, a challenge naming the sign-in document.
func (a *agents) refuse(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", a.challenge(r, r.URL.Path))
	http.Error(w, `{"error":"unauthenticated"}`, http.StatusUnauthorized)
}

// challenge is the WWW-Authenticate of a 401 to r, for the MCP endpoint
// at path.
func (a *agents) challenge(r *http.Request, path string) string {
	if len(a.issuers) > 0 {
		if c, err := a.signIn(r, path).Challenge(); err == nil {
			return c
		}
	}
	return "Bearer"
}

// challenge puts on a GraphQL 401 the challenge the MCP endpoint beside r's
// path answers with: /mcp for /graphql, /platform/mcp for
// /platform/graphql. Without an issuer there is none, as Auth may not read
// a bearer at all; with MCP off there is no sign-in document to name.
func (h *handler) challenge(w http.ResponseWriter, r *http.Request) {
	if len(h.issuers) == 0 {
		return
	}
	challenge := "Bearer"
	if h.agents != nil {
		prefix := r.URL.Path[:strings.LastIndex(r.URL.Path, "/")+1]
		challenge = h.agents.challenge(r, strings.TrimSuffix(prefix, "/")+MCPPath)
	}
	w.Header().Set("WWW-Authenticate", challenge)
}
