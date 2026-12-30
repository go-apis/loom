package mcp

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"

	sdkauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/oauthex"
)

// SignIn tells an MCP client how to sign in to this server: where the
// server is, and which authorization servers issue the tokens it takes
// (OAuth 2.0 Protected Resource Metadata, RFC 9728 — what the MCP
// authorization spec has a client read after a 401).
//
// It only points. loom issues no token and runs no sign-in: the
// authorization server does, and the gateway's Auth hook is still what
// reads the bearer and decides who it is — including that the token was
// issued for this Resource and not for some other server.
type SignIn struct {
	// Resource is this MCP endpoint's public URL, exactly as a client
	// is given it: https://api.example.com/mcp.
	Resource string
	// AuthorizationServers are the issuers whose tokens the gateway's
	// Auth hook accepts: https://auth.example.com.
	AuthorizationServers []string
	// Scopes are the scopes a client should ask for, if the
	// authorization server uses them.
	Scopes []string
	// DocumentURL is the sign-in document's public URL, when it is not
	// where RFC 9728 places it on Resource's origin (MetadataPath) —
	// behind a proxy that serves only the paths under a prefix:
	// https://api.example.com/platform/.well-known/oauth-protected-resource/mcp.
	DocumentURL string
}

// MetadataPath is where the sign-in document is served: DocumentURL's
// path or, without one, /.well-known/oauth-protected-resource followed by
// Resource's own path, on the same origin, as RFC 9728 places it.
func (s SignIn) MetadataPath() (string, error) {
	u, err := s.resource()
	if err != nil {
		return "", err
	}
	if s.DocumentURL != "" {
		doc, err := s.document()
		if err != nil {
			return "", err
		}
		return doc.Path, nil
	}
	return "/.well-known/oauth-protected-resource" + strings.TrimSuffix(u.Path, "/"), nil
}

// MetadataURL is DocumentURL or, without one, MetadataPath on Resource's
// origin: what a 401 names.
func (s SignIn) MetadataURL() (string, error) {
	u, err := s.resource()
	if err != nil {
		return "", err
	}
	path, err := s.MetadataPath()
	if err != nil {
		return "", err
	}
	if s.DocumentURL != "" {
		return s.DocumentURL, nil
	}
	return u.Scheme + "://" + u.Host + path, nil
}

// document is DocumentURL, which a client is given as it is written and
// which must have a path to serve the document at.
func (s SignIn) document() (*url.URL, error) {
	u, err := url.Parse(s.DocumentURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || strings.Trim(u.Path, "/") == "" ||
		s.DocumentURL != u.Scheme+"://"+u.Host+u.Path {
		return nil, fmt.Errorf("mcp: SignIn.DocumentURL %q is not an absolute http or https URL with a plain path and nothing after it", s.DocumentURL)
	}
	return u, nil
}

func (s SignIn) resource() (*url.URL, error) {
	u, err := url.Parse(s.Resource)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("mcp: SignIn.Resource %q is not an absolute URL", s.Resource)
	}
	if len(s.AuthorizationServers) == 0 {
		return nil, fmt.Errorf("mcp: SignIn names no authorization server")
	}
	return u, nil
}

// Metadata serves the sign-in document. Mount it at MetadataPath on
// the origin that serves the MCP endpoint (Mount does both).
func (s SignIn) Metadata() (http.Handler, error) {
	if _, err := s.resource(); err != nil {
		return nil, err
	}
	return sdkauth.ProtectedResourceMetadataHandler(&oauthex.ProtectedResourceMetadata{
		Resource:               s.Resource,
		AuthorizationServers:   s.AuthorizationServers,
		ScopesSupported:        s.Scopes,
		BearerMethodsSupported: []string{"header"},
	}), nil
}

// Challenge is the WWW-Authenticate a request with no usable token is
// answered with: where to read how to sign in.
func (s SignIn) Challenge() (string, error) {
	meta, err := s.MetadataURL()
	if err != nil {
		return "", err
	}
	c := fmt.Sprintf(`Bearer resource_metadata=%q`, meta)
	if len(s.Scopes) > 0 {
		c += fmt.Sprintf(`, scope=%q`, strings.Join(s.Scopes, " "))
	}
	return c, nil
}

// Mount serves the gateway's MCP endpoint at path on mux and, when cfg
// has a SignIn, its sign-in document at SignIn.MetadataPath.
// path must be the path of cfg.SignIn.Resource.
func Mount(mux *http.ServeMux, path string, cfg Config) error {
	h, err := New(cfg)
	if err != nil {
		return err
	}
	if cfg.SignIn != nil {
		u, err := cfg.SignIn.resource()
		if err != nil {
			return err
		}
		if strings.TrimSuffix(u.Path, "/") != strings.TrimSuffix(path, "/") {
			return fmt.Errorf("mcp: mounted at %q, but SignIn.Resource is %q: a client would be told to sign in for another address", path, cfg.SignIn.Resource)
		}
		meta, err := cfg.SignIn.Metadata()
		if err != nil {
			return err
		}
		at, err := cfg.SignIn.MetadataPath()
		if err != nil {
			return err
		}
		if at == path {
			return fmt.Errorf("mcp: SignIn.DocumentURL %q is where the MCP endpoint itself is", cfg.SignIn.DocumentURL)
		}
		mux.Handle(at, meta)
	}
	mux.Handle(path, h)
	return nil
}
