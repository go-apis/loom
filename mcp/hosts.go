package mcp

import (
	"fmt"
	"net/url"
	"strings"
)

// trustedHosts are the names Config.TrustedHosts lists, in lower case,
// each with the ports it is trusted on; "" is every port.
type trustedHosts map[string]map[string]bool

func newTrustedHosts(list []string) (trustedHosts, error) {
	hosts := trustedHosts{}
	for _, entry := range list {
		name, port, ok := splitAuthority(entry)
		if !ok || strings.HasSuffix(entry, ":") || strings.ContainsAny(entry, "*,") {
			return nil, fmt.Errorf("mcp: trusted host %q is not a host or host:port, such as api.example.com", entry)
		}
		if hosts[name] == nil {
			hosts[name] = map[string]bool{}
		}
		hosts[name][port] = true
	}
	return hosts, nil
}

// trusts reports whether the list has authority, a request's Host.
func (t trustedHosts) trusts(authority string) bool {
	name, port, ok := splitAuthority(authority)
	return ok && (t[name][""] || t[name][port])
}

// splitAuthority reads host or host:port, and nothing more than that: a
// scheme, a path or a user is not ok.
func splitAuthority(s string) (name, port string, ok bool) {
	u, err := url.Parse("//" + s)
	if err != nil || u.Host != s || u.Hostname() == "" {
		return "", "", false
	}
	return strings.ToLower(u.Hostname()), u.Port(), true
}
