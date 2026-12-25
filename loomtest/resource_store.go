package loomtest

import (
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
)

// TrustFreshResourceStore binds and trusts the empty resource store of a
// test's client, so that a test can start a client that holds resources. Call
// it after Client.Migrate and before Client.Start, with the client's own
// Config.ResourceInstallationID and Config.ResourceHostID.
//
// It is for tests alone, and panics outside a test binary. In a service these
// two steps are an operator's decision, made against an independent record (the
// "First binding" runbook in docs/notes/held-resources.md).
//
// The test fails at once if the store is bound already, or if a driver lists
// any instance or the store expects one. Nothing is adopted. To test a restored
// or populated store, call BindResources, ResetResourceTrust and TrustResources
// yourself.
func TrustFreshResourceStore(t testing.TB, c *loom.Client, installation uuid.UUID, host string) loom.ResourceBinding {
	if !testing.Testing() {
		panic("loomtest: TrustFreshResourceStore called outside a test: an operator binds and trusts a real store")
	}
	t.Helper()
	ctx := t.Context()
	// This changes nothing, so a store that is refused stays as it was.
	found, err := c.InspectResourceInventory(ctx)
	switch {
	case err != nil:
		t.Fatalf("loomtest: reading the resource store (is it migrated?): %v", err)
	case found.Bound:
		t.Fatalf("loomtest: the resource store is not fresh: it is bound already (trusted: %t)", found.Trusted)
	case found.Listed > 0 || len(found.Missing) > 0:
		t.Fatalf("loomtest: the resource store is not fresh: the drivers list %d instances, and %d attempts miss theirs", found.Listed, len(found.Missing))
	}
	auth := loom.ResourceAuthority{
		InstallationID: installation, HostID: host,
		Actor: "loomtest", Reason: "fresh store of a test", Evidence: t.Name(),
	}
	binding, err := c.BindResources(ctx, auth)
	if err != nil {
		t.Fatalf("loomtest: binding the resource store: %v", err)
	}
	// An instance that appeared meanwhile is unaccounted for, and refused.
	auth.Incarnation = binding.Incarnation
	if _, err := c.TrustResources(ctx, auth); err != nil {
		t.Fatalf("loomtest: trusting the resource store: %v", err)
	}
	binding, _, err = c.ResourceBinding(ctx)
	if err != nil || !binding.Trusted {
		t.Fatalf("loomtest: the resource store is not trusted: %+v, %v", binding, err)
	}
	return binding
}
