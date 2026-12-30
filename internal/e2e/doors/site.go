package doors

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/doors/loomgen"
)

// Site implements loomgen.SiteHandlers. Yours to edit — loom generate never
// rewrites this file.
type Site struct{}

func (h *Site) OpenSite(ctx context.Context, state *loomgen.Site, cmd *loomgen.OpenSite) (loom.Events, error) {
	return loom.Events{&loomgen.SiteOpened{Slug: cmd.Slug, Keeper: cmd.Keeper, Title: cmd.Title}}, nil
}

func (h *Site) RenameSite(ctx context.Context, state *loomgen.Site, cmd *loomgen.RenameSite) (loom.Events, error) {
	return loom.Events{&loomgen.SiteRenamed{Title: cmd.Title}}, nil
}
