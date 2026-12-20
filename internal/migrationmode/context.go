// Package migrationmode carries the deployment command's no-cleanup policy
// through a single Client.Migrate call. The context is never stored on the
// client, so concurrent callers and scheduled maintenance keep their own policy.
package migrationmode

import (
	"context"
	"errors"
)

// ErrRollupReplacement identifies a rebuild that preserve mode cannot perform.
var ErrRollupReplacement = errors.New("rollup needs replacement; run Client.Migrate")

type preserveKey struct{}

// PreserveExisting disables index removal and immediate series expiry.
func PreserveExisting(ctx context.Context) context.Context {
	return context.WithValue(ctx, preserveKey{}, true)
}

func PreservingExisting(ctx context.Context) bool {
	return ctx.Value(preserveKey{}) == true
}
