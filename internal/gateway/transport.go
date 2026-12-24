package gateway

import "context"

type mcpKey struct{}

// WithMCP labels gateway denials for audit. It never changes permissions.
func WithMCP(ctx context.Context) context.Context { return context.WithValue(ctx, mcpKey{}, true) }

// Transport identifies the gateway surface that initiated execution.
func Transport(ctx context.Context) string {
	if ctx.Value(mcpKey{}) == true {
		return "mcp"
	}
	return "graphql"
}
