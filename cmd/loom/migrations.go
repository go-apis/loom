package main

import (
	"context"
	"io"

	"github.com/go-apis/loom/cli/migrate"
)

func runMigrations(ctx context.Context, args []string, out io.Writer) error {
	return migrate.Run(ctx, nil, args, out)
}
