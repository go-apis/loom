package main

import (
	"context"
	"io"

	"github.com/go-apis/loom/migratecli"
)

func runMigrations(ctx context.Context, args []string, out io.Writer) error {
	return migratecli.Run(ctx, nil, args, out)
}
