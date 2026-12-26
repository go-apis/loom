//go:build v0223

package main

import (
	"context"
	"database/sql"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
)

const build = "v0.223.0"

func shaped(a *loom.AggregateDef) *loom.AggregateDef { return a }

func upgrade(context.Context, *sql.DB, *pgxpool.Pool) { panic("not in v0.223.0") }

func snapshots(*sql.DB) {}

// stop has no Close to wait with.
func stop(cancel func(), _ *loom.Client) {
	cancel()
	time.Sleep(time.Second)
}
