package loom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/go-apis/loom/internal/postgres"
)

// The waits between the tries of a step: how many there are, how they grow,
// that they end with the context, and that no other error is tried again. The
// deadlocks here are made up; those of internal/e2e are PostgreSQL's.
func TestRetryDeadlockWaits(t *testing.T) {
	c := &Client{reg: &Registry{Service: "s"}, log: slog.New(slog.DiscardHandler)}
	dead := fmt.Errorf("a step: %w", &pgconn.PgError{Code: "40P01"})
	synctest.Test(t, func(t *testing.T) {
		var at []time.Time
		err := c.retryDeadlock(t.Context(), func() error { at = append(at, time.Now()); return dead })
		if !errors.Is(err, dead) || !strings.Contains(err.Error(), "after 10 tries") || len(at) != 10 {
			t.Fatalf("%d tries, then %v", len(at), err)
		}
		ceiling := 2 * migrateWaitMin
		varied := false
		for i := 1; i < len(at); i++ {
			wait := at[i].Sub(at[i-1])
			if wait < migrateWaitMin || wait > ceiling {
				t.Errorf("wait %d is %s, want %s to %s", i, wait, migrateWaitMin, ceiling)
			}
			varied = varied || wait != ceiling
			ceiling = min(2*ceiling, migrateWaitMax)
		}
		if !varied {
			t.Error("the waits have no jitter")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), migrateWaitMin/2)
		defer cancel()
		began, tries := time.Now(), 0
		err := c.retryDeadlock(ctx, func() error { tries++; return dead })
		if tries != 1 || time.Since(began) != migrateWaitMin/2 {
			t.Errorf("%d tries, ended after %s", tries, time.Since(began))
		}
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, dead) || !strings.Contains(err.Error(), "after 1 tries") {
			t.Errorf("got %v", err)
		}
	})
	other, tries := &pgconn.PgError{Code: "55P03"}, 0
	if err := c.retryDeadlock(t.Context(), func() error { tries++; return other }); err != error(other) || tries != 1 {
		t.Errorf("another error: %d tries, then %v", tries, err)
	}
}

// Every statement of the core DDL is one that migratePostgresDDL can run alone
// and repeat, and it knows what each one but CREATE TABLE adds.
func TestDDLStatementsStandAlone(t *testing.T) {
	seen := map[string]bool{}
	for _, stmt := range ddlStatements(postgres.DDL + dedupDDL + shredEpochDDL + pgArchiveDDL) {
		object := ddlObject(stmt)
		if !strings.Contains(stmt, "IF NOT EXISTS") {
			t.Errorf("not safe to repeat: %s", stmt)
		}
		if (object == "") != strings.HasPrefix(stmt, "CREATE TABLE") || object != "" && seen[object] {
			t.Errorf("adds %q: %s", object, stmt)
		}
		seen[object] = true
	}
	if !seen["loom_events.archive_state"] || !seen["loom_events_at_brin"] {
		t.Errorf("found %d objects", len(seen))
	}
}
