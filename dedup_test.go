package loom

import (
	"fmt"
	"testing"
)

func TestDedupCompaction(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(fmt.Sprint("postgres=", pg), func(t *testing.T) {
			ctx := t.Context()
			c := featureClient(t, pg, &Registry{Service: "consumer"})
			tx, err := c.db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			for i := -1; i <= 620; i++ {
				if i == 28 {
					continue
				}
				if err := c.markProcessedOn(ctx, tx, "run", fmt.Sprintf("source:%d", i)); err != nil {
					t.Fatal(err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			for _, want := range []int64{599, 0} {
				if n, err := c.CompactDedup(ctx, "run", "source", 600); err != nil || n != want {
					t.Fatalf("moved %d want %d: %v", n, want, err)
				}
			}
			stats, err := c.DedupStats(ctx)
			if err != nil || stats.Receipts != 22 || stats.Blocks != 10 || stats.Oldest == nil {
				t.Fatalf("%+v: %v", stats, err)
			}
			for i := -1; i <= 621; i++ {
				got, err := c.alreadyProcessed(ctx, "run", fmt.Sprintf("source:%d", i))
				if err != nil || got != (i != 28 && i <= 620) {
					t.Fatalf("%d: %v %v", i, got, err)
				}
			}
			for _, p := range [][2]string{{"run", "other:1"}, {"other", "source:1"}} {
				if done, err := c.alreadyProcessed(ctx, p[0], p[1]); done || err != nil {
					t.Fatal(done, err)
				}
			}
			if err := c.markProcessed(ctx, "run", "source:28"); err != nil {
				t.Fatal(err)
			}
			if n, err := c.CompactDedup(ctx, "run", "source", 600); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			for _, key := range []string{"source:28", "source:1"} {
				if ok, err := c.alreadyProcessed(ctx, "run", key); !ok || err != nil {
					t.Fatal(ok, err)
				}
			}
		})
	}
}
