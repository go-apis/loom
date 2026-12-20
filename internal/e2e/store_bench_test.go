package e2e_test

import (
	"fmt"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/solo"
	sologen "github.com/go-apis/loom/internal/e2e/solo/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

// BenchmarkStore runs identical commands and reads against both real stores.
// No background workers. Seed fixed-length histories outside the timed loops;
// dispatch uses a fresh stream every time, not an ever-growing history.
func BenchmarkStore(b *testing.B) {
	for _, store := range []string{"sqlite", "postgres"} {
		b.Run(store, func(b *testing.B) {
			cfg := loom.Config{Registry: solo.NewRegistry(), Generation: -1}
			if store == "sqlite" {
				cfg.SQLitePath = loomtest.SQLitePath(b)
			} else {
				cfg.DB = loomtest.Postgres(b)
			}
			cli, err := loom.New(cfg)
			if err != nil {
				b.Fatal(err)
			}
			ctx := b.Context()
			if err := cli.Migrate(ctx); err != nil {
				b.Fatal(err)
			}
			for _, n := range []int{1, 25, 100} {
				base := loom.CommandBase{Namespace: "bench", AggregateID: uuid.New()}
				for range n {
					if err := cli.Dispatch(ctx, &sologen.CheckLamp{CommandBase: base}); err != nil {
						b.Fatal(err)
					}
				}
				b.Run(fmt.Sprintf("load/events=%d", n), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						state, version, err := cli.Load(ctx, "Lamp", base.Namespace, base.AggregateID)
						if err != nil || version != n || state.(*sologen.Lamp).Checks != int64(n) {
							b.Fatalf("state=%v v=%d err=%v", state, version, err)
						}
					}
				})
				b.Run(fmt.Sprintf("log/events=%d", n), func(b *testing.B) {
					q := loom.LogQuery{Namespace: base.Namespace, AggregateID: base.AggregateID.String(), Limit: n, Ascending: true}
					b.ReportAllocs()
					for b.Loop() {
						rows, err := cli.QueryLog(ctx, q)
						if err != nil || len(rows) != n || rows[n-1].Version != n {
							b.Fatalf("log: %d events, %v", len(rows), err)
						}
					}
				})
			}
			b.Run("dispatch", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					cmd := &sologen.CheckLamp{CommandBase: loom.CommandBase{Namespace: "fresh", AggregateID: uuid.New()}}
					if err := cli.Dispatch(ctx, cmd); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
