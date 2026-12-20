package shadowcli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/shadowcli"
	"github.com/google/uuid"
)

func TestRoadmapShadowCLI(t *testing.T) {
	for _, engine := range []string{"SQLite", "Postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			reg := orders.NewRegistry()
			for _, p := range reg.Projections {
				if p.Name == "orderSummary" {
					p.ShadowFold = func(s loom.EntityState, e *loom.Event) error {
						if err := s.Fold(e.Type, e.Data); err != nil {
							return err
						}
						if s.(*loomgen.OrderSummary).TotalCents >= 100 {
							s.(*loomgen.OrderSummary).TotalCents++
						}
						return nil
					}
				}
			}
			cfg := loom.Config{Registry: reg, Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
			if engine == "SQLite" {
				cfg.SQLitePath = loomtest.SQLitePath(t)
			} else {
				cfg.DB = loomtest.Postgres(t)
			}
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err = c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for _, qty := range []int64{1, 2} {
				cmd := &loomgen.PlaceOrder{CommandBase: loom.CommandBase{Namespace: "private", AggregateID: uuid.New()}, Currency: "AUD", CustomerId: uuid.New(), Items: []loomgen.OrderItem{{Quantity: qty, PriceCents: 50}}}
				if err := c.Dispatch(ctx, cmd); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.RebuildOnline(ctx, "orderSummary", nil); err != nil {
				t.Fatal(err)
			}
			if engine == "SQLite" {
				cfg.SQLitePath = "file:" + cfg.SQLitePath + "?mode=ro"
				c, err = loom.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
			}
			var out bytes.Buffer
			args := []string{"--namespace", "private", "--projection", "orderSummary"}
			if err := shadowcli.Run(ctx, c, args, &out); err != nil {
				t.Fatal(err)
			}
			var report loom.ShadowReport
			if err := json.Unmarshal(out.Bytes(), &report); err != nil || report.Matched != 1 || report.Changed != 1 || report.Events != 2 || len(report.Samples) != 1 || report.Samples[0].First != report.Checkpoint || bytes.Contains(out.Bytes(), []byte("private")) {
				t.Fatal(out.String(), err)
			}
			for _, extra := range [][]string{{"positional"}, {"--max-events", "0"}, {"--sample-limit", "129"}, {"--projection", "missing"}} {
				out.Reset()
				if err := shadowcli.Run(ctx, c, append(args, extra...), &out); err == nil || out.Len() != 0 {
					t.Fatal(extra, err, out.String())
				}
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if err := shadowcli.Run(cancelled, c, args, &out); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}
