package replayverifycli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/replayverifycli"
	"github.com/google/uuid"
)

func TestRoadmapReplayCLI(t *testing.T) {
	for _, engine := range []string{"SQLite", "Postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			reg := orders.NewRegistry()
			for _, a := range reg.Aggregates {
				if a.Name == "Order" {
					a.VerifyReplay = true
					a.SnapshotEvery = 1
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
			var private []string
			for range 2 {
				id, customer := uuid.New(), uuid.New()
				private = append(private, id.String(), customer.String())
				cmd := &loomgen.PlaceOrder{CommandBase: loom.CommandBase{Namespace: "private-namespace", AggregateID: id}, Currency: "AUD", CustomerId: customer, Items: []loomgen.OrderItem{{Quantity: 1, PriceCents: 50}}}
				if err := c.Dispatch(ctx, cmd); err != nil {
					t.Fatal(err)
				}
			}
			if engine == "SQLite" {
				cfg.SQLitePath = "file:" + cfg.SQLitePath + "?mode=ro"
				c, err = loom.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"--namespace", "private-namespace", "--aggregate", "Order", "--limit", "1"}
			var out bytes.Buffer
			run := func(flags []string) loom.ReplaySample {
				t.Helper()
				out.Reset()
				if err := replayverifycli.Run(ctx, c, flags, &out); err != nil {
					t.Fatal(err)
				}
				var page loom.ReplaySample
				if err := json.Unmarshal(out.Bytes(), &page); err != nil || len(page.Streams) != 1 || page.Streams[0].Status != loom.ReplayVerified {
					t.Fatal(page, err)
				}
				for _, s := range append(private, "private-namespace", "AUD") {
					if bytes.Contains(out.Bytes(), []byte(s)) {
						t.Fatal("private output")
					}
				}
				return page
			}
			p := run(args)
			if p.Next.Through == 0 {
				t.Fatal(p)
			}
			q := run(append(args, "--after", strconv.FormatInt(p.Next.After, 10), "--through", strconv.FormatInt(p.Next.Through, 10)))
			if q.Next != (loom.ReplayCursor{}) || q.Streams[0].First <= p.Streams[0].First {
				t.Fatal(q)
			}
			for _, extra := range [][]string{{"--aggregate", "Parcel"}, {"--interval", "-1s"}, {"--max-events", "0"}, {"positional"}} {
				if err := replayverifycli.Run(ctx, c, append(args, extra...), &out); err == nil {
					t.Fatal(extra)
				}
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if err := replayverifycli.Run(cancelled, c, append(args, "--interval", "1m"), &out); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}
