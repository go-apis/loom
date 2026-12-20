package timetravelcli_test

import (
	"bytes"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/timetravelcli"
	"github.com/google/uuid"
)

func TestRoadmapTimeCLI(t *testing.T) {
	for _, engine := range []string{"SQLite", "Postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
			if engine == "SQLite" {
				cfg.SQLitePath = loomtest.SQLitePath(t)
			} else {
				cfg.DB = loomtest.Postgres(t)
			}
			client, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			base := loom.CommandBase{Namespace: "west", AggregateID: uuid.New()}
			cmd := &loomgen.PlaceOrder{CommandBase: base, Currency: "AUD", CustomerId: uuid.New(), Items: []loomgen.OrderItem{{Quantity: 3, PriceCents: 125}}}
			if err := client.Dispatch(ctx, cmd); err != nil {
				t.Fatal(err)
			}
			log, err := client.QueryLog(ctx, loom.LogQuery{Namespace: "west"})
			if err != nil || len(log) != 1 {
				t.Fatal(log, err)
			}
			if err := client.Dispatch(ctx, &loomgen.CancelOrder{CommandBase: base, Reason: "duplicate"}); err != nil {
				t.Fatal(err)
			}
			args := []string{"--namespace", "west", "--id", base.AggregateID.String(), "--seq", strconv.FormatInt(log[0].GlobalSeq, 10)}
			for _, selector := range [][]string{{"--aggregate", "Order"}, {"--projection", "orderSummary"}} {
				var out bytes.Buffer
				flags := append(args, selector...)
				if selector[0] == "--projection" {
					flags = append(flags, "--at", log[0].At.Format(time.RFC3339Nano))
				}
				err := timetravelcli.Run(ctx, client, flags, &out)
				var got struct {
					Sequence int64
					Version  int
					State    loomgen.OrderSummary
				}
				if err != nil || json.Unmarshal(out.Bytes(), &got) != nil || got.Sequence != log[0].GlobalSeq || got.State.Status != "placed" || got.State.TotalCents != 375 || got.State.Currency != "AUD" || got.State.Reason != "" || got.State.CustomerId != cmd.CustomerId {
					t.Fatal(out.String(), err)
				}
				if (selector[0] == "--aggregate" && got.Version != 1) || (selector[0] == "--projection" && got.Version != 0) {
					t.Fatal(got.Version)
				}
			}
			for _, bad := range [][]string{{"--aggregate", "Order", "--id", base.AggregateID.String(), "--namespace", "west"}, append(args, "--projection", "customerSpend"), append(args, "--aggregate", "Order", "--at", "yesterday")} {
				var out bytes.Buffer
				if err := timetravelcli.Run(ctx, client, bad, &out); err == nil || json.Valid(out.Bytes()) {
					t.Fatal(bad, out.String(), err)
				}
			}
		})
	}
}
