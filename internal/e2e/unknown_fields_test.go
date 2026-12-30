package e2e_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/billing"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// A command body over REST holds only what the command's generated type
// declares, at any depth: another property is a 400 that names its path, and
// the command is not dispatched.
func TestProductGapG30(t *testing.T) {
	stores := []string{"postgres", "sqlite"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = stores[1:]
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) { g30UnknownFields(t, store) })
	}
}

func g30UnknownFields(t *testing.T, store string) {
	ctx := t.Context()
	cfg := loom.Config{Bus: loom.NewMemoryBus(), Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
	if store == "sqlite" {
		cfg.SQLitePath = loomtest.SQLitePath(t)
	} else {
		cfg.DB = testDB(t, ctx)
	}
	cli, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	handled := 0
	orders.LastPlaceOrder = func(*ordersgen.PlaceOrder) { handled++ }
	defer func() { orders.LastPlaceOrder = nil }()

	post := func(path, body string) (int, string) {
		t.Helper()
		w := httptest.NewRecorder()
		cli.HTTPHandler().ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body)))
		var out struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s: %v in %s", path, err, w.Body)
		}
		return w.Code, out.Error
	}
	// order is a valid PlaceOrder with extra JSON put in at three depths
	order := func(top, item, window string) string {
		return fmt.Sprintf(`{"aggregate_id": %q, "namespace": "default", "customer_id": %q, "currency": "USD", "priority": "rush",
			"items": [{"sku": "a", "quantity": 1, "price_cents": 5}, {"sku": "b", "quantity": 1, "price_cents": 5%s}],
			"fulfilment": {"gifts": null, "windows": [{"starts_at": "2030-01-02T03:04:05Z"%s}]}%s}`,
			uuid.New(), uuid.New(), item, window, top)
	}
	nothing := func(what string) {
		t.Helper()
		events, err := cli.QueryLog(ctx, loom.LogQuery{})
		if err != nil {
			t.Fatal(err)
		}
		if handled != 0 || len(events) != 0 {
			t.Fatalf("%s: handled %d commands and logged %d events, want none", what, handled, len(events))
		}
	}

	for _, tc := range []struct {
		name, body string
		paths      []string
	}{
		{"top level", order(`, "coupon": "X1"`, "", ""), []string{`"coupon"`}},
		{"null value", order(`, "coupon": null`, "", ""), []string{`"coupon"`}},
		{"in a list", order("", `, "colour": "red"`, ""), []string{`"items[1].colour"`}},
		{"in an optional object", order("", "", `, "ends_at": {"sku": 1}`), []string{`"fulfilment.windows[0].ends_at"`}},
		{"every one is named", order(`, "coupon": [1]`, `, "colour": "red"`, ""), []string{`"items[1].colour"`, `"coupon"`}},
		{"in a value a later duplicate replaces", order(`, "items": []`, `, "colour": "red"`, ""), []string{`"items[1].colour"`}},
		// the aggregate's state has it, the command does not
		{"a state field", order(`, "total_cents": 1`, "", ""), []string{`"total_cents"`}},
	} {
		code, msg := post("/commands/PlaceOrder", tc.body)
		if code != http.StatusBadRequest {
			t.Errorf("%s: got %d %q, want 400", tc.name, code, msg)
		}
		for _, p := range tc.paths {
			if !strings.Contains(msg, p) {
				t.Errorf("%s: %q does not name %s", tc.name, msg, p)
			}
		}
		nothing(tc.name)

		// a batch holds its commands to the same shape, and none is stored
		good := order("", "", "")
		code, msg = post("/batches", fmt.Sprintf(`{"namespace": "default", "commands": [{"command": "PlaceOrder", "body": %s}, {"command": "PlaceOrder", "body": %s}]}`, good, tc.body))
		if code != http.StatusBadRequest || !strings.Contains(msg, "item 1") || !strings.Contains(msg, tc.paths[0]) {
			t.Errorf("%s in a batch: got %d %q, want 400 naming item 1 and %s", tc.name, code, msg, tc.paths[0])
		}
	}
	w := httptest.NewRecorder()
	cli.HTTPHandler().ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/batches", nil))
	var batches struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &batches); err != nil || w.Code != http.StatusOK {
		t.Fatalf("batches: %d %v", w.Code, err)
	}
	if len(batches.Items) != 0 {
		t.Errorf("refused batches were stored: %s", w.Body)
	}

	// without the extra property the same command is accepted
	if code, msg := post("/commands/PlaceOrder", order("", "", "")); code != http.StatusAccepted {
		t.Fatalf("valid command: got %d %q", code, msg)
	}
	events, err := cli.QueryLog(ctx, loom.LogQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if handled != 1 || !slices.ContainsFunc(events, func(e loom.LogEntry) bool { return e.Type == "OrderPlaced" }) {
		t.Fatalf("valid command: handled %d, events %v", handled, events)
	}
	if code, msg := post("/batches", fmt.Sprintf(`{"namespace": "default", "commands": [{"command": "PlaceOrder", "body": %s}]}`, order("", "", ""))); code != http.StatusAccepted {
		t.Fatalf("valid batch: got %d %q", code, msg)
	}

	// a record's commands are held to theirs
	cfg.Registry, cfg.Keys = billing.NewRegistry(), testKeys(t)
	if cli, err = loom.New(cfg); err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	entry := `{"aggregate_id": %q, "namespace": "default", "customer_id": %q, "amount_cents": 5, "currency": "USD"%s}`
	code, msg := post("/commands/PostLedgerEntry", fmt.Sprintf(entry, uuid.New(), uuid.New(), `, "memo": "x"`))
	if code != http.StatusBadRequest || !strings.Contains(msg, `"memo"`) {
		t.Errorf("record command: got %d %q, want 400 naming memo", code, msg)
	}
	if events, err = cli.QueryLog(ctx, loom.LogQuery{Types: []string{"LedgerEntryPosted"}}); err != nil || len(events) != 0 {
		t.Errorf("record command: logged %v (%v), want nothing", events, err)
	}
	if code, msg := post("/commands/PostLedgerEntry", fmt.Sprintf(entry, uuid.New(), uuid.New(), "")); code != http.StatusAccepted {
		t.Errorf("valid record command: got %d %q", code, msg)
	}
}
