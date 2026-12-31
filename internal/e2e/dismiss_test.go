package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

func startDismiss(t *testing.T, ctx context.Context, store e2e.ResourceStore, reg *loom.Registry, bus loom.Bus) (*loom.Client, *httptest.Server) {
	t.Helper()
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Keys: testKeys(t), Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := cli.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	srv := httptest.NewServer(cli.HTTPHandler())
	t.Cleanup(srv.Close)
	return cli, srv
}

func lettersOf(t *testing.T, ctx context.Context, cli *loom.Client) []loom.DeadLetter {
	t.Helper()
	letters, err := cli.DeadLetters(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	return letters
}

// TestADismissedDeliveryDoesNotRunAgain: the bus delivers at least once, so a
// delivery whose dead letter was dismissed may come again. It is handled. The
// effect it left in doubt is not.
func TestADismissedDeliveryDoesNotRunAgain(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		ctx = loom.WithMeta(ctx, loom.Metadata{Actor: "ada"})
		var ran atomic.Int64
		reg := billing.NewRegistry()
		for _, p := range reg.Processes {
			if p.Name == "raiseOnOrder" {
				p.Effects = []string{"charge"}
				p.React = func(ctx context.Context, _ *loom.Event) ([]loom.Command, error) {
					ran.Add(1)
					return nil, loom.Do(ctx, "charge", func(context.Context) error { return nil })
				}
			}
		}
		bus := loom.NewMemoryBus()
		cli, _ := startDismiss(t, ctx, store, reg, bus)
		// The bus brings an event again as it was: with one ID and one time.
		order, at := uuid.NewString(), time.Now().Format(time.RFC3339Nano)
		deliver := func(seq int64, data string) {
			t.Helper()
			env := &loom.Envelope{Service: "orders", Namespace: "default", AggregateType: "Order", AggregateID: order, Version: 1,
				GlobalSeq: seq, Type: "OrderPlaced", SchemaVersion: 1, At: at, Data: json.RawMessage(data)}
			waitFor(t, ctx, "the delivery to be taken", func() bool { return bus.Publish(ctx, env) == nil })
		}

		// An instance that died after it claimed the effect left it in doubt.
		const scope = "process:raiseOnOrder/orders:41"
		execStore(t, store, `INSERT INTO loom_effects (service, scope, key, status) VALUES ('billing', '`+scope+`', 'charge', 'running')`)
		deliver(41, `{}`)
		first := lettersOf(t, ctx, cli)
		if len(first) != 1 || ran.Load() == 0 {
			t.Fatalf("parked %+v after %d runs", first, ran.Load())
		}
		// The control: a delivery that is only parked runs again.
		runs := ran.Load()
		deliver(41, `{}`)
		if ran.Load() == runs || len(lettersOf(t, ctx, cli)) != 2 {
			t.Fatal("a parked delivery did not run again")
		}

		before, err := cli.Effects(ctx, "", 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, letter := range lettersOf(t, ctx, cli) {
			for range 2 { // and the same of a repeated one
				out, err := cli.DismissDeadLetter(ctx, letter.ID, "charged by hand")
				if err != nil {
					t.Fatal(err)
				}
				if !out.Handled || len(out.EffectsInDoubt) != 1 || out.EffectsInDoubt[0] != (loom.EffectInDoubt{Scope: scope, Key: "charge"}) ||
					!strings.Contains(out.Note, "did not settle") {
					t.Errorf("answered %+v", out)
				}
			}
		}
		after, err := cli.Effects(ctx, "", 0)
		if err != nil || len(after) != 1 || fmt.Sprintf("%+v", before[0]) != fmt.Sprintf("%+v", after[0]) || after[0].Status != "running" {
			t.Errorf("the effect was %+v and is %+v, %v", before, after, err)
		}

		runs = ran.Load()
		deliver(41, `{}`)
		if n := ran.Load(); n != runs || len(lettersOf(t, ctx, cli)) != 0 {
			t.Errorf("a dismissed delivery ran %d times more; parked: %+v", n-runs, lettersOf(t, ctx, cli))
		}
		// The effect can be settled as ever, and nothing is redriven for it.
		if id, err := cli.ResolveEffectRedrive(ctx, scope, "charge", json.RawMessage(`{}`)); err != nil || id != 0 || ran.Load() != runs {
			t.Errorf("resolved: letter %d, %v", id, err)
		}
		// Others still run.
		deliver(42, `{}`)
		if ran.Load() != runs+1 {
			t.Error("another delivery did not run")
		}

		// One that cannot be decoded never runs. Dismissed, it does not park again.
		deliver(43, `{"total_cents":"many"}`)
		letters := lettersOf(t, ctx, cli)
		if len(letters) != 1 {
			t.Fatalf("parked: %+v", letters)
		}
		if out, err := cli.DismissDeadLetter(ctx, letters[0].ID, "a test order"); err != nil || !out.Handled || out.Note != "" || len(out.EffectsInDoubt) != 0 {
			t.Errorf("answered %+v, %v", out, err)
		}
		deliver(43, `{"total_cents":"many"}`)
		if letters := lettersOf(t, ctx, cli); len(letters) != 0 {
			t.Errorf("parked again: %+v", letters)
		}
	})
}

// TestDismissDeadLetterAPI: dismissing is on the handler that has redrive, with
// the same access, and the console offers it. What it keeps can be shredded.
func TestDismissDeadLetterAPI(t *testing.T) {
	const tin, name = "123-45-6789", "Jordan Rivers"
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		reader := sdkmetric.NewManualReader()
		old := otel.GetMeterProvider()
		otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
		t.Cleanup(func() { otel.SetMeterProvider(old) })
		depth := func() (n int64) {
			t.Helper()
			var all metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &all); err != nil {
				t.Fatal(err)
			}
			n = -1
			for _, scope := range all.ScopeMetrics {
				for _, m := range scope.Metrics {
					if m.Name == "loom.dead_letters.depth" {
						n = m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value
					}
				}
			}
			return n
		}

		reg := billing.NewRegistry()
		reg.Processes = append(reg.Processes, &loom.ReactorDef{Name: "vetPayee", Events: []string{"PayeeRegistered"},
			React: func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
				p := evt.Data.(*billinggen.PayeeRegistered)
				return nil, loom.Persistent(&loom.WorkflowFailure{Class: loom.FailureWork, Code: "refused", Remedy: "correct " + p.Tin, Cause: errors.New("the registry refused " + p.Tin)})
			}})
		cli, srv := startDismiss(t, ctx, store, reg, nil)
		payees := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
		letters := map[uuid.UUID]int64{}
		for i, payee := range payees {
			if err := cli.Dispatch(ctx, &billinggen.RegisterPayee{CommandBase: loom.CommandBase{AggregateID: payee, Namespace: "default"}, Name: name, Tin: tin, TinLast4: "6789"}); err != nil {
				t.Fatal(err)
			}
			waitFor(t, ctx, "the letter", func() bool { return len(lettersOf(t, ctx, cli)) == i+1 })
			letters[payee] = lettersOf(t, ctx, cli)[i].ID
		}
		if n := depth(); n != 3 {
			t.Errorf("the gauge reads %d, want 3", n)
		}

		ask := func(h http.Handler, method, path, body string, headers ...string) (int, string) {
			t.Helper()
			req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
			for i := 0; i < len(headers); i += 2 {
				req.Header.Set(headers[i], headers[i+1])
			}
			res := httptest.NewRecorder()
			h.ServeHTTP(res, req)
			return res.Code, res.Body.String()
		}
		api := cli.HTTPHandler()
		path := func(i int, verb string) string { return fmt.Sprintf("/dead_letters/%d/%s", letters[payees[i]], verb) }

		// Access: what is in front of the handler decides, as for a redrive, and
		// the gateway passes neither on.
		guarded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "operator" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			api.ServeHTTP(w, r)
		})
		for _, verb := range []string{"redrive", "dismiss"} {
			if code, _ := ask(guarded, "POST", path(0, verb), `{"reason":"x"}`, "X-Actor", "mallory"); code != http.StatusForbidden {
				t.Errorf("%s for anybody: HTTP %d", verb, code)
			}
			if code, _ := ask(loomgql.Streams(cli), "POST", "/billing"+path(0, verb), `{"reason":"x"}`, "X-Actor", "mallory"); code != http.StatusNotFound && code != http.StatusMethodNotAllowed {
				t.Errorf("%s through the gateway: HTTP %d", verb, code)
			}
			if code, _ := ask(api, "GET", path(0, verb), ""); code != http.StatusMethodNotAllowed {
				t.Errorf("GET %s: HTTP %d", verb, code)
			}
		}
		if code, _ := ask(guarded, "GET", "/dead_letters/dismissed", ""); code != http.StatusForbidden {
			t.Errorf("the records for anybody: HTTP %d", code)
		}
		if code, _ := ask(loomgql.Streams(cli), "GET", "/billing/dead_letters/dismissed", ""); code != http.StatusNotFound {
			t.Errorf("the records through the gateway: HTTP %d", code)
		}

		for _, bad := range []struct {
			path, body, actor string
			code              int
			says              string
		}{
			{path(0, "dismiss"), `{"reason":" "}`, "ada", 400, "say why"},
			{path(0, "dismiss"), ``, "ada", 400, "say why"},
			{path(0, "dismiss"), `{`, "ada", 400, ""},
			{path(0, "dismiss"), `{"reason":"x"}`, "", 400, `"missing":"actor"`},
			{"/dead_letters/x/dismiss", `{"reason":"x"}`, "ada", 400, "bad id"},
			{"/dead_letters/99999/dismiss", `{"reason":"x"}`, "ada", 404, "no dead letter"},
		} {
			if code, body := ask(api, "POST", bad.path, bad.body, "X-Actor", bad.actor); code != bad.code || !strings.Contains(body, bad.says) {
				t.Errorf("%s %s by %q: HTTP %d %s", bad.path, bad.body, bad.actor, code, body)
			}
		}
		execStore(t, store, fmt.Sprintf(`UPDATE loom_dead_letters SET redriving_until='2999-01-01 00:00:00+00' WHERE id=%d`, letters[payees[0]]))
		if store.Postgres() { // SQLite keeps a time as a number
			for _, verb := range []string{"redrive", "dismiss"} {
				if code, body := ask(api, "POST", path(0, verb), `{"reason":"x"}`, "X-Actor", "ada"); code != http.StatusConflict {
					t.Errorf("%s beside a redrive: HTTP %d %s", verb, code, body)
				}
			}
		}
		execStore(t, store, `UPDATE loom_dead_letters SET redriving_until=NULL`)
		if n := len(lettersOf(t, ctx, cli)); n != 3 {
			t.Fatalf("%d letters are left after refusals", n)
		}

		// The third one is shredded before it is dismissed, and the first after.
		if err := cli.Shred(ctx, "default", payees[2]); err != nil {
			t.Fatal(err)
		}
		for i := range payees {
			code, body := ask(guarded, "POST", path(i, "dismiss"), `{"reason":"registered by hand"}`, "X-Actor", "ada", "Authorization", "operator")
			var out loom.Dismissal
			if err := json.Unmarshal([]byte(body), &out); err != nil || code != http.StatusOK || out.ID != letters[payees[i]] ||
				out.DismissedBy != "ada" || out.Reason != "registered by hand" || out.AlreadyDismissed {
				t.Fatalf("HTTP %d %s, %v", code, body, err)
			}
			want, refused := "the registry refused [protected]", "refused"
			if i == 2 { // the values cannot be read any more, so all texts of the reaction are withheld
				want, refused = "withheld", "withheld: the @pii fields could not be read to keep them out of it"
			}
			if !strings.Contains(out.Error, want) || out.Failure == nil || out.Failure.Code != refused {
				t.Errorf("letter %d is kept with %q, %+v", i, out.Error, out.Failure)
			}
		}
		if code, body := ask(api, "POST", path(0, "dismiss"), `{"reason":"y"}`, "X-Actor", "bob"); code != http.StatusOK || !strings.Contains(body, `"already_dismissed":true`) || !strings.Contains(body, `"dismissed_by":"ada"`) {
			t.Errorf("again: HTTP %d %s", code, body)
		}
		if code, body := ask(api, "POST", path(0, "redrive"), ""); code != http.StatusConflict {
			t.Errorf("redriving a dismissed one: HTTP %d %s", code, body)
		}
		if n := depth(); n != 0 {
			t.Errorf("the gauge reads %d after them, want 0", n)
		}
		if code, body := ask(api, "GET", "/dead_letters", ""); code != http.StatusOK || strings.TrimSpace(body) != `{"items":[]}` {
			t.Errorf("open: HTTP %d %s", code, body)
		}
		if _, body := ask(api, "GET", "/stats", ""); !strings.Contains(body, `"dead_letters":0`) {
			t.Errorf("stats: %s", body)
		}

		var page loom.DismissedPage
		_, body := ask(api, "GET", "/dead_letters/dismissed?limit=2", "")
		if err := json.Unmarshal([]byte(body), &page); err != nil || len(page.Items) != 2 || page.Next == "" {
			t.Fatalf("%s, %v", body, err)
		}
		_, body = ask(api, "GET", "/dead_letters/dismissed?limit=2&after="+url.QueryEscape(page.Next), "")
		page = loom.DismissedPage{}
		if err := json.Unmarshal([]byte(body), &page); err != nil || len(page.Items) != 1 || page.Next != "" || page.Items[0].ID != letters[payees[0]] {
			t.Fatalf("%s, %v", body, err)
		}
		for _, query := range []string{"?limit=0", "?limit=1001", "?limit=x", "?after=x"} {
			if code, body := ask(api, "GET", "/dead_letters/dismissed"+query, ""); code != http.StatusBadRequest {
				t.Errorf("%s: HTTP %d %s", query, code, body)
			}
		}

		// Letters that hold a value as it is, as one does whose key could not be
		// had when it was parked, and one whose event could not be read.
		cast := "CAST('%s' AS blob)"
		if store.Postgres() {
			cast = "'%s'"
		}
		for i, bad := range []struct{ runner, envelope, says string }{
			{"timer", fmt.Sprintf(`{"timer_key":"k","command_type":"RegisterPayee","command":{"namespace":"default","aggregate_id":"%s","tin":"%s"}}`, payees[1], tin), "bad [protected]"},
			{"process:vetPayee", fmt.Sprintf(`{"type":"PayeeRegistered","service":"billing","namespace":"default","aggregate_id":"%s","data":{"tin":"%s"}}`, payees[1], tin), "bad [protected]"},
			{"process:vetPayee", fmt.Sprintf(`{"type":"PayeeRegistered","service":"billing","namespace":"default","aggregate_id":"%s","data":{"tin":"%s"}}`, payees[2], tin), "bad [protected]"},
			{"process:vetPayee", `{"type":"PayeeRegistered","service":"billing","data":null}`, "withheld"},
		} {
			execStore(t, store, fmt.Sprintf(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('billing', '%s', `+cast+`, 'bad %s', 1)`, bad.runner, bad.envelope, tin))
			out, err := cli.DismissDeadLetter(loom.WithMeta(ctx, loom.Metadata{Actor: "ada"}), lettersOf(t, ctx, cli)[0].ID, "x")
			if err != nil {
				t.Fatal(err)
			}
			// Sealed under the key there is; never under a new one after a shred.
			if !strings.Contains(out.Error, bad.says) || strings.Contains(string(out.Envelope), tin) || strings.Contains(string(out.Envelope), "pii:v1:") != (i < 2) {
				t.Errorf("letter %d is kept as %s, %s", i, out.Error, out.Envelope)
			}
		}

		// At rest: every value is sealed under the stream's own key, which a
		// shred deletes, and none is in the texts.
		stored := dumpTable(t, store, "loom_dismissed_letters")
		if !strings.Contains(stored, "pii:v1:") || strings.Contains(stored, tin) {
			t.Fatalf("the records hold: %s", stored)
		}
		if err := cli.Shred(ctx, "default", payees[0]); err != nil {
			t.Fatal(err)
		}
		if keys := dumpTable(t, store, "loom_keys"); strings.Contains(keys, payees[0].String()) || strings.Contains(keys, payees[2].String()) || !strings.Contains(keys, payees[1].String()) {
			t.Errorf("the keys left: %s", keys)
		}

		resp, err := http.Get(srv.URL + "/console")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		html, err := io.ReadAll(resp.Body)
		for _, part := range []string{`id="dismissed"`, `get("dead_letters/dismissed?"`, `onclick="dismissLetter(`, `/dismiss"`} {
			if err != nil || !strings.Contains(string(html), part) {
				t.Errorf("the console lacks %s, %v", part, err)
			}
		}
	})
}
