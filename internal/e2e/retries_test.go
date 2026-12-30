package e2e_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
	"github.com/go-apis/loom/internal/e2e/clock"
	clockgen "github.com/go-apis/loom/internal/e2e/clock/loomgen"
)

// The reactions of these tests fail or are not ready at once, and then wait for
// an hour at least, so that no test has to wait for time to pass.
var retryInHours = &loom.RetryPolicy{Max: 4, Min: 1000 * time.Hour, MaxBackoff: 1000 * time.Hour}

func startRetries(t *testing.T, ctx context.Context, store e2e.ResourceStore, reg *loom.Registry) (*loom.Client, *httptest.Server) {
	t.Helper()
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Keys: testKeys(t)})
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

// TestRetriesHideProtectedData: whatever a reaction puts in its error, no list of
// what waits returns the event's payload or the value of a @pii field.
func TestRetriesHideProtectedData(t *testing.T) {
	const tin, name, email = "123-45-6789", "Jordan Rivers", "Jordan\"R\"@example.com"
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		reg := billing.NewRegistry()
		reg.Processes = append(reg.Processes,
			&loom.ReactorDef{Name: "vetPayee", Events: []string{"PayeeRegistered"}, Retry: retryInHours,
				React: func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
					return nil, fmt.Errorf("the registry refused tin %s: %+v", evt.Data.(*billinggen.PayeeRegistered).Tin, struct{ Tin string }{evt.Data.(*billinggen.PayeeRegistered).Tin})
				}},
			&loom.ReactorDef{Name: "greet", Events: []string{"ContactRecorded"}, Retry: retryInHours,
				React: func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
					address := evt.Data.(*billinggen.ContactRecorded).Email
					return nil, loom.NotYet(fmt.Sprintf("no mailbox %s or %q or %s yet", address, address, strings.ToUpper(address)))
				}})
		cli, srv := startRetries(t, ctx, store, reg)
		// An ID that has the last digits of the tin, as a random one can.
		payee, contact := uuid.MustParse("0f6c2a7e-5b1d-4c3e-9a84-2d3c67890171"), uuid.New()
		if err := errors.Join(
			cli.Dispatch(ctx, &billinggen.RegisterPayee{CommandBase: loom.CommandBase{AggregateID: payee, Namespace: "default"}, Name: name, Tin: tin, TinLast4: "6789"}),
			cli.Dispatch(ctx, &billinggen.RecordContact{CommandBase: loom.CommandBase{AggregateID: contact, Namespace: "default"}, Email: email}),
		); err != nil {
			t.Fatal(err)
		}
		waitFor(t, ctx, "both reactions to wait", func() bool {
			page, err := cli.Retries(ctx, loom.RetryFilter{})
			return err == nil && len(page.Items) == 2
		})

		// The control: the payload is in the store, sealed.
		stored := dumpTable(t, store, "loom_timers")
		if !strings.Contains(stored, name) || !strings.Contains(stored, "pii:v1:") {
			t.Fatalf("the store holds no payload: %s", stored)
		}
		// IDs, times and addresses are not the event's, and can have the same digits by chance.
		notOfTheEvent := regexp.MustCompile(`[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}|\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(\.\d+)?|0x[0-9a-f]+`)
		safe := func(t *testing.T, what, text string) {
			t.Helper()
			text = notOfTheEvent.ReplaceAllString(text, "…")
			for _, private := range []string{tin, name, "example.com", "6789", "pii:v1:", "Rivers"} {
				if i := strings.Index(strings.ToLower(text), strings.ToLower(private)); i >= 0 {
					t.Errorf("%s shows %q: %s", what, private, text[max(0, i-60):min(len(text), i+60)])
				}
			}
		}
		check := func(t *testing.T) {
			t.Helper()
			page, err := cli.Retries(ctx, loom.RetryFilter{})
			if err != nil || len(page.Items) != 2 {
				t.Fatalf("%+v, %v", page, err)
			}
			raw, err := json.Marshal(page)
			if err != nil {
				t.Fatal(err)
			}
			safe(t, "Retries", fmt.Sprintf("%s %+v", raw, page))
			resp, err := http.Get(srv.URL + "/retries")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("HTTP %d, %v", resp.StatusCode, err)
			}
			safe(t, "GET /retries", string(body))
		}
		check(t)
		reasons := map[string]string{}
		page, err := cli.Retries(ctx, loom.RetryFilter{})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range page.Items {
			reasons[r.Process] = r.Reason
		}
		if got, want := reasons["vetPayee"], "the registry refused tin [protected]: {Tin:[protected]}"; got != want {
			t.Errorf("the rest of the error is %q, want %q", got, want)
		}
		if got, want := reasons["greet"], `no mailbox [protected] or "[protected]" or [protected] yet`; got != want {
			t.Errorf("the rest of the reason is %q, want %q", got, want)
		}

		// Nor once the key that could tell what to look for is gone.
		if err := cli.Shred(ctx, "default", payee); err != nil {
			t.Fatal(err)
		}
		check(t)

		// An older release kept the error as it was.
		old := `UPDATE loom_timers SET command = jsonb_set(command - 'not_yet', '{last_error}', '"bad tin 123-45-6789"')`
		if !store.Postgres() {
			old = `UPDATE loom_timers SET command = json_set(json_remove(command, '$.not_yet'), '$.last_error', 'bad tin 123-45-6789')`
		}
		execStore(t, store, old)
		check(t)
	})
}

// TestRetriesAPI: GET /retries is on the handler that has /dead_letters, takes
// the filters and the cursor, and the console reads it.
func TestRetriesAPI(t *testing.T) {
	clock.Looks.Store(0)
	clock.HotFor.Store(1000)
	t.Cleanup(func() { clock.HotFor.Store(0); clock.Looks.Store(0) })
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		reg := clock.NewRegistry()
		for _, p := range reg.Processes {
			if p.Name == "coolAnvil" {
				p.Retry = retryInHours
			}
		}
		cli, srv := startRetries(t, ctx, store, reg)
		get := func(query string) (status int, page loom.RetryPage, body string) {
			t.Helper()
			resp, err := http.Get(srv.URL + "/retries" + query)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			raw, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode == http.StatusOK {
				if err := json.Unmarshal(raw, &page); err != nil {
					t.Fatal(err)
				}
			}
			if got := resp.Header.Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control %q", got)
			}
			return resp.StatusCode, page, string(raw)
		}
		if status, _, body := get(""); status != http.StatusOK || strings.TrimSpace(body) != `{"items":[]}` {
			t.Fatalf("with none: HTTP %d %s", status, body)
		}

		ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
		for i, id := range ids {
			ns := []string{"forge", "forge", "smithy"}[i]
			if err := cli.Dispatch(ctx, &clockgen.StrikeAnvil{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: id}}); err != nil {
				t.Fatal(err)
			}
		}
		waitFor(t, ctx, "three reactions to wait", func() bool { _, page, _ := get(""); return len(page.Items) == 3 })

		one := url.Values{"namespace": {"forge"}, "process": {"coolAnvil"}, "aggregate": {"Anvil"}, "id": {ids[0].String()}}
		_, page, body := get("?" + one.Encode())
		if len(page.Items) != 1 {
			t.Fatalf("one instance: %s", body)
		}
		r := page.Items[0]
		if r.Process != "coolAnvil" || r.Event != "AnvilStruck" || r.Position == 0 || r.Aggregate != "Anvil" || r.ID != ids[0] || r.Namespace != "forge" ||
			r.Attempts != 0 || r.MaxAttempts != 4 || !r.NotYet || r.Reason != "the anvil is still hot" || r.Running || r.NextAt == nil || time.Until(*r.NextAt) < 0 {
			t.Errorf("listed as %s", body)
		}
		for query, want := range map[string]int{"?namespace=forge": 2, "?process=impatient": 0, "?aggregate=Bell": 0, "?id=" + uuid.NewString(): 0} {
			if _, page, body := get(query); len(page.Items) != want {
				t.Errorf("%s: %s, want %d", query, body, want)
			}
		}
		_, first, _ := get("?limit=2")
		_, second, _ := get("?limit=2&after=" + url.QueryEscape(first.Next))
		if len(first.Items) != 2 || first.Next == "" || len(second.Items) != 1 || second.Next != "" ||
			second.Items[0].ID == first.Items[0].ID || second.Items[0].ID == first.Items[1].ID {
			t.Errorf("pages: %+v and %+v", first, second)
		}
		for _, query := range []string{"?limit=0", "?limit=1001", "?limit=x", "?id=x", "?after=x"} {
			if status, _, body := get(query); status != http.StatusBadRequest {
				t.Errorf("%s: HTTP %d %s", query, status, body)
			}
		}

		// Access: what is in front of the handler decides for both lists alike,
		// and the gateway passes neither on.
		guarded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "operator" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			cli.HTTPHandler().ServeHTTP(w, r)
		})
		for _, path := range []string{"/dead_letters", "/retries"} {
			ask := func(h http.Handler, method, path, who string) int {
				req := httptest.NewRequestWithContext(ctx, method, path, nil)
				req.Header.Set("Authorization", who)
				res := httptest.NewRecorder()
				h.ServeHTTP(res, req)
				return res.Code
			}
			if a, b := ask(guarded, "GET", path, ""), ask(guarded, "GET", path, "operator"); a != http.StatusForbidden || b != http.StatusOK {
				t.Errorf("%s: HTTP %d for anybody and %d for an operator", path, a, b)
			}
			if got := ask(cli.HTTPHandler(), "POST", path, ""); got != http.StatusMethodNotAllowed {
				t.Errorf("POST %s: HTTP %d", path, got)
			}
			if got := ask(loomgql.Streams(cli), "GET", "/"+cli.Registry().Service+path, ""); got != http.StatusNotFound {
				t.Errorf("%s through the gateway: HTTP %d", path, got)
			}
		}
		resp, err := http.Get(srv.URL + "/console")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if html, err := io.ReadAll(resp.Body); err != nil || !strings.Contains(string(html), `id="retries"`) || !strings.Contains(string(html), `get("retries?"`) {
			t.Errorf("the console does not show them, %v", err)
		}
	})
}

func execStore(t *testing.T, store e2e.ResourceStore, statement string) {
	t.Helper()
	if store.Postgres() {
		if _, err := store.DB.Exec(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
		return
	}
	db, err := sql.Open("sqlite", "file:"+store.SQLitePath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(t.Context(), statement); err != nil {
		t.Fatal(err)
	}
}
