package loom

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// releaseStatements is what v0.225.1 sends for each piece of work in TestAServiceWithoutALedger: the same work, run in its own code,
// gave these numbers. The second is for SQLite where it differs.
var releaseStatements = map[string][]int{
	"migrate": {145, 79}, "migrate again": {51, 43}, "first dispatch": {4}, "dispatch": {4}, "arm a timer": {1}, "fire two timers": {11, 18},
	"hand in a batch": {2}, "work a batch": {9}, "failures of a batch": {1}, "dead letters": {1}, "the ladder": {4}, "redrive": {2}, "dismiss": {5}, "plan": {5},
	"/stats": {4}, "/events": {1}, "/dead_letters": {1}, "/timers": {2}, "/batches": {1}, "/runners": {3}, "/events/stats": {1},
	"preview a delete": {11}, "delete": {14}, "reset": {45, 42},
}

// gatedRoutes are those behind graphql.Protect that go by no account.
var gatedRoutes = []string{
	"GET /events", "GET /events/stats", "GET /stats", "GET /dedup", "GET /effects", "GET /dead_letters", "GET /dead_letters/dismissed", "GET /retries", "GET /runners",
	"GET /diagnostics", "GET /perf", "GET /retention", "GET /resources", "GET /timers", "GET /batches", "GET /batches/{batch}", "GET /batches/{batch}/failures",
	"POST /runners/none/skip", "POST /effects/resolve", "POST /dead_letters/99/redrive", "POST /dead_letters/99/dismiss", "POST /batches",
}

// TestAServiceWithoutALedger: it sends no more statements than it did with v0.225.1, also if another service of its store has a ledger, and
// also for the first request that a process gets. What graphql.Protect has asked costs what CHANGELOG.md says, and no more.
func TestAServiceWithoutALedger(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, beside := range []bool{false, true} {
			t.Run(map[bool]string{false: "alone", true: "beside a ledger"}[beside], func(t *testing.T) {
				t.Parallel()
				clock := faultschedule.NewClock(timerTestStart)
				own, ctx := store.Own(t), context.WithValue(t.Context(), workflowMigrationKey{}, true)
				cfg := timerConfig(own)
				cfg.RedriveLadder = []time.Duration{time.Second, time.Hour}
				if beside {
					other := timerConfig(own)
					other.Registry = lawRegistry("books", &ledgerlaws.Rules{})
					books := openTimerTest(t, other, clock)
					if err := books.Dispatch(ctx, &lawGive[lawCash]{Namespace: "ns", TransferID: uuid.New(), Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}); err != nil {
						t.Fatal(err)
					}
				}
				c, err := newSimulatedClient(cfg, clock)
				if err != nil {
					t.Fatal(err)
				}
				counted := &countedStorage{Storage: c.db}
				g02SetStorage(t, c, counted)
				sends := func(what string, work func() error) {
					t.Helper()
					counted.take()
					if err := work(); err != nil {
						t.Fatalf("%s: %v", what, err)
					}
					most := releaseStatements[what]
					want := most[0]
					if len(most) > 1 && !own.Postgres() {
						want = most[1]
					}
					if sent := counted.take(); len(sent) > want || len(sent) == 0 {
						t.Errorf("%s: %d statements, and v0.225.1 sends %d: %q", what, len(sent), want, sent)
					}
				}
				id := uuid.New()
				good := &timerNote{CommandBase: CommandBase{id, "ns"}, Name: "x"}
				bad := &timerNote{CommandBase: CommandBase{uuid.New(), "ns"}, Name: "x"}
				timerNotes.Store(bad.AggregateID, func(string) error { return errors.New("scripted") })
				t.Cleanup(func() { timerNotes.Delete(bad.AggregateID) })
				if beside { // the tables are there
					sends("migrate again", func() error { return c.Migrate(ctx) })
				} else {
					sends("migrate", func() error { return c.Migrate(ctx) })
				}
				sends("migrate again", func() error { return c.Migrate(ctx) })
				dispatch := func() error { return c.Dispatch(ctx, good) }
				sends("first dispatch", dispatch)
				sends("dispatch", dispatch)
				for key, cmd := range map[string]Command{"a": good, "b": bad} {
					sends("arm a timer", func() error { return c.Schedule(ctx, WithKey(At(cmd, timerTestStart.Add(-time.Second)), key)) })
				}
				r := timersOf(t, c, 1)
				sends("fire two timers", func() error {
					for r.step(); len(r.firing) > 0; {
						r.ends()
					}
					return nil
				})
				var batch uuid.UUID
				sends("hand in a batch", func() (err error) {
					batch, err = c.EnqueueBatch(ctx, "ns", []Command{good, bad})
					return err
				})
				sends("work a batch", func() error { _, err := c.batchStep(ctx); return err })
				get := func(c *Client, path string) func() error {
					return func() error {
						rec := httptest.NewRecorder()
						c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
						if rec.Code != http.StatusOK {
							return fmt.Errorf("%d %s", rec.Code, rec.Body)
						}
						return nil
					}
				}
				// first is a process that has asked its store nothing yet.
				first := func(what string, work func(one *Client) error) {
					t.Helper()
					one, err := newSimulatedClient(cfg, clock)
					if err != nil {
						t.Fatal(err)
					}
					g02SetStorage(t, one, counted)
					sends(what, func() error { return work(one) })
				}
				first("failures of a batch", func(one *Client) error {
					failed, err := one.BatchFailures(ctx, batch)
					if err == nil && len(failed) != 1 {
						return fmt.Errorf("%d items failed", len(failed))
					}
					return err
				})
				for _, path := range []string{"/stats", "/events", "/dead_letters", "/timers", "/batches", "/runners", "/events/stats"} {
					first(path, func(one *Client) error { return get(one, path)() })
				}
				sends("failures of a batch", func() error { _, err := c.BatchFailures(ctx, batch); return err })
				sends("dead letters", func() error { _, err := c.DeadLetters(ctx, 0); return err })
				clock.Jump(time.Minute)
				sends("the ladder", func() error { return c.redriveDue(ctx) })
				sends("redrive", func() error {
					if err := c.RedriveDeadLetter(ctx, 1); err == nil {
						return errors.New("a command that fails was redriven")
					}
					return nil
				})
				sends("dismiss", func() error { _, err := c.DismissDeadLetter(operator(ctx, "ada"), 1, "x"); return err })
				sends("plan", func() error { _, err := c.Plan(ctx, good, time.Hour); return err })
				for _, path := range []string{"/stats", "/events", "/dead_letters", "/timers", "/batches", "/runners", "/events/stats"} {
					sends(path, get(c, path))
				}
				for _, route := range gatedRoutes {
					method, path, _ := strings.Cut(strings.ReplaceAll(route, "{batch}", batch.String()), " ")
					fresh, err := newSimulatedClient(cfg, clock)
					if err != nil {
						t.Fatal(err)
					}
					g02SetStorage(t, fresh, counted)
					ask := func(c *Client, ctx context.Context) int {
						counted.take()
						r := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader("{}"))
						c.HTTPHandler().ServeHTTP(httptest.NewRecorder(), r)
						return len(counted.take())
					}
					nobody := WithLedgerGate(ctx, func(context.Context, LedgerAsk) error { return errors.New("no") })
					ask(c, ctx) // what each asks once for itself
					ask(fresh, ctx)
					open := ask(c, ctx)
					fresh.ledgerTables.Store(false)
					once, again := ask(fresh, nobody), ask(fresh, nobody)
					looks := 1
					if method == http.MethodPost {
						looks = 2 // before it writes, and before it commits or says why it did not (TestARefusedWriteDoesNothing has those that write)
					}
					if once != open+looks || again != open+looks {
						t.Errorf("%s: %d statements, and behind Protect %d and then %d, want %d more each time", route, open, once, again, looks)
					}
				}
				// The lists of a ledger look for one, and there is none.
				for _, path := range []string{"/ledgers/balances", "/ledgers/pending", "/ledgers/overdrawn"} {
					for _, method := range []string{http.MethodGet, http.MethodPost} {
						for who, ctx := range map[string]context.Context{"anybody": ctx, "behind Protect": WithLedgerGate(ctx, func(context.Context, LedgerAsk) error { return errors.New("no") })} {
							counted.take()
							rec := httptest.NewRecorder()
							c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, method, path, nil))
							if sent := counted.take(); rec.Code != http.StatusNotFound || len(sent) != 1 {
								t.Errorf("%s %s, %s: %d after %d statements, want 404 after one: %q", method, path, who, rec.Code, len(sent), sent)
							}
						}
					}
				}
				sends("preview a delete", func() error { _, err := c.PreviewDeleteStream(ctx, "ns", id); return err })
				sends("delete", func() error { _, err := c.DeleteStream(ctx, "ns", id); return err })
				sends("reset", func() error { _, err := c.Reset(ctx); return err }) // with the ledger of the other service
				if beside {
					for _, table := range []string{"loom_events", "loom_ledger_entries", "loom_ledger_balances", "loom_ledger_pending", "loom_batches", "loom_dedup"} {
						if n := countResource(t, c, `SELECT count(*) FROM `+table); n != 0 {
							t.Errorf("the reset left %d rows in %s", n, table)
						}
					}
				}
			})
		}
	})
}

// TestAWriteAsksTwiceForALedger: a build without a ledger, and beside it one that has one, as in a rollout. Behind graphql.Protect a
// caller who may not read the ledger can do nothing to a dead letter of it, and does not get to see it, whenever it comes.
func TestAWriteAsksTwiceForALedger(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for at := range 4 {
			t.Run(fmt.Sprintf("before statement %d", at), func(t *testing.T) { // 0: it is there already
				t.Parallel()
				own, clock := store.Own(t), faultschedule.NewClock(timerTestStart)
				older := openTimerTest(t, timerConfig(own), clock)
				comes := func() bool { // and a transfer of 5 is refused in a timer
					newer := lettersTest(t, own, clock)
					timerSchedule(t, newer, &lawPut[lawCash]{Namespace: "ns", TransferID: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}, timerTestStart.Add(-time.Second), "a")
					r := timersOf(t, newer, 1)
					for r.step(); len(r.firing) > 0; {
						r.ends()
					}
					return true
				}
				if at == 0 {
					comes()
				}
				coming := &comingStorage{Storage: older.db, at: at, came: at == 0, come: comes}
				g02SetStorage(t, older, coming)
				ctx := WithLedgerGate(operator(t.Context(), "ada"), func(context.Context, LedgerAsk) error { return errors.New("no") })
				rec := httptest.NewRecorder()
				older.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/dead_letters/1/dismiss", strings.NewReader(`{"reason":"x"}`)))
				if !coming.came || rec.Code != http.StatusForbidden || strings.Contains(rec.Body.String(), "EUR") {
					t.Errorf("the answer is %d %s (the ledger came: %v)", rec.Code, rec.Body, coming.came)
				}
				if n := countResource(t, older, `SELECT count(*) FROM loom_dead_letters`); n != 1 {
					t.Errorf("%d letters are left, want the one of the ledger", n)
				}
			})
		}
	})
}

// lentAway is an event of another service with the five fields by which a build tells a step of a ledger that it does not declare.
type lentAway struct {
	Transfer   string `json:"transfer"`
	From       string `json:"from"`
	To         string `json:"to"`
	Amount     int64  `json:"amount"`
	CountsFrom string `json:"counts_from"`
}

// lends is such an event as it comes over the bus.
func lends(aggregate, event, transfer string, id uuid.UUID, seq int64) *Envelope {
	return &Envelope{Service: "remote", Namespace: "ns", AggregateType: aggregate, AggregateID: id.String(), Version: 1, GlobalSeq: seq, Type: event, SchemaVersion: 1,
		At: timerTestStart.Format(time.RFC3339Nano), Data: fmt.Appendf(nil, `{"transfer":%q,"from":"a","to":"b%d","amount":5,"counts_from":"2026-01-01"}`, transfer, seq)}
}

// TestAnEventOfAnotherServiceIsNoStep: an event of another service is answered as it is, whatever fields it has, and a protected stream
// asks no more for it. A local one that the build does not declare cannot be told from a step, and the changelog says what is seen of it.
func TestAnEventOfAnotherServiceIsNoStep(t *testing.T) {
	const number, text = `"amount":5,`, `"amount":"5"`
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, with := range []bool{false, true} {
			t.Run(map[bool]string{false: "without a ledger", true: "with one of the same name"}[with], func(t *testing.T) {
				t.Parallel()
				own, clock, ctx := store.Own(t), faultschedule.NewClock(timerTestStart), t.Context()
				var c *Client
				if with {
					c = lettersTest(t, own, clock)
				} else {
					c = openTimerTest(t, timerConfig(own), clock)
				}
				def := &EventDef{Name: "Lent", Service: "remote", SchemaVersion: 1, New: func() any { return &lentAway{} }}
				c.reg.Events = append(c.reg.Events, def)
				const events = 3
				for seq := range int64(events) {
					if err := c.ingestProjection(ctx, def, lends("Coins", "Lent", "T", uuid.New(), seq+1)); err != nil {
						t.Fatal(err)
					}
				}
				if err := c.parkUndecoded(ctx, "process:notify", lends("Coins", "Lent", "T", uuid.New(), 9), errors.New("x"), 0); err != nil {
					t.Fatal(err)
				}
				counted := &countedStorage{Storage: c.db}
				g02SetStorage(t, c, counted)
				looks := func() (n int) {
					for _, sql := range counted.take() {
						if strings.Contains(sql, "loom_ledger_accounts") {
							n++
						}
					}
					return n
				}
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					c.HTTPHandler().ServeHTTP(w, r.WithContext(WithLedgerGate(r.Context(), func(context.Context, LedgerAsk) error { return nil })))
				}))
				t.Cleanup(srv.Close)
				for path, want := range map[string]int{"/events": events, "/dead_letters": 1} {
					rec := httptest.NewRecorder()
					c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
					if body := rec.Body.String(); strings.Count(body, number) != want || strings.Contains(body, text) {
						t.Errorf("%s: %s, want the amount as a number %d times", path, body, want)
					}
				}
				// streams reads the first events of the log from a stream, and how often it looked for a ledger.
				streams := func(n int) (lines string, asked int) {
					t.Helper()
					ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					looks()
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/events/stream?after_seq=0", nil)
					if err != nil {
						t.Fatal(err)
					}
					res, err := srv.Client().Do(req)
					if err != nil {
						t.Fatal(err)
					}
					defer res.Body.Close()
					for in := bufio.NewScanner(res.Body); n > 0; {
						if !in.Scan() {
							t.Fatalf("the stream ended %d events early, after %s: %v", n, lines, in.Err())
						}
						if strings.HasPrefix(in.Text(), "data:") {
							lines += in.Text() + "\n"
							n--
						}
					}
					return lines, looks()
				}
				lines, asked := streams(events)
				if strings.Count(lines, number) != events || strings.Contains(lines, text) {
					t.Errorf("the stream has %s, want the amounts as numbers", lines)
				}
				if with {
					return // what it asks when it begins goes by its accounts
				}
				if asked != 1 {
					t.Errorf("the stream looked for a ledger %d times, want once, when it began", asked)
				}
				execResource(t, c, `INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, schema_version, data)
					VALUES ('Lease', 'ns', 'Old', $1, 1, 'OldLent', 1, '{"transfer":"T","from":"a","to":"b","amount":5,"counts_from":"2026-01-01"}')`, uuid.New())
				if lines, asked := streams(events + 1); strings.Count(lines, number) != events || strings.Count(lines, text) != 1 || asked != 2 {
					t.Errorf("with a local event that is not declared the stream looked %d times and has %s, want twice, and that amount as text", asked, lines)
				}
			})
		}
	})
}

// TestVerifyKnowsAnothersSteps: another service has a ledger of the same name, and a build of this one that no longer declares its own folds
// the steps of that. They are in this log and are no steps of this ledger, so verify has nothing to say of them, nor do they hide a step that is lost.
func TestVerifyKnowsAnothersSteps(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, own, clock := t.Context(), store.Own(t), faultschedule.NewClock(timerTestStart)
		c := lettersTest(t, own, clock)
		mine := &lawPut[lawCoins]{Namespace: "ns", TransferID: uuid.New(), Hand: uuid.New(), Amount: 5, Note: "x"}
		if err := c.Dispatch(ctx, mine); err != nil {
			t.Fatal(err)
		}
		cfg := timerConfig(own)
		def := &EventDef{Name: "CoinsPending", Service: "remote", SchemaVersion: 1, New: func() any { return &map[string]any{} }}
		cfg.Registry.Events = append(cfg.Registry.Events, def)
		other, err := newSimulatedClient(cfg, clock)
		if err != nil {
			t.Fatal(err)
		}
		env := lends("Coins", "CoinsPending", "Put", mine.TransferID, 7)
		env.Data = fmt.Appendf(nil, `{"transfer":"Put","from":"box","to":"hand","to_id":%q,"unit":"coin","amount":5,"at":"2026-01-01T00:00:00Z","counts_from":"2026-01-01T00:00:00Z"}`, uuid.New())
		if err := other.ingestProjection(ctx, def, env); err != nil {
			t.Fatal(err)
		}
		verify := func() (found []LedgerDifference) {
			t.Helper()
			if _, err := c.VerifyLedgers(ctx, func(d LedgerDifference) error { found = append(found, d); return nil }); err != nil && len(found) == 0 {
				t.Fatal(err)
			}
			return found
		}
		if found := verify(); len(found) != 0 {
			t.Errorf("verify of a sound ledger finds %+v", found)
		}
		// the step is lost, and its entries name the place of the other's
		execResource(t, c, `DELETE FROM loom_events WHERE aggregate_type='Coins'`)
		execResource(t, c, `UPDATE loom_ledger_entries SET global_seq=(SELECT global_seq FROM loom_events WHERE aggregate_type='@remote/Coins')`)
		if found := verify(); !slices.ContainsFunc(found, func(d LedgerDifference) bool { return d.Kind == DiffersLog && strings.Contains(d.Has, "@remote/Coins") }) {
			t.Errorf("verify does not name the event that stands where the step was: %+v", found)
		}
	})
}
