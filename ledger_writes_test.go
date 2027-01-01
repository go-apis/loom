package loom

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// comingStorage runs come before statement number at of a request, from 1. Begin and Commit count as one each. SQLite has one writer, so there
// nothing comes while a transaction is open.
type comingStorage struct {
	Storage
	pg    bool
	at, n int
	came  bool
	come  func() bool // false if a lock keeps it out, and then it comes before the next one
	looks int         // for a ledger of the service
	late  int         // those of them after a commit
	done  bool
}

func (s *comingStorage) comes(sql string, inside bool) {
	if strings.Contains(sql, "pg_notify") { // sent in the background, whenever it likes
		return
	}
	s.n++
	if strings.Contains(sql, "FROM loom_ledger_accounts WHERE service") {
		s.looks++
		if s.done {
			s.late++
		}
	}
	if s.n >= s.at && !s.came && (s.pg || !inside) {
		s.came = s.come()
	}
}

func (s *comingStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.comes(sql, false)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *comingStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.comes(sql, false)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *comingStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.comes(sql, false)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *comingStorage) Begin(ctx context.Context) (Tx, error) {
	s.comes("", false)
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &comingTx{tx, s}, nil
}

type comingTx struct {
	Tx
	s *comingStorage
}

func (tx *comingTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	tx.s.comes(sql, true)
	return tx.Tx.Query(ctx, sql, args...)
}

func (tx *comingTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	tx.s.comes(sql, true)
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func (tx *comingTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	tx.s.comes(sql, true)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *comingTx) Commit(ctx context.Context) error {
	tx.s.comes("", true)
	tx.s.done = true
	return tx.Tx.Commit(ctx)
}

// gatedWrite is a write that goes by no account. Its body may name {id}, a stream that has one event, at 1 in the log.
type gatedWrite struct {
	route, path, body string
	files             bool
	before            func(ctx context.Context, c *Client) error
	idle              bool // it changes nothing
	// sends is what v0.225.1 sends for it, with the BEGIN, COMMIT and ROLLBACK of each transaction: the same rig and the same request, run
	// in its own code, gave these numbers. The second is for SQLite where it differs.
	sends []int
}

var gatedWrites = []gatedWrite{
	{sends: []int{1}, route: "POST /effects/resolve", path: "/effects/resolve", body: `{"scope":"process:react/Lease:1","key":"pay","result":{}}`},
	{sends: []int{16}, route: "POST /effects/resolve", path: "/effects/resolve", body: `{"scope":"process:react/Lease:1","key":"pay","redrive":true}`,
		before: func(ctx context.Context, c *Client) error { // the letter of the same delivery
			events, err := c.readLogFor(ctx, c.db, 0, 1)
			if err != nil {
				return err
			}
			evt, err := c.decodeEvent(ctx, events[0])
			if err != nil {
				return err
			}
			return c.park(ctx, "process:react", evt, errors.New("in doubt"))
		}},
	{sends: []int{12}, route: "POST /dead_letters/{id}/redrive", path: "/dead_letters/1/redrive"},
	{sends: []int{7}, route: "POST /dead_letters/{id}/dismiss", path: "/dead_letters/1/dismiss", body: `{"reason":"x"}`},
	{sends: []int{5}, route: "POST /shred", path: "/shred", body: `{"namespace":"ns","id":"{id}"}`},
	{sends: []int{5}, route: "POST /shred", path: "/shred", body: `{"namespace":"ns","id":"{id}"}`, files: true},
	{sends: []int{5}, route: "POST /projections/{name}/rebuild", path: "/projections/notes/rebuild"},
	{sends: []int{25}, route: "POST /projections/{name}/rebuild", path: "/projections/notes/rebuild?online=true"},
	{sends: []int{8}, route: "POST /runners/{name}/skip", path: "/runners/notes/skip"},
	{sends: []int{2}, route: "POST /processes/{name}/replay", path: "/processes/react/replay"},
	{sends: []int{24}, route: "POST /streams/delete", path: "/streams/delete", body: `{"namespace":"ns","ids":["00000000-0000-0000-0000-000000000001","{id}"],"rebuild":true}`, files: true},
	{sends: []int{48, 45}, route: "POST /reset", path: "/reset", body: `{"confirm":"Lease"}`},
	{sends: []int{10, 8}, route: "POST /retention/{action}", path: "/retention/archive", body: `{"confirm":"Lease","aggregate":"Lease"}`},
	{sends: []int{9}, route: "POST /retention/{action}", path: "/retention/restore", body: `{"confirm":"Lease","aggregate":"Lease","namespace":"ns","id":"{id}"}`,
		before: func(ctx context.Context, c *Client) error { _, err := c.ArchiveEvents(ctx, "Lease"); return err }},
	{sends: []int{4}, route: "POST /batches", path: "/batches", body: `{"namespace":"ns","commands":[{"command":"NoteTimer","body":{"namespace":"ns","aggregate_id":"{id}","Name":"x"}}]}`},

	{sends: []int{2}, idle: true, path: "/effects/resolve", body: `{"scope":"process:react/Lease:1","key":"none","result":{}}`},
	{sends: []int{2}, idle: true, path: "/effects/resolve", body: `{"scope":"process:react/Lease:1","key":"none","redrive":true}`},
	{sends: []int{2}, idle: true, path: "/dead_letters/99/redrive"},
	{sends: []int{5}, idle: true, path: "/dead_letters/99/dismiss", body: `{"reason":"x"}`},
	{sends: []int{0}, idle: true, path: "/projections/none/rebuild"},
	{sends: []int{0}, idle: true, path: "/runners/none/skip"},
	{sends: []int{2}, idle: true, path: "/processes/react/replay", body: `{"dry_run":true}`},
	{sends: []int{13}, idle: true, path: "/streams/delete", body: `{"namespace":"ns","ids":["{id}"],"dry_run":true}`},
	{sends: []int{1}, idle: true, path: "/streams/delete", body: `{"namespace":"ns","ids":["00000000-0000-0000-0000-000000000001"]}`},
	{sends: []int{0}, idle: true, path: "/reset", body: `{"confirm":"no"}`},
	{sends: []int{0}, idle: true, path: "/retention/archive", body: `{"confirm":"no"}`},
	{sends: []int{0}, idle: true, path: "/batches", body: `{"namespace":"ns","commands":[]}`},
}

// TestARefusedWriteDoesNothing: a build without a ledger, and beside it one that brings one, before each statement of a write in turn. Behind
// graphql.Protect the write is then refused and has done nothing, or it is done and says so. It looks for a ledger twice, and never more.
func TestARefusedWriteDoesNothing(t *testing.T) {
	api, err := os.ReadFile("api.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`HandleFunc\("(POST /[^"]+)"`).FindAllStringSubmatch(string(api), -1) {
		if !new(Client).showsNoLedger(m[1]) && !slices.ContainsFunc(gatedWrites, func(w gatedWrite) bool { return w.route == m[1] }) {
			t.Errorf("%s goes by no account, and is not in gatedWrites", m[1])
		}
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for i, w := range gatedWrites {
			if w.idle {
				continue
			}
			t.Run(fmt.Sprintf("%d %s", i, strings.Trim(strings.ReplaceAll(w.path, "/", " "), " ")), func(t *testing.T) {
				t.Parallel()
				refusedWrite(t, store.Own(t), w)
			})
		}
	})
}

// gatedRig is a service without a ledger that has what w changes. react counts its reactions, and dir has its files.
func gatedRig(t *testing.T, own e2e.ResourceStore, w gatedWrite, clock *faultschedule.Clock) (c *Client, id uuid.UUID, dir string, reacted *atomic.Int64) {
	t.Helper()
	reacted, dir, id = new(atomic.Int64), t.TempDir(), uuid.New()
	var fails atomic.Bool
	cfg := timerConfig(own)
	if w.files {
		cfg.Blobs = NewDirBlobStore(dir, "")
	}
	cfg.Registry.Aggregates[0].ArchiveDays = 1
	cfg.Registry.Projections = []*ProjectionDef{{Name: "notes", Entity: "Note", Events: []string{"LeaseNoted"},
		EntityID: func(e *Event) uuid.UUID { return e.AggregateID }, NewState: func() EntityState { return &intentState{} }}}
	cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, React: func(context.Context, *Event) ([]Command, error) {
		reacted.Add(1)
		return nil, nil
	}}}
	c = openTimerTest(t, cfg, clock)
	ctx := t.Context()
	timerNotes.Store(id, func(string) error {
		if fails.Load() {
			return errors.New("scripted")
		}
		return nil
	})
	t.Cleanup(func() { timerNotes.Delete(id) })
	note := &timerNote{CommandBase: CommandBase{id, "ns"}, Name: "x"}
	if err := c.Dispatch(ctx, note); err != nil {
		t.Fatal(err)
	}
	if w.files {
		if err := cfg.Blobs.Put(ctx, UploadInit{Key: c.shredPrefix("ns", id) + "file"}, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	fails.Store(true)
	timerSchedule(t, c, note, timerTestStart.Add(-time.Second), "a")
	r := timersOf(t, c, 1)
	for r.step(); len(r.firing) > 0; {
		r.ends()
	}
	fails.Store(false)
	execResource(t, c, `INSERT INTO loom_effects (service, scope, key, status) VALUES ('Lease', 'process:react/Lease:1', 'pay', 'running')`)
	execResource(t, c, `INSERT INTO loom_checkpoints (service, runner, global_seq, failing_seq, attempts, last_error) VALUES ('Lease', 'projection:notes', 0, 1, 1, 'x')`)
	execResource(t, c, `UPDATE loom_events SET at=$1`, timerTestStart.AddDate(-20, 0, 0)) // old enough for the archive, also on the real clock
	if w.before != nil {
		if err := w.before(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	return c, id, dir, reacted
}

func refusedWrite(t *testing.T, own e2e.ResourceStore, w gatedWrite) {
	clock := faultschedule.NewClock(timerTestStart)
	books := timerConfig(own)
	books.Registry = lawRegistry("books", &ledgerlaws.Rules{})
	openTimerTest(t, books, clock) // so the tables are there, and one row makes it a ledger of the service
	c, id, dir, reacted := gatedRig(t, own, w, clock)
	ctx := t.Context()

	store := c.db
	has := func() string { // whatever a write can change
		var out strings.Builder
		fmt.Fprintf(&out, "%d reactions", reacted.Load())
		for _, sql := range []string{
			`SELECT global_seq || ' ' || archive_state FROM loom_events ORDER BY 1`, `SELECT id || ' ' || redrives || ' ' || COALESCE(redrive_claim, '') FROM loom_dead_letters ORDER BY 1`,
			`SELECT id || '' FROM loom_dismissed_letters ORDER BY 1`, `SELECT scope || ' ' || status FROM loom_effects ORDER BY 1`,
			`SELECT runner || ' ' || global_seq || ' ' || failing_seq FROM loom_checkpoints WHERE service='Lease' ORDER BY 1`, `SELECT count(*) || '' FROM loom_batches`,
			`SELECT epoch || '' FROM loom_shred_epochs`, `SELECT service || ' ' || entity_type FROM loom_entities ORDER BY 1`,
		} {
			rows, err := store.Query(ctx, sql)
			if err != nil {
				t.Fatal(sql, err)
			}
			found, err := collectRows(rows, func(r ScanRow) (s string, err error) { return s, r.Scan(&s) })
			if err != nil {
				t.Fatal(sql, err)
			}
			fmt.Fprintf(&out, "; %s: %q", strings.Fields(sql[strings.Index(sql, "FROM"):])[1], found)
		}
		_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, _ error) error {
			if !d.IsDir() {
				fmt.Fprintf(&out, "; file")
			}
			return nil
		})
		return out.String()
	}
	const comes = `UPDATE loom_ledger_accounts SET service='Lease' WHERE service='books'`
	come := func() bool {
		if own.Postgres() {
			tx, err := store.Begin(ctx)
			if err != nil {
				t.Error(err)
				return true
			}
			defer tx.Rollback(ctx)
			_, _ = tx.Exec(ctx, `SELECT set_config('lock_timeout', '20', true)`)
			_, err = tx.Exec(ctx, comes)
			return err == nil && tx.Commit(ctx) == nil
		}
		if _, err := store.Exec(ctx, comes); err != nil {
			t.Error(err)
		}
		return true
	}
	ask := func(at int, may error) (*comingStorage, int, string) {
		s := &comingStorage{Storage: store, pg: own.Postgres(), at: at, come: come}
		g02SetStorage(t, c, s)
		gated := WithLedgerGate(operator(ctx, "ada"), func(context.Context, LedgerAsk) error { return may })
		rec := httptest.NewRecorder()
		c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(gated, http.MethodPost, w.path, strings.NewReader(strings.ReplaceAll(w.body, "{id}", id.String()))))
		g02SetStorage(t, c, store)
		return s, rec.Code, rec.Body.String()
	}
	goes := func() { // as if it had never been there
		execResource(t, c, `UPDATE loom_ledger_accounts SET service='books' WHERE service='Lease'`)
		c.ledgerFound.Store(false)
	}
	before := has()
	// Who may do it all the same is told to ask again, as what they were asked for is not all that there is.
	if s, code, body := ask(2, nil); !s.came || code != http.StatusConflict || !strings.Contains(body, errLedgerCame.Error()) || has() != before {
		t.Errorf("for who may: %d %s, came %v\nbefore %s\nafter  %s", code, body, s.came, before, has())
	}
	goes()
	for at := 1; ; at++ {
		s, code, body := ask(at, errors.New("no"))
		after := has()
		if code == http.StatusForbidden && s.came && after == before {
			goes()
			continue
		}
		// The ledger came after the second look, and there is no third.
		if code >= 300 || after == before || s.looks != 2 || at < 3 {
			t.Errorf("before statement %d (it came: %v): %d %s, after %d looks\nbefore %s\nafter  %s", at, s.came, code, body, s.looks, before, after)
		}
		return
	}
}

// TestResetBehindProtect: who may read every account resets the store of a service with a ledger, whose balances are gone before the reset
// commits, and that of one whose store has never seen a ledger. The second look comes before the commit in both.
func TestResetBehindProtect(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, ledger := range map[string]bool{"with a ledger": true, "with no table of one": false} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				own, clock := store.Own(t), faultschedule.NewClock(timerTestStart)
				var c *Client
				if ledger {
					c = lettersTest(t, own, clock)
					if err := c.Dispatch(t.Context(), &lawGive[lawCash]{Namespace: "ns", TransferID: uuid.New(), Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}); err != nil {
						t.Fatal(err)
					}
				} else {
					c = openTimerTest(t, timerConfig(own), clock)
					if err := c.Dispatch(t.Context(), &timerNote{CommandBase: CommandBase{uuid.New(), "ns"}, Name: "x"}); err != nil {
						t.Fatal(err)
					}
				}
				s := &comingStorage{Storage: c.db, came: true}
				g02SetStorage(t, c, s)
				may := WithLedgerGate(t.Context(), func(context.Context, LedgerAsk) error { return nil })
				rec := httptest.NewRecorder()
				c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(may, http.MethodPost, "/reset", strings.NewReader(`{"confirm":"Lease"}`)))
				if rec.Code != http.StatusOK || countResource(t, c, `SELECT count(*) FROM loom_events`) != 0 {
					t.Errorf("%d %s", rec.Code, rec.Body)
				}
				if s.late > 0 || !ledger && s.looks != 2 {
					t.Errorf("it looked for a ledger %d times, and %d of them after a commit", s.looks, s.late)
				}
			})
		}
	})
}

// TestAGatedWriteSendsTwoMore: a service without a ledger sends for each write that goes by no account what v0.225.1 sends, and behind
// graphql.Protect two more at most. BEGIN and COMMIT count, as they are sent too.
func TestAGatedWriteSendsTwoMore(t *testing.T) {
	// One that changes something has a store of its own, and those that change nothing share one.
	works, idle := map[string][]gatedWrite{}, "what changes nothing"
	for i, w := range gatedWrites {
		name := idle
		if !w.idle {
			name = fmt.Sprintf("%d %s", i, strings.Trim(strings.ReplaceAll(w.path, "/", " "), " "))
		}
		works[name] = append(works[name], w)
	}
	type how struct{ gated, beside bool }
	hows := map[string]how{"open": {}, "behind Protect": {gated: true}, "behind Protect, beside a ledger": {true, true}}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, writes := range works {
			for by, how := range hows {
				if (!how.gated || how.beside) && !writes[0].idle && writes[0].path != "/effects/resolve" {
					continue // their statements are the same. TestAServiceWithoutALedger has them on an open mount
				}
				t.Run(name+", "+by, func(t *testing.T) {
					t.Parallel()
					own, clock, ctx := store.Own(t), faultschedule.NewClock(timerTestStart), operator(t.Context(), "ada")
					if how.beside {
						books := timerConfig(own)
						books.Registry = lawRegistry("books", &ledgerlaws.Rules{})
						openTimerTest(t, books, clock)
					}
					c, id, _, _ := gatedRig(t, own, writes[0], clock)
					s, more := &countedStorage{Storage: c.db, bounds: true}, 0
					g02SetStorage(t, c, s)
					if how.gated {
						more, ctx = 2, WithLedgerGate(ctx, func(context.Context, LedgerAsk) error { return errors.New("no") })
					}
					for _, w := range writes {
						most := w.sends[0]
						if !own.Postgres() {
							most = w.sends[len(w.sends)-1]
						}
						s.take()
						rec := httptest.NewRecorder()
						c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, w.path, strings.NewReader(strings.ReplaceAll(w.body, "{id}", id.String()))))
						if rec.Code == http.StatusForbidden || !w.idle && rec.Code >= 300 {
							t.Fatalf("%s: %d %s", w.path, rec.Code, rec.Body)
						}
						if sent := s.take(); len(sent) > most+more {
							t.Errorf("%s: %d statements, want at most the %d of v0.225.1 and %d more:\n%s", w.path, len(sent), most, more, strings.Join(sent, "\n"))
						}
					}
				})
			}
		}
	})
}

// TestAResolveSeesALedgerThatComes: an effect in doubt stays so if a ledger, or an account of one, comes after the caller was asked for them. In
// the first case the store has no table of ledgers when they are asked, and the effect comes with the ledger.
func TestAResolveSeesALedgerThatComes(t *testing.T) {
	const doubt = `INSERT INTO loom_effects (service, scope, key, status) VALUES ('Lease', 'process:pay/Lease:1', 'pay', 'running')`
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// resolves answers the status, and how many effects are in doubt after it.
		resolves := func(t *testing.T, c *Client, at int, come func(db Storage)) (code, left int) {
			db := c.db
			s := &comingStorage{Storage: db, at: at, came: come == nil, come: func() bool { come(db); return true }}
			g02SetStorage(t, c, s)
			defer g02SetStorage(t, c, db)
			ctx := WithLedgerGate(t.Context(), func(_ context.Context, ask LedgerAsk) error { // who may read every account that the build declares
				if slices.Contains(ask.Roles, roleOfNobody) {
					return errors.New("no")
				}
				return nil
			})
			rec := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/effects/resolve", strings.NewReader(`{"scope":"process:pay/Lease:1","key":"pay","result":{}}`)))
			if !s.came {
				t.Error("nothing came")
			}
			return rec.Code, countResource(t, c, `SELECT count(*) FROM loom_effects WHERE status='running'`)
		}
		exec := func(t *testing.T, db Storage, sql string) {
			if _, err := db.Exec(t.Context(), sql); err != nil {
				t.Error(err)
			}
		}
		t.Run("the first ledger", func(t *testing.T) {
			t.Parallel()
			own, clock := store.Own(t), faultschedule.NewClock(timerTestStart)
			code, left := resolves(t, openTimerTest(t, timerConfig(own), clock), 2, func(db Storage) {
				lettersTest(t, own, clock)
				exec(t, db, doubt)
			})
			if code != http.StatusForbidden || left != 1 {
				t.Errorf("%d, and %d effects are in doubt, want the one", code, left)
			}
		})
		t.Run("an account", func(t *testing.T) {
			t.Parallel()
			c := lettersTest(t, store.Own(t), faultschedule.NewClock(timerTestStart))
			execResource(t, c, doubt)
			code, left := resolves(t, c, 3, func(db Storage) { // after the two that ask what there is
				exec(t, db, `UPDATE loom_ledger_accounts SET account='another' WHERE ledger='Coins' AND account=(SELECT min(account) FROM loom_ledger_accounts WHERE ledger='Coins')`)
			})
			if code != http.StatusForbidden || left != 1 {
				t.Errorf("%d, and %d effects are in doubt, want the one", code, left)
			}
			if n := countResource(t, c, `SELECT count(*) FROM loom_ledger_accounts WHERE account='another'`); n != 1 {
				t.Fatalf("%d accounts came", n)
			}
			execResource(t, c, `DELETE FROM loom_ledger_accounts WHERE account='another'`)
			if code, left := resolves(t, c, 0, nil); code != http.StatusOK || left != 0 {
				t.Errorf("with nothing new: %d, and %d effects are in doubt", code, left)
			}
		})
	})
}

// TestAResolveBesideAnothersFirstLedger: another service makes the first ledger of the store after a resolve was asked for a ledger, and
// before it settles. On SQLite the statement cannot say whose ledger it is. Then the caller is told that nothing was done and to ask again,
// whatever is left of a submission lease that has ended, and the same request works. One that has not ended refuses as it always does.
func TestAResolveBesideAnothersFirstLedger(t *testing.T) {
	const active = "has an active submission lease until"
	leases := map[string]string{"no lease": "NULL", "a lease that has ended": "now() - interval '1 second'", "a lease": "now() + make_interval(secs => 3600)"}
	bodies := map[string]string{
		"made":              `{"scope":"process:pay/Lease:1","key":"pay","result":{}}`,
		"not made":          `{"scope":"process:pay/Lease:1","key":"pay"}`,
		"made, and redrive": `{"scope":"process:pay/Lease:1","key":"pay","result":{},"redrive":true}`,
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for lease, until := range leases {
			for call, body := range bodies {
				t.Run(lease+", "+call, func(t *testing.T) {
					t.Parallel()
					own, clock := store.Own(t), faultschedule.NewClock(timerTestStart)
					c := openTimerTest(t, timerConfig(own), clock)
					execResource(t, c, `INSERT INTO loom_effects (service, scope, key, status, submit_until) VALUES ('Lease', 'process:pay/Lease:1', 'pay', 'running', `+until+`)`)
					db := c.db
					s := &comingStorage{Storage: db, at: 2, come: func() bool {
						books := timerConfig(own)
						books.Registry = lawRegistry("books", &ledgerlaws.Rules{})
						openTimerTest(t, books, clock)
						return true
					}}
					g02SetStorage(t, c, s)
					defer g02SetStorage(t, c, db)
					ctx := WithLedgerGate(t.Context(), func(context.Context, LedgerAsk) error { return errors.New("no") }) // nobody is asked for another's ledger
					resolve := func(want int, says string, running int) {
						t.Helper()
						rec := httptest.NewRecorder()
						c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/effects/resolve", strings.NewReader(body)))
						if rec.Code != want || !strings.Contains(rec.Body.String(), says) {
							t.Errorf("%d %s, want %d and %q", rec.Code, rec.Body, want, says)
						}
						var n int
						if err := db.QueryRow(ctx, `SELECT count(*) FROM loom_effects WHERE status='running'`).Scan(&n); err != nil || n != running {
							t.Errorf("%d effects are in doubt, want %d: %v", n, running, err)
						}
					}
					switch {
					case lease == "a lease":
						resolve(http.StatusConflict, active, 1)
						resolve(http.StatusConflict, active, 1)
					case own.Postgres():
						resolve(http.StatusOK, "resolved", 0)
					default:
						resolve(http.StatusConflict, errLedgerCame.Error(), 1)
						if s.n != 4 {
							t.Errorf("%d statements, and the changelog says 4", s.n)
						}
						resolve(http.StatusOK, "resolved", 0)
					}
					if !s.came {
						t.Error("nothing came")
					}
				})
			}
		}
	})
}
