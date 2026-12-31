package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/go-apis/loom/internal/e2e"
)

// countedStorage records every statement sent through it, on the store and on
// its transactions, except the wake-up of other instances: PostgreSQL's
// notifier merges those in the background, so how many it sends is chance.
type countedStorage struct {
	Storage
	bounds bool // count the BEGIN, COMMIT and ROLLBACK of each transaction too
	mu     sync.Mutex
	sqls   []string
}

func (s *countedStorage) sent(sql string) {
	if strings.Contains(sql, "pg_notify") {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sqls = append(s.sqls, strings.Join(strings.Fields(sql), " "))
}

func (s *countedStorage) bound(sql string) {
	if s.bounds {
		s.sent(sql)
	}
}

func (s *countedStorage) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sqls
	s.sqls = nil
	return out
}

func (s *countedStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.sent(sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *countedStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.sent(sql)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *countedStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.sent(sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *countedStorage) Begin(ctx context.Context) (Tx, error) {
	s.bound("BEGIN")
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &countedTx{Tx: tx, s: s}, nil
}

type countedTx struct {
	Tx
	s    *countedStorage
	over bool
}

func (tx *countedTx) Commit(ctx context.Context) error {
	tx.over = true
	tx.s.bound("COMMIT")
	return tx.Tx.Commit(ctx)
}

func (tx *countedTx) Rollback(ctx context.Context) error {
	if !tx.over { // the one that is deferred after a commit sends nothing
		tx.over = true
		tx.s.bound("ROLLBACK")
	}
	return tx.Tx.Rollback(ctx)
}

func (tx *countedTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	tx.s.sent(sql)
	return tx.Tx.Query(ctx, sql, args...)
}

func (tx *countedTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	tx.s.sent(sql)
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func (tx *countedTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	tx.s.sent(sql)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *countedTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error) {
	tx.s.sent("COPY " + table.Sanitize())
	return tx.Tx.CopyFrom(ctx, table, columns, rows)
}

func (tx *countedTx) Begin(ctx context.Context) (Tx, error) {
	tx.s.bound("SAVEPOINT")
	inner, err := tx.Tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &countedTx{Tx: inner, s: tx.s}, nil
}

// undeclaredStatements is what each step sent at commit 0d8e2d4, the last one
// before the store recorded versions: this same test, run there, gave these
// numbers. A step may send fewer, and never more because of versions.
var undeclaredStatements = map[string]map[string]int{
	"sqlite": {
		"first dispatch": 5, "dispatch": 4, "dispatch to a new instance": 4,
		"look": 7, "look with a command and a wait": 11,
		"operation turn that freezes the plan": 20, "operation finish": 7, "operation turn": 21, "operation turn that joins": 20,
		"reaction with an effect": 6, "reaction": 3,
	},
	"postgres": {
		"first dispatch": 5, "dispatch": 4, "dispatch to a new instance": 4,
		"look": 5, "look with a command and a wait": 9,
		"operation turn that freezes the plan": 18, "operation finish": 7, "operation turn": 19, "operation turn that joins": 18,
		"reaction with an effect": 6, "reaction": 3,
	},
}

// undeclaredReads are the only statements that may name loom_delivery_versions in a step,
// whole, with single spaces. That step sent both before, without that table: the look for a
// retry (lookLogged), and the claim of an effect (attempt.fence). They ask whether another
// attempt has the delivery, and write nothing there.
var undeclaredReads = map[string][]string{"reaction with an effect": {
	`SELECT EXISTS (SELECT 1 FROM loom_timers WHERE service=$1 AND key=$4 AND ` + isRetry + `), ` +
		`(SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3), ` +
		`coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$5), 0), ` +
		`coalesce((SELECT failing_seq FROM loom_checkpoints WHERE service=$1 AND runner=$5), 0)`,
	`INSERT INTO loom_effects (service, scope, key, status, definition_version, ended, started_at) ` +
		`SELECT $1::text,$2::text,$3::text,'running',$4::int,0,clock_timestamp() ` +
		`WHERE (NOT EXISTS (SELECT 1 FROM loom_delivery_versions WHERE service=$1 AND process=$5 AND event_key=$6) ` +
		`OR coalesce((SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$5 AND event_key=$6 FOR SHARE)=1, false)) ` +
		`AND coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner='process:' || $5), 0) < $7 ON CONFLICT DO NOTHING`,
}}

// TestWorkflowVersionUndeclaredAddsNoStatements: a service that declares no
// version pays no statement for them (ADR 0022).
func TestWorkflowVersionUndeclaredAddsNoStatements(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ctx := t.Context()
		counted := &countedStorage{Storage: c.db}
		g02SetStorage(t, c, counted)
		step := func(name string, run func()) {
			t.Helper()
			counted.take()
			run()
			sent := counted.take()
			if want, ok := undeclaredStatements[store][name]; !ok || len(sent) > want {
				t.Errorf("%s sent %d statements, and %d before versions were recorded:\n  %s", name, len(sent), want, strings.Join(sent, "\n  "))
			}
			for _, sql := range sent {
				for _, table := range []string{"loom_delivery_versions", "loom_operation_migrations", "loom_workflow_audit"} {
					if strings.Contains(sql, table) && !(table == "loom_delivery_versions" && slices.Contains(undeclaredReads[name], sql)) {
						t.Errorf("%s used %s: %s", name, table, sql)
					}
				}
			}
		}
		join := func(id uuid.UUID) {
			t.Helper()
			if err := c.Dispatch(ctx, &g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
				t.Fatal(err)
			}
		}
		item := c.reg.Aggregates[0]
		id := uuid.New()
		ref := ChildRef{Aggregate: "Item", Namespace: "ns", ID: id}
		due := func() {
			t.Helper()
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Minute), id)
		}

		step("first dispatch", func() { join(id) })
		join(id) // the floor of the event type is known from here on
		step("dispatch", func() { join(id) })
		step("dispatch to a new instance", func() { join(uuid.New()) })
		w04Exec(t, c, `DELETE FROM loom_loop_due WHERE aggregate_id<>$1`, id)

		due()
		step("look", func() { pollWorkflow(t, c, 1, 1) })
		item.Look = func(ctx context.Context) ([]Command, error) {
			if err := WaitFor(ctx, Wait{Name: "answer", Owner: "operators", Deadline: nowUTC().Add(time.Hour)}); err != nil {
				return nil, err
			}
			return []Command{&g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: id}}}, nil
		}
		due()
		step("look with a command and a wait", func() { pollWorkflow(t, c, 1, 1) })

		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 1, MaxAttempts: 2, Owner: "operations"}}
		item.Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		due()
		step("operation turn that freezes the plan", func() { pollWorkflow(t, c, 1, 1) })
		step("operation finish", func() { g02Report(t, c, ref, "check-000", 1, g02Result, true, nil) })
		due()
		step("operation turn", func() { pollWorkflow(t, c, 1, 1) })
		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		due()
		step("operation turn that joins", func() { pollWorkflow(t, c, 1, 1) })
		if run := g02Read(t, c, ref); !run.Joined {
			t.Fatalf("the operation did not join: %+v", run)
		}

		reactions := 0
		p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
			reactions++
			_, err := Once(ctx, "submit", func(context.Context) (string, error) { return "done", nil })
			return nil, err
		})
		p.Events = []string{"OperationJoined"}
		react := w05Step(c, p)
		for { // all but the last, which is counted
			before := reactions
			if _, err := react(ctx); err != nil {
				t.Fatal(err)
			}
			if reactions == before {
				break
			}
		}
		join(id)
		before := reactions
		step("reaction with an effect", func() {
			if _, err := react(ctx); err != nil {
				t.Fatal(err)
			}
		})
		if reactions != before+1 {
			t.Fatalf("%d reactions, want 1", reactions-before)
		}
		p.Effects = slices.DeleteFunc(p.Effects, func(string) bool { return true })
		p.React = func(context.Context, *Event) ([]Command, error) { reactions++; return nil, nil }
		join(id)
		step("reaction", func() {
			if _, err := react(ctx); err != nil {
				t.Fatal(err)
			}
		})
		if reactions != before+2 {
			t.Fatal("the plain reaction did not run")
		}
	})
}

// deliveryStatements is what one delivery sends that nothing disturbs. Without
// versions it is what v0.223.0 sends, counted there in the same way, or one less for an event
// of another service, whose receipt and retry are read at once (foreignDelivery): an attempt asks
// whether the delivery is still its own in statements that are sent anyway. One
// exception is an event of another service whose reaction dispatches by itself, where
// v0.223.0 sends 6: two bus attempts can overlap, so the dispatch goes on record, and
// off it with the receipt (attemptDispatch.note). And a reaction that failed asks once more
// before each further try (reactWithRetry).
var deliveryStatements = map[string][2]int{ // without versions, and with them
	"log, nothing": {6, 8}, "log, once": {8, 10}, "log, dispatch": {10, 14}, "log, commands": {10, 13},
	"bus, nothing": {2, 5}, "bus, once": {4, 7}, "bus, dispatch": {7, 10}, "bus, commands": {5, 8},
	// One more than nothing, with each try after a failure: is the delivery still this attempt's?
	"log, fails once": {7, 9}, "bus, fails once": {3, 6},
}

func TestDeliveryStatements(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		for name, want := range deliveryStatements {
			for i, versions := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, versions %v", name, versions), func(t *testing.T) {
					from, how, _ := strings.Cut(name, ", ")
					r := store.rig(t)
					on, p := "Paid", (*ReactorDef)(nil)
					if from == "bus" {
						on = "Billed"
					}
					if versions {
						p = r.process(r.reaction(2, on), r.reaction(1, on))
					} else {
						p = r.process(r.reaction(0, on))
					}
					tries := 0
					p.React = func(ctx context.Context, _ *Event) ([]Command, error) {
						cmd := &recordClose{CommandBase{Namespace: "acts", AggregateID: uuid.New()}}
						switch how {
						case "fails once":
							if tries++; tries%2 == 1 {
								return nil, errClosed
							}
						case "once":
							return nil, Do(ctx, p.Effects[0], func(context.Context) error { return nil })
						case "dispatch":
							return nil, r.Dispatch(ctx, cmd)
						case "commands":
							return []Command{cmd}, nil
						}
						return nil, nil
					}
					r.deploy(p)
					var sent []string
					for seq := range int64(3) { // the last is counted: the first ones of a client ask more
						if from == "log" {
							r.pay()
						}
						// Counted below the simulated clock, which stands still here. A client whose store is not
						// on that clock takes the real time, and then the sweep once a minute (sweepAttemptsDue)
						// comes a second time if that minute passes, or if the computer's clock is set back.
						simulated := r.db.(*workflowTestStorage)
						counted := &countedStorage{Storage: simulated.store}
						whole := r.through(&workflowTestStorage{workflowTestSQL{counted, simulated.clock, simulated.sqlite}, counted})
						if from == "log" {
							r.step()
						} else if err := r.deliver(seq+1, on); err != nil {
							t.Fatal(err)
						}
						sent = counted.take()
						r.through(whole)
					}
					if len(sent) != want[i] {
						t.Errorf("%s, versions %v: %d statements, want %d:\n  %s", name, versions, len(sent), want[i], strings.Join(sent, "\n  "))
					}
				})
			}
		}
	})
}

// TestDeliveryStatementsOfAnEventThatCannotBeDecoded: its receipt is found in the statement that each event from the bus sends, and so is
// that a receipt with its number is of another one. Then it is parked as if there were none.
func TestDeliveryStatementsOfAnEventThatCannotBeDecoded(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		for _, version := range []int{0, 1} {
			t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
				r := store.rig(t)
				r.deploy(r.process(r.reaction(version, "Billed", "Voided")))
				brings := func(seq int64) []string {
					t.Helper()
					counted := &countedStorage{Storage: r.db}
					whole := r.through(counted)
					err := r.bus.handler(t.Context(), &Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.NewSHA1(uuid.NameSpaceOID, []byte{byte(seq)}).String(),
						Version: 1, GlobalSeq: seq, Type: "Billed", SchemaVersion: 1, At: "2026-12-01T10:00:00Z", Data: json.RawMessage(`"no object"`)})
					r.through(whole)
					r.ok(err)
					return counted.take()
				}
				brings(1) // the first one of a client asks more
				none := brings(2)
				r.ok(r.deliver(3, "Voided"))
				if other := brings(3); len(other) != len(none) {
					t.Errorf("%d statements beside the receipt of another event, and %d without one:\n  %s", len(other), len(none), strings.Join(other, "\n  "))
				}
				letters := r.letters(3)
				r.dismisses(r.Client, letters[slices.IndexFunc(letters, func(l DeadLetter) bool {
					return strings.Contains(string(l.Envelope), `"global_seq":2`) || strings.Contains(string(l.Envelope), `"global_seq": 2`)
				})].ID)
				if own := brings(2); len(own) != 1 {
					t.Errorf("%d statements where it has a receipt, want 1:\n  %s", len(own), strings.Join(own, "\n  "))
				}
				r.letters(2)
			})
		}
	})
}

// TestDeliveryStatementsAfterATakeover: an event that was in the log as this instance took
// over costs more, since another build may have come to it. One logged since does not.
func TestDeliveryStatementsAfterATakeover(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		for version, want := range [][2]int{{3, 1}, {5, 3}} { // for each event, before the takeover and since
			t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
				r := store.rig(t)
				step := func(events int) int { // that many events in one step
					for range events {
						r.pay()
					}
					counted := &countedStorage{Storage: r.db}
					whole := r.through(counted)
					_, err := r.take(t.Context())
					r.ok(err)
					r.through(whole)
					return len(counted.take())
				}
				var got [2]int
				p := r.process(r.reaction(version, "Paid"))
				p.Effects = nil
				for i, before := range []bool{true, false} {
					var sent [2]int
					for j, events := range []int{2, 12} {
						r.deploy(p)
						if !before {
							step(1)
						}
						sent[j] = step(events)
					}
					got[i] = (sent[1] - sent[0]) / 10
				}
				if got != want {
					t.Errorf("an event costs %d statements before the takeover and %d since, want %v", got[0], got[1], want)
				}
			})
		}
	})
}

// TestDeliveryStatementsOfTheFirstEvent: the first event that a leader comes to may have been
// tried before, whenever it was logged, so it costs more than the next one. Here is all of that:
//
//   - before the reaction: the mark on the checkpoint, and without versions a read of what is
//     left of the delivery. The look for a retry too, if the process does not ask for one anyway.
//   - with the checkpoint: without versions three statements that settle and sweep what another
//     attempt may have left, and with them two instead of the one that deletes the row.
//   - after it: the two of the sweep, which each instance sends once a minute.
//
// The runner also reads its checkpoint before its first event. v0.223.0 does that, and nothing else of this.
func TestDeliveryStatementsOfTheFirstEvent(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		for version, want := range [][2]int{{7, 8}, {4, 5}} { // with an effect, and without
			for i, effects := range []bool{true, false} {
				for _, logged := range []string{"before", "since"} {
					t.Run(fmt.Sprintf("version %d, effects %v, logged %s the takeover", version, effects, logged), func(t *testing.T) {
						r := store.rig(t)
						p := r.process(r.reaction(version, "Paid"))
						if !effects {
							p.Effects = nil
						}
						r.deploy(p)
						if logged == "before" {
							r.pay()
						}
						counted := &countedStorage{Storage: r.db}
						whole := r.through(counted)
						r.leads()
						r.through(whole)
						// The open deliveries, what attempts that died left, and the end of the log. With
						// versions also what began without a row.
						if takeover := counted.take(); len(takeover) != 3+version {
							t.Errorf("the takeover costs %d statements, want %d:\n  %s", len(takeover), 3+version, strings.Join(takeover, "\n  "))
						}
						if logged == "since" {
							r.pay()
						}
						var sent [2][]string
						for event := range sent {
							if event > 0 {
								r.pay()
							}
							whole := r.through(counted)
							r.takes(fmt.Sprintf("Paid@%d", version))
							r.through(whole)
							sent[event] = counted.take()
						}
						const checkpoint = 1
						if more := len(sent[0]) - checkpoint - len(sent[1]); more != want[i] {
							t.Errorf("the first event costs %d statements more than the next, want %d:\n  %s\nand the next:\n  %s", more, want[i],
								strings.Join(sent[0], "\n  "), strings.Join(sent[1], "\n  "))
						}
					})
				}
			}
		}
	})
}

// TestDeliveryStatementsOfUnrelatedEvents: a process without versions that has an open delivery
// of another service asks about each event of the bus that it does not react to, and no
// longer than that delivery is open. v0.223.0 never asks about one.
func TestDeliveryStatementsOfUnrelatedEvents(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		// restarted has billing:7 open, as a retry that waits left it, and a client that found that as it started.
		restarted := func(t *testing.T) (r *deliveryRig, unrelated func(want int)) {
			r = store.rig(t)
			r.retry = &RetryPolicy{Max: 5, Min: time.Minute, MaxBackoff: time.Minute}
			r.deploy(r.process(r.reaction(0, "Billed")))
			r.say = notYet
			r.ok(r.deliver(7, "Billed"))
			r.ran("Billed@0")
			r.fires(time.Minute, "Billed@0") // the retry writes the row, and waits again
			r.open("notify billing:7@1")
			r.deploy(r.process(r.reaction(0, "Billed")))
			_, foreign, err := r.findOpenDeliveries(t.Context())
			if err != nil || len(foreign) != 1 {
				t.Fatalf("open deliveries of other services to %v, %v", foreign, err)
			}
			seq := int64(100)
			return r, func(want int) {
				t.Helper()
				seq++
				counted := &countedStorage{Storage: r.db}
				whole := r.through(counted)
				err := r.deliver(seq, "Voided")
				r.through(whole)
				r.ok(err)
				if sent := counted.take(); len(sent) != want {
					t.Fatalf("an unrelated event costs %d statements, want %d:\n  %s", len(sent), want, strings.Join(sent, "\n  "))
				}
			}
		}

		t.Run("until the row is settled", func(t *testing.T) {
			r, unrelated := restarted(t)
			unrelated(1)
			unrelated(1)
			r.say = nil
			r.fires(time.Minute, "Billed@0")
			r.kept(0)
			unrelated(1) // this one finds that no row is left
			unrelated(0)
			unrelated(0)
		})

		t.Run("a row that is pinned while they are read", func(t *testing.T) {
			r, unrelated := restarted(t)
			r.say = nil
			r.fires(time.Minute, "Billed@0")
			r.kept(0)
			// The read has found no row, and before it says so a retry writes one.
			d := delivery{process: "notify", service: "billing", seq: 8}
			whole := r.through(&afterRead{Storage: r.db, match: "loom_dedup_blocks", run: func() {
				_, err := r.pinDelivery(t.Context(), d, 1, nil)
				r.ok(err)
			}})
			r.ok(r.deliver(50, "Voided"))
			r.through(whole)
			r.open("notify billing:8@1")
			unrelated(1)
			unrelated(1)
			r.exec(`DELETE FROM loom_delivery_versions WHERE service=$1`)
			unrelated(1)
			unrelated(0)
		})
	})
}

// afterRead runs something once: when the store has answered the first query that has match in it, and
// before the caller has the row.
type afterRead struct {
	Storage
	match string
	run   func()
}

func (s *afterRead) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	row := s.Storage.QueryRow(ctx, sql, args...)
	if s.run == nil || !strings.Contains(sql, s.match) {
		return row
	}
	run := s.run
	s.run = nil
	return scanThen{row, run}
}

type scanThen struct {
	ScanRow
	run func()
}

func (r scanThen) Scan(into ...any) error {
	err := r.ScanRow.Scan(into...)
	r.run()
	return err
}
