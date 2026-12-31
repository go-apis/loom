package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// moves deploys a build of Item with a migration.
func (r *versionRig) moves(item loopAt, from, to int, migrate LookFunc, change ...func(*Config)) {
	r.t.Helper()
	cfg := r.config(item)
	cfg.Registry.Aggregates[0].Migrations = []LoopMigrationDef{{From: from, To: to, Migrate: migrate}}
	for _, f := range change {
		f(&cfg)
	}
	r.open(cfg)
}

func (r *versionRig) inspected(ref ChildRef) WorkflowInspection {
	r.t.Helper()
	in, ok, err := r.InspectWorkflow(r.t.Context(), ref)
	if err != nil || !ok || in.Token == "" {
		r.t.Fatalf("inspected ok=%t token=%q %v", ok, in.Token, err)
	}
	return in
}

func (r *versionRig) records(ref ChildRef) []WorkflowRecord {
	r.t.Helper()
	return migrationsOf(r.t, r.Client, ref)
}

// migrationsOf reads the records of an instance's migrations.
func migrationsOf(t *testing.T, c *Client, ref ChildRef) []WorkflowRecord {
	t.Helper()
	all, err := c.WorkflowRecords(t.Context(), ref, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return slices.DeleteFunc(all, func(r WorkflowRecord) bool { return r.Action != "migrate" })
}

// kept is everything that a refused migration must leave as it was.
func kept(t *testing.T, c *Client) string {
	t.Helper()
	var out strings.Builder
	for _, q := range []string{
		`SELECT coalesce(definition_version,0), waits, deadlines_fired, child_notes, failures, parked, last_error, coalesce(version_hold,'null'), next_look, leased_until IS NULL FROM loom_loop_due ORDER BY aggregate_id`,
		`SELECT count(*), 0, 0, 0, 0, 0, 0, 0, 0, 0 FROM loom_events`,
		`SELECT count(*), 0, 0, 0, 0, 0, 0, 0, 0, 0 FROM loom_timers`,
		`SELECT operation_id, revision, joined, coalesce(advanced_by,0), 0, 0, 0, 0, 0, 0 FROM loom_operation_runs ORDER BY operation_id`,
	} {
		rows, err := c.db.Query(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		all, err := collectRows(rows, func(row ScanRow) (string, error) {
			v := make([]any, 10)
			into := make([]any, len(v))
			for i := range v {
				into[i] = &v[i]
			}
			err := row.Scan(into...)
			return fmt.Sprintf("%v\n", v), err
		})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&out, all)
	}
	return out.String()
}

// refusedMigration checks that a migration was refused for each of why, that
// only its record is new, and that the row can be claimed.
func refusedMigration(t *testing.T, c *Client, ref ChildRef, before string, records int, err error, why ...string) WorkflowRecord {
	t.Helper()
	if !errors.Is(err, ErrWorkflowMigrationRefused) {
		t.Fatalf("answered %v", err)
	}
	if after := kept(t, c); after != before {
		t.Fatalf("a refusal changed\n%s\nto\n%s", before, after)
	}
	all := migrationsOf(t, c, ref)
	if len(all) != records+1 {
		t.Fatalf("%d records of a migration, want %d", len(all), records+1)
	}
	last := all[records]
	for _, w := range why {
		if !strings.Contains(err.Error(), w) || !strings.Contains(last.Error, w) {
			t.Fatalf("refused with %v, recorded %q, want %q", err, last.Error, w)
		}
	}
	if last.Outcome != "refused" || last.After != nil || last.At.IsZero() {
		t.Fatalf("record %+v", last)
	}
	return last
}

func (r *versionRig) migrate(ref ChildRef, req WorkflowMigrationRequest) (WorkflowMigrationResult, error) {
	return r.MigrateWorkflow(operator(r.t.Context(), "ada"), ref, req)
}

// migrated is a migration with the token of now. It must succeed.
func (r *versionRig) migrated(ref ChildRef, to int) WorkflowMigrationResult {
	r.t.Helper()
	res, err := r.migrate(ref, WorkflowMigrationRequest{To: to, Reason: "upgrade", Token: r.inspected(ref).Token})
	if err != nil {
		r.t.Fatal(err)
	}
	return res
}

// refused is one that must be refused.
func (r *versionRig) refused(ref ChildRef, to int, why ...string) WorkflowRecord {
	r.t.Helper()
	before, records := kept(r.t, r.Client), len(r.records(ref))
	_, err := r.migrate(ref, WorkflowMigrationRequest{To: to, Reason: "upgrade", Token: r.inspected(ref).Token})
	return refusedMigration(r.t, r.Client, ref, before, records, err, why...)
}

func joins(ctx context.Context) Command {
	at := LookingAt(ctx)
	return &g02JoinedCommand{CommandBase{Namespace: at.Namespace, AggregateID: at.ID}}
}

func TestWorkflowVersionMigrationIsAudited(t *testing.T) {
	first, second := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2}
	both := loopAt{name: "Item", version: 2, carries: []int{1}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		// waiting is an instance that began at version 1, and waits.
		waiting := func(t *testing.T) (*versionRig, ChildRef) {
			r := newVersionRig(t, store.Another(t), first)
			ref := r.begin("Item")
			until := r.clock.Now().Add(time.Hour).UTC()
			r.say = func(ctx context.Context, _ int) ([]Command, error) {
				return nil, errors.Join(WaitFor(ctx, Wait{Name: "bill", Owner: "billing", Deadline: until}), WaitFor(ctx, Wait{Name: "ship", Owner: "depot", Deadline: until}))
			}
			r.pollsTo(1, "Item@1")
			r.say = nil
			return r, ref
		}
		move := func(ctx context.Context) ([]Command, error) {
			StopWaiting(ctx, "bill")
			err := errors.Join(KeepOpen(ctx, Keeping{Waits: []string{"ship"}}),
				WaitFor(ctx, Wait{Name: "invoice", Owner: "billing", Deadline: LookingAt(ctx).At.Add(2 * time.Hour)}))
			return []Command{joins(ctx)}, err
		}

		t.Run("all of it in one transaction", func(t *testing.T) {
			r, ref := waiting(t)
			if err := r.Schedule(ctx, After(&g02JoinedCommand{CommandBase{Namespace: ref.Namespace, AggregateID: ref.ID}}, 3*time.Hour)); err != nil {
				t.Fatal(err)
			}
			stored := &g02JoinedCommand{CommandBase{Namespace: ref.Namespace, AggregateID: ref.ID}}
			if _, err := r.EnqueueBatch(ctx, "ns", []Command{stored}); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Plan(ctx, stored, time.Hour); err != nil {
				t.Fatal(err)
			}
			notes, err := json.Marshal([]ChildNote{{ChildRef: ChildRef{"Work", "ns", uuid.New()}, What: ChildDone}})
			if err != nil {
				t.Fatal(err)
			}
			w05Exec(t, r.Client, `UPDATE loom_loop_due SET child_notes=$1`, notes)
			r.moves(second, 1, 2, move)
			r.later()
			r.pollsTo(1)
			r.held(ref, 1, 2)

			before := kept(t, r.Client)
			dry, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", DryRun: true})
			if err != nil {
				t.Fatal(err)
			}
			if after := kept(t, r.Client); after != before || len(r.records(ref)) != 0 {
				t.Fatalf("a dry run changed\n%s\nto\n%s", before, after)
			}
			if !dry.DryRun || dry.Token != r.inspected(ref).Token || dry.After == nil || !slices.Equal(dry.Commands, []string{"RecordJoin"}) {
				t.Fatalf("dry run %+v", dry)
			}

			res, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: dry.Token})
			if err != nil {
				t.Fatal(err)
			}
			records := r.records(ref)
			if len(records) != 1 {
				t.Fatalf("records %+v", records)
			}
			got := records[0]
			names := func(o *WorkflowOpen) (all []string) {
				for _, w := range o.Waits {
					all = append(all, w.Name)
				}
				slices.Sort(all)
				for _, c := range o.Commands {
					all = append(all, c.Owner+" "+c.Name)
				}
				return all
			}
			if got.Outcome != "done" || got.Instance != ref || got.From != 1 || got.To != 2 || got.Actor != "ada" || got.Reason != "upgrade" || got.Error != "" ||
				got.Release != r.Client.release || got.Generation != max(r.gen.n, 0) || got.At.Before(r.clock.Now().Add(-time.Minute)) || got.Before == nil || got.After == nil {
				t.Fatalf("record %+v", got)
			}
			if b, a := names(got.Before), names(got.After); !slices.Equal(b, []string{"bill", "ship", "batch RecordJoin", "plan RecordJoin", "timer RecordJoin"}) || !slices.Equal(a, []string{"invoice", "ship", "batch RecordJoin", "plan RecordJoin", "timer RecordJoin"}) {
				t.Fatalf("open before %v, after %v", b, a)
			}
			if !reflect.DeepEqual(names(dry.Before), names(res.Before)) || !reflect.DeepEqual(names(dry.After), names(res.After)) {
				t.Errorf("the dry run said %+v, the migration %+v", dry, res)
			}
			if c := got.After.Commands; c[0].Deadline != nil || c[1].Deadline == nil || c[2].Deadline == nil || c[2].Deadline.Before(got.At.Add(time.Hour)) {
				t.Errorf("stored commands %+v", c)
			}
			r.wantAudit(ref, "hold done 1>0 by 2", "migrate done 1>2 by 2")
			if d := r.free(ref); d.Version != 2 || d.Failures != 0 || !d.Ready {
				t.Errorf("after it %+v", d)
			}
			var meta string
			if err := r.db.QueryRow(ctx, `SELECT actor || ' ' || causation_id FROM loom_events WHERE version=2`).Scan(&meta); err != nil || !strings.Contains(meta, "ada") ||
				!strings.Contains(meta, "migration:Item/"+ref.ID.String()) {
				t.Fatalf("the event of its command has %s, %v", meta, err)
			}
			// what the instance had not been told is for the look at the new version
			r.pollsTo(1, "Item@2")
			if n := r.told[0].ChildNotes; len(n) != 1 || n[0].What != ChildDone {
				t.Errorf("the look was told %+v", n)
			}
		})

		t.Run("a commit that fails takes all of it back", func(t *testing.T) {
			r, ref := waiting(t)
			r.moves(both, 1, 2, move)
			token, before, whole := r.inspected(ref).Token, kept(t, r.Client), r.db
			failed := false
			r.db = &refusingStore{Storage: whole, refuse: func(sql string) bool {
				first := !failed && strings.Contains(sql, "INSERT INTO loom_workflow_audit")
				failed = failed || first
				return first
			}}
			_, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: token})
			r.db = whole
			refusedMigration(t, r.Client, ref, before, 0, err, "the store is gone")
		})

		t.Run("down before a rollback", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), both)
			ref := r.begin("Item")
			r.pollsTo(1, "Item@2")
			r.moves(both, 2, 1, func(context.Context) ([]Command, error) { return nil, nil })
			r.migrated(ref, 1)
			r.wantAudit(ref, "migrate done 2>1 by 2")
			r.deploy(first)
			r.later()
			r.pollsTo(1, "Item@1")
		})

		t.Run("what is asked for", func(t *testing.T) {
			r, ref := waiting(t)
			ran := 0
			r.moves(both, 1, 2, func(context.Context) ([]Command, error) { ran++; return nil, nil })
			token := r.inspected(ref).Token
			for i, c := range []struct {
				actor string
				req   WorkflowMigrationRequest
				why   string
			}{
				{"", WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: token}, "needs an actor"},
				{"ada", WorkflowMigrationRequest{To: 2, Token: token}, "needs a reason"},
				{"ada", WorkflowMigrationRequest{To: 2, Reason: "upgrade"}, "needs the token"},
				{"ada", WorkflowMigrationRequest{To: 1, Reason: "upgrade", Token: token}, "at version 1 already"},
				{"ada", WorkflowMigrationRequest{To: 3, Reason: "upgrade", Token: token}, "carries Item at [1 2], not at 3"},
				{"ada", WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: "another"}, "has changed since it was inspected"},
			} {
				before := kept(t, r.Client)
				_, err := r.MigrateWorkflow(operator(ctx, c.actor), ref, c.req)
				got := refusedMigration(t, r.Client, ref, before, i, err, c.why)
				if got.Actor != c.actor || got.Reason != c.req.Reason || got.From != 1 || got.To != c.req.To {
					t.Errorf("recorded %+v", got)
				}
			}
			r.deploy(both)
			r.refused(ref, 2, "no migration of Item from version 1 to 2")
			if ran != 0 {
				t.Errorf("the migration ran %d times", ran)
			}
			if _, err := r.migrate(ChildRef{"Item", "ns", uuid.New()}, WorkflowMigrationRequest{To: 2, Reason: "upgrade", DryRun: true}); !errors.Is(err, ErrWorkflowInactive) {
				t.Errorf("no instance: %v", err)
			}
		})

		t.Run("a dead letter redriven as another version", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.say = func(context.Context, int, *Event) error { return errors.New("the bank is closed") }
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.deploy(r.process(r.reaction(2, "Paid")))
			r.step()
			letter := r.letters(1)[0]
			if err := r.RedriveDeadLetter(ctx, letter.ID); err == nil {
				t.Fatal("redriven without a handler")
			}
			r.ran()

			// it fails, and stays at the new version
			r.waits() // the leader had just taken over: until then the letter is not moved
			got, err := r.RedriveDeadLetterAs(operator(ctx, "ada"), letter.ID, WorkflowRedrive{To: 2, Reason: "1 is gone"})
			if err == nil || errors.Is(err, ErrWorkflowMigrationRefused) || got.Outcome != "done" {
				t.Fatalf("redriven: %+v, %v", got, err)
			}
			r.ran("Paid@2")
			r.open(shopDelivery(seq, 2))
			if l := r.letters(1)[0]; l.Failure != nil && l.Failure.Code == NoWorkflowHandler {
				t.Errorf("the letter says %+v", l.Failure)
			}
			records := migrationsOf(t, r.Client, got.Instance)
			if len(records) != 1 {
				t.Fatalf("records %+v", records)
			}
			if w := records[0]; w.Process != "notify" || w.Event != fmt.Sprintf("shop:%d", seq) || w.From != 1 || w.To != 2 || w.Actor != "ada" || w.Reason != "1 is gone" ||
				w.Release != r.Client.release || w.Instance.Aggregate != "Order" || w.At.IsZero() {
				t.Errorf("record %+v", w)
			}
			r.say = nil
			if err := r.RedriveDeadLetter(ctx, letter.ID); err != nil {
				t.Fatal(err)
			}
			r.ran("Paid@2")
			r.letters(0)
			r.open()
		})

		t.Run("not while an effect is in doubt", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			names := []string{"", "charge", "capture"}
			calls := 0
			say := func(die bool) func(context.Context, int, *Event) error {
				return func(ctx context.Context, version int, _ *Event) error {
					_, err := Once(ctx, names[version], func(context.Context) (string, error) {
						if calls++; die {
							panic("killed")
						}
						return "receipt", nil
					})
					return err
				}
			}
			r.say = say(true)
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.stepDies("Paid@1")
			r.say = say(false)
			r.deploy(r.process(r.reaction(2, "Paid")))
			r.step()
			letter := r.held(1, "at [2]")
			as := func(actor string, to int, reason, why string) WorkflowRecord {
				t.Helper()
				got, err := r.RedriveDeadLetterAs(operator(ctx, actor), letter.ID, WorkflowRedrive{To: to, Reason: reason})
				if !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), why) || got.Outcome != "refused" {
					t.Fatalf("answered %+v, %v, want %q", got, err, why)
				}
				all := migrationsOf(t, r.Client, got.Instance)
				if last := all[len(all)-1]; last.Outcome != "refused" || !strings.Contains(last.Error, why) || last.To != to {
					t.Fatalf("recorded %+v", last)
				}
				r.ran()
				r.held(1, "at [2]")
				r.open(shopDelivery(seq, 1))
				return got
			}
			as("", 2, "1 is gone", "needs an actor")
			as("ada", 2, "", "needs a reason")
			as("ada", 1, "1 is gone", "at version 1 already")
			as("ada", 3, "1 is gone", "not at 3")
			got := as("ada", 2, "1 is gone", `effect "charge" is in doubt`)
			if got.Before == nil || len(got.Before.Effects) != 1 || got.Before.Effects[0].Status != "running" {
				t.Errorf("open before %+v", got.Before)
			}
			if err := r.ResolveEffect(ctx, fmt.Sprintf("process:notify/shop:%d", seq), "charge", json.RawMessage(`"receipt"`)); err != nil {
				t.Fatal(err)
			}
			if calls != 1 {
				t.Fatalf("%d calls while in doubt", calls)
			}
			got, err := r.RedriveDeadLetterAs(operator(ctx, "ada"), letter.ID, WorkflowRedrive{To: 2, Reason: "1 is gone"})
			if err != nil || got.Outcome != "done" || len(got.Before.Effects) != 1 || got.Before.Effects[0].Status != "done" {
				t.Fatalf("redriven %+v, %v", got, err)
			}
			r.ran("Paid@2")
			r.letters(0)
			r.open()
		})

		t.Run("not to a version that does not react to the event", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.say = func(context.Context, int, *Event) error { return errors.New("the bank is closed") }
			r.deploy(r.process(r.reaction(2, "Closed"), r.reaction(1, "Paid")))
			r.pay()
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.deploy(r.process(r.reaction(2, "Closed"), r.reaction(1, "Paid")))
			_, err := r.RedriveDeadLetterAs(operator(ctx, "ada"), r.letters(1)[0].ID, WorkflowRedrive{To: 2, Reason: "upgrade"})
			if !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "does not react to Paid") {
				t.Fatalf("answered %v", err)
			}
			r.ran()
		})
	})
}

// refusingStore fails the statements that refuse picks, in transactions too.
type refusingStore struct {
	Storage
	refuse func(sql string) bool
}

type refusingTx struct {
	Tx
	refuse func(sql string) bool
}

func (s *refusingStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return refusingTx{tx, s.refuse}, err
}

func (tx refusingTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if tx.refuse(sql) {
		return nil, errors.New("the store is gone")
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

func TestWorkflowVersionMigrationNamesWhatIsOpen(t *testing.T) {
	first, both := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2, carries: []int{1}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("waits, approvals and agent requests", func(t *testing.T) {
			agents := func(versions []int) func(*Config) {
				return func(cfg *Config) {
					cfg.Registry.Aggregates[0].Agents = []AgentDef{{Name: "helper", Kind: "k", Deadline: time.Hour, Versions: versions}}
				}
			}
			r := newVersionRig(t, store.Another(t), first)
			cfg := r.config(first)
			agents(nil)(&cfg)
			r.open(cfg)
			ref := r.begin("Item")
			until := r.clock.Now().Add(time.Hour).UTC()
			r.say = func(ctx context.Context, _ int) ([]Command, error) {
				return nil, errors.Join(WaitFor(ctx, Wait{Name: "bill", Owner: "billing", Deadline: until}), AskAgent(ctx, "helper", AgentAsk{}),
					AskApproval(ctx, Approval{Name: "spend", What: "spend it", Role: "owner", Deadline: until, AtDeadline: AtDeadlineReject}))
			}
			r.pollsTo(1, "Item@1")
			r.say = nil

			var keep Keeping
			var told WorkflowMigrating
			move := func(ctx context.Context) ([]Command, error) {
				told, _ = Migrating(ctx)
				return nil, KeepOpen(ctx, keep)
			}
			r.moves(both, 1, 2, move, agents(nil))
			all := []string{`wait "bill"`, `approval "spend"`, `agent request "helper"`}
			last := r.refused(ref, 2, append(all, "leaves out what is open")...)
			if last.Before == nil || len(last.Before.Waits) != 1 || len(last.Before.Approvals) != 1 || len(last.Before.Agents) != 1 {
				t.Errorf("open before %+v", last.Before)
			}
			if told.From != 1 || told.To != 2 || len(told.Open.Waits) != 1 || told.Open.Waits[0].Name != "bill" {
				t.Errorf("the migration was told %+v", told)
			}
			whole := Keeping{Waits: []string{"bill"}, Approvals: []string{"spend"}, Agents: []string{"helper"}}
			for i, left := range all {
				keep = whole
				*[]*[]string{&keep.Waits, &keep.Approvals, &keep.Agents}[i] = nil
				last := r.refused(ref, 2, left)
				for j, other := range all {
					if j != i && strings.Contains(last.Error, other) {
						t.Errorf("%s was named: %s", other, last.Error)
					}
				}
			}

			// one that the new version could not hear the answer of
			keep = whole
			r.moves(both, 1, 2, move, agents([]int{1}))
			r.refused(ref, 2, `agent request "helper" is open, and version 2 does not declare it`)

			r.moves(both, 1, 2, move, agents(nil))
			res := r.migrated(ref, 2)
			if !reflect.DeepEqual(res.Before.Waits, res.After.Waits) || len(res.After.Approvals) != 1 || len(res.After.Agents) != 1 {
				t.Errorf("kept %+v of %+v", res.After, res.Before)
			}
			r.pollsTo(1, "Item@2")
			if a, ok := r.told[0].Approval("spend"); !ok || a.Status != ApprovalOpen || len(r.told[0].Agents) != 1 || !holdsWait(r.told[0].Waiting, "bill") {
				t.Errorf("the look was told %+v", r.told[0])
			}
		})

		t.Run("a declared deadline", func(t *testing.T) {
			holds := func(AggregateState) bool { return true }
			deadlines := func(cfg *Config) {
				cfg.Registry.Aggregates[0].Deadlines = []DeadlineDef{{Name: "old", After: time.Hour, Holds: holds, Versions: []int{1}}, {Name: "new", After: time.Hour, Holds: holds, Versions: []int{2}}}
			}
			r := newVersionRig(t, store.Another(t), first)
			ref := r.begin("Item")
			end := false
			r.moves(both, 1, 2, func(ctx context.Context) ([]Command, error) {
				if end {
					StopWaiting(ctx, DeadlineWait("old"))
					return nil, nil
				}
				return nil, KeepOpen(ctx, Keeping{Waits: []string{DeadlineWait("old")}})
			}, deadlines)
			r.pollsTo(1, "Item@1")
			r.refused(ref, 2, `wait "deadline:old" is of a deadline that version 2 does not declare`)
			end = true
			r.migrated(ref, 2)
			r.pollsTo(1, "Item@2")
			if w := r.due(ref).Waits; len(w) != 1 || w[0].Name != DeadlineWait("new") {
				t.Errorf("waits %+v", w)
			}
		})

		t.Run("resources", func(t *testing.T) {
			h := newBuilds(t, store.Another(t))
			h.running()
			ref := ChildRef{h.in.aggregate, h.in.namespace, h.in.id}
			var say func(context.Context) error
			versioned := func(egress []int) func(*Config) {
				return func(cfg *Config) {
					l := cfg.Registry.Aggregates[0]
					l.Version, l.Looks = 2, map[int]LookFunc{1: l.Look, 2: l.Look}
					l.Migrations = []LoopMigrationDef{{From: 1, To: 2, Migrate: func(ctx context.Context) ([]Command, error) { return nil, say(ctx) }}}
					for i := range l.Resources {
						if l.Resources[i].Name == "egress" {
							l.Resources[i].Versions = egress
						}
					}
				}
			}
			records := 0
			run := func(token string) (WorkflowMigrationResult, error) {
				return h.MigrateWorkflow(operator(ctx, "ada"), ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: token})
			}
			token := func() string {
				in, ok, err := h.InspectWorkflow(ctx, ref)
				if err != nil || !ok {
					t.Fatalf("inspected ok=%t %v", ok, err)
				}
				return in.Token
			}
			refused := func(why ...string) {
				t.Helper()
				before := kept(t, h.Client)
				_, err := run(token())
				refusedMigration(t, h.Client, ref, before, records, err, why...)
				records++
				h.want("egress/1 hold running, pod/1 hold running", "")
			}
			h.deploy(versioned([]int{1}))
			say = nothing
			refused(`resource "egress"`, `resource "pod"`)
			say = func(ctx context.Context) error { return KeepOpen(ctx, Keeping{Resources: []string{"egress"}}) }
			refused(`resource "pod"`, `resource "egress" is not declared by version 2`)
			say = func(ctx context.Context) error {
				return errors.Join(KeepOpen(ctx, Keeping{Resources: []string{"egress", "pod"}}), Release(ctx, "egress"))
			}
			refused(`resource "egress" is both kept and ended`)

			say = func(ctx context.Context) error {
				return errors.Join(KeepOpen(ctx, Keeping{Resources: []string{"pod"}}), Release(ctx, "egress"))
			}
			res, err := run(token())
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Before.Resources) != 2 || len(res.After.Resources) != 2 || res.After.Resources[0].Status != ResourceStopping || res.After.Resources[1].Status != ResourceRunning {
				t.Errorf("before %+v, after %+v", res.Before.Resources, res.After.Resources)
			}
			h.work()
			h.want("egress/1 release released, pod/1 hold running", "stop egress/1")
		})

		t.Run("operations", func(t *testing.T) {
			at := deliveryNow()
			r := newOperationRig(t, store, at, opPlan(t, at.Add(24*time.Hour), "a dns", "b person a"), OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "operations"}})
			r.deploy(opBuild{loop: first, kinds: strings.Fields(opKindsBuild)})
			r.ref = r.begin("Item")
			r.lookNow()
			var keep Keeping
			second := loopAt{name: "Item", version: 2}
			r.deploy(opBuild{loop: second, kinds: strings.Fields(opKindsBuild)})
			r.clock.Jump(time.Minute)
			r.pollsTo(1)
			if hold := r.run().Hold; hold == nil || hold.Code != NoWorkflowHandler {
				t.Fatalf("the operation is not held: %+v", hold)
			}
			hook := func(cfg *Config) {
				cfg.Registry.Aggregates[0].Migrations = []LoopMigrationDef{{From: 1, To: 2, Migrate: func(ctx context.Context) ([]Command, error) { return nil, KeepOpen(ctx, keep) }}}
			}
			cfg := r.config(second)
			hook(&cfg)
			r.open(cfg)
			if last := r.versionRig.refused(r.ref, 2, `operation "A"`); len(last.Before.Operations) != 1 || last.Before.Operations[0].Version != 1 {
				t.Errorf("open before %+v", last.Before)
			}
			if r.run().Hold == nil {
				t.Fatal("a refusal ended the hold")
			}
			keep.Operations = []string{"A"}
			res := r.versionRig.migrated(r.ref, 2)
			var by int
			if err := r.db.QueryRow(ctx, `SELECT advanced_by FROM loom_operation_runs`).Scan(&by); err != nil || by != 2 {
				t.Errorf("advanced by %d, %v", by, err)
			}
			if len(res.After.Operations) != 1 || res.After.Operations[0].Version != 2 || r.run().Hold != nil {
				t.Errorf("after %+v, hold %+v", res.After, r.run().Hold)
			}
			r.free(r.ref)
			if r.lookNow(); !slices.Equal(r.looks, []string{"Item@2"}) || r.turn.Held != nil {
				t.Errorf("looks %v, turn %+v", r.looks, r.turn)
			}
		})

		t.Run("only what a migration can say", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), first)
			ref := r.begin("Item")
			r.pollsTo(1, "Item@1")
			var say func(context.Context) error
			r.moves(both, 1, 2, func(ctx context.Context) ([]Command, error) { return nil, say(ctx) })
			say = func(ctx context.Context) error { LookDone(ctx); return nil }
			r.refused(ref, 2, "cannot end the loop")
			say = func(ctx context.Context) error {
				return AskApproval(ctx, Approval{Name: "spend", What: "it", Role: "owner", Deadline: r.clock.Now().Add(time.Hour), AtDeadline: AtDeadlineReject})
			}
			r.refused(ref, 2, "cannot ask for an approval")
			if err := KeepOpen(ctx, Keeping{}); err == nil {
				t.Error("KeepOpen outside a migration")
			}
		})
	})
}

func TestWorkflowVersionMigrationLosesItsLease(t *testing.T) {
	first, both := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2, carries: []int{1}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, c := range []struct {
			name   string
			during func(r *versionRig, ref ChildRef) error
			why    string
			lease  bool // somebody else has it
		}{
			{"taken by another", func(r *versionRig, _ ChildRef) error {
				w05Exec(r.t, r.Client, `UPDATE loom_loop_due SET leased_until=leased_until + interval '1 second', lease_worker='another'`)
				return nil
			}, "the lease of the instance was lost", true},
			{"cleared by an operator", func(r *versionRig, _ ChildRef) error {
				w05Exec(r.t, r.Client, `UPDATE loom_loop_due SET leased_until=NULL`)
				return nil
			}, "the lease of the instance was lost", false},
			{"expired", func(r *versionRig, _ ChildRef) error { r.clock.Jump(loopLease + time.Second); return nil }, "", false},
			{"an error", func(*versionRig, ChildRef) error { return errors.New("no price for it") }, "no price for it", false},
			{"a panic", func(*versionRig, ChildRef) error { panic("nil map") }, "the migration panicked: nil map", false},
		} {
			t.Run(c.name, func(t *testing.T) {
				r := newVersionRig(t, store.Another(t), first)
				ref := r.begin("Item")
				r.pollsTo(1, "Item@1")
				r.moves(both, 1, 2, func(ctx context.Context) ([]Command, error) {
					cmd := joins(ctx)
					return []Command{cmd}, errors.Join(WaitFor(ctx, Wait{Name: "new", Owner: "me", Deadline: r.clock.Now().Add(time.Hour)}), c.during(r, ref))
				})
				before := kept(t, r.Client)
				_, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: r.inspected(ref).Token})
				if c.lease {
					if d := r.due(ref); !strings.Contains(fmt.Sprint(r.lease()), "another") || d.Version != 1 {
						t.Fatalf("the other's lease was ended: %v %+v", r.lease(), d)
					}
					w05Exec(t, r.Client, `UPDATE loom_loop_due SET leased_until=NULL`)
				}
				refusedMigration(t, r.Client, ref, before, 0, err, c.why)
				r.moves(both, 1, 2, func(context.Context) ([]Command, error) { return nil, nil })
				r.migrated(ref, 2)
			})
		}

		t.Run("held by a look", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), first)
			ref := r.begin("Item")
			r.moves(both, 1, 2, func(context.Context) ([]Command, error) { t.Error("it ran"); return nil, nil })
			token := r.inspected(ref).Token
			r.say = func(context.Context, int) ([]Command, error) {
				if _, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: token}); !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "is being looked at") {
					t.Errorf("during a look: %v", err)
				}
				return nil, nil
			}
			r.pollsTo(1, "Item@1")
			r.wantAudit(ref, "migrate refused 1>2 by 2")
		})

		// What others change meanwhile stays, and the migration changes nothing.
		for name, during := range map[string]func(r *versionRig, ref ChildRef) error{
			"an event": func(r *versionRig, ref ChildRef) error { r.event(ref); return nil },
			"an approval": func(r *versionRig, ref ChildRef) error {
				return r.AskApproval(r.t.Context(), "Item", "ns", ref.ID, Approval{Name: "spend", What: "it", Role: "owner", Deadline: r.clock.Now().Add(time.Hour), AtDeadline: AtDeadlineReject})
			},
			"a wait that ended": func(r *versionRig, ref ChildRef) error {
				return r.EndWait(r.t.Context(), "Item", "ns", ref.ID, "bill")
			},
		} {
			t.Run("changed by "+name, func(t *testing.T) {
				r := newVersionRig(t, store.Another(t), first)
				ref := r.begin("Item")
				r.say = func(ctx context.Context, _ int) ([]Command, error) {
					return nil, WaitFor(ctx, Wait{Name: "bill", Owner: "billing", Deadline: r.clock.Now().Add(time.Hour)})
				}
				r.pollsTo(1, "Item@1")
				var before string
				r.moves(both, 1, 2, func(ctx context.Context) ([]Command, error) {
					err := during(r, ref) // not with ctx: it is somebody else
					before = withoutLease(kept(t, r.Client))
					return []Command{joins(ctx)}, errors.Join(err, KeepOpen(ctx, Keeping{Waits: []string{"bill"}}))
				})
				old := r.inspected(ref).Token
				_, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: old})
				if !errors.Is(err, ErrWorkflowChanged) || !errors.Is(err, ErrWorkflowMigrationRefused) {
					t.Fatalf("answered %v", err)
				}
				if after := withoutLease(kept(t, r.Client)); after != before {
					t.Fatalf("changed\n%s\nto\n%s", before, after)
				}
				r.wantAudit(ref, "migrate refused 1>2 by 2")
				// and the old token is of no use
				if _, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: old}); !errors.Is(err, ErrWorkflowChanged) {
					t.Fatalf("the old token: %v", err)
				}
			})
		}
	})
}

// withoutLease drops whether a row is leased, which is the last column.
func withoutLease(s string) string {
	return strings.NewReplacer("true]", "]", "false]", "]", " 1]", "]", " 0]", "]").Replace(s)
}

func (r *versionRig) lease() (worker string) {
	r.t.Helper()
	if err := r.db.QueryRow(r.t.Context(), `SELECT coalesce(lease_worker,'') FROM loom_loop_due`).Scan(&worker); err != nil {
		r.t.Fatal(err)
	}
	return worker
}
