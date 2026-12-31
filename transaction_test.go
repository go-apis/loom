package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// Item is an aggregate with everything a command to one can write: @pii
// events, a snapshot, a table row and an outbox row. Note is a record.

type txnItem struct {
	Name   string `json:"name"`
	Secret string `json:"secret"`
	N      int64  `json:"n"`
}

func (s *txnItem) Fold(_ string, data any) error {
	e := data.(*txnItemSet)
	s.Name, s.Secret = e.Name, e.Secret
	s.N++
	return nil
}

type txnItemSet struct {
	Name   string `json:"name"`
	Secret string `json:"secret"`
}

func (*txnItemSet) LoomEvent() string { return "ItemSet" }

type txnNote struct {
	Text   string `json:"text"`
	Secret string `json:"secret"`
	Writes int    `json:"writes"`
}

type txnNoteWritten struct {
	Text string `json:"text"`
}

func (*txnNoteWritten) LoomEvent() string { return "NoteWritten" }

type txnSetItem struct {
	CommandBase
	Name string
	// during runs in the handler
	during func(context.Context) error
	to     string // the command, SetItem when empty
	spoils bool   // the handler changes the state it is given, before during
}

func (c *txnSetItem) LoomCommand() string { return cmp.Or(c.to, "SetItem") }

type txnWriteNote struct {
	CommandBase
	Text   string
	Quiet  bool // changes the row without an event
	during func(context.Context) error
	// halfway runs once the handler has changed the state
	halfway func(context.Context) error
}

func (*txnWriteNote) LoomCommand() string { return "WriteNote" }

func txnRegistry() *Registry {
	table := sqtTable("Item", "loom_t_txn_item", []TableColumn{{Name: "name", Type: "text"}, {Name: "n", Type: "bigint"}}, nil)
	table.Values = func(state EntityState) []any {
		s := state.(*txnItem)
		return []any{s.Name, s.N}
	}
	return &Registry{
		Service: "txn",
		Aggregates: []*AggregateDef{{
			Name: "Item", NewState: func() AggregateState { return &txnItem{} }, SnapshotEvery: 2, StatePII: []string{"secret"},
			Commands: []*CommandDef{{Name: "SetItem", New: func() Command { return &txnSetItem{} }, Emits: []string{"ItemSet"},
				Handle: func(ctx context.Context, state AggregateState, cmd Command) ([]any, error) {
					c := cmd.(*txnSetItem)
					if c.spoils {
						s := state.(*txnItem)
						s.Name, s.N = "spoiled", s.N+100
					}
					if c.during != nil {
						if err := c.during(ctx); err != nil {
							return nil, err
						}
					}
					return []any{&txnItemSet{Name: c.Name, Secret: "secret of " + c.Name}}, nil
				}}},
		}},
		Records: []*RecordDef{{
			Name: "Note", NewState: func() any { return &txnNote{} }, StatePII: []string{"secret"},
			Commands: []*RecordCommandDef{{Name: "WriteNote", New: func() Command { return &txnWriteNote{} }, Emits: []string{"NoteWritten"},
				Handle: func(ctx context.Context, state any, cmd Command) ([]any, error) {
					c, s := cmd.(*txnWriteNote), state.(*txnNote)
					if c.during != nil {
						if err := c.during(ctx); err != nil {
							return nil, err
						}
					}
					s.Text, s.Secret = c.Text, "secret of "+c.Text
					s.Writes++
					if c.halfway != nil {
						if err := c.halfway(ctx); err != nil {
							return nil, err
						}
					}
					if c.Quiet {
						return nil, nil
					}
					return []any{&txnNoteWritten{Text: c.Text}}, nil
				}}},
		}},
		Events: []*EventDef{
			{Name: "ItemSet", SchemaVersion: 1, Publish: true, PII: []string{"secret"}, New: func() any { return &txnItemSet{} }},
			{Name: "NoteWritten", SchemaVersion: 1, New: func() any { return &txnNoteWritten{} }},
		},
		Policies: []*ReactorDef{{Name: "NoteEcho", Events: []string{"ItemSet"},
			React: func(_ context.Context, e *Event) ([]Command, error) {
				if e.Data.(*txnItemSet).Name != "echo" {
					return nil, nil
				}
				return []Command{writeNote(e.Namespace, e.AggregateID, "echoed")}, nil
			}}},
		Tables: []*TableDef{table},
	}
}

func setItem(ns string, id uuid.UUID, name string) *txnSetItem {
	return &txnSetItem{CommandBase: CommandBase{Namespace: ns, AggregateID: id}, Name: name}
}

func writeNote(ns string, id uuid.UUID, text string) *txnWriteNote {
	return &txnWriteNote{CommandBase: CommandBase{Namespace: ns, AggregateID: id}, Text: text}
}

// txnCountedStorage counts the statements it is given, a savepoint as one.
type txnCountedStorage struct {
	Storage
	n atomic.Int64
}

func (s *txnCountedStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.n.Add(1)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *txnCountedStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.n.Add(1)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *txnCountedStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.n.Add(1)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *txnCountedStorage) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return &txnCountedTx{tx, &s.n}, err
}

type txnCountedTx struct {
	Tx
	n *atomic.Int64
}

func (t *txnCountedTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	t.n.Add(1)
	return t.Tx.Query(ctx, sql, args...)
}

func (t *txnCountedTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	t.n.Add(1)
	return t.Tx.QueryRow(ctx, sql, args...)
}

func (t *txnCountedTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	t.n.Add(1)
	return t.Tx.Exec(ctx, sql, args...)
}

func (t *txnCountedTx) Begin(ctx context.Context) (Tx, error) {
	t.n.Add(1)
	tx, err := t.Tx.Begin(ctx)
	return &txnCountedTx{tx, t.n}, err
}

type txnFixture struct {
	*Client
	store e2e.ResourceStore
}

func (f *txnFixture) open(t *testing.T) *Client {
	t.Helper()
	keys, err := LocalKeys(make([]byte, 32)) // disposable test database only
	if err != nil {
		t.Fatal(err)
	}
	return openResourceTest(t, Config{DB: f.store.DB, SQLitePath: f.store.SQLitePath, Generation: -1, Registry: txnRegistry(), Keys: keys})
}

func (f *txnFixture) begin(t *testing.T) *Transaction {
	t.Helper()
	tx, err := f.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// rows is what a query answers, a line per row.
func (f *txnFixture) rows(t *testing.T, q querier, sql string, args ...any) []string {
	t.Helper()
	var out []string
	rows, err := q.Query(t.Context(), sql, args...)
	if err := eachRow(rows, err, func(row ScanRow) error {
		var line string
		err := row.Scan(&line)
		out = append(out, line)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// written counts the rows of every table a unit of work writes, and the
// caller's own.
func (f *txnFixture) written(t *testing.T, q querier) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, table := range []string{"loom_events", "loom_records", "loom_snapshots", "loom_outbox", "loom_keys", "loom_timers",
		"loom_batches", "loom_batch_items", "loom_t_txn_item", "loom_idempotency", "import_progress"} {
		var n int
		if err := q.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
			t.Fatal(table, err)
		}
		out[table] = n
	}
	return out
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestProductGapG51(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := &txnFixture{store: store}
		f.Client = f.open(t)
		must(t, f.Migrate(t.Context()))
		_, err := f.db.Exec(t.Context(), `CREATE TABLE import_progress (job text PRIMARY KEY, done bigint NOT NULL)`)
		must(t, err)
		t.Run("rollback", f.rollback)
		t.Run("statements", f.statements)
		t.Run("order", f.order)
		t.Run("unfinished", f.unfinished)
		t.Run("uncopied", f.uncopied)
		t.Run("as Dispatch", f.asDispatch)
		t.Run("conflicts", f.conflicts)
		t.Run("reads", f.reads)
		t.Run("savepoints", f.savepoints)
		t.Run("cut short", f.cutShort)
		t.Run("idempotency", f.idempotency)
		t.Run("other streams", f.otherStreams)
	})
}

// rollback is the reproduction: many streams and records with the caller's
// progress, rolled back, and then committed.
func (f *txnFixture) rollback(t *testing.T) {
	ctx := t.Context()
	wake, unwatch := f.Watch()
	defer unwatch()
	notified := func() bool { return false }
	if f.pool != nil { // another instance hears of it by NOTIFY
		conn, err := f.pool.Acquire(ctx)
		must(t, err)
		defer conn.Release()
		_, err = conn.Exec(ctx, `LISTEN "loom_txn"`)
		must(t, err)
		defer func() { _, _ = conn.Exec(context.Background(), `UNLISTEN *`) }()
		pings := make(chan struct{}, 16)
		lctx, stop := context.WithCancel(ctx)
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			for {
				if _, err := conn.Conn().WaitForNotification(lctx); err != nil {
					return
				}
				pings <- struct{}{}
			}
		}()
		defer func() { stop(); <-stopped }()
		notified = func() bool {
			select {
			case <-pings:
				return true
			case <-time.After(300 * time.Millisecond):
				return false
			}
		}
	}
	quiet := func(when string) {
		t.Helper()
		if len(wake) != 0 || len(f.relayNudge) != 0 || len(f.batchNudge) != 0 || len(f.readerNudge) != 0 || notified() {
			t.Fatalf("%s: a follower was woken", when)
		}
	}

	ids := make([]uuid.UUID, 40)
	var cmds []Command
	for i := range ids {
		ids[i] = uuid.New()
		cmds = append(cmds, setItem("a", ids[i], fmt.Sprint("one ", i)), setItem("a", ids[i], fmt.Sprint("two ", i)), writeNote("a", ids[i], fmt.Sprint("note ", i)))
	}
	cmds = append(cmds, After(setItem("a", ids[0], "later"), time.Hour), AsBatch(setItem("a", ids[1], "batched")))
	work := func(tx *Transaction) {
		t.Helper()
		_, err := tx.Exec(ctx, `INSERT INTO import_progress (job, done) VALUES ($1, 0)`, "import")
		must(t, err)
		must(t, tx.Dispatch(ctx, cmds...))
		_, err = tx.Exec(ctx, `UPDATE import_progress SET done = done + $2 WHERE job = $1`, "import", len(cmds))
		must(t, err)
	}
	want := map[string]int{"loom_events": 120, "loom_records": 40, "loom_snapshots": 40, "loom_outbox": 80, "loom_keys": 40, "loom_timers": 1,
		"loom_batches": 1, "loom_batch_items": 1, "loom_t_txn_item": 40, "loom_idempotency": 0, "import_progress": 1}

	before := f.written(t, f.db)
	tx := f.begin(t)
	work(tx)
	if got := f.written(t, tx); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("in the transaction: %v, want %v", got, want)
	}
	quiet("before the end")
	must(t, tx.Rollback(ctx))
	if got := f.written(t, f.db); fmt.Sprint(got) != fmt.Sprint(before) {
		t.Fatalf("after the rollback: %v, want %v", got, before)
	}
	quiet("after the rollback")
	f.dekMu.Lock()
	cached := len(f.deks) + len(f.keyHomes)
	f.dekMu.Unlock()
	if cached != 0 {
		t.Fatalf("%d keys cached that were rolled back", cached)
	}

	tx = f.begin(t)
	work(tx)
	quiet("before the commit")
	must(t, tx.Commit(ctx))
	if len(wake) == 0 || len(f.relayNudge) == 0 || len(f.batchNudge) == 0 || (f.pool != nil && !notified()) {
		t.Fatal("the commit woke nobody")
	}
	<-wake
	must(t, tx.Rollback(ctx)) // the deferred one does nothing
	if got := f.written(t, f.db); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after the commit: %v, want %v", got, want)
	}

	// what is sealed opens with the stored keys
	other := f.open(t)
	items, err := other.LoadMany(ctx, "Item", "a", ids)
	must(t, err)
	notes, err := other.Records(ctx, "Note", "a", ids)
	must(t, err)
	for i, id := range ids {
		if got, want := *items[id].State.(*txnItem), (txnItem{fmt.Sprint("two ", i), fmt.Sprint("secret of two ", i), 2}); got != want || items[id].Version != 2 {
			t.Fatalf("item %d = %+v at %d", i, got, items[id].Version)
		}
		if got, want := *notes[id].(*txnNote), (txnNote{fmt.Sprint("note ", i), fmt.Sprint("secret of note ", i), 1}); got != want {
			t.Fatalf("note %d = %+v", i, got)
		}
	}

	// a transaction without a dispatch has nothing to tell
	tx = f.begin(t)
	_, err = tx.Exec(ctx, `UPDATE import_progress SET done = 0`)
	must(t, err)
	must(t, tx.Commit(ctx))
	if len(wake) != 0 {
		t.Fatal("woken for no event")
	}
}

func (f *txnFixture) statements(t *testing.T) {
	ctx := t.Context()
	c := f.open(t)
	counted := &txnCountedStorage{Storage: c.db}
	c.db = counted
	count := func(run func()) int64 {
		counted.n.Store(0)
		run()
		return counted.n.Load()
	}
	// what n streams of each kind cost: created, changed twice over and read
	measure := func(n int) (create, change, load, records int64) {
		ids := make([]uuid.UUID, n)
		var first, again []Command
		for i := range ids {
			ids[i] = uuid.New()
			first = append(first, setItem("s", ids[i], "one"), writeNote("s", ids[i], "one"))
			again = append(again, setItem("s", ids[i], "two"), setItem("s", ids[i], "three"), writeNote("s", ids[i], "two"), writeNote("s", ids[i], "three"))
		}
		dispatch := func(cmds []Command) func() {
			return func() {
				tx, err := c.Begin(ctx)
				must(t, err)
				defer tx.Rollback(ctx)
				must(t, tx.Dispatch(ctx, cmds...))
				must(t, tx.Commit(ctx))
			}
		}
		create, change = count(dispatch(first)), count(dispatch(again))
		load = count(func() {
			got, err := c.LoadMany(ctx, "Item", "s", ids)
			must(t, err)
			if len(got) != n || got[ids[n-1]].Version != 3 {
				t.Fatalf("loaded %d at %d", len(got), got[ids[n-1]].Version)
			}
		})
		records = count(func() {
			got, err := c.Records(ctx, "Note", "s", ids)
			must(t, err)
			if len(got) != n || got[ids[n-1]].(*txnNote).Writes != 3 {
				t.Fatalf("%d records", len(got))
			}
		})
		return
	}
	measure(2)
	type cost struct{ create, change, load, records int64 }
	of := func(n int) (c cost) {
		c.create, c.change, c.load, c.records = measure(n)
		return
	}
	small, batch, four := of(4), of(streamBatch/4), of(streamBatch)
	t.Logf("statements for %d streams of each kind %+v, %d %+v, %d %+v", 4, small, streamBatch/4, batch, streamBatch, four)
	if small.create != batch.create || small.change != batch.change {
		t.Errorf("a batch's statements grew with its streams: %+v, then %+v", small, batch)
	}
	// keys the first read finds are cached, so compare reads of one batch
	if small.load != batch.load || small.records != batch.records || four.load != batch.load || four.records != batch.records {
		t.Errorf("a read's statements grew with its ids: %+v, %+v, %+v", small, batch, four)
	}
	// 4 times the streams are 2 batches to create and 4 to change
	if four.create > 2*batch.create || four.change > 4*batch.change {
		t.Errorf("statements grew faster than batches: %+v, then %+v", batch, four)
	}
}

func (f *txnFixture) order(t *testing.T) {
	ctx := t.Context()
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	var cmds []Command
	var want []string
	version := map[string]int{}
	for i := range 700 { // more than one batch, each stream again and again
		id, name := ids[(i*i)%3], fmt.Sprint(i)
		kind := "Item"
		if i%5 == 0 {
			kind = "Note"
			cmds = append(cmds, writeNote("o", id, name))
		} else {
			cmds = append(cmds, setItem("o", id, name))
		}
		version[kind+id.String()]++
		want = append(want, fmt.Sprintf("%s %s %d", kind, id, version[kind+id.String()]))
	}
	tx := f.begin(t)
	must(t, tx.Dispatch(ctx, cmds...))
	must(t, tx.Commit(ctx))
	var got []string
	rows, err := f.db.Query(ctx, `SELECT aggregate_type, aggregate_id, version FROM loom_events WHERE namespace='o' ORDER BY global_seq`)
	must(t, eachRow(rows, err, func(row ScanRow) error {
		var kind string
		var id uuid.UUID
		var v int
		err := row.Scan(&kind, &id, &v)
		got = append(got, fmt.Sprintf("%s %s %d", kind, id, v))
		return err
	}))
	if !slices.Equal(got, want) {
		t.Fatalf("log order %v\nwant %v", got, want)
	}
}

// unfinished reads a stream from a handler that has changed the state it was
// given: the read sees the commands before it and nothing of its own. What
// Dispatch shows and stores is the measure.
func (f *txnFixture) unfinished(t *testing.T) {
	ctx := t.Context()
	run := func(ns string, dispatch func(...Command) error) (seen []string) {
		id := uuid.New()
		look := func(ctx context.Context) error {
			note, err := GetRecord(ctx, "Note", ns, id)
			if err != nil {
				return err
			}
			item, version, err := Load(ctx, "Item", ns, id)
			if err != nil {
				return err
			}
			row, err := GetEntity(ctx, "Item", ns, id)
			seen = append(seen, fmt.Sprintf("%+v, %+v at %d, %+v", note, item, version, row))
			return err
		}
		var cmds []Command
		for i := range 12 { // three to the record, three to the aggregate, and again
			if i%6 < 3 {
				note := writeNote(ns, id, fmt.Sprint("note ", i))
				note.Quiet, note.halfway = i%2 == 1, look
				cmds = append(cmds, note)
			} else {
				item := setItem(ns, id, fmt.Sprint("item ", i))
				item.during, item.spoils = look, true
				cmds = append(cmds, item)
			}
		}
		must(t, dispatch(cmds...))
		for _, sql := range []string{
			`SELECT type || ' ' || version FROM loom_events WHERE namespace=$1 ORDER BY global_seq`,
			`SELECT record_type || ' ' || version FROM loom_records WHERE namespace=$1`,
			`SELECT aggregate_type || ' ' || version FROM loom_snapshots WHERE namespace=$1`,
			`SELECT name || ' ' || n || ' ' || loom_version FROM loom_t_txn_item WHERE namespace=$1`,
		} {
			seen = append(seen, f.rows(t, f.db, sql, ns)...)
		}
		must(t, look(withReader(ctx, f.Client)))
		return seen
	}
	want := run("alone", func(cmds ...Command) error { return f.Dispatch(ctx, cmds...) })
	got := run("grouped", func(cmds ...Command) error {
		tx := f.begin(t)
		if err := tx.Dispatch(ctx, cmds...); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
	if !slices.Equal(got, want) {
		t.Fatalf("batched:\n%s\nDispatch:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// txnTally is a state that JSON does not carry.
type txnTally struct{ n int }

func (s *txnTally) Fold(string, any) error { s.n++; return nil }

// uncopied handles commands to one stream whose state cannot be copied.
func (f *txnFixture) uncopied(t *testing.T) {
	ctx := t.Context()
	var seen []int
	reg := &Registry{Service: "txntally", Aggregates: []*AggregateDef{{Name: "Tally", NewState: func() AggregateState { return &txnTally{} },
		Commands: []*CommandDef{{Name: "SetTally", New: func() Command { return &txnSetItem{to: "SetTally"} }, Emits: []string{"ItemSet"},
			Handle: func(_ context.Context, state AggregateState, _ Command) ([]any, error) {
				s := state.(*txnTally)
				seen = append(seen, s.n)
				s.n += 100
				return []any{&txnItemSet{}}, nil
			}}}}},
		Events: []*EventDef{{Name: "ItemSet", SchemaVersion: 1, New: func() any { return &txnItemSet{} }}}}
	c := openResourceTest(t, Config{DB: f.store.DB, SQLitePath: f.store.SQLitePath, Generation: -1, Registry: reg})
	must(t, c.Migrate(ctx))
	cmd := setItem("t", uuid.New(), "")
	cmd.to = "SetTally"
	tx, err := c.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	must(t, tx.Dispatch(ctx, cmd, cmd, cmd))
	must(t, tx.Dispatch(ctx, cmd))
	if !slices.Equal(seen, []int{0, 1, 2, 3}) {
		t.Fatalf("handled on %v", seen)
	}
}

// asDispatch compares what the batched path stores with what Dispatch does.
func (f *txnFixture) asDispatch(t *testing.T) {
	ctx := t.Context()
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New(), uuid.New()}
	cmds := func(ns string) []Command {
		quiet, alone := writeNote(ns, ids[1], "quiet"), writeNote(ns, ids[3], "alone")
		quiet.Quiet, alone.Quiet = true, true
		return []Command{
			setItem(ns, ids[0], "echo"), setItem(ns, ids[1], "one"), writeNote(ns, ids[1], "one"), setItem(ns, ids[0], "echo"),
			quiet, alone, setItem(ns, ids[2], "echo"), writeNote(ns, ids[1], "last"), setItem(ns, ids[2], "three"),
		}
	}
	for range 2 { // on new streams, then on stored ones
		must(t, f.Dispatch(ctx, cmds("one")...))
		tx := f.begin(t)
		must(t, tx.Dispatch(ctx, cmds("many")...))
		must(t, tx.Commit(ctx))
	}
	stored := func(ns string) (out []string) {
		for _, sql := range []string{
			`SELECT type || ' ' || version || ' ' || command FROM loom_events WHERE namespace=$1 ORDER BY global_seq`,
			`SELECT record_type || ' ' || version FROM loom_records WHERE namespace=$1 ORDER BY id`,
			`SELECT aggregate_type || ' ' || version FROM loom_snapshots WHERE namespace=$1 ORDER BY aggregate_id`,
			`SELECT name || ' ' || n || ' ' || loom_version FROM loom_t_txn_item WHERE namespace=$1 ORDER BY id`,
		} {
			out = append(out, f.rows(t, f.db, sql, ns)...)
		}
		for _, id := range ids {
			state, version, err := f.Load(ctx, "Item", ns, id)
			must(t, err)
			note, err := f.Record(ctx, "Note", ns, id)
			must(t, err)
			many, err := f.LoadMany(ctx, "Item", ns, []uuid.UUID{id, id})
			must(t, err)
			notes, err := f.Records(ctx, "Note", ns, []uuid.UUID{id})
			must(t, err)
			one := fmt.Sprintf("%+v %d %+v", state, version, note)
			if batched := fmt.Sprintf("%+v %d %+v", many[id].State, many[id].Version, notes[id]); batched != one || len(many) != 1 {
				t.Errorf("batched reads answer %s, single ones %s", batched, one)
			}
			out = append(out, one)
		}
		return out
	}
	if one, many := stored("one"), stored("many"); !slices.Equal(one, many) {
		t.Fatalf("batched:\n%q\nDispatch:\n%q", many, one)
	}
	if got, err := f.LoadMany(ctx, "Item", "one", nil); err != nil || got == nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	if _, err := f.LoadMany(ctx, "Nothing", "one", ids); err == nil {
		t.Fatal("an unknown aggregate was loaded")
	}
	if _, err := f.Records(ctx, "Nothing", "one", ids); err == nil {
		t.Fatal("an unknown record was read")
	}
}

// conflicts writes a stream behind the back of the batch that has loaded it.
func (f *txnFixture) conflicts(t *testing.T) {
	ctx := t.Context()
	for _, kind := range []string{"Item", "Note", "Note without event"} {
		t.Run(kind, func(t *testing.T) {
			first, id := uuid.New(), uuid.New()
			tx := f.begin(t)
			_, err := tx.Exec(ctx, `INSERT INTO import_progress (job, done) VALUES ($1, 1)`, kind)
			must(t, err)

			stream := "Item"
			var cmd Command = setItem("c", id, "mine")
			rival := Command(setItem("c", id, "rival"))
			if kind != "Item" {
				stream = "Note"
				mine, theirs := writeNote("c", id, "mine"), writeNote("c", id, "rival")
				mine.Quiet = kind != "Note"
				theirs.Quiet = mine.Quiet
				cmd, rival = mine, theirs
			}
			before := setItem("c", first, "before")
			before.during = func(ctx context.Context) error {
				if f.pool != nil {
					// another writer commits first
					return f.Dispatch(context.WithoutCancel(t.Context()), rival)
				}
				// SQLite has one writer: this transaction stands in for it
				if kind == "Note without event" {
					_, err := tx.tx.Exec(ctx, `INSERT INTO loom_records (service, namespace, record_type, id, version, data) VALUES ('txn','c','Note',$1,1,'{}')`, id)
					return err
				}
				e := &Event{Service: "txn", Namespace: "c", AggregateType: stream, AggregateID: id, Version: 1, Type: "X", SchemaVersion: 1, At: nowUTC()}
				return tx.tx.QueryRow(ctx, insertEventSQL, insertEventArgs(e, []byte("{}"))...).Scan(&e.GlobalSeq)
			}
			var conflict *ConflictError
			if err := tx.Dispatch(ctx, before, cmd); !errors.As(err, &conflict) || conflict.AggregateType != stream || conflict.AggregateID != id || conflict.Version != 1 {
				t.Fatalf("got %v", err)
			}
			if got, err := tx.LoadMany(ctx, "Item", "c", []uuid.UUID{first}); err != nil || got[first].Version != 0 {
				t.Fatalf("the refused dispatch left %+v, %v", got, err)
			}

			// the transaction goes on, on fresh state
			must(t, tx.Dispatch(ctx, setItem("c", first, "again"), cmd))
			must(t, tx.Commit(ctx))
			version := f.rows(t, f.db, `SELECT CAST(max(version) AS text) FROM (
				SELECT version FROM loom_events WHERE aggregate_type=$1 AND aggregate_id=$2
				UNION ALL SELECT version FROM loom_records WHERE record_type=$1 AND id=$2) v`, stream, id)
			want := "2"
			if f.pool == nil {
				want = "1" // the stand-in was rolled back with the dispatch
			}
			if version[0] != want {
				t.Fatalf("at version %s, want %s", version, want)
			}
			if got := f.rows(t, f.db, `SELECT job FROM import_progress WHERE job=$1`, kind); len(got) != 1 {
				t.Fatal("the caller's progress is gone")
			}
		})
	}
}

// reads is what a handler sees of the commands before it.
func (f *txnFixture) reads(t *testing.T) {
	ctx := t.Context()
	a, b := uuid.New(), uuid.New()
	last := setItem("r", b, "reader")
	looked := false
	last.during = func(ctx context.Context) error {
		state, version, err := Load(ctx, "Item", "r", a)
		if err != nil || version != 1 || state.(*txnItem).Name != "seen" {
			return fmt.Errorf("item %+v at %d: %v", state, version, err)
		}
		note, err := GetRecord(ctx, "Note", "r", a)
		if err != nil || note == nil || note.(*txnNote).Text != "seen" {
			return fmt.Errorf("note %+v: %v", note, err)
		}
		rows, err := QueryEntities(ctx, "Item", Query{Namespace: "r"})
		if err != nil || len(rows) != 1 {
			return fmt.Errorf("%d rows: %v", len(rows), err)
		}
		looked = true
		return nil
	}
	tx := f.begin(t)
	must(t, tx.Dispatch(ctx, setItem("r", a, "seen"), writeNote("r", a, "seen"), last, writeNote("r", a, "unseen")))
	if !looked {
		t.Fatal("the handler did not read")
	}
	notes, err := tx.Records(ctx, "Note", "r", []uuid.UUID{a, b})
	must(t, err)
	if len(notes) != 1 || notes[a].(*txnNote).Text != "unseen" || notes[a].(*txnNote).Writes != 2 {
		t.Fatalf("records in the transaction: %+v", notes)
	}
	outside, err := f.Records(ctx, "Note", "r", []uuid.UUID{a})
	must(t, err)
	if len(outside) != 0 {
		t.Fatal("uncommitted record read outside")
	}

	// a handler's refusal undoes its dispatch only
	refused := errors.New("refused")
	no := setItem("r", b, "no")
	no.during = func(context.Context) error { return refused }
	if err := tx.Dispatch(ctx, setItem("r", a, "undone"), no); !errors.Is(err, refused) {
		t.Fatal(err)
	}
	must(t, tx.Commit(ctx))
	if _, version, err := f.Load(ctx, "Item", "r", a); err != nil || version != 1 {
		t.Fatal(version, err)
	}
}

func (f *txnFixture) savepoints(t *testing.T) {
	ctx := t.Context()
	kept, dropped := uuid.New(), uuid.New()
	wake, unwatch := f.Watch()
	defer unwatch()
	tx := f.begin(t)

	sp, err := tx.Begin(ctx)
	must(t, err)
	must(t, sp.Dispatch(ctx, setItem("p", dropped, "dropped"), writeNote("p", dropped, "dropped")))
	must(t, sp.Rollback(ctx))
	if tx.appended {
		t.Fatal("a rolled back savepoint is announced")
	}
	sp, err = tx.Begin(ctx)
	must(t, err)
	must(t, sp.Dispatch(ctx, setItem("p", kept, "kept"), writeNote("p", kept, "kept")))
	must(t, sp.Commit(ctx))
	must(t, sp.Rollback(ctx))
	if len(wake) != 0 {
		t.Fatal("woken by a savepoint")
	}
	if err := sp.Dispatch(ctx, setItem("p", kept, "late")); err == nil {
		t.Fatal("dispatched on a savepoint that has ended")
	}
	must(t, tx.Commit(ctx))
	if len(wake) == 0 {
		t.Fatal("the commit woke nobody")
	}
	got, err := f.LoadMany(ctx, "Item", "p", []uuid.UUID{kept, dropped})
	must(t, err)
	if got[kept].Version != 1 || got[dropped].Version != 0 {
		t.Fatalf("%+v", got)
	}
}

// cutShort ends the context of a dispatch and of a statement: the
// transaction must not commit without them.
func (f *txnFixture) cutShort(t *testing.T) {
	ctx := t.Context()
	before := f.written(t, f.db)
	for name, cut := range map[string]func(context.Context, context.CancelFunc, *Transaction) error{
		"dispatch": func(ctx context.Context, cancel context.CancelFunc, tx *Transaction) error {
			cmd := setItem("x", uuid.New(), "second")
			cmd.during = func(ctx context.Context) error {
				cancel()
				_, _, err := Load(ctx, "Item", "x", uuid.New())
				return err
			}
			return tx.Dispatch(ctx, setItem("x", uuid.New(), "first"), cmd)
		},
		"statement": func(ctx context.Context, cancel context.CancelFunc, tx *Transaction) error {
			cancel()
			_, err := tx.Exec(ctx, `UPDATE import_progress SET done = 9`)
			return err
		},
	} {
		tx := f.begin(t)
		must(t, tx.Dispatch(ctx, setItem("x", uuid.New(), "whole")))
		_, err := tx.Exec(ctx, `INSERT INTO import_progress (job, done) VALUES ('cut', 1)`)
		must(t, err)
		cctx, cancel := context.WithCancel(ctx)
		if err := cut(cctx, cancel, tx); err == nil {
			t.Fatalf("%s: not cut short", name)
		}
		if tx.broken != nil {
			if err := tx.Commit(ctx); err == nil {
				t.Fatalf("%s: committed", name)
			}
		} else {
			// only the dispatch was undone
			must(t, tx.Rollback(ctx))
		}
		if got := f.written(t, f.db); fmt.Sprint(got) != fmt.Sprint(before) {
			t.Fatalf("%s: %v, want %v", name, got, before)
		}
	}
	if _, err := f.Begin(context.WithValue(ctx, planKey{}, &planRun{})); err == nil {
		t.Fatal("began while planning")
	}
}

func (f *txnFixture) idempotency(t *testing.T) {
	id := uuid.New()
	ctx, replayed := WithIdempotencyKey(t.Context(), "import-1")
	for i := range 2 {
		tx := f.begin(t)
		must(t, tx.Dispatch(ctx, setItem("i", id, "once"), writeNote("i", id, "once")))
		must(t, tx.Commit(ctx))
		if replayed() != (i == 1) {
			t.Fatal("replayed", replayed())
		}
	}
	if _, version, err := f.Load(t.Context(), "Item", "i", id); err != nil || version != 1 {
		t.Fatal(version, err)
	}
}

// otherStreams batches what a stream can have beside events: a former
// record's baseline, a @loop's due row and archived payloads.
func (f *txnFixture) otherStreams(t *testing.T) {
	ctx := t.Context()
	aggregate := func(name string) *AggregateDef {
		return &AggregateDef{Name: name, NewState: func() AggregateState { return &txnItem{} },
			Commands: []*CommandDef{{Name: "Set" + name, New: func() Command { return &txnSetItem{to: "Set" + name} }, Emits: []string{"ItemSet"},
				Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					return []any{&txnItemSet{Name: cmd.(*txnSetItem).Name}}, nil
				}}}}
	}
	trip, entry := aggregate("Trip"), aggregate("Entry")
	trip.Look = func(context.Context) ([]Command, error) { return nil, nil }
	trip.FormerRecord = &FormerRecord{Record: "OldTrip", Map: func(raw json.RawMessage) (AggregateState, error) {
		s := &txnItem{}
		return s, json.Unmarshal(raw, s)
	}}
	entry.ArchiveDays = 1
	reg := &Registry{Service: "txnother", Aggregates: []*AggregateDef{trip, entry},
		Events: []*EventDef{{Name: "ItemSet", SchemaVersion: 1, New: func() any { return &txnItemSet{} }}}}
	c := openResourceTest(t, Config{DB: f.store.DB, SQLitePath: f.store.SQLitePath, Generation: -1, Registry: reg})
	must(t, c.Migrate(ctx))
	former := func(id uuid.UUID) {
		t.Helper()
		_, err := c.db.Exec(ctx, `INSERT INTO loom_records (service, namespace, record_type, id, version, data) VALUES ('txnother','t','OldTrip',$1,5,$2)`, id, `{"name":"old","n":10}`)
		must(t, err)
	}
	migrated, fresh, waiting := uuid.New(), uuid.New(), uuid.New()
	former(migrated)
	_, err := c.MigrateRecords(ctx, "Trip")
	must(t, err)
	former(waiting)

	tx, err := c.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	set := func(name string, id uuid.UUID) Command {
		cmd := setItem("t", id, "new")
		cmd.to = "Set" + name
		return cmd
	}
	var refused *RecordNotMigratedError
	if err := tx.Dispatch(ctx, set("Trip", fresh), set("Trip", waiting)); !errors.As(err, &refused) || refused.ID != waiting {
		t.Fatal(err)
	}
	must(t, tx.Dispatch(ctx, set("Trip", migrated), set("Trip", fresh), set("Entry", migrated), set("Entry", fresh), set("Entry", fresh)))
	must(t, tx.Dispatch(withOwnLook(ctx, loopInstance{"Trip", "t", fresh}), set("Trip", migrated), set("Trip", fresh)))
	must(t, tx.Commit(ctx))

	due := f.rows(t, c.db, `SELECT event_version || ' ' || outside_version FROM loom_loop_due WHERE service='txnother' AND aggregate_id IN ($1, $2)
		ORDER BY outside_version DESC`, migrated, fresh)
	if !slices.Equal(due, []string{"2 2", "2 1"}) {
		t.Fatalf("due rows %q", due)
	}
	_, err = c.db.Exec(ctx, `UPDATE loom_events SET at=$1 WHERE service='txnother'`, time.Now().Add(-72*time.Hour))
	must(t, err)
	if n, err := c.ArchiveEvents(ctx, "Entry"); err != nil || n != 3 {
		t.Fatalf("archived %d: %v", n, err)
	}
	for _, name := range []string{"Trip", "Entry"} {
		ids := []uuid.UUID{migrated, fresh}
		got, err := c.LoadMany(ctx, name, "t", ids)
		must(t, err)
		for _, id := range ids {
			state, version, err := c.Load(ctx, name, "t", id)
			must(t, err)
			if version == 0 || got[id].Version != version || *got[id].State.(*txnItem) != *state.(*txnItem) {
				t.Errorf("%s: %+v at %d, Load has %+v at %d", name, got[id].State, got[id].Version, state, version)
			}
		}
	}
	if got, err := c.LoadMany(ctx, "Trip", "t", []uuid.UUID{migrated}); err != nil || got[migrated].State.(*txnItem).N != 12 {
		t.Fatalf("folded without its baseline: %+v, %v", got, err)
	}
	if _, err := c.LoadMany(ctx, "Trip", "t", []uuid.UUID{fresh, waiting}); !errors.As(err, &refused) {
		t.Fatal(err)
	}
}
