package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// acctRecord is a record whose events say how the balance moved and nothing
// of its owner or limit.
type acctRecord struct {
	Owner   string `json:"owner"`
	Email   string `json:"email"`
	Credit  int64  `json:"credit"`
	Balance int64  `json:"balance"`
}

// acctState is the aggregate made of it. Moves counts the events folded.
type acctState struct {
	Owner   string `json:"owner"`
	Email   string `json:"email"`
	Limit   int64  `json:"limit"`
	Balance int64  `json:"balance"`
	Moves   int64  `json:"moves"`
}

type acctMoved struct {
	Amount int64 `json:"amount"`
}

func (*acctMoved) LoomEvent() string { return "Moved" }

func (s *acctState) Fold(_ string, data any) error {
	s.Balance += data.(*acctMoved).Amount
	s.Moves++
	return nil
}

// acctAdjust is a command of both. A record takes the owner, email and
// credit from it without an event for them.
type acctAdjust struct {
	CommandBase
	acctRecord
	Amount int64 `json:"amount"`
}

func (*acctAdjust) LoomCommand() string { return "Adjust" }

func acctRecords(service string) *Registry {
	return &Registry{
		Service: service,
		Records: []*RecordDef{{
			Name: "Account", StatePII: []string{"email"}, NewState: func() any { return &acctRecord{} },
			Commands: []*RecordCommandDef{{
				Name: "Adjust", New: func() Command { return &acctAdjust{} }, Emits: []string{"Moved"},
				Handle: func(_ context.Context, state any, cmd Command) ([]any, error) {
					s, in := state.(*acctRecord), cmd.(*acctAdjust)
					s.Owner, s.Email, s.Credit = in.Owner, in.Email, in.Credit
					if in.Amount == 0 {
						return nil, nil
					}
					s.Balance += in.Amount
					return []any{&acctMoved{Amount: in.Amount}}, nil
				},
			}},
		}},
		Events: []*EventDef{{Name: "Moved", SchemaVersion: 1, New: func() any { return &acctMoved{} }}},
	}
}

func acctMap(record json.RawMessage) (AggregateState, error) {
	var r acctRecord
	if err := json.Unmarshal(record, &r); err != nil {
		return nil, err
	}
	return &acctState{Owner: r.Owner, Email: r.Email, Limit: r.Credit, Balance: r.Balance}, nil
}

func acctAggregates(service string) *Registry {
	return &Registry{
		Service: service,
		Aggregates: []*AggregateDef{{
			Name: "Account", StatePII: []string{"email"}, VerifyReplay: true, NewState: func() AggregateState { return &acctState{} },
			FormerRecord: &FormerRecord{StatePII: []string{"email"}, Map: acctMap},
			Commands: []*CommandDef{{
				Name: "Adjust", New: func() Command { return &acctAdjust{} }, Emits: []string{"Moved"},
				Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					return []any{&acctMoved{Amount: cmd.(*acctAdjust).Amount}}, nil
				},
			}},
		}},
		Events: []*EventDef{{Name: "Moved", SchemaVersion: 1, New: func() any { return &acctMoved{} }}},
		Projections: []*ProjectionDef{{
			Name: "Moves", Events: []string{"Moved"}, Entity: "Moves", NewState: func() EntityState { return &acctState{} },
			EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
		}},
	}
}

func acctTable(service string) *TableDef {
	name := "loom_t_" + service + "_account"
	return &TableDef{
		Entity: "Account", Name: name,
		DDL: `CREATE TABLE IF NOT EXISTS ` + name + ` (service text NOT NULL, namespace text NOT NULL, id uuid NOT NULL,
			"owner" text NOT NULL, "limit" bigint NOT NULL, "balance" bigint NOT NULL, "moves" bigint NOT NULL,
			updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (service, namespace, id));`,
		Columns: []TableColumn{{"owner", "text"}, {"limit", "bigint"}, {"balance", "bigint"}, {"moves", "bigint"}},
		Values: func(state EntityState) []any {
			s := state.(*acctState)
			return []any{s.Owner, s.Limit, s.Balance, s.Moves}
		},
	}
}

// acctBench opens clients of one store and drives accounts through them.
type acctBench struct {
	t     *testing.T
	store e2e.ResourceStore
	keys  KeyWrapper
}

func (b acctBench) open(reg *Registry, set ...func(*Config)) *Client {
	b.t.Helper()
	cfg := Config{DB: b.store.DB, SQLitePath: b.store.SQLitePath, Generation: -1, Keys: b.keys, Registry: reg}
	for _, f := range set {
		f(&cfg)
	}
	c := openResourceTest(b.t, cfg)
	if err := c.Migrate(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
	return c
}

func (b acctBench) adjust(c *Client, id uuid.UUID, credit, amount int64) {
	b.t.Helper()
	if err := c.Dispatch(b.t.Context(), acctCommand(id, credit, amount)); err != nil {
		b.t.Fatal(err)
	}
}

func acctCommand(id uuid.UUID, credit, amount int64) *acctAdjust {
	return &acctAdjust{CommandBase: CommandBase{Namespace: "default", AggregateID: id}, Amount: amount,
		acctRecord: acctRecord{Owner: "ann", Email: "ann@example.com", Credit: credit}}
}

func (b acctBench) migrate(c *Client, want int) {
	b.t.Helper()
	if n, err := c.MigrateRecords(b.t.Context(), "Account"); err != nil || n != want {
		b.t.Fatalf("migrated %d, %v; want %d", n, err, want)
	}
}

func (b acctBench) is(c *Client, id uuid.UUID, version int, want acctState) {
	b.t.Helper()
	state, v, err := c.Load(b.t.Context(), "Account", "default", id)
	if err != nil || v != version || *state.(*acctState) != want {
		b.t.Fatalf("loaded %+v at version %d, %v; want %+v at %d", state, v, err, want, version)
	}
}

func (b acctBench) unmigrated(what string, err error) {
	b.t.Helper()
	var pending *RecordNotMigratedError
	if !errors.As(err, &pending) {
		b.t.Fatalf("%s before the migration: %v, want a RecordNotMigratedError", what, err)
	}
}

// A record that becomes an aggregate of the same name keeps what its events
// never said, on load and on rebuild; later events are folded once; and the
// migration resumes, and never writes over what came after it.
func TestProductGapG24(t *testing.T) {
	keys, err := LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		at := func(t *testing.T) acctBench { return acctBench{t, store, keys} }

		for _, mode := range []string{"events", "snapshots", "table"} {
			t.Run(mode, func(t *testing.T) {
				b, ctx := at(t), t.Context()
				service := "keep" + mode
				before := b.open(acctRecords(service))
				moved, quiet, fresh := uuid.New(), uuid.New(), uuid.New()
				b.adjust(before, moved, 500, 100)
				b.adjust(before, moved, 500, 20)
				b.adjust(before, moved, 700, 0) // the row is at 3, its last event at 2
				b.adjust(before, quiet, 50, 0)  // no event at all

				reg := acctAggregates(service)
				if mode == "snapshots" {
					reg.Aggregates[0].SnapshotEvery = 2
				}
				if mode == "table" {
					reg.Tables = []*TableDef{acctTable(service)}
				}
				c := b.open(reg)
				_, _, err := c.Load(ctx, "Account", "default", moved)
				b.unmigrated("a load", err)
				b.unmigrated("a command", c.Dispatch(ctx, acctCommand(quiet, 0, 1)))
				b.is(c, fresh, 0, acctState{}) // was never a record

				b.migrate(c, 2)
				kept := acctState{Owner: "ann", Email: "ann@example.com", Limit: 700, Balance: 120}
				b.is(c, moved, 3, kept)
				idle := acctState{Owner: "ann", Email: "ann@example.com", Limit: 50}
				b.is(c, quiet, 1, idle)

				for range 3 {
					b.adjust(c, moved, 0, 10)
				}
				b.adjust(c, fresh, 0, 7)
				kept.Balance, kept.Moves = 150, 3
				b.is(c, moved, 6, kept)
				b.is(c, fresh, 1, acctState{Balance: 7, Moves: 1})

				rerun := func() {
					t.Helper()
					b.migrate(c, 0)
					b.is(c, moved, 6, kept)
					b.is(c, quiet, 1, idle)
				}
				rerun()

				if n := countRows(t, ctx, c, "loom_snapshots", "service=$1 AND version=6", service); (n == 1) != (mode == "snapshots") {
					t.Fatalf("%d snapshots at the head", n)
				}
				pagingExec(t, c.db, "DELETE FROM loom_snapshots WHERE service=$1", service)
				if mode == "table" {
					mirrored := func(id uuid.UUID, version int, want acctState) {
						t.Helper()
						var got acctState
						var v int
						if err := c.db.QueryRow(ctx, `SELECT owner, "limit", balance, moves, loom_version FROM `+reg.Tables[0].Name+` WHERE id=$1`, id).
							Scan(&got.Owner, &got.Limit, &got.Balance, &got.Moves, &v); err != nil {
							t.Fatal(err)
						}
						if got.Email = want.Email; got != want || v != version { // not a column
							t.Fatalf("the table has %+v at version %d, want %+v at %d", got, v, want, version)
						}
					}
					mirrored(moved, 6, kept)
					mirrored(quiet, 1, idle)
					pagingExec(t, c.db, "DROP TABLE "+reg.Tables[0].Name)
					c = b.open(reg)
					mirrored(moved, 6, kept)
					mirrored(quiet, 1, idle)
				}
				rerun()

				// every version from the baseline on, each once
				var versions []int
				var moves []int64
				if _, _, err := c.foldState(ctx, c.db, reg.Aggregates[0], "default", moved, &foldSource{each: func(s AggregateState, v int) error {
					versions, moves = append(versions, v), append(moves, s.(*acctState).Moves)
					return nil
				}}); err != nil || !slices.Equal(versions, []int{3, 4, 5, 6}) || !slices.Equal(moves, []int64{0, 1, 2, 3}) {
					t.Fatalf("rebuilt through versions %v with %v events, %v", versions, moves, err)
				}
				want := ReplayOnly
				if mode == "snapshots" {
					b.adjust(c, moved, 0, 10)
					b.adjust(c, moved, 0, 10)
					want = ReplayVerified
				}
				page, err := c.VerifyReplaySample(ctx, ReplaySampleOptions{Namespace: "default", Aggregate: "Account", MaxEvents: 5})
				if err != nil || len(page.Streams) != 2 || page.Streams[0].Status != want {
					t.Fatalf("replay: %+v, %v; want %s", page, err, want)
				}
			})
		}

		t.Run("resume", func(t *testing.T) {
			b, ctx := at(t), t.Context()
			before := b.open(acctRecords("resume"))
			total := baselineBatch + 20
			ids := make([]uuid.UUID, total)
			for i := range ids {
				ids[i] = uuid.New()
				pagingExec(t, before.db, `INSERT INTO loom_records (service, namespace, record_type, id, version, data) VALUES ($1,$2,'Account',$3,4,$4)`,
					"resume", []string{"a", "default"}[i%2], ids[i], `{"owner":"bob","credit":9,"balance":1}`)
			}
			reg := acctAggregates("resume")
			calls, stop := 0, errors.New("stopped")
			reg.Aggregates[0].FormerRecord.Map = func(record json.RawMessage) (AggregateState, error) {
				if calls++; calls > 300 {
					return nil, stop
				}
				return acctMap(record)
			}
			c := b.open(reg)
			if n, err := c.MigrateRecords(ctx, "Account"); n != 300 || !errors.Is(err, stop) {
				t.Fatalf("migrated %d, %v; want 300 and the error", n, err)
			}
			baselines := func() int { return countRows(t, ctx, c, "loom_baselines", "service='resume'") }
			if n := baselines(); n != 300 {
				t.Fatalf("%d baselines after the interruption, want 300", n)
			}
			// one that is through moves on before the rest are
			var first uuid.UUID
			if err := c.db.QueryRow(ctx, `SELECT aggregate_id FROM loom_baselines WHERE service='resume' AND namespace='default' LIMIT 1`).Scan(&first); err != nil {
				t.Fatal(err)
			}
			b.adjust(c, first, 0, 5)

			var wg sync.WaitGroup
			counts, errs := make([]int, 3), make([]error, 3)
			for i := range counts {
				c := b.open(acctAggregates("resume"))
				wg.Add(1)
				go func() {
					defer wg.Done()
					counts[i], errs[i] = c.MigrateRecords(ctx, "Account")
				}()
			}
			wg.Wait()
			if err := errors.Join(errs...); err != nil || counts[0]+counts[1]+counts[2] != total-300 {
				t.Fatalf("the rest: migrated %v, %v; want %d in all", counts, err, total-300)
			}
			if n := baselines(); n != total {
				t.Fatalf("%d baselines, want %d", n, total)
			}
			b.is(c, first, 5, acctState{Owner: "bob", Limit: 9, Balance: 6, Moves: 1})
			b.migrate(c, 0)
			b.is(c, first, 5, acctState{Owner: "bob", Limit: 9, Balance: 6, Moves: 1})
		})

		t.Run("late record write", func(t *testing.T) {
			b, ctx := at(t), t.Context()
			before := b.open(acctRecords("late"))
			id := uuid.New()
			b.adjust(before, id, 500, 0)
			c := b.open(acctAggregates("late"))
			b.migrate(c, 1)
			b.adjust(before, id, 999, 0)
			b.adjust(before, id, 999, 0)
			if n, err := c.MigrateRecords(ctx, "Account"); n != 0 || err == nil || !strings.Contains(err.Error(), id.String()) {
				t.Fatalf("migrated %d, %v; want an error that names the record", n, err)
			}
			b.is(c, id, 1, acctState{Owner: "ann", Email: "ann@example.com", Limit: 500})
		})

		t.Run("undeclared before", func(t *testing.T) {
			b, ctx := at(t), t.Context()
			before := b.open(acctRecords("undeclared"))
			after, among := uuid.New(), uuid.New()
			b.adjust(before, after, 500, 100)
			b.adjust(before, among, 500, 100)
			b.adjust(before, among, 700, 0)
			reg := acctAggregates("undeclared")
			former := reg.Aggregates[0].FormerRecord
			reg.Aggregates[0].FormerRecord, reg.Aggregates[0].SnapshotEvery = nil, 1
			without := b.open(reg)
			b.adjust(without, after, 0, 10) // version 2, past the row's
			b.adjust(without, among, 0, 10) // version 2, which the row used up
			pagingExec(t, without.db, "UPDATE loom_records SET updated_at=$1 WHERE id=$2", nowUTC().Add(-time.Hour), among)
			pagingExec(t, without.db, "UPDATE loom_events SET at=$1 WHERE aggregate_id=$2 AND version=1", nowUTC().Add(-time.Hour), among)

			reg = acctAggregates("undeclared")
			reg.Aggregates[0].FormerRecord, reg.Aggregates[0].SnapshotEvery = former, 1
			c := b.open(reg)
			for range 2 {
				if _, err := c.MigrateRecords(ctx, "Account"); err == nil || !strings.Contains(err.Error(), among.String()) {
					t.Fatalf("migrated over an event its baseline would hide: %v", err)
				}
			}
			if _, err := c.DeleteStream(ctx, "default", among); err != nil {
				t.Fatal(err)
			}
			if _, err := c.MigrateRecords(ctx, "Account"); err != nil {
				t.Fatal(err)
			}
			// the snapshot without the record's state is not used
			b.is(c, after, 2, acctState{Owner: "ann", Email: "ann@example.com", Limit: 500, Balance: 110, Moves: 1})
		})

		t.Run("renamed", func(t *testing.T) {
			b := at(t)
			before := b.open(acctRecords("renamed"))
			id := uuid.New()
			b.adjust(before, id, 500, 100)
			reg := acctAggregates("renamed")
			reg.Aggregates[0].Name, reg.Aggregates[0].FormerRecord.Record = "Wallet", "Account"
			c := b.open(reg)
			for want := range 2 {
				if n, err := c.MigrateRecords(t.Context(), "Wallet"); err != nil || n != 1-want {
					t.Fatalf("migrated %d, %v; want %d", n, err, 1-want)
				}
				b.adjust(c, id, 0, 10)
			}
			state, v, err := c.Load(t.Context(), "Wallet", "default", id)
			if err != nil || v != 3 || *state.(*acctState) != (acctState{Owner: "ann", Email: "ann@example.com", Limit: 500, Balance: 120, Moves: 2}) {
				t.Fatalf("loaded %+v at version %d, %v", state, v, err)
			}
		})

		t.Run("sealed", func(t *testing.T) {
			b, ctx := at(t), t.Context()
			before := b.open(acctRecords("sealed"))
			id := uuid.New()
			b.adjust(before, id, 500, 100)
			c := b.open(acctAggregates("sealed"))
			b.migrate(c, 1)
			var stored string
			if err := c.db.QueryRow(ctx, "SELECT CAST(state AS text) FROM loom_baselines WHERE aggregate_id=$1", id).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(stored, "example.com") || !strings.Contains(stored, "500") {
				t.Fatalf("the baseline rests as %s", stored)
			}
			if err := c.Shred(ctx, "default", id); err != nil {
				t.Fatal(err)
			}
			b.is(c, id, 1, acctState{Owner: "ann", Limit: 500, Balance: 100})
		})

		t.Run("history", func(t *testing.T) {
			b, ctx := at(t), t.Context()
			before := b.open(acctRecords("history"))
			id, none := uuid.New(), uuid.New()
			b.adjust(before, id, 500, 100)
			b.adjust(before, id, 500, 20)
			b.adjust(before, id, 700, 0)
			c := b.open(acctAggregates("history"))
			b.migrate(c, 1)
			b.adjust(c, id, 0, 10)
			var seqs []int64
			for _, v := range []int{1, 2, 4} {
				var seq int64
				if err := c.db.QueryRow(ctx, "SELECT global_seq FROM loom_events WHERE aggregate_id=$1 AND version=$2", id, v).Scan(&seq); err != nil {
					t.Fatal(err)
				}
				seqs = append(seqs, seq)
			}
			look := func(seq int64) (HistoricalState, error) {
				return c.InspectHistory(ctx, HistoryRequest{Namespace: "default", Aggregate: "Account", ID: id, Sequence: seq})
			}
			for seq, want := range map[int64]HistoricalState{
				seqs[1]: {Sequence: seqs[1], Version: 3, State: json.RawMessage(`{"balance":120,"limit":700,"moves":0,"owner":"ann"}`)},
				seqs[2]: {Sequence: seqs[2], Version: 4, State: json.RawMessage(`{"balance":130,"limit":700,"moves":1,"owner":"ann"}`)},
			} {
				if got, err := look(seq); err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("at %d: version %d %s, %v; want version %d %s", seq, got.Version, got.State, err, want.Version, want.State)
				}
			}
			if _, err := look(seqs[0]); err == nil || !strings.Contains(err.Error(), "was a record") {
				t.Fatalf("a cut among the record's writes: %v", err)
			}
			if _, err := look(seqs[0] - 1); !errors.Is(err, ErrNoRows) {
				t.Fatalf("a cut before the stream: %v", err)
			}
			for _, seq := range []int64{seqs[1], seqs[2]} {
				if _, err := c.InspectHistory(ctx, HistoryRequest{Namespace: "default", Projection: "Moves", ID: id, Sequence: seq}); err != nil {
					t.Fatalf("a projection of the stream at %d: %v", seq, err)
				}
			}

			digest, err := RecoveryStateDigest(&acctState{Owner: "ann", Email: "ann@example.com", Limit: 700, Balance: 130, Moves: 1})
			if err != nil {
				t.Fatal(err)
			}
			target := store.SQLitePath
			if store.DB != nil {
				target = store.DB.Config().ConnConfig.Database
			}
			report, err := CheckRecovery(ctx, Config{Registry: c.reg, DB: store.DB, SQLitePath: store.SQLitePath, Keys: keys}, target,
				RecoveryManifest{Service: "history", Namespace: "default", Aggregate: "Account", Watermark: seqs[2], Streams: []RecoveryStream{{ID: id, Version: 4, StateSHA256: digest}}})
			if err != nil || report.EventsRead != 3 || report.FieldsDecrypted != 1 {
				t.Fatalf("recovery: %+v, %v", report, err)
			}

			fork := ForkOptions{Aggregate: "Account", Namespace: "default", ID: id, ToNamespace: "copy", UpTo: 2}
			if _, err := c.ForkStream(ctx, fork); err == nil || !strings.Contains(err.Error(), "was a record") {
				t.Fatalf("a fork from among the record's writes: %v", err)
			}
			fork.UpTo = 3
			if got, err := c.ForkStream(ctx, fork); err != nil || got.Version != 3 || got.Events != 2 {
				t.Fatalf("forked %+v, %v", got, err)
			}
			if state, v, err := c.Load(ctx, "Account", "copy", id); err != nil || v != 3 ||
				*state.(*acctState) != (acctState{Owner: "ann", Email: "ann@example.com", Limit: 700, Balance: 120}) {
				t.Fatalf("the fork has %+v at version %d, %v", state, v, err)
			}
			if _, err := c.ForkStream(ctx, fork); err == nil {
				t.Fatal("forked twice into one stream")
			}

			// deleted with its record, or the next run would bring it back
			for _, gone := range []uuid.UUID{id, none} {
				if gone == none {
					b.adjust(before, none, 5, 0)
					b.migrate(c, 1)
				}
				preview, err := c.PreviewDeleteStream(ctx, "default", gone)
				if err != nil || preview.FormerRecords != 2 {
					t.Fatalf("preview: %+v, %v", preview, err)
				}
				if _, err := c.DeleteStream(ctx, "default", gone); err != nil {
					t.Fatal(err)
				}
				b.migrate(c, 0)
				b.is(c, gone, 0, acctState{})
			}
		})

		t.Run("cache", func(t *testing.T) {
			b, ctx := at(t), t.Context()
			before := b.open(acctRecords("cached"))
			moved, quiet := uuid.New(), uuid.New()
			b.adjust(before, moved, 500, 100)
			b.adjust(before, moved, 700, 0)
			b.adjust(before, quiet, 50, 0)
			reg := acctAggregates("cached")
			reg.Aggregates[0].StatePII = nil
			c := b.open(reg, func(cfg *Config) { cfg.Cache.Aggregates = []string{"Account"} })
			for _, id := range []uuid.UUID{moved, quiet} {
				_, _, err := c.Load(ctx, "Account", "default", id)
				b.unmigrated("a cached load", err)
			}
			b.migrate(c, 2)
			want := acctState{Owner: "ann", Email: "ann@example.com", Limit: 700, Balance: 100}
			for range 2 {
				b.is(c, moved, 2, want)
				b.is(c, quiet, 1, acctState{Owner: "ann", Email: "ann@example.com", Limit: 50})
			}
			b.adjust(c, moved, 0, 1)
			want.Balance, want.Moves = 101, 1
			for range 2 {
				b.is(c, moved, 3, want)
			}
			if hits := c.CacheStats().Aggregates.Hits; hits != 1 {
				t.Fatalf("%d cache hits, want 1", hits)
			}
		})

		t.Run("declaration", func(t *testing.T) {
			b, ctx := at(t), t.Context()
			before := b.open(acctRecords("declared"))
			b.adjust(before, uuid.New(), 500, 100)
			b.migrate(b.open(acctAggregates("declared")), 1)

			reg := acctAggregates("declared")
			reg.Aggregates[0].FormerRecord = nil
			cfg := Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Keys: keys, Registry: reg}
			c := openResourceTest(t, cfg)
			if err := c.Migrate(ctx); err == nil || !strings.Contains(err.Error(), "FormerRecord") {
				t.Fatalf("migrated to a build that drops the declaration: %v", err)
			}
			if _, err := c.MigrateRecords(ctx, "Account"); err == nil {
				t.Fatal("migrated records that nothing declares")
			}
			reg.Aggregates[0].FormerRecord = &FormerRecord{}
			if _, err := New(cfg); err == nil {
				t.Fatal("accepted a FormerRecord without a Map")
			}
			reg.Aggregates[0].FormerRecord.Map = acctMap
			reg.Records = acctRecords("declared").Records
			if _, err := New(cfg); err == nil {
				t.Fatal("accepted a FormerRecord that is still a record")
			}
		})
	})
}
