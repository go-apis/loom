package loom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// A person whose @pii tins are remembered in the order they came, so that a
// value too many or too few shows.

type tinTold struct {
	Tin  string `json:"tin"`
	Name string `json:"name"`
}

func (*tinTold) LoomEvent() string { return "Told" }

type tinCmd struct {
	CommandBase
	Tin  string `json:"tin"`
	Name string `json:"name"`
}

func (*tinCmd) LoomCommand() string { return "Tell" }

type cardCmd struct{ tinCmd }

func (*cardCmd) LoomCommand() string { return "SetCard" }

type tinState struct {
	Tins string `json:"tins"`
	N    int    `json:"n"`
}

func (s *tinState) Fold(_ string, data any) error {
	s.Tins, s.N = s.Tins+data.(*tinTold).Tin, s.N+1
	return nil
}

// failingKeys is a KMS that can be down.
type failingKeys struct {
	KeyWrapper
	down error
}

func (k *failingKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if k.down != nil {
		return nil, k.down
	}
	return k.KeyWrapper.Unwrap(ctx, wrapped)
}

type replacedStore struct {
	*Client
	t    *testing.T
	keys *failingKeys
	seen *string // the state that the last command or reaction was given
}

func replacedClient(t *testing.T, store e2e.ResourceStore, every int) replacedStore {
	t.Helper()
	s := replacedService(t, store, every, "replaced")
	s.ok(s.Migrate(t.Context()))
	return s
}

// replacedService is a client of one more service on the store, which is not migrated here.
func replacedService(t *testing.T, store e2e.ResourceStore, every int, service string) replacedStore {
	t.Helper()
	keys, err := LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	seen := new(string)
	s := replacedStore{t: t, keys: &failingKeys{KeyWrapper: keys}, seen: seen}
	fields := []string{"tin"}
	reg := &Registry{
		Service: service,
		Events:  []*EventDef{{Name: "Told", SchemaVersion: 1, PII: fields, New: func() any { return new(tinTold) }}},
		Aggregates: []*AggregateDef{{
			Name: "Person", SnapshotEvery: every, VerifyReplay: true, StatePII: []string{"tins"}, NewState: func() AggregateState { return new(tinState) },
			Commands: []*CommandDef{{Name: "Tell", PII: fields, Emits: []string{"Told"}, New: func() Command { return new(tinCmd) },
				Handle: func(_ context.Context, state AggregateState, cmd Command) ([]any, error) {
					*seen = state.(*tinState).Tins
					return []any{&tinTold{Tin: cmd.(*tinCmd).Tin, Name: cmd.(*tinCmd).Name}}, nil
				}}},
		}},
		Records: []*RecordDef{{
			Name: "Card", StatePII: []string{"tins"}, NewState: func() any { return new(tinState) },
			Commands: []*RecordCommandDef{{Name: "SetCard", PII: fields, New: func() Command { return new(cardCmd) },
				Handle: func(_ context.Context, state any, cmd Command) ([]any, error) {
					*seen = state.(*tinState).Tins
					state.(*tinState).Tins += cmd.(*cardCmd).Tin
					return nil, nil
				}}},
		}},
		Projections: []*ProjectionDef{{
			Name: "people", Events: []string{"Told"}, Entity: "PersonView", PII: []string{"tins"},
			NewState:   func() EntityState { return new(tinState) },
			EntityID:   func(e *Event) uuid.UUID { return e.AggregateID },
			ShadowFold: func(s EntityState, e *Event) error { return s.Fold(e.Type, e.Data) },
		}},
		Processes: []*ReactorDef{{Name: "react", Events: []string{"Told"}, React: func(_ context.Context, e *Event) ([]Command, error) {
			*seen = "reacted to " + e.Data.(*tinTold).Tin
			return nil, nil
		}}},
	}
	s.Client, err = New(Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Keys: s.keys})
	if err != nil {
		t.Fatal(err)
	}
	if lite, ok := s.db.(*sqliteStorage); ok {
		t.Cleanup(func() { lite.db.Close() })
	}
	return s
}

func (s replacedStore) ok(err error) {
	s.t.Helper()
	if err != nil {
		s.t.Fatal(err)
	}
}

func (s replacedStore) tell(id uuid.UUID, tin string) {
	s.t.Helper()
	s.ok(s.Dispatch(s.t.Context(), &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, "Ada"}))
}

func (s replacedStore) card(id uuid.UUID, tin string) {
	s.t.Helper()
	s.ok(s.Dispatch(s.t.Context(), &cardCmd{tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, ""}}))
}

func (s replacedStore) loads(namespace string, id uuid.UUID, tins string, n int) {
	s.t.Helper()
	state, version, err := s.Load(s.t.Context(), "Person", namespace, id)
	if err != nil || version != n || *state.(*tinState) != (tinState{tins, n}) {
		s.t.Fatalf("loaded %+v at version %d (%v), want %q at %d", state, version, err, tins, n)
	}
}

func (s replacedStore) view(id uuid.UUID, tins string, n int) {
	s.t.Helper()
	row, err := s.Entity(s.t.Context(), "PersonView", "default", id)
	if err != nil || row == nil || *row.(*tinState) != (tinState{tins, n}) {
		s.t.Fatalf("the read model has %+v (%v), want %q of %d", row, err, tins, n)
	}
	rows, err := s.Entities(s.t.Context(), "PersonView", "default", []uuid.UUID{id})
	if err != nil || *rows[id].(*tinState) != *row.(*tinState) {
		s.t.Fatalf("read as a batch: %+v (%v)", rows, err)
	}
}

// project folds the events after seq into the read model, as its runner does.
func (s replacedStore) project(after int64) int64 {
	s.t.Helper()
	ctx := s.t.Context()
	tx, err := s.db.Begin(ctx)
	s.ok(err)
	defer tx.Rollback(ctx)
	events, err := s.readLog(ctx, tx, after, 1000)
	s.ok(err)
	_, err = s.foldEvents(ctx, tx, s.reg.Projections[0], events)
	s.ok(err)
	s.ok(tx.Commit(ctx))
	return s.headOrZero(ctx)
}

func (s replacedStore) count(sql string, args ...any) (n int) {
	s.t.Helper()
	s.ok(s.db.QueryRow(s.t.Context(), sql, args...).Scan(&n))
	return n
}

// fresh forgets what this instance has cached.
func (s replacedStore) fresh() replacedStore { s.clearKeyCache(); s.fan.flush(); return s }

// v0223Key is how v0.223.0 stores a key, on the same database.
const v0223Key = `
			INSERT INTO loom_keys (service, namespace, stream_id, wrapped_dek)
			VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`

func (s replacedStore) mintAsV0223(id uuid.UUID) {
	s.t.Helper()
	wrapped, err := s.keys.Wrap(s.t.Context(), bytes.Repeat([]byte(id.String()[:1]), 32))
	s.ok(err)
	pagingExec(s.t, s.db, v0223Key, s.reg.Service, "default", id, wrapped)
}

func (s replacedStore) keyRow(id uuid.UUID) (wrapped string) {
	s.t.Helper()
	var raw []byte
	s.ok(s.db.QueryRow(s.t.Context(), `SELECT wrapped_dek FROM loom_keys WHERE stream_id=$1`, id).Scan(&raw))
	return string(raw)
}

// everyRead checks each way to read a stream that got the tins a and b, was
// shredded, and got c and d.
func (s replacedStore) everyRead(id uuid.UUID) {
	t, ctx := s.t, s.t.Context()
	t.Helper()
	key := s.keyRow(id)
	s.fresh().loads("default", id, "cd", 4)
	tx, err := s.db.Begin(ctx)
	s.ok(err)
	for _, q := range []querier{tx, serialAppendTx{tx}} {
		if state, _, err := s.loadState(ctx, q, s.reg.Aggregates[0], "default", id); err != nil || state.(*tinState).Tins != "cd" {
			t.Fatalf("in a transaction: %+v, %v", state, err)
		}
	}
	s.ok(tx.Rollback(ctx))
	if at, err := s.InspectHistory(ctx, HistoryRequest{Namespace: "default", Aggregate: "Person", ID: id, Sequence: s.headOrZero(ctx)}); err != nil || at.Version != 4 {
		t.Fatalf("history: %+v, %v", at, err)
	}

	// rebuilds keep the newer values, and make no key
	s.ok(s.RebuildOnline(ctx, "people", &RebuildOnlineOptions{BatchSize: 1}))
	s.view(id, "cd", 4)
	report, err := s.EvaluateShadow(ctx, ShadowOptions{Namespace: "default", Projection: "people"})
	if err != nil || report.Changed != 0 || report.Failed != 0 || report.Matched == 0 {
		t.Fatalf("shadow: %+v, %v", report, err)
	}
	s.ok(s.Rebuild(ctx, "people"))
	s.project(0)
	s.view(id, "cd", 4)

	pagingExec(t, s.db, "DELETE FROM loom_snapshots")
	if r, err := s.BackfillSnapshots(ctx, SnapshotBackfillOptions{Apply: true}); err != nil || r.Aggregates[0].Saved == 0 || r.Aggregates[0].Failed != 0 {
		t.Fatalf("backfill: %+v, %v", r, err)
	}
	if raw := snapshotRow(t, s.Client, id).state; !strings.Contains(raw, piiPrefix) {
		t.Fatalf("saved %s, without the newer value or unsealed", raw)
	}
	s.loads("default", id, "cd", 4)
	if r, err := s.BackfillSnapshots(ctx, SnapshotBackfillOptions{Apply: true, Rebuild: true}); err != nil || r.Aggregates[0].Failed != 0 || r.Aggregates[0].Saved != 0 {
		t.Fatalf("rebuilt snapshots: %+v, %v", r, err)
	}
	sample, err := s.VerifyReplaySample(ctx, ReplaySampleOptions{Namespace: "default", Aggregate: "Person"})
	s.ok(err)
	for _, o := range sample.Streams {
		if o.Status != ReplayVerified {
			t.Fatalf("replay verification: %+v", sample)
		}
	}
	steps, err := s.stepsAfter(ctx, "Person", "default", id, 0, []string{"name"})
	if err != nil || len(steps) != 4 || string(steps[1].Data) != `{}` || string(steps[2].Data) != `{"tin":"c"}` {
		t.Fatalf("compare: %+v, %v", steps, err)
	}

	digest, err := RecoveryStateDigest(&tinState{"cd", 4})
	s.ok(err)
	target := s.sqlitePath
	if s.pool != nil {
		target = s.pool.Config().ConnConfig.Database
	}
	m := RecoveryManifest{Service: "replaced", Namespace: "default", Aggregate: "Person", Watermark: s.headOrZero(ctx),
		Streams: []RecoveryStream{{ID: id, Version: 4, Erased: true, StateSHA256: digest}}}
	cfg := Config{Registry: s.reg, DB: s.pool, SQLitePath: s.sqlitePath, Keys: s.keys}
	for _, erased := range []bool{true, false} {
		m.Streams[0].Erased = erased
		if r, err := CheckRecovery(ctx, cfg, target, m); err != nil || r.FieldsErased != 2 || r.FieldsDecrypted != 2 {
			t.Fatalf("recovery: %+v, %v", r, err)
		}
	}
	if s.keyRow(id) != key || s.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1`, id) != 1 {
		t.Fatal("a read or a rebuild changed the key")
	}
}

// stored seals a command of each kind for the stream, and answers what checks
// that they open with the tin want.
func (s replacedStore) stored(id uuid.UUID, tin string) func(want string) {
	t, ctx := s.t, s.t.Context()
	t.Helper()
	cmd := &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, "stored"}
	s.ok(s.Schedule(ctx, WithKey(After(cmd, time.Hour), "timer "+tin)))
	plan, err := s.Plan(ctx, cmd, time.Hour)
	s.ok(err)
	batch, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
	s.ok(err)
	return func(want string) {
		t.Helper()
		got, err := s.PlannedCommand(ctx, "default", plan.ID)
		if err != nil || got.(*tinCmd).Tin != want || got.(*tinCmd).Name != "stored" {
			t.Fatalf("the plan holds %+v (%v), want %q", got, err, want)
		}
		var raw []byte
		s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_batch_items WHERE batch_id=$1`, batch).Scan(&raw))
		raw, err = s.openCommand(ctx, s.db, "Tell", raw, s.batchSealed(batch))
		if err != nil || strings.Contains(string(raw), `"tin":`) != (want != "") || !strings.Contains(string(raw), want) {
			t.Fatalf("the batch holds %s (%v), want %q", raw, err, want)
		}
		pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1 WHERE key=$2`, nowUTC().Add(-time.Second), "timer "+tin)
		before := s.count(`SELECT count(*) FROM loom_events WHERE aggregate_id=$1`, id)
		if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
			t.Fatalf("fired %d, %v", n, err)
		}
		steps, err := s.stepsAfter(ctx, "Person", "default", id, before, []string{"name"})
		if err != nil || len(steps) != 1 || string(steps[0].Data) != fmt.Sprintf(`{"tin":%q}`, want) {
			t.Fatalf("the timer told %+v, %v; letters %+v", steps, err, openLetters(t, s.Client))
		}
	}
}

func TestShreddedStreamWithNewPIILoads(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 3)
		ctx := t.Context()
		id := uuid.New()

		s.tell(id, "a")
		s.card(id, "a")
		s.tell(id, "b")
		at := s.project(0)
		s.view(id, "ab", 2)
		s.ok(s.Shred(ctx, "default", id))
		s.loads("default", id, "", 2)
		s.tell(id, "c")
		if *s.seen != "" {
			t.Fatalf("the handler was given %q", *s.seen)
		}
		if n := s.count(`SELECT minted_after FROM loom_keys WHERE stream_id=$1`, id); n != 2 {
			t.Fatalf("the key was made after event %d", n)
		}
		// rows of before the shred, under the new key
		s.view(id, "", 2)
		if card, err := s.Record(ctx, "Card", "default", id); err != nil || card.(*tinState).Tins != "" {
			t.Fatalf("the record is %+v, %v", card, err)
		}
		s.project(at)
		s.view(id, "c", 3)
		s.card(id, "d")
		if card, err := s.Record(ctx, "Card", "default", id); err != nil || *s.seen != "" || card.(*tinState).Tins != "d" {
			t.Fatalf("the record is %+v, %v, and its handler was given %q", card, err, *s.seen)
		}
		s.tell(id, "d")
		if *s.seen != "c" {
			t.Fatalf("the handler was given %q", *s.seen)
		}
		s.everyRead(id)

		t.Run("no clock is involved", func(t *testing.T) {
			s := s
			s.t = t
			var created time.Time
			s.ok(s.db.QueryRow(ctx, `SELECT created_at FROM loom_keys WHERE stream_id=$1`, id).Scan(&created))
			for _, wrong := range []time.Duration{-time.Hour, time.Hour} {
				pagingExec(t, s.db, `UPDATE loom_keys SET created_at=$1 WHERE stream_id=$2`, created.Add(wrong), id)
				pagingExec(t, s.db, `DELETE FROM loom_snapshots`)
				s.fresh().loads("default", id, "cd", 4)
			}
			pagingExec(t, s.db, `UPDATE loom_keys SET created_at=$1 WHERE stream_id=$2`, created, id)
		})

		t.Run("archived", func(t *testing.T) {
			s := s
			s.t = t
			s.reg.Aggregates[0].ArchiveDays = 1
			pagingExec(t, s.db, `UPDATE loom_events SET at=$1`, nowUTC().Add(-48*time.Hour))
			if n, err := s.ArchiveEvents(ctx, "Person"); err != nil || n != 4 {
				t.Fatal(n, err)
			}
			pagingExec(t, s.db, `DELETE FROM loom_snapshots`)
			s.fresh().loads("default", id, "cd", 4)
		})

		t.Run("stored commands", func(t *testing.T) {
			s := s
			s.t = t
			id := uuid.New()
			old := s.stored(id, "a")
			s.ok(s.Shred(ctx, "default", id))
			s.tell(id, "c")
			recent := s.stored(id, "e")
			old("")
			recent("e")
			s.loads("default", id, "ce", 3)
		})

		t.Run("a shred while the online rebuild runs", func(t *testing.T) {
			s := s
			s.t = t
			id := uuid.New()
			s.tell(id, "a")
			s.ok(s.Shred(ctx, "default", id))
			once := false
			s.ok(s.RebuildOnline(ctx, "people", &RebuildOnlineOptions{Progress: func(p RebuildProgress) {
				// the rebuild has found the stream without a key, and now it gets one
				if !once && p.Phase == RebuildStaging {
					once = true
					s.tell(id, "c")
				}
			}}))
			s.view(id, "c", 2)
		})

		t.Run("a rebuild makes no key", func(t *testing.T) {
			s := s
			s.t = t
			id := uuid.New()
			s.tell(id, "a")
			s.tell(id, "b")
			s.tell(id, "c")
			s.ok(s.Shred(ctx, "default", id))
			pagingExec(t, s.db, `DELETE FROM loom_snapshots WHERE aggregate_id=$1`, id)
			s.ok(s.RebuildOnline(ctx, "people", nil))
			if _, err := s.BackfillSnapshots(ctx, SnapshotBackfillOptions{Apply: true}); err != nil {
				t.Fatal(err)
			}
			if n := s.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1`, id); n != 0 {
				t.Fatalf("%d keys", n)
			}
			s.view(id, "", 3)
			s.loads("default", id, "", 3)
		})

		t.Run("shredded twice", func(t *testing.T) {
			s := s
			s.t = t
			id := uuid.New()
			for _, tin := range []string{"a", "b"} {
				s.tell(id, tin)
				s.ok(s.Shred(ctx, "default", id))
			}
			s.tell(id, "c")
			s.fresh().loads("default", id, "c", 3)
		})

		t.Run("another instance that has not heard of it", func(t *testing.T) {
			s := s
			s.t = t
			other := replacedClient(t, store, 3)
			id := uuid.New()
			other.tell(id, "a")
			other.loads("default", id, "a", 1) // and has the key cached
			s.ok(s.Shred(ctx, "default", id))
			s.tell(id, "c")
			pagingExec(t, s.db, `DELETE FROM loom_snapshots WHERE aggregate_id=$1`, id)
			other.loads("default", id, "c", 2)
		})

		t.Run("forks", func(t *testing.T) {
			s := s
			s.t = t
			id := uuid.New()
			fork := func(from, to string) {
				t.Helper()
				if _, err := s.ForkStream(ctx, ForkOptions{Aggregate: "Person", Namespace: from, ID: id, ToNamespace: to}); err != nil {
					t.Fatal(err)
				}
			}
			s.tell(id, "a")
			fork("default", "early")
			s.ok(s.Shred(ctx, "default", id))
			s.tell(id, "c")
			// Copies of the erased event and of the newer one, made after the key.
			fork("default", "late")
			fork("late", "later")
			s.fresh()
			s.loads("early", id, "", 1)
			s.loads("late", id, "c", 2)
			s.loads("later", id, "c", 2)
			// a new value in a fork is sealed under the key of its source
			s.ok(s.Dispatch(ctx, &tinCmd{CommandBase{AggregateID: id, Namespace: "early"}, "f", ""}))
			s.fresh().loads("early", id, "f", 2)
			// without the fork that was copied from, the copy's time tells
			pagingExec(t, s.db, `DELETE FROM loom_events WHERE namespace='late'`)
			s.fresh().loads("later", id, "c", 2)
			// a shredded fork gets a key of its own, and its source keeps its data
			s.ok(s.Shred(ctx, "later", id))
			s.ok(s.Dispatch(ctx, &tinCmd{CommandBase{AggregateID: id, Namespace: "later"}, "g", ""}))
			s.fresh().loads("later", id, "g", 3)
			s.loads("default", id, "c", 2)
		})
	})
}

// TestShreddedStreamFromV0223Loads: v0.223.0 keeps nothing of a shred but the
// time of the key it makes afterwards.
func TestShreddedStreamFromV0223Loads(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, gap := range []time.Duration{0, 48 * time.Hour} {
			t.Run("shredded after "+gap.String(), func(t *testing.T) {
				s := replacedClient(t, store, 3)
				ctx := t.Context()
				pagingExec(t, s.db, `DELETE FROM loom_events`)
				id := uuid.New()
				s.tell(id, "a")
				s.tell(id, "b")
				pagingExec(t, s.db, `UPDATE loom_events SET at=$1 WHERE aggregate_id=$2`, nowUTC().Add(-gap), id)
				old := s.stored(id, "a")
				s.card(id, "a")
				s.project(0)
				s.ok(s.Shred(ctx, "default", id))
				if s.pool == nil && gap == 0 {
					// Its dispatch takes the time of the event first, and makes the key after it.
					s.tell(id, "c")
					pagingExec(t, s.db, `UPDATE loom_keys SET minted_after=NULL WHERE stream_id=$1`, id)
				} else {
					s.mintAsV0223(id)
					s.fresh().tell(id, "c")
				}
				// The snapshot after the shred, without a shape: it hid that the
				// older events do not open.
				if n := s.count(`SELECT version FROM loom_snapshots WHERE aggregate_id=$1`, id); n != 3 {
					t.Fatalf("a snapshot of version %d", n)
				}
				pagingExec(t, s.db, `UPDATE loom_snapshots SET shape=NULL, shape_version=NULL`)
				s.fresh().loads("default", id, "c", 3)
				if card, err := s.Record(ctx, "Card", "default", id); err != nil || card.(*tinState).Tins != "" {
					t.Fatalf("the record is %+v, %v", card, err)
				}
				s.view(id, "", 2)
				s.tell(id, "d")
				if *s.seen != "c" {
					t.Fatalf("the handler was given %q", *s.seen)
				}
				if n := s.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1 AND minted_after IS NULL`, id); n != 1 {
					t.Fatal("the key is not one of v0.223.0")
				}
				s.everyRead(id)
				old("")
			})
		}
	})
}

// toldState holds nothing of a person, so v0.223.0 can read its snapshot
// under any key.
type toldState struct {
	N int `json:"n"`
}

func (s *toldState) Fold(string, any) error { s.N++; return nil }

// TestAnOldSnapshotOutlivesAReplacedKey: v0.223.0 made a new key within moments
// of a shredded event, so nothing says that the event is older than the key, and
// it does not open. v0.223.0 never asks: it loads the snapshot from after it.
func TestAnOldSnapshotOutlivesAReplacedKey(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		var given int // the state that the last command was given
		client := func() replacedStore {
			s := replacedClient(t, store, 1)
			agg := s.reg.Aggregates[0]
			agg.StatePII, agg.NewState = nil, func() AggregateState { return new(toldState) }
			agg.Commands[0].Handle = func(_ context.Context, state AggregateState, cmd Command) ([]any, error) {
				given = state.(*toldState).N
				return []any{&tinTold{Tin: cmd.(*tinCmd).Tin}}, nil
			}
			s.cacheAggregates = map[string]bool{"Person": true}
			s.stateCache.init(1<<20, 0)
			return s
		}
		older, newer := client(), client()
		older.db = olderBuild{older.db}
		id := uuid.New()
		loads := func(s replacedStore, n int) {
			t.Helper()
			s.fresh()
			for _, read := range []string{"first", "again, past the cache"} {
				if state, v, err := s.Load(ctx, "Person", "default", id); err != nil || v != n || state.(*toldState).N != n {
					t.Fatalf("%s: loaded %+v at version %d (%v), want %d", read, state, v, err, n)
				}
			}
			tx, err := s.db.Begin(ctx)
			s.ok(err)
			defer tx.Rollback(ctx)
			for _, q := range []querier{tx, serialAppendTx{tx}} {
				if state, v, err := s.loadState(ctx, q, s.reg.Aggregates[0], "default", id); err != nil || v != n || state.(*toldState).N != n {
					t.Fatalf("in a transaction: loaded %+v at version %d (%v), want %d", state, v, err, n)
				}
			}
		}
		fails := func(what string) {
			t.Helper()
			if state, v, err := newer.fresh().Load(ctx, "Person", "default", id); err == nil || !strings.Contains(err.Error(), "message authentication failed") {
				t.Fatalf("%s: loaded %+v at version %d, %v", what, state, v, err)
			}
		}

		older.tell(id, "a")
		older.ok(older.Shred(ctx, "default", id))
		older.mintAsV0223(id)
		if older.pool != nil {
			// PostgreSQL knows which transaction wrote the event. There it takes an
			// application whose clock is ahead.
			pagingExec(t, older.db, `UPDATE loom_events SET at=$1 WHERE aggregate_id=$2`, nowUTC().Add(time.Minute), id)
		}
		older.fresh().tell(id, "b")
		old := snapshotRow(t, newer.Client, id)
		if old.version != 2 || old.shape != "" || old.shapeVersion != 0 {
			t.Fatalf("v0.223.0 saved %+v", old)
		}

		loads(newer, 2)
		newer.tell(id, "c")
		if given != 2 {
			t.Fatalf("the handler was given a state of %d events", given)
		}
		if row := snapshotRow(t, newer.Client, id); row != old {
			t.Fatalf("what came from the old snapshot was saved: %+v", row)
		}
		loads(newer, 3)
		if n := newer.CacheStats().Aggregates.Bytes; n != 0 {
			t.Fatalf("what came from the old snapshot is in the cache, in %d bytes", n)
		}
		r, err := newer.BackfillSnapshots(ctx, SnapshotBackfillOptions{Apply: true})
		if err != nil || r.Aggregates[0].Failed != 1 || r.Aggregates[0].Saved != 0 || r.Failures[0].Reason != SnapshotUnreadable {
			t.Fatalf("backfill: %+v, %v", r, err)
		}
		if row := snapshotRow(t, newer.Client, id); row != old {
			t.Fatalf("the backfill changed the old snapshot: %+v", row)
		}

		// an event after the old snapshot has to open, as in v0.223.0
		repair := newer.damage("loom_events", "data", "aggregate_id=$1 AND version=3", id)
		fails("with a later event damaged")
		repair()

		// a rollback, and the upgrade once more
		loads(older, 3)
		older.tell(id, "d")
		loads(newer, 4)

		// without the snapshot nobody can read it, and shredding it again is the way out
		saved := snapshotRow(t, newer.Client, id)
		pagingExec(t, newer.db, `UPDATE loom_snapshots SET shape='another', shape_version=version`)
		fails("with a snapshot that is known to have another shape")
		pagingExec(t, newer.db, `DELETE FROM loom_snapshots`)
		fails("without a snapshot")
		pagingExec(t, newer.db, `INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state) VALUES ($1,'default','Person',$2,$3,$4)`,
			newer.reg.Service, id, saved.version, saved.state)
		newer.ok(newer.Shred(ctx, "default", id))
		newer.fresh().tell(id, "e")
		if row := snapshotRow(t, newer.Client, id); row.version != 5 || row.shapeVersion != 5 || row.shape == "" {
			t.Fatalf("shredded again, it saved %+v", row)
		}
		pagingExec(t, newer.db, `DELETE FROM loom_snapshots`)
		loads(newer, 5)
	})
}

// TestAnOldSnapshotOutlivesADamagedKey: a wrapped key that does not open stops the fold of the
// events. v0.223.0 needs it only for a snapshot that has a sealed field.
func TestAnOldSnapshotOutlivesADamagedKey(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		s := replacedClient(t, store, 2)
		sealed := s.reg.Aggregates[0]
		person := *sealed
		person.Name, person.StatePII, person.NewState = "Plain", nil, func() AggregateState { return new(toldState) }
		s.reg.Aggregates = append(s.reg.Aggregates, &person)
		id := uuid.New()
		s.tell(id, "a")
		s.tell(id, "b")
		// the same stream, of an aggregate whose state has no sealed field
		pagingExec(t, s.db, `UPDATE loom_snapshots SET shape=NULL, shape_version=NULL`)
		pagingExec(t, s.db, `INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state) VALUES ($1,'default','Plain',$2,2,'{"n":2}')`, s.reg.Service, id)
		copied := `INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, at, data)
			SELECT service, namespace, 'Plain', aggregate_id, version, type, at, data FROM loom_events WHERE aggregate_type='Person' AND version=$1`
		pagingExec(t, s.db, copied, 1)
		pagingExec(t, s.db, copied, 2)

		key := []byte(s.keyRow(id))
		bad := bytes.Clone(key)
		bad[len(bad)-1] ^= 1
		pagingExec(t, s.db, `UPDATE loom_keys SET wrapped_dek=$1 WHERE stream_id=$2`, bad, id)
		tx, err := s.db.Begin(ctx)
		s.ok(err)
		defer tx.Rollback(ctx)
		for _, q := range []querier{tx, serialAppendTx{tx}} {
			var source foldSource
			state, v, err := s.fresh().foldState(ctx, q, &person, "default", id, &source)
			if err != nil || v != 2 || state.(*toldState).N != 2 || !source.old {
				t.Errorf("an unsealed snapshot: %+v at version %d (old %t), %v", state, v, source.old, err)
			}
			if state, _, err := s.loadState(ctx, q, sealed, "default", id); err == nil || !strings.Contains(err.Error(), "unwrap data key") {
				t.Errorf("a sealed snapshot: %+v, %v", state, err)
			}
		}
		s.ok(tx.Rollback(ctx))

		// once the key is right again, the events count and not the old snapshot
		pagingExec(t, s.db, `UPDATE loom_keys SET wrapped_dek=$1 WHERE stream_id=$2`, key, id)
		var source foldSource
		if _, v, err := s.fresh().foldState(ctx, s.db, &person, "default", id, &source); err != nil || v != 2 || source.old {
			t.Errorf("with the key repaired: version %d (old %t), %v", v, source.old, err)
		}
	})
}

// namesState is the names that the stream was told, which are sealed nowhere.
type namesState struct {
	Names string `json:"names"`
}

func (s *namesState) Fold(_ string, data any) error { s.Names += data.(*tinTold).Name; return nil }

// eachRead has at see every statement that reads, just before it runs.
type eachRead struct {
	querier
	at func(sql string)
}

func (q eachRead) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	q.at(sql)
	return q.querier.Query(ctx, sql, args...)
}

func (q eachRead) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	q.at(sql)
	return q.querier.QueryRow(ctx, sql, args...)
}

// TestAnOldSnapshotIsJoinedToItsOwnStream deletes a stream and makes it again while a load takes its old snapshot, since an event does
// not open: before it reads the snapshot, or between that and the events. The state is of the one stream or of the other. The key is read after the events, and that of
// the new stream does not open them: then it is an error, as in v0.223.0.
func TestAnOldSnapshotIsJoinedToItsOwnStream(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		client := func() replacedStore {
			s := replacedClient(t, store, 2)
			agg := s.reg.Aggregates[0]
			agg.StatePII, agg.NewState = nil, func() AggregateState { return new(namesState) }
			agg.Commands[0].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				return []any{&tinTold{Tin: cmd.(*tinCmd).Tin, Name: cmd.(*tinCmd).Name}}, nil
			}
			return s
		}
		reads, older := client(), client()
		older.db = olderBuild{older.db}
		told := func(id uuid.UUID, name string, n int) {
			for range n {
				older.ok(older.Dispatch(ctx, &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "123-45-6789", name}))
			}
		}
		load := func(id uuid.UUID, inTx bool, at func(sql string)) string {
			t.Helper()
			var q querier = reads.db
			if inTx {
				tx, err := reads.db.Begin(ctx)
				reads.ok(err)
				defer tx.Rollback(ctx)
				q = tx
			}
			state, version, err := reads.fresh().loadState(ctx, eachRead{q, at}, reads.reg.Aggregates[0], "default", id)
			if err != nil {
				return err.Error()
			}
			return fmt.Sprint(state.(*namesState).Names, version)
		}
		const oldSnapshot = "COALESCE(shape_version, 0) <> version"
		for _, inTx := range []bool{false, true} {
			if inTx && older.pool == nil {
				continue // it holds SQLite's write lock, so that nobody else deletes
			}
			for when, want := range map[string]string{"never": "aaa3", "before the snapshot": "bbbb4", "after the snapshot": ""} {
				t.Run(fmt.Sprintf("%s, in a transaction %t", when, inTx), func(t *testing.T) {
					id := uuid.New()
					told(id, "a", 3) // with a snapshot of the second
					older.damage("loom_events", "data", "aggregate_id=$1 AND version=1", id)
					taken, made := false, false
					got := load(id, inTx, func(sql string) {
						old := strings.Contains(sql, oldSnapshot)
						if !made && (when == "before the snapshot" && old || when == "after the snapshot" && taken) {
							made = true
							_, err := older.DeleteStream(ctx, "default", id)
							older.ok(err)
							told(id, "b", 4)
						}
						taken = taken || old
					})
					if !taken {
						t.Fatal("it took no old snapshot")
					}
					if got != want && (want != "" || got != "aaa3" && got != "bbbb4" && !strings.Contains(got, "message authentication failed")) {
						t.Errorf("loaded %s", got)
					}
				})
			}
		}
	})
}

// damage changes one character of the sealed tin or tins in a document.
func (s replacedStore) damage(table, column, where string, args ...any) (repair func()) {
	s.t.Helper()
	var raw []byte
	s.ok(s.db.QueryRow(s.t.Context(), `SELECT `+column+` FROM `+table+` WHERE `+where, args...).Scan(&raw))
	at := bytes.Index(raw, []byte(piiPrefix))
	if at < 0 {
		s.t.Fatalf("nothing is sealed in %s", raw)
	}
	bad := bytes.Clone(raw)
	at += len(piiPrefix) + 24
	if bad[at] == 'A' {
		bad[at] = 'B'
	} else {
		bad[at] = 'A'
	}
	set := func(to []byte) {
		s.t.Helper()
		n := len(args) + 1
		pagingExec(s.t, s.db, fmt.Sprintf(`UPDATE %s SET %s=$%d WHERE %s`, table, column, n, where), append(args[:len(args):len(args)], to)...)
	}
	set(bad)
	return func() { s.t.Helper(); set(raw) }
}

// everything is what a failure must leave as it is.
func (s replacedStore) everything() string {
	s.t.Helper()
	var b strings.Builder
	for _, sql := range []string{
		`SELECT data FROM loom_events ORDER BY global_seq`, `SELECT state FROM loom_snapshots ORDER BY aggregate_id`,
		`SELECT data FROM loom_entities ORDER BY id`, `SELECT data FROM loom_records ORDER BY id`, `SELECT wrapped_dek FROM loom_keys ORDER BY stream_id`,
		`SELECT envelope FROM loom_dead_letters ORDER BY id`, `SELECT envelope FROM loom_dismissed_letters ORDER BY id`,
	} {
		rows, err := s.db.Query(s.t.Context(), sql)
		s.ok(err)
		all, err := collectRows(rows, func(r ScanRow) (raw []byte, err error) { return raw, r.Scan(&raw) })
		s.ok(err)
		fmt.Fprintf(&b, "%s: %x\n", sql, all)
	}
	return b.String()
}

func TestDamagedPIIStillFails(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := t.Context()
		const says = "message authentication failed"
		fails := func(t *testing.T, id uuid.UUID, says string) {
			t.Helper()
			s := s
			s.t = t
			before := s.everything()
			s.fresh()
			if state, _, err := s.Load(ctx, "Person", "default", id); err == nil || !strings.Contains(err.Error(), says) {
				t.Errorf("loaded %+v, %v", state, err)
			}
			if err := s.Dispatch(ctx, &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "x", ""}); err == nil || !strings.Contains(err.Error(), says) {
				t.Errorf("dispatched, %v", err)
			}
			if err := s.RebuildOnline(ctx, "people", nil); err == nil || !strings.Contains(err.Error(), says) {
				t.Errorf("rebuilt, %v", err)
			}
			if s.everything() != before {
				t.Error("a failure changed the store")
			}
		}
		for _, shredded := range []bool{false, true} {
			for _, v0223 := range []bool{false, true} {
				t.Run(fmt.Sprintf("shredded=%t key of v0.223.0=%t", shredded, v0223), func(t *testing.T) {
					s := s
					s.t = t
					defer func() { pagingExec(t, s.db, `DELETE FROM loom_events`) }() // for the next case
					id, first := uuid.New(), 1
					if shredded {
						s.tell(id, "a")
						pagingExec(t, s.db, `UPDATE loom_events SET at=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Hour), id)
						s.ok(s.Shred(ctx, "default", id))
						first = 2
					}
					s.tell(id, "c") // the event that the key was made for
					s.tell(id, "d")
					s.card(id, "c")
					s.project(0)
					// The key and its event are put two seconds back, so that what came
					// after them looks later even if the clock steps back meanwhile. It is
					// one transaction, as the one that made them: PostgreSQL knows it.
					var minted, at time.Time
					s.ok(s.db.QueryRow(ctx, `SELECT created_at FROM loom_keys WHERE stream_id=$1`, id).Scan(&minted))
					s.ok(s.db.QueryRow(ctx, `SELECT at FROM loom_events WHERE aggregate_id=$1 AND version=$2`, id, first).Scan(&at))
					tx, err := s.db.Begin(ctx)
					s.ok(err)
					pagingExec(t, tx, `UPDATE loom_events SET at=$1 WHERE aggregate_id=$2 AND version=$3`, at.Add(-2*time.Second), id, first)
					pagingExec(t, tx, `UPDATE loom_keys SET created_at=$1 WHERE stream_id=$2`, minted.Add(-2*time.Second), id)
					if v0223 {
						pagingExec(t, tx, `UPDATE loom_keys SET minted_after=NULL WHERE stream_id=$1`, id)
					}
					s.ok(tx.Commit(ctx))
					for _, version := range []int{first, first + 1} {
						repair := s.damage("loom_events", "data", "aggregate_id=$1 AND version=$2", id, version)
						fails(t, id, says)
						repair()
					}
					s.fresh().loads("default", id, "cd", first+1)

					repair := s.damage("loom_entities", "data", "id=$1", id)
					if row, err := s.fresh().Entity(ctx, "PersonView", "default", id); err == nil || !strings.Contains(err.Error(), says) {
						t.Errorf("the read model has %+v, %v", row, err)
					}
					repair()
					repair = s.damage("loom_records", "data", "id=$1", id)
					if row, err := s.Record(ctx, "Card", "default", id); err == nil || !strings.Contains(err.Error(), says) {
						t.Errorf("the record is %+v, %v", row, err)
					}
					repair()

					// a snapshot, and a command that waits, armed anew under an old key
					s.reg.Aggregates[0].SnapshotEvery = 1
					s.tell(id, "e")
					s.reg.Aggregates[0].SnapshotEvery = 100
					repair = s.damage("loom_snapshots", "state", "aggregate_id=$1", id)
					if state, _, err := s.Load(ctx, "Person", "default", id); err == nil || !strings.Contains(err.Error(), says) {
						t.Errorf("loaded %+v, %v", state, err)
					}
					repair()
					cmd := &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "t", ""}
					s.ok(s.Schedule(ctx, WithKey(After(cmd, time.Hour), "again")))
					pagingExec(t, s.db, `UPDATE loom_timers SET created_at=$1 WHERE key='again'`, nowUTC().Add(-time.Hour))
					s.ok(s.Schedule(ctx, WithKey(After(cmd, time.Hour), "again")))
					s.damage("loom_timers", "command", "key=$1", "again")
					pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1 WHERE key='again'`, nowUTC().Add(-time.Second))
					told := s.headOrZero(ctx)
					if _, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil {
						t.Fatal(err)
					}
					if letters, err := s.DeadLetters(ctx, 0); err != nil || len(letters) != 1 || !strings.Contains(letters[0].Error, says) || s.headOrZero(ctx) != told {
						t.Errorf("a damaged command was not parked: %+v, %v", letters, err)
					}
					pagingExec(t, s.db, `DELETE FROM loom_dead_letters`)

					if v0223 && s.pool != nil {
						// The application's clock is behind: the event is of the same
						// transaction as the key, and looks older.
						pagingExec(t, s.db, `DELETE FROM loom_snapshots`)
						tx, err := s.db.Begin(ctx)
						s.ok(err)
						pagingExec(t, tx, `UPDATE loom_events SET at=(SELECT created_at FROM loom_keys WHERE stream_id=$1) - interval '1 second' WHERE aggregate_id=$1 AND version=$2`, id, first)
						pagingExec(t, tx, `UPDATE loom_events SET data=jsonb_set(data, '{tin}', '"pii:v1:AAAA"') WHERE aggregate_id=$1 AND version=$2`, id, first)
						pagingExec(t, tx, `UPDATE loom_keys SET created_at=created_at WHERE stream_id=$1`, id)
						s.ok(tx.Commit(ctx))
						if state, _, err := s.fresh().Load(ctx, "Person", "default", id); err == nil {
							t.Errorf("with a clock behind it loaded %+v", state)
						}
					}
				})
			}
		}

		id := uuid.New()
		s.tell(id, "a")
		s.ok(s.Shred(ctx, "default", id))
		s.tell(id, "c")
		t.Run("a KMS error", func(t *testing.T) {
			s.keys.down = errors.New("the KMS is down")
			defer func() { s.keys.down = nil }()
			fails(t, id, "the KMS is down")
		})
		t.Run("a wrong master key", func(t *testing.T) {
			right := s.keys.KeyWrapper
			defer func() { s.keys.KeyWrapper = right }()
			s.keys.KeyWrapper, _ = LocalKeys(bytes.Repeat([]byte("x"), 32))
			fails(t, id, "unwrap data key")
		})
		t.Run("a damaged key", func(t *testing.T) {
			var wrapped []byte
			s.ok(s.db.QueryRow(ctx, `SELECT wrapped_dek FROM loom_keys WHERE stream_id=$1`, id).Scan(&wrapped))
			pagingExec(t, s.db, `UPDATE loom_keys SET wrapped_dek=$1 WHERE stream_id=$2`, append([]byte("x"), wrapped...), id)
			fails(t, id, "unwrap data key")
			pagingExec(t, s.db, `UPDATE loom_keys SET wrapped_dek=$1 WHERE stream_id=$2`, wrapped, id)
		})
		s.fresh().loads("default", id, "c", 2)

		// What pii_replaced.go says of a dispatch that was under way during the
		// shred and committed after the new key: it fails, and a second Shred
		// makes the stream readable.
		t.Run("a dispatch that raced the shred", func(t *testing.T) {
			var lost []byte
			s.ok(s.db.QueryRow(ctx, `SELECT data FROM loom_events WHERE aggregate_id=$1 AND version=1`, id).Scan(&lost))
			s.tell(id, "late")
			pagingExec(t, s.db, `UPDATE loom_events SET data=$1 WHERE aggregate_id=$2 AND version=3`, lost, id)
			fails(t, id, says)
			s.ok(s.Shred(ctx, "default", id))
			s.tell(id, "n")
			s.fresh().loads("default", id, "n", 4)
		})
	})
}

func TestShreddedLetterCanBeDismissed(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		const tin = "123-45-6789"
		cause := errors.New("the registry refused " + tin)
		timerRow := func(key string) dueTimer {
			t.Helper()
			d := dueTimer{key: key, cmdType: "Tell", cmdVersion: 1}
			s.ok(s.db.QueryRow(ctx, `SELECT command, fire_at, created_at FROM loom_timers WHERE key=$1`, key).Scan(&d.cmd, &d.leasedAt, &d.storedAt))
			return d
		}
		for _, v0223 := range []bool{false, true} {
			t.Run(fmt.Sprintf("key of v0.223.0=%t", v0223), func(t *testing.T) {
				s := s
				s.t = t
				id := uuid.New()
				s.tell(id, tin)
				pagingExec(t, s.db, `UPDATE loom_events SET at=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Hour), id)
				events, err := s.readLog(ctx, s.db, s.headOrZero(ctx)-1, 1)
				s.ok(err)
				event, err := s.decodeEvent(events[0])
				s.ok(err)
				cmd := &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, "timer"}
				s.ok(s.Schedule(ctx, WithKey(After(cmd, time.Hour), "k")))
				sealedEvent, err := s.sealedEnvelope(ctx, s.db, event)
				s.ok(err)
				armed := nowUTC()

				s.ok(s.park(ctx, "process:react", event, cause)) // before the shred
				s.ok(s.Shred(ctx, "default", id))
				if v0223 {
					s.mintAsV0223(id)
				}
				s.fresh().tell(id, "c")
				// Parked after the new key, with a ciphertext of before it.
				d := timerRow("k")
				s.ok(s.parkTimer(ctx, s.db, d.key, d.cmdType, 1, d.cmd, d.meta, d.storedAt, cause))
				s.ok(s.parkRetryRaw(ctx, dueTimer{key: "gone", storedAt: armed}, sealedEvent, cause.Error()))
				// As v0.223.0 parks them, which does not say how old they are.
				s.ok(s.parkTimer(ctx, s.db, d.key, d.cmdType, 1, d.cmd, d.meta, time.Time{}, cause))
				s.ok(s.parkRetryRaw(ctx, dueTimer{key: "gone"}, sealedEvent, cause.Error()))

				letters := openLetters(t, s.Client)
				if len(letters) != 5 {
					t.Fatal(letters)
				}
				s.keys.down = errors.New("the KMS is down")
				before := s.fresh().everything()
				for _, letter := range letters {
					if _, err := s.DismissDeadLetter(ctx, letter, "x"); err == nil || !strings.Contains(err.Error(), "the KMS is down") {
						t.Errorf("letter %d dismissed without the KMS: %v", letter, err)
					}
				}
				// The same if the error of the KMS panics when it is asked for its text.
				for _, down := range append(moods(), moodyError{panics: unguarded}) {
					s.keys.down = &down
					s.fresh()
					for _, letter := range letters {
						if _, err := s.DismissDeadLetter(ctx, letter, "x"); err == nil || !strings.Contains(err.Error(), "unwrap data key") {
							t.Errorf("letter %d with a KMS that panics in %q: %v", letter, down.panics, err)
						}
					}
				}
				s.keys.down = nil
				if s.everything() != before {
					t.Error("a refusal changed the store")
				}

				// A redrive gives the zero value, and what is not personal.
				s.ok(s.RedriveDeadLetter(ctx, letters[0]))
				if *s.seen != "reacted to " {
					t.Errorf("the process was given %q", *s.seen)
				}
				s.ok(s.park(ctx, "process:react", event, cause))
				pagingExec(t, s.db, `UPDATE loom_dead_letters SET envelope=$1, parked_at=$2 WHERE id=(SELECT max(id) FROM loom_dead_letters)`, sealedEvent, armed.Add(-time.Second))
				s.ok(s.RedriveDeadLetter(ctx, letters[1]))
				s.fresh().loads("default", id, "c", 3)
				s.ok(s.parkTimer(ctx, s.db, d.key, d.cmdType, 1, d.cmd, d.meta, d.storedAt, cause))
				// but not of one whose age is not known
				if err := s.RedriveDeadLetter(ctx, letters[3]); err == nil || !strings.Contains(err.Error(), "message authentication failed") {
					t.Errorf("redriven: %v", err)
				}

				open, err := s.DeadLetters(ctx, 0)
				s.ok(err)
				if len(open) != 5 {
					t.Fatalf("%+v", open)
				}
				for _, letter := range open {
					out, err := s.DismissDeadLetter(ctx, letter.ID, "erased")
					if err != nil {
						t.Errorf("%s: %v", letter.Runner, err)
						continue
					}
					if out.Error != withheldError || !strings.Contains(string(out.Envelope), piiPrefix) || string(out.Envelope) != string(letter.Envelope) {
						t.Errorf("%s: kept %q, %s", letter.Runner, out.Error, out.Envelope)
					}
				}

				// A newer letter is as ever: its values are found in the text, and
				// if it is damaged it is refused.
				cmd.Tin = "987-65-4321"
				s.ok(s.Schedule(ctx, WithKey(After(cmd, time.Hour), "k")))
				d = timerRow("k")
				s.ok(s.parkTimer(ctx, s.db, d.key, d.cmdType, 1, d.cmd, d.meta, d.storedAt, errors.New("bad "+cmd.Tin)))
				letter := openLetters(t, s.Client)[0]
				repair := s.damage("loom_dead_letters", "envelope", "id=$1", letter)
				before = s.everything()
				if _, err := s.DismissDeadLetter(ctx, letter, "x"); err == nil || !strings.Contains(err.Error(), "message authentication failed") || s.everything() != before {
					t.Errorf("a damaged letter: %v", err)
				}
				repair()
				if out, err := s.DismissDeadLetter(ctx, letter, "x"); err != nil || out.Error != "bad "+protectedValue {
					t.Errorf("%+v, %v", out, err)
				}
			})
		}

		// Without evidence of a shred, one of v0.223.0 is refused as well.
		id := uuid.New()
		s.tell(id, "a")
		junk := piiPrefix + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("x"), 40))
		raw, err := json.Marshal(tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, junk, ""})
		s.ok(err)
		s.ok(s.parkTimer(ctx, s.db, "k", "Tell", 1, raw, nil, time.Time{}, cause))
		if _, err := s.DismissDeadLetter(ctx, openLetters(t, s.Client)[0], "x"); err == nil {
			t.Error("dismissed a damaged letter of a stream that was never shredded")
		}
	})
}

// TestAnErasedValueIsNotSealedAgain: what an instance has opened with a key that
// is shredded by now is not mixed with what the next key opens, and is not
// sealed under it. Here no instance hears of another's shred.
func TestAnErasedValueIsNotSealedAgain(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		a, b := replacedClient(t, store, 3), replacedClient(t, store, 3)
		ctx := t.Context()
		// clean is what a new instance reads, with the snapshot and without it.
		clean := func(t *testing.T, id uuid.UUID, tins string, n int) {
			t.Helper()
			c := replacedClient(t, store, 3)
			c.loads("default", id, tins, n)
			pagingExec(t, c.db, `DELETE FROM loom_snapshots WHERE aggregate_id=$1`, id)
			c.loads("default", id, tins, n)
		}
		// replace erases the key as another instance, and makes a new one.
		replace := func(t *testing.T, id uuid.UUID) {
			t.Helper()
			if err := a.Shred(ctx, "default", id); err != nil {
				t.Fatal(err)
			}
			a.mintAsV0223(id)
			pagingExec(t, a.db, `UPDATE loom_keys SET minted_after=$1 WHERE stream_id=$2`, a.headOrZero(ctx), id)
		}

		t.Run("a dispatch with a cached key", func(t *testing.T) {
			id := uuid.New()
			b.tell(id, "a")
			b.loads("default", id, "a", 1)
			b.project(b.headOrZero(ctx) - 1)
			b.card(id, "a")
			a.ok(a.Shred(ctx, "default", id))
			a.tell(id, "c")
			b.tell(id, "d") // and saves a snapshot
			if *b.seen != "c" {
				t.Errorf("the handler was given %q", *b.seen)
			}
			clean(t, id, "cd", 3)
		})

		t.Run("a shred within a dispatch", func(t *testing.T) {
			for _, minted := range []bool{true, false} {
				id := uuid.New()
				b.tell(id, "a")
				b.tell(id, "b")
				handle := b.reg.Aggregates[0].Commands[0].Handle
				calls := 0
				b.reg.Aggregates[0].Commands[0].Handle = func(ctx context.Context, state AggregateState, cmd Command) ([]any, error) {
					if calls++; calls == 1 && b.pool != nil { // SQLite has one writer
						if minted {
							replace(t, id)
						} else if err := a.Shred(ctx, "default", id); err != nil {
							return nil, err
						}
						b.clearKeyCache() // as when it hears of it just now
					}
					return handle(ctx, state, cmd)
				}
				b.tell(id, "c")
				b.reg.Aggregates[0].Commands[0].Handle = handle
				if b.pool != nil {
					if calls != 2 || *b.seen != "" {
						t.Errorf("minted=%t: %d calls, the last with %q", minted, calls, *b.seen)
					}
					clean(t, id, "c", 3)
				}
			}
		})

		t.Run("a record within a dispatch", func(t *testing.T) {
			if b.pool == nil {
				t.Log("SQLite has one writer")
				return
			}
			id := uuid.New()
			b.card(id, "a")
			def := b.reg.Records[0].Commands[0]
			handle, calls := def.Handle, 0
			def.Handle = func(ctx context.Context, state any, cmd Command) ([]any, error) {
				if calls++; calls == 1 {
					replace(t, id)
					b.clearKeyCache()
				}
				return handle(ctx, state, cmd)
			}
			b.card(id, "c")
			def.Handle = handle
			if card, err := a.fresh().Record(ctx, "Card", "default", id); err != nil || card.(*tinState).Tins != "c" {
				t.Errorf("the record is %+v, %v", card, err)
			}
		})

		t.Run("buffered events", func(t *testing.T) {
			for _, minted := range []bool{true, false} {
				id := uuid.New()
				at := b.headOrZero(ctx)
				b.tell(id, "a")
				events, err := b.readLog(ctx, b.db, at, 100)
				b.ok(err)
				if minted {
					replace(t, id)
				} else {
					a.ok(a.Shred(ctx, "default", id))
				}
				b.clearKeyCache()
				tx, err := b.db.Begin(ctx)
				b.ok(err)
				if _, err := b.foldEvents(ctx, tx, b.reg.Projections[0], events); !errors.Is(err, errKeyReplaced) {
					t.Errorf("minted=%t: folded what is erased: %v", minted, err)
				}
				b.ok(tx.Rollback(ctx))

				// The runner reads them again, and does not halt.
				b.fan.setHead(at)
				b.fan.ingest(events)
				pagingExec(t, b.db, `DELETE FROM loom_checkpoints`)
				b.ok(saveCheckpoint(ctx, b.db, "replaced", "projection:people", at))
				step := b.projectionStep(b.reg.Projections[0], &runnerPos{runner: "projection:people"})
				for range 4 {
					if _, err := step(ctx); err != nil {
						t.Fatal(err)
					}
				}
				b.view(id, "", 1)
				if b.fan.buf != nil {
					t.Error("the erased events are still buffered")
				}
			}
		})

		t.Run("letters", func(t *testing.T) {
			id := uuid.New()
			at := b.headOrZero(ctx)
			b.tell(id, "a")
			events, err := b.readLog(ctx, b.db, at, 1)
			b.ok(err)
			event, err := b.decodeEvent(events[0])
			b.ok(err)
			a.ok(a.Shred(ctx, "default", id))
			b.clearKeyCache()
			b.ok(b.park(ctx, "process:react", event, errors.New("refused a")))
			if n := b.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1`, id); n != 0 {
				t.Error("a letter made a key for an erased value")
			}
			a.tell(id, "c")
			letters, err := a.DeadLetters(ctx, 0)
			a.ok(err)
			a.ok(a.fresh().RedriveDeadLetter(ctx, letters[0].ID))
			if *a.seen != "reacted to " {
				t.Errorf("the process was given %q", *a.seen)
			}

			// Parked before the shred with its value as it is, the KMS being down.
			raw, err := json.Marshal(event)
			a.ok(err)
			pagingExec(t, a.db, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, parked_at) VALUES ('replaced','process:react',$1,'x',1,$2)`,
				raw, nowUTC().Add(-time.Minute))
			out, err := a.DismissDeadLetter(operator(ctx, "ada"), openLetters(t, a.Client)[0], "x")
			if err != nil || strings.Contains(string(out.Envelope), `"tin"`) {
				t.Errorf("kept %s, %v", out.Envelope, err)
			}
		})

		t.Run("a timer", func(t *testing.T) {
			if b.pool == nil {
				t.Log("SQLite has one writer")
				return
			}
			id := uuid.New()
			b.tell(id, "z")
			b.ok(b.Schedule(ctx, After(&tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "a", ""}, time.Hour)))
			pagingExec(t, b.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Second))
			def := b.reg.Aggregates[0].Commands[0]
			handle, calls := def.Handle, 0
			def.Handle = func(ctx context.Context, state AggregateState, cmd Command) ([]any, error) {
				if calls++; calls == 1 {
					replace(t, id)
					b.clearKeyCache()
				}
				return handle(ctx, state, cmd)
			}
			if n, err := (&replayRun{c: b.Client}).fireTimer(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			def.Handle = handle
			if letters := openLetters(t, b.Client); len(letters) != 0 || calls != 2 {
				t.Errorf("letters %v after %d calls", letters, calls)
			}
			clean(t, id, "", 2)
		})
	})
}

// refusingState refuses the third event, if it is asked to.
type refusingState struct {
	toldState
	refusal error
}

func (s *refusingState) Fold(typ string, data any) error {
	if s.N == 2 && s.refusal != nil {
		return s.refusal
	}
	return s.toldState.Fold(typ, data)
}

// numberedKeys is a KMS that is down, and says so in another way each time.
type numberedKeys struct {
	KeyWrapper
	said []error
}

func (k *numberedKeys) Unwrap(context.Context, []byte) ([]byte, error) {
	k.said = append(k.said, fmt.Errorf("refusal %d", len(k.said)+1))
	return nil, k.said[len(k.said)-1]
}

// TestAnOldSnapshotSaysWhyItDoesNotLoad: if neither the events nor a snapshot of v0.223.0 can be loaded, the caller gets what v0.223.0 answers, which loads the
// snapshot and what comes after it.
func TestAnOldSnapshotSaysWhyItDoesNotLoad(t *testing.T) {
	refusal, down := errors.New("no third one"), errors.New("the KMS is down")
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		s := replacedClient(t, store, 2)
		person, id := s.reg.Aggregates[0], uuid.New()
		s.tell(id, "a")
		s.tell(id, "b")
		s.tell(id, "c")
		fails := func(what, text string, cause error) {
			t.Helper()
			_, _, loaded := s.fresh().Load(ctx, "Person", "default", id)
			dispatched := s.fresh().Dispatch(ctx, &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "d", "Ada"})
			for way, err := range map[string]error{"Load": loaded, "Dispatch": dispatched} {
				if err == nil || err.Error() != text || !errors.Is(err, cause) {
					t.Errorf("%s, %s:\n%v, want\n%s", what, way, err, text)
				}
			}
		}
		unwrap := fmt.Sprintf("loom: unwrap data key for default/%s: the KMS is down", id)
		pagingExec(t, s.db, `UPDATE loom_snapshots SET shape=NULL, shape_version=NULL`)
		s.keys.down = down
		fails("a sealed snapshot", fmt.Sprintf("snapshot Person/%s: %s", id, unwrap), down)

		s.keys.down = nil
		for way, load := range map[string]func() error{
			"Load": func() error { _, _, err := s.Load(ctx, "Person", "default", id); return err },
			"Dispatch": func() error {
				return s.Dispatch(ctx, &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "d", "Ada"})
			},
		} {
			was, keys := s.keys.KeyWrapper, &numberedKeys{}
			s.keys.KeyWrapper = keys
			s.fresh()
			if err := load(); len(keys.said) != 1 || !errors.Is(err, keys.said[0]) {
				t.Errorf("%s: the KeyWrapper has said %v, and the caller got %v", way, keys.said, err)
			}
			s.keys.KeyWrapper = was
		}
		s.keys.down = down

		// This one can be read, and so can the event after it, which has nothing sealed.
		sealed := *person
		person.StatePII, person.NewState = nil, func() AggregateState { return &refusingState{refusal: refusal} }
		pagingExec(t, s.db, `UPDATE loom_snapshots SET state='{"n":2}'`)
		pagingExec(t, s.db, `UPDATE loom_events SET data='{"name":"Ada"}' WHERE version=3`)
		fails("a fold after the snapshot", "fold Told at version 3: no third one", refusal)

		*person = sealed
		pagingExec(t, s.db, `DELETE FROM loom_snapshots`)
		fails("no snapshot", unwrap, down)
	})
}

// onceError gives its cause to the first who asks, and to nobody after that. It counts too how often it was asked for its text by name, and not by
// fmt, which is what wraps it.
type onceError struct {
	cause error
	asked int
	said  int
}

func (e *onceError) Error() string              { e.said++; return "refused" }
func (e *onceError) Format(s fmt.State, _ rune) { _, _ = io.WriteString(s, "refused") }
func (e *onceError) Unwrap() error {
	if e.asked++; e.asked > 1 {
		return nil
	}
	return e.cause
}

// refusedQuery is a store that answers err to a query for rows.
type refusedQuery struct {
	querier
	err error
}

func (q refusedQuery) Query(context.Context, string, ...any) (Rows, error) { return nil, q.err }

// TestALoadAsksNoErrorOfTheService: whether an old snapshot may help is for Loom's own decryption to say. The error of a fold, a decoder, a KeyWrapper or the store is not
// asked, whatever it holds, and the caller of Load is the first to do so, as in v0.223.0.
func TestALoadAsksNoErrorOfTheService(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		replacedClient(t, store, 2)
		cause := errors.New("the cause")
		for i, way := range []struct {
			name   string
			refuse func(s replacedStore, id uuid.UUID, err error)
		}{
			{"a fold", func(s replacedStore, _ uuid.UUID, err error) {
				s.reg.Aggregates[0].NewState = func() AggregateState { return &unfoldedState{err: err} }
			}},
			{"a fold after an old snapshot", func(s replacedStore, id uuid.UUID, err error) {
				s.damage("loom_events", "data", "aggregate_id=$1 AND version=1", id)
				s.reg.Aggregates[0].StatePII = nil
				s.reg.Aggregates[0].NewState = func() AggregateState { return &unfoldedState{err: err} }
			}},
			{"a decoder of an event", func(s replacedStore, _ uuid.UUID, err error) {
				s.reg.Events[0].New = func() any { return &unreadTold{err: err} }
			}},
			{"a KeyWrapper", func(s replacedStore, _ uuid.UUID, err error) { s.keys.down = err }},
			{"a decoder of an old snapshot", func(s replacedStore, id uuid.UUID, err error) {
				s.damage("loom_events", "data", "aggregate_id=$1 AND version=1", id)
				s.reg.Aggregates[0].NewState = func() AggregateState { return &unreadState{err: err} }
			}},
		} {
			t.Run(way.name, func(t *testing.T) {
				s := replacedService(t, store, 2, fmt.Sprint("once", i))
				id := uuid.New()
				for _, tin := range []string{"a", "b", "c"} {
					s.tell(id, tin)
				}
				pagingExec(t, s.db, `UPDATE loom_snapshots SET shape=NULL, shape_version=NULL WHERE service=$1`, s.reg.Service) // as v0.223.0 leaves one
				err := &onceError{cause: cause}
				way.refuse(s, id, err)
				check := func(how string, got error) {
					t.Helper()
					if err.asked+err.said != 0 {
						t.Errorf("%s: Loom asked the error %d times for its cause and %d times for its text", how, err.asked, err.said)
					}
					if !errors.Is(got, cause) {
						t.Errorf("%s: the caller got %v, without its cause", how, got)
					}
					err.asked = 0
				}
				_, _, got := s.fresh().Load(ctx, "Person", "default", id)
				check("Load", got)
				tx, failed := s.db.Begin(ctx)
				s.ok(failed)
				defer tx.Rollback(ctx)
				_, _, got = s.fresh().loadState(ctx, tx, s.reg.Aggregates[0], "default", id)
				check("in a transaction", got)
				_, _, got = s.loadState(ctx, refusedQuery{tx, err}, s.reg.Aggregates[0], "default", id)
				check("from the store", got)
			})
		}
	})
}
