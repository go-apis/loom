package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
)

type onlineNote struct {
	Email string `json:"email"`
	Bad   bool   `json:"bad"`
}

type onlineNoteState struct {
	Email string `json:"email"`
	Count int    `json:"count"`
}

func (s *onlineNoteState) Fold(eventType string, data any) error {
	n := data.(*onlineNote)
	if n.Bad {
		return errors.New("bad note")
	}
	s.Count++
	if n.Email != "" {
		s.Email = n.Email
	}
	return nil
}

func onlineRebuildRegistry(pii bool) *Registry {
	var fields []string
	if pii {
		fields = []string{"email"}
	}
	return &Registry{
		Service: "online-rebuild",
		Aggregates: []*AggregateDef{{
			Name:     "Note",
			NewState: func() AggregateState { return &retentionAggState{} },
		}},
		Events: []*EventDef{{
			Name: "Noted",
			New:  func() any { return &onlineNote{} },
			PII:  fields,
		}},
		Projections: []*ProjectionDef{{
			Name:     "Notes",
			Events:   []string{"Noted"},
			Entity:   "NoteView",
			PII:      fields,
			NewState: func() EntityState { return &onlineNoteState{} },
			EntityID: func(evt *Event) uuid.UUID { return evt.AggregateID },
		}},
	}
}

// onlineRebuildStores runs body against SQLite, and Postgres when
// LOOM_TEST_PG (or the default local server) is reachable.
func onlineRebuildStores(t *testing.T, body func(t *testing.T, c *Client, pii bool)) {
	keys, err := LocalKeys(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	newClient := func(t *testing.T, cfg Config) *Client {
		cfg.Registry, cfg.Keys = onlineRebuildRegistry(true), keys
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
		return c
	}
	t.Run("sqlite", func(t *testing.T) {
		body(t, newClient(t, Config{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}), true)
	})
	t.Run("postgres", func(t *testing.T) {
		body(t, newClient(t, Config{DB: checkpointPG(t, nil)}), true)
	})
}

func appendNotes(t *testing.T, c *Client, ids []uuid.UUID, n int, data map[string]any) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		for _, id := range ids {
			var version int
			if err := c.db.QueryRow(ctx, `SELECT coalesce(max(version),0) FROM loom_events WHERE service=$1 AND aggregate_id=$2`,
				c.reg.Service, id).Scan(&version); err != nil {
				t.Fatal(err)
			}
			tx, err := c.db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			evt := &Event{Service: c.reg.Service, Namespace: "default", AggregateType: "Note", AggregateID: id,
				Version: version + 1, Type: "Noted", SchemaVersion: 1, At: nowUTC(), Data: data}
			if err := c.appendEvents(ctx, tx, []*Event{evt}); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func noteCount(t *testing.T, c *Client, id uuid.UUID) (int, string) {
	t.Helper()
	st, err := c.Entity(context.Background(), "NoteView", "default", id)
	if err != nil {
		t.Fatal(err)
	}
	if st == nil {
		return -1, ""
	}
	s := st.(*onlineNoteState)
	return s.Count, s.Email
}

func shadowRows(t *testing.T, c *Client) int {
	t.Helper()
	var n int
	if err := c.db.QueryRow(context.Background(), `
		SELECT (SELECT count(*) FROM loom_entities WHERE service <> $1) +
		       (SELECT count(*) FROM loom_checkpoints WHERE service <> $1)`, c.reg.Service).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func head(t *testing.T, c *Client) int64 {
	t.Helper()
	return c.headOrZero(t.Context())
}

func projCheckpoint(t *testing.T, c *Client) int64 {
	t.Helper()
	seq, err := checkpoint(context.Background(), c.db, c.reg.Service, "projection:Notes")
	if err != nil {
		t.Fatal(err)
	}
	return seq
}

func TestRebuildOnline(t *testing.T) {
	onlineRebuildStores(t, func(t *testing.T, c *Client, pii bool) {
		ctx := context.Background()
		a, b := uuid.New(), uuid.New()
		appendNotes(t, c, []uuid.UUID{a, b}, 3, map[string]any{"email": "a@example.com"})

		t.Run("builds the view and checkpoint at the head", func(t *testing.T) {
			if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
				t.Fatal(err)
			}
			if n, email := noteCount(t, c, a); n != 3 || email != "a@example.com" {
				t.Fatalf("a = %d %q, want 3 a@example.com", n, email)
			}
			if got, want := projCheckpoint(t, c), head(t, c); got != want {
				t.Fatalf("checkpoint %d, want head %d", got, want)
			}
			if n := shadowRows(t, c); n != 0 {
				t.Fatalf("%d shadow rows left", n)
			}
		})

		t.Run("readers see the old view until the switch, appends during it land", func(t *testing.T) {
			appendNotes(t, c, []uuid.UUID{a, b}, 3, map[string]any{}) // unfolded: live still says 3
			var reports []RebuildProgress
			appended := false
			err := c.RebuildOnline(ctx, "Notes", &RebuildOnlineOptions{BatchSize: 2, Progress: func(p RebuildProgress) {
				reports = append(reports, p)
				if p.Phase != RebuildStaging {
					return
				}
				if n, _ := noteCount(t, c, a); n != 3 {
					t.Errorf("mid-build read of a = %d, want the old view's 3", n)
				}
				if !appended {
					appended = true
					appendNotes(t, c, []uuid.UUID{a}, 1, map[string]any{})
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			if n, _ := noteCount(t, c, a); n != 7 {
				t.Fatalf("a = %d, want 7 (incl. the append during the build)", n)
			}
			if n, _ := noteCount(t, c, b); n != 6 {
				t.Fatalf("b = %d, want 6", n)
			}
			if got, want := projCheckpoint(t, c), head(t, c); got != want {
				t.Fatalf("checkpoint %d, want head %d", got, want)
			}
			last := reports[len(reports)-1]
			if last.Phase != RebuildDone || last.Seq != head(t, c) || last.Events != head(t, c) {
				t.Fatalf("last progress %+v, want done at head %d", last, head(t, c))
			}
			if len(reports) < 4 {
				t.Fatalf("%d progress reports, want several batches", len(reports))
			}
			// a runner stepping from the checkpoint it held before the
			// switch cannot write over it: its folds roll back
			moved, err := passCheckpoint(ctx, c.db, c.reg.Service, "projection:Notes", 6, head(t, c)+1)
			if err != nil || moved {
				t.Fatalf("stale checkpoint write moved=%v err=%v, want refused", moved, err)
			}
		})

		t.Run("a failing fold leaves the live view untouched", func(t *testing.T) {
			before := projCheckpoint(t, c)
			appendNotes(t, c, []uuid.UUID{b}, 1, map[string]any{"bad": true})
			err := c.RebuildOnline(ctx, "Notes", &RebuildOnlineOptions{BatchSize: 2})
			if err == nil {
				t.Fatal("rebuild over a failing fold succeeded")
			}
			if n, _ := noteCount(t, c, a); n != 7 {
				t.Fatalf("a = %d after failed rebuild, want 7", n)
			}
			if got := projCheckpoint(t, c); got != before {
				t.Fatalf("checkpoint %d after failed rebuild, want %d", got, before)
			}
			if n := shadowRows(t, c); n != 0 {
				t.Fatalf("%d shadow rows left after failure", n)
			}
			// make the log foldable again for the next subtests
			if _, err := c.db.Exec(ctx, `DELETE FROM loom_events WHERE service=$1 AND global_seq=$2`, c.reg.Service, head(t, c)); err != nil {
				t.Fatal(err)
			}
		})

		t.Run("cancel leaves the live view untouched", func(t *testing.T) {
			before := projCheckpoint(t, c)
			cctx, cancel := context.WithCancel(ctx)
			defer cancel()
			err := c.RebuildOnline(cctx, "Notes", &RebuildOnlineOptions{BatchSize: 2, Progress: func(RebuildProgress) { cancel() }})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err %v, want context.Canceled", err)
			}
			if n, _ := noteCount(t, c, a); n != 7 {
				t.Fatalf("a = %d after cancel, want 7", n)
			}
			if got := projCheckpoint(t, c); got != before {
				t.Fatalf("checkpoint %d after cancel, want %d", got, before)
			}
			if n := shadowRows(t, c); n != 0 {
				t.Fatalf("%d shadow rows left after cancel", n)
			}
		})

		t.Run("a crashed build's leftovers are cleaned", func(t *testing.T) {
			stale := c.reg.Service + rebuildShadowSep + "crashed"
			if _, err := c.db.Exec(ctx, `INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,'rebuild:Notes',1, now())`, stale); err != nil {
				t.Fatal(err)
			}
			if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities (service, namespace, entity_type, id, data, updated_at) VALUES ($1,'default','NoteView',$2,'{}', now())`, stale, uuid.New()); err != nil {
				t.Fatal(err)
			}
			if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
				t.Fatal(err)
			}
			if n := shadowRows(t, c); n != 0 {
				t.Fatalf("%d shadow rows left after cleanup", n)
			}
		})

		t.Run("a shred during the build restarts it", func(t *testing.T) {
			if !pii {
				t.Skip("@pii data keys are Postgres-only")
			}
			var restarts int
			shredded := false
			err := c.RebuildOnline(ctx, "Notes", &RebuildOnlineOptions{BatchSize: 2, Progress: func(p RebuildProgress) {
				restarts = p.Restarts
				if !shredded && p.Phase == RebuildStaging {
					shredded = true
					// A peer without a notification listener: durable invalidation
					// must work even when this client's in-memory epoch never changes.
					peer := c
					if c.pool != nil {
						var err error
						peer, err = New(Config{DB: c.pool, Registry: c.reg, Keys: c.keys})
						if err != nil {
							t.Fatal(err)
						}
					}
					if err := peer.Shred(ctx, "default", a); err != nil {
						t.Error(err)
					}
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			if restarts != 1 {
				t.Fatalf("restarts = %d, want 1", restarts)
			}
			if n, email := noteCount(t, c, a); n != 7 || email != "" {
				t.Fatalf("a = %d %q after shred, want 7 and no plaintext", n, email)
			}
			// no fresh key was minted to reseal pre-shred plaintext
			var keys int
			if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_keys WHERE service=$1 AND stream_id=$2`, c.reg.Service, a).Scan(&keys); err != nil {
				t.Fatal(err)
			}
			if keys != 0 {
				t.Fatalf("%d keys for the shredded stream, want 0", keys)
			}
			if n, email := noteCount(t, c, b); n != 6 || email != "a@example.com" {
				t.Fatalf("b = %d %q, want 6 a@example.com", n, email)
			}
		})

		t.Run("unknown projection", func(t *testing.T) {
			if err := c.RebuildOnline(ctx, "Nope", nil); err == nil {
				t.Fatal("want error")
			}
		})
	})
}

func TestOnlineRebuildHTTP(t *testing.T) {
	c := featureClient(t, false, onlineRebuildRegistry(false))
	id := uuid.New()
	appendNotes(t, c, []uuid.UUID{id}, 2, map[string]any{})
	request := func(name string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/projections/"+name+"/rebuild?online=true", nil)
		c.HTTPHandler().ServeHTTP(w, r)
		return w
	}
	if w := request("missing"); w.Code != 400 {
		t.Fatalf("missing: %v", w.Code)
	}
	w := request("Notes")
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("%v %s", w.Code, w.Body)
	}
	dec := json.NewDecoder(w.Body)
	for _, phase := range []string{RebuildStaging, RebuildSwitching, RebuildDone} {
		var p RebuildProgress
		if err := dec.Decode(&p); err != nil || p.Phase != phase || p.Seq != p.Head || p.Events != 2 {
			t.Fatalf("%s: %+v %v", phase, p, err)
		}
	}
	if n, _ := noteCount(t, c, id); n != 2 {
		t.Fatal(n)
	}
}
