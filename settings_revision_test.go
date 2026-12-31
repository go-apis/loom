package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// A change to a setting returns a revision, and one that expects another
// revision than the setting's, or no history where there is some, conflicts
// and writes nothing.
func TestProductGapG34(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		open := func(t *testing.T, service string) *Client {
			t.Helper()
			reg := watchedRegistry(service)
			reg.Settings = []*SettingDef{{Name: "build_cap", Type: "int", Default: int64(2)}, {Name: "paused", Type: "bool", Default: false}}
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Generation: -1})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		set := func(c *Client, value any, opts ...SettingOption) (int64, error) {
			return c.SetSettingRevision(context.Background(), "a", "build_cap", value, "more runners", opts...)
		}
		reset := func(c *Client, opts ...SettingOption) (int64, error) {
			return c.ResetSettingRevision(context.Background(), "a", "build_cap", "back", opts...)
		}
		// at checks what the setting is at: its value, revision, and number of
		// history rows and events.
		at := func(t *testing.T, c *Client, value, revision int64, changes int) {
			t.Helper()
			v, err := c.SettingValue(t.Context(), "a", "build_cap")
			if err != nil {
				t.Fatal(err)
			}
			h, err := c.SettingHistory(t.Context(), "a", "build_cap", 100)
			if err != nil {
				t.Fatal(err)
			}
			events, err := c.QueryLog(t.Context(), LogQuery{Type: SettingChangedEvent, Namespace: "a", AggregateID: SettingID("build_cap").String(), Limit: 100})
			if err != nil {
				t.Fatal(err)
			}
			if v.Value != value || v.Revision != revision || len(h) != changes || len(events) != changes {
				t.Fatalf("value %+v, history %+v, %d events; want %d at revision %d after %d", v, h, len(events), value, revision, changes)
			}
			if changes > 0 && h[0].Revision != revision {
				t.Fatalf("latest change = %+v, want revision %d", h[0], revision)
			}
		}
		made := func(t *testing.T, after int64) func(int64, error) int64 {
			return func(revision int64, err error) int64 {
				t.Helper()
				if err != nil || revision <= after {
					t.Fatalf("revision %d, %v; want one after %d", revision, err, after)
				}
				return revision
			}
		}
		// conflicts tries both operations at each revision.
		conflicts := func(t *testing.T, c *Client, revisions ...int64) {
			t.Helper()
			for _, r := range revisions {
				if got, err := set(c, 99, ExpectRevision(r)); !errors.Is(err, ErrSettingConflict) || got != 0 {
					t.Errorf("SetSetting expecting %d = %d, %v", r, got, err)
				}
				if got, err := reset(c, ExpectRevision(r)); !errors.Is(err, ErrSettingConflict) || got != 0 {
					t.Errorf("ResetSetting expecting %d = %d, %v", r, got, err)
				}
			}
		}

		t.Run("revisions", func(t *testing.T) {
			c := open(t, "g34_revisions")
			at(t, c, 2, NoSettingHistory, 0)
			conflicts(t, c, 1, -1)
			// nothing to reset: the precondition holds, and still nothing is kept
			if r, err := reset(c, ExpectRevision(NoSettingHistory)); err != nil || r != NoSettingHistory {
				t.Fatalf("ResetSetting with no history = %d, %v", r, err)
			}
			at(t, c, 2, NoSettingHistory, 0)

			first := made(t, 0)(set(c, 3, ExpectRevision(NoSettingHistory)))
			at(t, c, 3, first, 1)
			conflicts(t, c, NoSettingHistory, first+1)
			at(t, c, 3, first, 1)

			// other settings and namespaces have revisions of their own
			made(t, 0)(c.SetSettingRevision(t.Context(), "a", "paused", true, "x", ExpectRevision(NoSettingHistory)))
			made(t, 0)(c.SetSettingRevision(t.Context(), "b", "build_cap", 7, "x", ExpectRevision(NoSettingHistory)))
			every := made(t, 0)(c.SetSettingRevision(t.Context(), EveryNamespace, "build_cap", 5, "x", ExpectRevision(NoSettingHistory)))
			if v, err := c.SettingValue(t.Context(), "c", "build_cap"); err != nil || v.Value != int64(5) || v.From != SettingFromEvery || v.Revision != NoSettingHistory {
				t.Errorf("a namespace that set nothing = %+v, %v", v, err)
			}
			if v, err := c.SettingValue(t.Context(), EveryNamespace, "build_cap"); err != nil || v.Revision != every {
				t.Errorf("every namespace = %+v, %v; want revision %d", v, err, every)
			}

			second := made(t, first)(set(c, 4, ExpectRevision(first)))
			third := made(t, second)(set(c, 4)) // expects nothing
			conflicts(t, c, NoSettingHistory, first, second)
			at(t, c, 4, third, 3)

			gone := made(t, third)(reset(c, ExpectRevision(third)))
			at(t, c, 5, gone, 4) // every namespace's value, its own revision
			conflicts(t, c, NoSettingHistory, first, second, third)
			at(t, c, 5, gone, 4)

			// a reset of nothing leaves the revision, which still can be used
			for _, opts := range [][]SettingOption{nil, {ExpectRevision(gone)}} {
				if r, err := reset(c, opts...); err != nil || r != gone {
					t.Fatalf("a second reset = %d, %v; want %d", r, err, gone)
				}
			}
			last := made(t, gone)(set(c, 6, ExpectRevision(gone)))
			at(t, c, 6, last, 5)
		})

		t.Run("racing first writes", func(t *testing.T) {
			c, other := open(t, "g34_race"), open(t, "g34_race")
			const n = 12
			var (
				wg        sync.WaitGroup
				revisions [n]int64
				errs      [n]error
			)
			start := make(chan struct{})
			for i := range n {
				by := c
				if i%2 == 1 {
					by = other
				}
				wg.Go(func() {
					<-start
					revisions[i], errs[i] = set(by, 10+i, ExpectRevision(NoSettingHistory))
				})
			}
			close(start)
			wg.Wait()
			won := -1
			for i, err := range errs {
				switch {
				case err == nil && won < 0:
					won = i
				case !errors.Is(err, ErrSettingConflict):
					t.Errorf("write %d = %d, %v after %d won", i, revisions[i], err, won)
				}
			}
			if won < 0 {
				t.Fatal("no first write committed")
			}
			at(t, c, int64(10+won), revisions[won], 1)

			// then a reset with an obsolete revision
			newer := made(t, revisions[won])(set(other, 30))
			if _, err := reset(c, ExpectRevision(revisions[won])); !errors.Is(err, ErrSettingConflict) {
				t.Errorf("an obsolete reset = %v", err)
			}
			at(t, c, 30, newer, 2)
		})

		t.Run("an import is history", func(t *testing.T) {
			c := open(t, "g34_import")
			applied, err := c.SeedSetting(WithMeta(t.Context(), Metadata{Actor: "import"}), SettingSeed{
				Namespace: "a", Name: "build_cap", Value: 4, At: time.Now().Add(-time.Hour), Actor: "ann", Reason: "x"})
			if err != nil || !applied {
				t.Fatal(applied, err)
			}
			v, err := c.SettingValue(t.Context(), "a", "build_cap")
			if err != nil {
				t.Fatal(err)
			}
			conflicts(t, c, NoSettingHistory)
			at(t, c, 4, v.Revision, 1)
			made(t, v.Revision)(set(c, 5, ExpectRevision(v.Revision)))
		})

		t.Run("commands", func(t *testing.T) {
			c := open(t, "g34_commands")
			first := made(t, 0)(set(c, 3))
			made(t, first)(set(c, 4))
			beside := &watchedCmd{CommandBase: CommandBase{Namespace: "a", AggregateID: uuid.New()}, aggregate: "Box", events: []any{&watchedMade{}}}
			stale := &SettingUpdate{Namespace: "a", Name: "build_cap", Value: 5, Reason: "x", ExpectedRevision: &first}
			if err := c.Dispatch(t.Context(), beside, stale); !errors.Is(err, ErrSettingConflict) {
				t.Errorf("Dispatch = %v", err)
			}
			if rows, err := c.QueryLog(t.Context(), LogQuery{Type: "Made", Limit: 1}); err != nil || len(rows) != 0 {
				t.Errorf("the command beside a conflict wrote %+v, %v", rows, err)
			}

			post := func(name, body string, status int) (revision int64) {
				t.Helper()
				w := httptest.NewRecorder()
				c.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/commands/"+name, strings.NewReader(body)))
				var got struct{ Revision int64 }
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != status {
					t.Fatalf("POST %s = %d %s, %v; want %d", body, w.Code, w.Body, err, status)
				}
				return got.Revision
			}
			update := `{"namespace":"a","name":"build_cap","value":8,"reason":"x","expected_revision":%d}`
			undo := `{"namespace":"a","name":"build_cap","reason":"x","expected_revision":%d}`
			v, err := c.SettingValue(t.Context(), "a", "build_cap")
			if err != nil {
				t.Fatal(err)
			}
			post(SettingUpdateCommand, fmt.Sprintf(update, first), http.StatusConflict)
			post(SettingResetCommand, fmt.Sprintf(undo, 0), http.StatusConflict)
			at(t, c, 4, v.Revision, 2)
			third := made(t, v.Revision)(post(SettingUpdateCommand, fmt.Sprintf(update, v.Revision), http.StatusAccepted), nil)
			at(t, c, 8, third, 3)
			at(t, c, 2, made(t, third)(post(SettingResetCommand, fmt.Sprintf(undo, third), http.StatusAccepted), nil), 4)
		})

		// SQLite forgets a key at once: it reads the '7 days' of
		// IdempotencyWindow as 7 microseconds, so there is no repeat to see.
		if store.DB == nil {
			return
		}
		t.Run("a repeat under an idempotency key", func(t *testing.T) {
			c := open(t, "g34_repeat")
			keyed := func() (int64, error) {
				ctx, _ := WithIdempotencyKey(t.Context(), "k")
				return c.SetSettingRevision(ctx, "a", "build_cap", 3, "x", ExpectRevision(NoSettingHistory))
			}
			made(t, 0)(keyed())
			second := made(t, 0)(set(c, 4))
			// it must not hand out the revision of a change its caller never saw
			if r, err := keyed(); err != nil || r != NoSettingHistory {
				t.Errorf("the repeat = %d, %v", r, err)
			}
			at(t, c, 4, second, 2)
		})
	})
}
