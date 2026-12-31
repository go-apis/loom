package loom

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// A value from before Loom kept a setting is imported with its original
// time, actor and reason, and the import's own time and actor beside them. No
// seed replaces a newer value.
func TestProductGapG33(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		open := func(t *testing.T, service string) *Client {
			t.Helper()
			reg := watchedRegistry(service)
			reg.Settings = []*SettingDef{{Name: "build_cap", Type: "int", Default: int64(2)}}
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Generation: -1})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		as := func(actor string) context.Context {
			return WithMeta(t.Context(), Metadata{Actor: actor})
		}
		// finer than a store keeps, so a repeat must still compare equal
		original := time.Date(2024, 3, 1, 9, 30, 0, 123456789, time.FixedZone("AEDT", 11*3600))
		kept := original.Truncate(time.Microsecond)
		seed := func(value any, at time.Time) SettingSeed {
			return SettingSeed{Namespace: "a", Name: "build_cap", Value: value, At: at, Actor: "user:ann", Reason: "two more runners"}
		}
		apply := func(t *testing.T, c *Client, s SettingSeed, want bool) {
			t.Helper()
			if applied, err := c.SeedSetting(as("import:mesh"), s); err != nil || applied != want {
				t.Fatalf("SeedSetting(%v at %s) = %v, %v; want %v", s.Value, s.At, applied, err, want)
			}
		}
		history := func(t *testing.T, c *Client, want ...any) []SettingChange {
			t.Helper()
			h, err := c.SettingHistory(t.Context(), "a", "build_cap", 100)
			if err != nil {
				t.Fatal(err)
			}
			events, err := c.QueryLog(t.Context(), LogQuery{Type: SettingChangedEvent, Limit: 100})
			if err != nil {
				t.Fatal(err)
			}
			if len(h) != len(want) || len(events) != len(want) {
				t.Fatalf("history %+v, %d events; want %v", h, len(events), want)
			}
			for i := range want {
				if h[i].New != want[i] {
					t.Fatalf("history %+v; want %v", h, want)
				}
			}
			return h
		}
		value := func(t *testing.T, c *Client, want int64) *SettingValue {
			t.Helper()
			v, err := c.SettingValue(t.Context(), "a", "build_cap")
			if err != nil || v.Value != want {
				t.Fatalf("value = %+v, %v; want %d", v, err, want)
			}
			return v
		}

		t.Run("import then change", func(t *testing.T) {
			c := open(t, "g33_import")
			began := time.Now().Add(-time.Minute)
			apply(t, c, seed(4, original), true)
			if v := value(t, c, 4); !v.At.Equal(kept) || v.Actor != "user:ann" || v.Reason != "two more runners" {
				t.Errorf("value = %+v", v)
			}
			// again, before any change
			apply(t, c, seed(4, original), false)
			apply(t, c, seed(5, original), false)

			if _, err := c.SetSettingRevision(as("user:bob"), "a", "build_cap", 8, "rush"); err != nil {
				t.Fatal(err)
			}
			// again, after it: the same seed, and one that claims a later time
			apply(t, c, seed(4, original), false)
			apply(t, c, seed(5, time.Now()), false)
			if v := value(t, c, 8); v.Actor != "user:bob" || v.Reason != "rush" {
				t.Errorf("value = %+v", v)
			}

			h := history(t, c, int64(8), int64(4))
			if made := h[0]; made.Old != int64(4) || made.Actor != "user:bob" || made.Reason != "rush" || made.At.Before(began) || !made.ImportedAt.IsZero() || made.ImportedBy != "" {
				t.Errorf("the change = %+v", made)
			}
			if in := h[1]; in.Old != nil || !in.At.Equal(kept) || in.Actor != "user:ann" || in.Reason != "two more runners" ||
				in.ImportedAt.Before(began) || in.ImportedAt.After(time.Now().Add(time.Minute)) || in.ImportedBy != "import:mesh" {
				t.Errorf("the import = %+v", in)
			}

			events, err := c.QueryLog(t.Context(), LogQuery{Type: SettingChangedEvent, Limit: 100, Ascending: true})
			if err != nil {
				t.Fatal(err)
			}
			var in, made SettingChanged
			if err := errors.Join(json.Unmarshal(events[0].Data, &in), json.Unmarshal(events[1].Data, &made)); err != nil {
				t.Fatal(err)
			}
			if in.Original == nil || in.Original.Actor != "user:ann" || !in.Original.At.Equal(kept) || in.Reason != "two more runners" || events[0].Actor != "import:mesh" {
				t.Errorf("the import's event = %+v by %s", in, events[0].Actor)
			}
			if made.Original != nil {
				t.Errorf("the change's event = %+v", made)
			}
		})

		t.Run("a reset is newer too", func(t *testing.T) {
			c := open(t, "g33_reset")
			apply(t, c, seed(4, original), true)
			if _, err := c.ResetSettingRevision(as("user:bob"), "a", "build_cap", "back"); err != nil {
				t.Fatal(err)
			}
			apply(t, c, seed(4, original), false)
			value(t, c, 2)
			history(t, c, nil, int64(4))
		})

		t.Run("several values, twice", func(t *testing.T) {
			c := open(t, "g33_several")
			for _, first := range []bool{true, false} {
				for i := range 3 {
					apply(t, c, seed(4+i, original.Add(time.Duration(i)*time.Hour)), first)
				}
			}
			value(t, c, 6)
			if h := history(t, c, int64(6), int64(5), int64(4)); h[0].Old != int64(5) || !h[0].At.Equal(kept.Add(2*time.Hour)) {
				t.Errorf("history = %+v", h)
			}
		})

		t.Run("racing a change", func(t *testing.T) {
			c, other := open(t, "g33_race"), open(t, "g33_race")
			var (
				wg   sync.WaitGroup
				errs [9]error
			)
			for i := range errs {
				wg.Go(func() {
					if i == 4 {
						_, errs[i] = other.SetSettingRevision(as("user:bob"), "a", "build_cap", 8, "rush")
						return
					}
					_, errs[i] = c.SeedSetting(as("import:mesh"), seed(4, original))
				})
			}
			wg.Wait()
			if err := errors.Join(errs[:]...); err != nil {
				t.Fatal(err)
			}
			value(t, c, 8)
			h, err := c.SettingHistory(t.Context(), "a", "build_cap", 100)
			if err != nil || len(h) > 2 || h[0].New != int64(8) {
				t.Errorf("history = %+v, %v", h, err)
			}
		})

		t.Run("refused", func(t *testing.T) {
			c := open(t, "g33_refused")
			for want, change := range map[string]func(*SettingSeed){
				"needs Actor":          func(s *SettingSeed) { s.Actor = " " },
				"needs At":             func(s *SettingSeed) { s.At = time.Time{} },
				"in the future":        func(s *SettingSeed) { s.At = time.Now().Add(time.Hour) },
				ErrNoReason.Error():    func(s *SettingSeed) { s.Reason = " " },
				"is an int":            func(s *SettingSeed) { s.Value = "many" },
				"no namespace":         func(s *SettingSeed) { s.Namespace = "" },
				"declares no setting ": func(s *SettingSeed) { s.Name = "other" },
			} {
				s := seed(4, original)
				change(&s)
				if applied, err := c.SeedSetting(as("import:mesh"), s); applied || err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("SeedSetting(%+v) = %v, %v; want %q", s, applied, err, want)
				}
			}
			if _, err := c.SeedSetting(t.Context(), seed(4, original)); err == nil || !strings.Contains(err.Error(), "who imports it") {
				t.Errorf("without an importer = %v", err)
			}
			// it is privileged: no caller can send it as a command
			w := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/commands/"+(&settingSeed{}).LoomCommand(),
				strings.NewReader(`{"Namespace":"a","Name":"build_cap","Value":4,"At":"2024-03-01T09:30:00Z","Actor":"user:ann","Reason":"x"}`)))
			if w.Code != http.StatusNotFound {
				t.Errorf("POST = %d %s", w.Code, w.Body)
			}
			if _, err := c.decodeCommand((&settingSeed{}).LoomCommand(), []byte(`{}`)); err == nil {
				t.Error("a stored seed command was decoded")
			}
			value(t, c, 2)
			history(t, c)
		})

		t.Run("a store from before", func(t *testing.T) {
			c := open(t, "g33_upgrade")
			if _, err := c.SetSettingRevision(as("user:bob"), "a", "build_cap", 8, "rush"); err != nil {
				t.Fatal(err)
			}
			for _, column := range []string{"imported_at", "imported_by"} {
				if _, err := c.db.Exec(t.Context(), `ALTER TABLE loom_setting_changes DROP COLUMN `+column); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			apply(t, c, seed(4, original), false)
			if h := history(t, c, int64(8)); !h[0].ImportedAt.IsZero() {
				t.Errorf("history = %+v", h)
			}
		})
	})
}
