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

// A setting changes in one unit of work with the commands dispatched beside
// it: its value, history and event appear together at the commit, which wakes
// the watchers, or none of them do.
func TestProductGapG32(t *testing.T) {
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
		touch := func(err error) *watchedCmd {
			return &watchedCmd{CommandBase: CommandBase{Namespace: "a", AggregateID: uuid.New()}, aggregate: "Box", events: []any{&watchedMade{}}, err: err}
		}
		update := func(value any) *SettingUpdate {
			return &SettingUpdate{Namespace: "a", Name: "build_cap", Value: value, Reason: "more runners"}
		}
		// state is what another reader sees of the setting: its value, its
		// history, newest first, and its events, oldest first.
		type state struct {
			value   any
			history []SettingChange
			events  []LogEntry
		}
		read := func(t *testing.T, c *Client) (s state) {
			t.Helper()
			var err error
			if s.value, err = c.Setting(t.Context(), "a", "build_cap"); err != nil {
				t.Fatal(err)
			}
			if s.history, err = c.SettingHistory(t.Context(), "a", "build_cap", 100); err != nil {
				t.Fatal(err)
			}
			if s.events, err = c.QueryLog(t.Context(), LogQuery{Type: SettingChangedEvent, Limit: 100, Ascending: true}); err != nil {
				t.Fatal(err)
			}
			return s
		}
		want := func(t *testing.T, c *Client, value int64, changes int) state {
			t.Helper()
			s := read(t, c)
			if s.value != value || len(s.history) != changes || len(s.events) != changes {
				t.Fatalf("value %v, history %+v, events %+v; want %d and %d of each", s.value, s.history, s.events, value, changes)
			}
			return s
		}
		payload := func(t *testing.T, e LogEntry) SettingChanged {
			t.Helper()
			var got SettingChanged
			if err := json.Unmarshal(e.Data, &got); err != nil {
				t.Fatal(err)
			}
			return got
		}
		// watchers starts both kinds, on a client of their own setting.
		watchers := func(t *testing.T, c *Client) (<-chan Change, <-chan struct{}) {
			t.Helper()
			changes, err := c.WatchChanges(t.Context(), ChangeFilter{
				Types: []string{SettingChangedEvent}, AggregateIDs: []uuid.UUID{SettingID("build_cap")}, Namespaces: []string{"a"}})
			if err != nil {
				t.Fatal(err)
			}
			wakes, stop := c.Watch()
			t.Cleanup(stop)
			return changes, wakes
		}
		quiet := func(t *testing.T, changes <-chan Change, wakes <-chan struct{}) {
			t.Helper()
			select {
			case change := <-changes:
				t.Fatalf("a watcher was told of %+v", change)
			case <-wakes:
				t.Fatal("a watcher was woken")
			case <-time.After(changePoll + changePoll/2):
			}
		}
		next := func(t *testing.T, changes <-chan Change) Change {
			t.Helper()
			select {
			case change := <-changes:
				return change
			case <-time.After(20 * time.Second):
				t.Fatal("the watcher was not woken")
			}
			return Change{}
		}
		actor := func(ctx context.Context) context.Context {
			return WithMeta(ctx, Metadata{CorrelationID: "corr", Actor: "ann"})
		}

		t.Run("rejected then retried", func(t *testing.T) {
			c, other := open(t, "g32_retry"), open(t, "g32_retry")
			changes, wakes := watchers(t, c)
			refused := errors.New("refused")
			reject := touch(refused)
			for _, batch := range [][]Command{{update(4), reject}, {reject, update(4)}, {touch(nil), update(4), reject}} {
				if err := c.Dispatch(actor(t.Context()), batch...); !errors.Is(err, refused) {
					t.Fatalf("Dispatch = %v", err)
				}
				want(t, c, 2, 0)
			}
			// a setting that is refused takes the others down with it
			if err := c.Dispatch(t.Context(), touch(nil), update("many")); err == nil || !strings.Contains(err.Error(), "is an int") {
				t.Fatalf("Dispatch = %v", err)
			}
			if rows, err := c.QueryLog(t.Context(), LogQuery{Limit: 1}); err != nil || len(rows) != 0 {
				t.Fatalf("log = %+v, %v", rows, err)
			}
			quiet(t, changes, wakes)

			// the same batch, accepted: nothing shows until the commit
			reject.err = nil
			written, commit, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			go func() {
				done <- c.dispatch(actor(t.Context()), nil, func(context.Context, Tx) error {
					close(written)
					<-commit
					return nil
				}, update(4), reject)
			}()
			select {
			case <-written:
			case err := <-done:
				t.Fatalf("dispatch ended before its commit: %v", err)
			}
			before := read(t, other)
			select {
			case change := <-changes:
				t.Errorf("told before the commit of %+v", change)
			case <-wakes:
				t.Error("woken before the commit")
			case <-time.After(changePoll + changePoll/2):
			}
			close(commit)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if before.value != int64(2) || len(before.history) != 0 || len(before.events) != 0 {
				t.Errorf("before the commit another client saw %+v", before)
			}

			change := next(t, changes)
			s := want(t, other, 4, 1)
			if h := s.history[0]; h.Old != nil || h.New != int64(4) || h.Actor != "ann" || h.Reason != "more runners" {
				t.Errorf("history = %+v", h)
			}
			if got := payload(t, s.events[0]); got != (SettingChanged{Name: "build_cap", New: float64(4), Reason: "more runners"}) {
				t.Errorf("event = %+v", got)
			}
			if change.GlobalSeq != s.events[0].GlobalSeq || change.Namespace != "a" || change.AggregateType != SettingAggregate ||
				change.AggregateID != SettingID("build_cap") || change.Version != 1 || change.Meta.Actor != "ann" {
				t.Errorf("change = %+v, event %+v", change, s.events[0])
			}
			select {
			case <-wakes:
			case <-time.After(20 * time.Second):
				t.Error("Watch was not woken")
			}
			if made, err := c.QueryLog(t.Context(), LogQuery{Type: "Made"}); err != nil || len(made) != 1 {
				t.Errorf("the command beside it wrote %+v, %v", made, err)
			}
			// the log it leaves is one every registry of the service knows
			if err := other.Migrate(t.Context()); err != nil {
				t.Error(err)
			}
		})

		t.Run("SetSetting and ResetSetting", func(t *testing.T) {
			c := open(t, "g32_set")
			changes, wakes := watchers(t, c)
			if _, err := c.ResetSettingRevision(t.Context(), "a", "build_cap", "nothing there"); err != nil {
				t.Fatal(err)
			}
			want(t, c, 2, 0)
			for _, cmd := range []Command{
				&SettingUpdate{Namespace: "a", Name: "build_cap", Value: 3, Reason: " "},
				&SettingReset{Namespace: "a", Name: "build_cap"},
			} {
				if err := c.Dispatch(t.Context(), cmd); !errors.Is(err, ErrNoReason) {
					t.Errorf("%T without a reason = %v", cmd, err)
				}
			}
			if _, err := c.SetSettingRevision(actor(t.Context()), "a", "build_cap", 3, "set"); err != nil {
				t.Fatal(err)
			}
			if change := next(t, changes); change.Version != 1 {
				t.Errorf("change = %+v", change)
			}
			<-wakes
			if err := c.Dispatch(t.Context(), &SettingReset{Namespace: "a", Name: "build_cap", Reason: "back"}, touch(nil)); err != nil {
				t.Fatal(err)
			}
			if change := next(t, changes); change.Version != 2 {
				t.Errorf("change = %+v", change)
			}
			s := want(t, c, 2, 2)
			if got := payload(t, s.events[1]); got.Old != float64(3) || got.New != nil || got.Reason != "back" {
				t.Errorf("reset event = %+v", got)
			}
			// another setting is another stream, which this watcher left out
			if _, err := c.SetSettingRevision(t.Context(), "a", "paused", true, "pause"); err != nil {
				t.Fatal(err)
			}
			select {
			case change := <-changes:
				t.Errorf("told of another setting: %+v", change)
			case <-time.After(changePoll + changePoll/2):
			}
		})

		t.Run("concurrent changes", func(t *testing.T) {
			c, other := open(t, "g32_race"), open(t, "g32_race")
			const n = 12
			var wg sync.WaitGroup
			errs := make([]error, n)
			for i := range n {
				wg.Go(func() {
					by, cmds := c, []Command{update(10 + i), touch(nil)}
					if i%2 == 1 {
						by, cmds = other, []Command{touch(nil), update(10 + i)}
					}
					errs[i] = by.Dispatch(t.Context(), cmds...)
				})
			}
			wg.Wait()
			if err := errors.Join(errs...); err != nil {
				t.Fatal(err)
			}
			s := read(t, c)
			if len(s.events) != n || len(s.history) != n {
				t.Fatalf("%d events, %d history rows", len(s.events), len(s.history))
			}
			var last any
			for i, e := range s.events {
				got, h := payload(t, e), s.history[n-1-i]
				if e.Version != i+1 || got.Old != last || fmt.Sprint(h.Old, h.New) != fmt.Sprint(got.Old, got.New) {
					t.Errorf("event %d: version %d, %+v after %v, history %+v", i, e.Version, got, last, h)
				}
				last = got.New
			}
			if fmt.Sprint(s.value) != fmt.Sprint(last) {
				t.Errorf("value %v, last event %v", s.value, last)
			}
		})

		t.Run("stored and sent commands", func(t *testing.T) {
			c := open(t, "g32_stored")
			if _, err := c.EnqueueBatch(t.Context(), "a", []Command{update(5)}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.batchStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			want(t, c, 5, 1)
			if err := c.Schedule(t.Context(), After(update(6), 0)); err != nil {
				t.Fatal(err)
			}
			if _, err := c.fireDueTimers(t.Context(), 10); err != nil {
				t.Fatal(err)
			}
			want(t, c, 6, 2)

			w := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/commands/"+SettingUpdateCommand,
				strings.NewReader(`{"namespace":"a","name":"build_cap","value":7,"reason":"by REST"}`)))
			if w.Code != http.StatusAccepted {
				t.Fatalf("POST = %d %s", w.Code, w.Body)
			}
			want(t, c, 7, 3)

			stale, err := c.Plan(t.Context(), update(8), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if len(stale.Events) != 1 || stale.Events[0].Type != SettingChangedEvent || stale.Version != 3 {
				t.Errorf("plan = %+v", stale)
			}
			want(t, c, 7, 3)
			plan, err := c.Plan(t.Context(), update(9), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.RunPlan(t.Context(), "a", plan.ID); err != nil {
				t.Fatal(err)
			}
			want(t, c, 9, 4)
			if err := c.RunPlan(t.Context(), "a", stale.ID); err == nil {
				t.Error("a plan made before another change ran")
			}
			want(t, c, 9, 4)
		})
	})
}
