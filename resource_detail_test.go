package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/internal/e2e"
)

// refusingDriver refuses each start with err, and looks at the store while a
// start is being asked of it.
type refusingDriver struct {
	intentTestDriver
	err    error
	during func()
}

func (d *refusingDriver) Start(context.Context, ResourceKey, json.RawMessage) (ResourceHandle, error) {
	if d.during != nil {
		d.during()
	}
	return ResourceHandle{}, d.err
}

func TestProductGapG06(t *testing.T) {
	const (
		private = "internal-secret-10.0.0.7"
		public  = "the template needs a GPU, and this host has none"
	)
	refusal := func(detail string) error {
		return fmt.Errorf("%s: %w", private, errors.Join(errors.New(private), &ResourceNotStarted{Detail: detail}))
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		whole, ctx := t, t.Context()
		h, driver := newIntentTurns(t, store), &refusingDriver{}
		// reopen gives the loop a new client on the same store, as a restarted
		// service has.
		reopen := func(t *testing.T) {
			t.Helper()
			if s, ok := h.db.(*sqliteStorage); ok {
				if err := s.db.Close(); err != nil {
					t.Fatal(err)
				}
			}
			cfg := resourceTestConfig(store, driver)
			cfg.Logger, cfg.Registry.Aggregates = slog.New(slog.DiscardHandler), []*AggregateDef{h.def}
			h.Client = openResourceTest(whole, cfg) // later cases use it too
		}
		reopen(t)
		attempt := func(t *testing.T, in loopInstance, n int) resourceAttempt {
			t.Helper()
			all, err := h.resourceAttempts(ctx, h.db, in)
			i := slices.IndexFunc(all, func(a resourceAttempt) bool { return a.attempt == n })
			if err != nil || i < 0 {
				t.Fatalf("no attempt %d: %v", n, err)
			}
			return all[i]
		}
		advance := func(t *testing.T, in loopInstance, n int) {
			t.Helper()
			if ok, err := h.advanceResource(ctx, attempt(t, in, n)); !ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
		}
		// sees makes a look and checks all that it is told about the pod.
		sees := func(t *testing.T, in loopInstance, say func(context.Context) error, n int, status, code, detail string) {
			t.Helper()
			told := h.turn(t, in, say)
			r, ok := told.Resource("pod")
			if !ok || r.Attempt != n || r.Status != status || r.Error != code || r.ErrorDetail != detail {
				t.Fatalf("told %+v, want attempt %d %s %q %q", r, n, status, code, detail)
			}
			list, err := h.ListResources(ctx, ResourceFilter{})
			if err != nil {
				t.Fatal(err)
			}
			shown, err := json.Marshal([]any{told.Resources, told.ResourceNotes, list})
			if err != nil || strings.Contains(string(shown), private) || detail != "" && !strings.Contains(string(shown), `"error_detail":"`+detail+`"`) {
				t.Fatalf("%v: %s", err, shown)
			}
			var stored, storedDetail, notes string
			if err := h.db.QueryRow(ctx, `SELECT error, error_detail, notes FROM loom_resources WHERE outside=$1`, r.Outside).Scan(&stored, &storedDetail, &notes); err != nil {
				t.Fatal(err)
			}
			if stored != code || storedDetail != detail || strings.Contains(notes, private) {
				t.Fatalf("stored %q %q %s", stored, storedDetail, notes)
			}
		}
		stay := func(context.Context) error { return nil }
		// refused holds a pod whose start is refused with err.
		refused := func(t *testing.T, err error) loopInstance {
			t.Helper()
			in := newResourceTestInstance()
			driver.err, driver.during = err, nil
			h.turn(t, in, holdPod("job"))
			advance(t, in, 1)
			return in
		}
		dueNow := func(t *testing.T, in loopInstance) {
			t.Helper()
			execResource(t, h.Client, `UPDATE loom_resources SET retry_at=NULL WHERE aggregate_id=$1`, in.id)
		}

		t.Run("the next look after a reopen sees the code and the detail only", func(t *testing.T) {
			in := refused(t, refusal(public))
			reopen(t)
			sees(t, in, holdPod("job"), 1, ResourceRequested, ResourceStartRefused, public)
		})

		t.Run("the detail stays with a start that failed for good", func(t *testing.T) {
			in := refused(t, refusal(public))
			dueNow(t, in)
			execResource(t, h.Client, `UPDATE loom_resources SET first_start_at=clock_timestamp() - 3600 * interval '1 second' WHERE aggregate_id=$1`, in.id)
			advance(t, in, 1)
			reopen(t)
			sees(t, in, holdPod("job"), 1, ResourceStartFailed, ResourceStartRefused, public)

			// The old attempt keeps its own until it is released. The one that
			// replaces it has none.
			h.turn(t, in, restartPod("job"))
			if a, b := attempt(t, in, 1), attempt(t, in, 2); a.detail != public || b.detail != "" {
				t.Fatalf("details %q and %q", a.detail, b.detail)
			}
			advance(t, in, 1)
			sees(t, in, stay, 2, ResourceRequested, "", "")
		})

		t.Run("a new try clears the detail before the driver is asked", func(t *testing.T) {
			for name, c := range map[string]struct {
				err          error
				status, code string
				detail       string
			}{
				"no detail":      {&ResourceNotStarted{}, ResourceRequested, ResourceStartRefused, ""},
				"another detail": {refusal("no quota"), ResourceRequested, ResourceStartRefused, "no quota"},
				"another error":  {errors.New(private), ResourceStarting, ResourceDriverError, ""},
			} {
				in := refused(t, refusal(public))
				dueNow(t, in)
				during := "not asked"
				driver.err, driver.during = c.err, func() { during = attempt(t, in, 1).detail }
				advance(t, in, 1)
				if during != "" {
					t.Fatalf("%s: %q on record during the start", name, during)
				}
				sees(t, in, holdPod("job"), 1, c.status, c.code, c.detail)
			}
		})

		t.Run("a lost recording keeps the detail", func(t *testing.T) {
			f := newFence(t, store)
			f.backend.startErr = refusal(public)
			f.store.commit = func(sql string) commitFault {
				if strings.Contains(sql, completeWrite) {
					return commitLost
				}
				return commitKept
			}
			if ok, err := f.advanceResource(ctx, f.a); ok || !errors.Is(err, errFenceCommit) {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.store.commit = nil
			f.expire(t)
			if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			if a := f.now(t); a.status != ResourceRequested || a.err != ResourceStartRefused || a.detail != public {
				t.Fatalf("%s %q %q", a.status, a.err, a.detail)
			}
		})

		t.Run("any text can be stored, within bounds", func(t *testing.T) {
			for detail, want := range map[string]string{
				" a\x00b\nc\x1b[31m\xff ":       "a b c [31m",
				"x" + strings.Repeat("é", 1000): "x" + strings.Repeat("é", 255), // 511 bytes: no half of a rune
			} {
				sees(t, refused(t, refusal(detail)), holdPod("job"), 1, ResourceRequested, ResourceStartRefused, want)
			}
		})

		t.Run("the detail does not outlive its code", func(t *testing.T) {
			in := refused(t, refusal(public))
			// As a build from before the detail records another error.
			execResource(t, h.Client, `UPDATE loom_resources SET error=$2 WHERE aggregate_id=$1`, in.id, ResourceDriverError)
			if r, _ := h.turn(t, in, holdPod("job")).Resource("pod"); r.Error != ResourceDriverError || r.ErrorDetail != "" {
				t.Fatalf("told %+v", r)
			}
		})

		t.Run("the archive keeps the detail", func(t *testing.T) {
			in := refused(t, refusal(public))
			if err := inResourceTx(t, h.Client, func(tx Tx) error {
				return moveResourcesToArchive(ctx, tx, `aggregate_id=$1`, in.id)
			}); err != nil {
				t.Fatal(err)
			}
			if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_archive WHERE aggregate_id=$1 AND error_detail=$2`, in.id, public); n != 1 {
				t.Fatalf("%d archived with the detail", n)
			}
		})

		// Last: it takes the details of the whole store away.
		t.Run("Migrate adds the column to an older store", func(t *testing.T) {
			in := refused(t, refusal(public))
			for _, table := range []string{"loom_resources", "loom_resource_archive"} {
				execResource(t, h.Client, `ALTER TABLE `+table+` DROP COLUMN error_detail`)
			}
			plan, err := h.MigrationPlan(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var adds []string
			for _, c := range plan.Changes {
				if strings.HasSuffix(c.Object, ".error_detail") {
					adds = append(adds, c.Action)
				}
			}
			if !slices.Equal(adds, []string{"add_column", "add_column"}) {
				t.Fatalf("plan %+v", plan)
			}
			for range 2 { // and again changes nothing
				if err := h.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
			}
			sees(t, in, holdPod("job"), 1, ResourceRequested, ResourceStartRefused, "")
			dueNow(t, in)
			advance(t, in, 1)
			sees(t, in, holdPod("job"), 1, ResourceRequested, ResourceStartRefused, public)
		})
	})
}
