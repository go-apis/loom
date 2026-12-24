package loom

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/mesh"
)

func TestWorkflowT01UnboundClockSQL(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		base := workflowClient(t, store)
		start := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
		s := faultschedule.New(280, start)
		c, _, closeStore, err := newWorkflowTestClient(Config{DB: base.pool, SQLitePath: base.sqlitePath, Registry: base.reg, Generation: -1}, s.Clock())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := closeStore(); err != nil {
				t.Error(err)
			}
		})
		ctx := t.Context()
		const unsupported = `VALUES (now())`
		check := func(method string, err error) {
			t.Helper()
			if err == nil || !strings.Contains(err.Error(), "cannot bind workflow clock in VALUES statement") {
				t.Errorf("%s let clock SQL through: got %v, want unbound-clock error", method, err)
			}
		}
		_, err = c.db.Exec(ctx, unsupported)
		check("Exec", err)
		rows, err := c.db.Query(ctx, unsupported)
		if rows != nil {
			rows.Close()
		}
		check("Query", err)
		var value any
		check("QueryRow", c.db.QueryRow(ctx, unsupported).Scan(&value))

		var bound bool
		if err := c.db.QueryRow(ctx, `select NOW ( ) = $1 AND clock_timestamp() = $1`, start).Scan(&bound); err != nil || !bound {
			t.Errorf("clock SQL did not match the fixture time: bound=%t, err=%v", bound, err)
		}
		if err := c.Migrate(ctx); err != nil {
			t.Fatalf("fixture migration must preserve schema defaults and functions: %v", err)
		}
	})
}

func TestWorkflowT01RealCallbackStillExpires(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		base := workflowClient(t, store)
		s := faultschedule.New(280, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
		c, _, closeStore, err := newWorkflowTestClient(Config{DB: base.pool, SQLitePath: base.sqlitePath, Registry: base.reg, Generation: -1}, s.Clock())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := closeStore(); err != nil {
				t.Error(err)
			}
		})
		r := newItemRig(t, c)
		r.m.Clock = s.Clock().Now
		if err := c.WakeLoop(t.Context(), "Item", "ns", r.id); err != nil {
			t.Fatal(err)
		}
		r.poll()
		a := r.pending("build")
		if !a.Deadline.Equal(s.Clock().Now().Add(10 * time.Minute)) {
			t.Fatalf("agent deadline %s did not follow the schedule clock", a.Deadline)
		}
		s.At(time.Second, "provider finishes with hook withheld", func(at time.Time) error {
			hook := r.m.Hook
			r.m.Hook = nil
			defer func() { r.m.Hook = hook }()
			if err := r.m.Finish(t.Context(), a.JobID, json.RawMessage(`{"tree":"A"}`)); err != nil {
				return err
			}
			if _, ended, ok := r.m.EndedAt(a.JobID); !ok || !ended.Equal(at) {
				return fmt.Errorf("fake finish at %s, want %s", ended, at)
			}
			return nil
		})
		outcome := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"tree":"A"}`)}
		s.Message(time.Second, "delayed job.ended callback", func(time.Time) error {
			return r.deliver(a, a.JobID, mesh.EventJobEnded, outcome)
		}, 10*time.Minute)
		s.At(10*time.Minute+time.Second, "observe expiry", func(time.Time) error {
			if got := r.agent("build"); got.Status != AgentRequested || !got.lateEndRecorded || got.Outcome != nil || got.EndedAt != nil {
				return fmt.Errorf("late hook must record only termination before expiry: %+v", got)
			}
			r.poll()
			if got := r.agent("build"); got.Status != AgentExpired || !got.lateEndRecorded || got.Outcome != nil {
				return fmt.Errorf("late hook prevented expiry: %+v", got)
			}
			r.wait("resolve:build", "delivery")
			return nil
		})
		if err := s.Run(t.Logf); err != nil {
			t.Fatal(err)
		}
	})
}
