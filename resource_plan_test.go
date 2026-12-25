//go:build unix

package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom/internal/e2e"
)

// queryRecorder keeps the last query sent through a Storage.
type queryRecorder struct {
	Storage
	sql  string
	args []any
}

func (r *queryRecorder) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	r.sql, r.args = sql, args
	return r.Storage.Query(ctx, sql, args...)
}

// dueResourceSQL is what the runner sends to ask for a lane's due attempts.
func dueResourceSQL(t testing.TB, c *Client, only string) (string, []any) {
	t.Helper()
	r := &queryRecorder{Storage: c.db}
	c.db = r
	defer func() { c.db = r.Storage }()
	if _, err := c.dueResourceAttempts(t.Context(), resourceWorkers, only); err != nil {
		t.Fatal(err)
	}
	return r.sql, r.args
}

// dueResourcePlan is the store's plan of that query. PostgreSQL also runs it,
// and options are its EXPLAIN's. It can plan for the values given, or once for
// any value, as it may do for a statement it has seen five times.
func dueResourcePlan(t testing.TB, c *Client, options string, generic bool, only string) string {
	t.Helper()
	sql, args := dueResourceSQL(t, c, only)
	if c.pool == nil {
		return explainLines(t, c.db, 3, `EXPLAIN QUERY PLAN `+sql, args...)
	}
	conn, err := c.db.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	mode := "force_custom_plan"
	if generic {
		mode = "force_generic_plan"
	}
	values := make([]string, len(args))
	for i, a := range args {
		values[i] = "'" + fmt.Sprint(a) + "'"
	}
	for _, sql := range []string{`SET plan_cache_mode=` + mode, `PREPARE due AS ` + sql} {
		if _, err := conn.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, sql := range []string{`DEALLOCATE due`, `RESET plan_cache_mode`} {
			if _, err := conn.Exec(context.WithoutCancel(t.Context()), sql); err != nil {
				t.Error(err)
			}
		}
	}()
	return explainLines(t, conn, 0, `EXPLAIN (ANALYZE, `+options+`) EXECUTE due(`+strings.Join(values, ", ")+`)`)
}

// explainLines are the last columns of a plan's rows, after skip others.
func explainLines(t testing.TB, q querier, skip int, sql string, args ...any) string {
	t.Helper()
	rows, err := q.Query(t.Context(), sql, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var line string
	dest := make([]any, skip+1)
	for i := range dest {
		dest[i] = new(int)
	}
	dest[skip] = &line
	var lines []string
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}

// resourcePlanNode is what a PostgreSQL plan says of one step.
type resourcePlanNode struct {
	Type    string             `json:"Node Type"`
	Table   string             `json:"Relation Name"`
	Index   string             `json:"Index Name"`
	Rows    float64            `json:"Actual Rows"` // per loop, as Removed is
	Removed float64            `json:"Rows Removed by Filter"`
	Loops   float64            `json:"Actual Loops"`
	Plans   []resourcePlanNode `json:"Plans"`
}

func (n resourcePlanNode) all() []resourcePlanNode {
	all := []resourcePlanNode{n}
	for _, p := range n.Plans {
		all = append(all, p.all()...)
	}
	return all
}

// checkDueResourcePlan answers why a lane's due query is not read from its
// index, in the index's order, and stopped at its limit. want is how many
// attempts are due.
func checkDueResourcePlan(t testing.TB, c *Client, lane int, generic bool, want int) error {
	t.Helper()
	index := dueResourceIndexes[lane]
	if c.pool == nil {
		plan := dueResourcePlan(t, c, "", false, resourceLanes[lane])
		first, _, _ := strings.Cut(plan, "\n")
		if first != "SEARCH loom_resources USING INDEX "+index+" (installation=? AND service=?)" ||
			strings.Contains(plan, "SCAN ") || strings.Contains(plan, "TEMP B-TREE") {
			return fmt.Errorf("not in the order of %s, or not only from indexes:\n%s", index, plan)
		}
		return nil
	}
	raw := dueResourcePlan(t, c, "FORMAT JSON", generic, resourceLanes[lane])
	var plans []struct{ Plan resourcePlanNode }
	if err := json.Unmarshal([]byte(raw), &plans); err != nil || len(plans) != 1 {
		t.Fatal(err, raw)
	}
	limit := plans[0].Plan
	if limit.Type != "Limit" || len(limit.Plans) != 1 || limit.Plans[0].Type != "Index Scan" || limit.Plans[0].Index != index {
		return fmt.Errorf("the limit is not directly over %s:\n%s", index, raw)
	}
	if int(limit.Rows) != want {
		return fmt.Errorf("%v rows, want %d", limit.Rows, want)
	}
	read := 0.0
	for _, n := range limit.all() {
		if n.Type == "Seq Scan" || n.Type == "Sort" {
			return fmt.Errorf("a %s:\n%s", n.Type, raw)
		}
		if n.Table == "loom_resources" {
			read += (n.Rows + n.Removed) * n.Loops
		}
	}
	// Of each loop one attempt may have to wait for the other, and the check
	// of each candidate reads both. Rounding adds up to one row per loop.
	if most := float64(8 * resourceWorkers); read > most {
		return fmt.Errorf("%v rows of loom_resources read, want at most %v:\n%s", read, most, raw)
	}
	return nil
}

// TestResourceDueQueryPlan checks how the stores read what is due: each lane
// from an index of its own, in order, and no further than the limit. That must
// not depend on fresh statistics, since many attempts can change state between
// two ANALYZE, and SQLite's are never taken in production.
func TestResourceDueQueryPlan(t *testing.T) {
	const n = 2000
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			s := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			if store == "postgres" {
				s = e2e.ResourceStore{DB: checkpointPG(t, nil)}
			}
			h := newResourceBenchStore(t, s)
			if store == "postgres" { // the test says when statistics are taken
				execResource(t, h.Client, `ALTER TABLE loom_resources SET (autovacuum_enabled=false)`)
			}
			check := func(t *testing.T, due int) (failed []error) {
				t.Helper()
				for lane := range resourceLanes {
					want := 0
					if lane == due {
						want = resourceWorkers
					}
					for _, generic := range []bool{false, true} {
						if err := checkDueResourcePlan(t, h.Client, lane, generic, want); err != nil {
							failed = append(failed, fmt.Errorf("lane %d, generic %v: %w", lane, generic, err))
						}
						if store == "sqlite" {
							break // it has one plan for all values
						}
					}
				}
				return failed
			}
			must := func(name string, due int) {
				t.Helper()
				t.Run(name, func(t *testing.T) {
					for _, err := range check(t, due) {
						t.Error(err)
					}
				})
			}
			// Each change makes every attempt due in one lane.
			changes := []struct{ name, set string }{
				{"start", `desired='hold', status='requested', uncertain_start=false`},
				{"observe", `desired='hold', status='running'`},
				{"release", `desired='release', status='running'`},
			}
			change := func(lane int) {
				t.Helper()
				execResource(t, h.Client, `UPDATE loom_resources SET retry_at=NULL, `+changes[lane].set)
			}

			h.seed(t, n)
			for lane, c := range changes {
				change(lane)
				must("never analyzed/"+c.name, lane)
			}
			for lane, c := range changes {
				h.reset(t) // all are held, and none is due
				execResource(t, h.Client, `ANALYZE`)
				change(lane)
				must("analyzed while held/"+c.name, lane)
				execResource(t, h.Client, `ANALYZE`)
				must("analyzed since/"+c.name, lane)
			}

			// The check can fail: without its index no lane passes it.
			h.dropDueIndexes(t)
			for lane, c := range changes {
				change(lane)
				if failed := check(t, lane); len(failed) < len(resourceLanes) {
					t.Errorf("all to %s, without the indexes: only %d checks failed: %v", c.name, len(failed), failed)
				}
			}
		})
	}
}
