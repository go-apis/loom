package loom

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// policyFloorName is what operators see, and the guide's statement names.
const policyFloorName = "operation policy migrations"

// What the guide tells an operator to run, on the service of the test.
const (
	policyFloorOpen = `SELECT aggregate_type, namespace, aggregate_id, operation_id, policy_revision
FROM loom_operation_runs WHERE service='workflow' AND NOT joined AND policy_revision IS NOT NULL;`
	policyFloorLift = `DELETE FROM loom_event_floors
WHERE service='workflow' AND event_type='operation policy migrations';`
)

// brokenCommit is a store on which no transaction commits.
type brokenCommit struct{ Storage }

type brokenCommitTx struct{ Tx }

func (s brokenCommit) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return brokenCommitTx{tx}, err
}

func (tx brokenCommitTx) Commit(ctx context.Context) error {
	return errors.Join(errors.New("the store is gone"), tx.Tx.Rollback(ctx))
}

// olderLoom is what Start of a Loom from before policy migrations finds: the
// statement is that of checkFloor in v0.223.0, which knows no names. It answers
// the floor that refuses the release, or "" if it starts.
func (r *operationRig) olderLoom(release int64) string {
	r.t.Helper()
	var name string
	var floor int64
	var ahead int
	err := r.db.QueryRow(r.t.Context(), `
		SELECT event_type, release, count(*) OVER ()
		FROM loom_event_floors
		WHERE service=$1 AND release > $2
		ORDER BY release DESC, event_type
		LIMIT 1`,
		r.reg.Service, release).Scan(&name, &floor, &ahead)
	if err != nil && !errors.Is(err, ErrNoRows) {
		r.t.Fatal(err)
	}
	return name
}

// policyFloor is the release of the floor that a migration wrote, or -1.
func (r *operationRig) policyFloor() int64 {
	r.t.Helper()
	floors, err := r.EventFloors(r.t.Context())
	if err != nil {
		r.t.Fatal(err)
	}
	for _, f := range floors {
		if f.EventType == policyFloorName {
			return f.Release
		}
	}
	return -1
}

// TestAPolicyMigrationWritesTheFloor: a Loom from before policy migrations would
// start later children under the frozen policy, so the first migration keeps it
// from starting, also in a service that declares no version.
func TestAPolicyMigrationWritesTheFloor(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		// begun is an operation that release 1 began, on release 2, which can migrate it.
		begun := func(t *testing.T, loop loopAt) *operationRig {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), "first dns", "zone-1 zone first"), policyDispatch)
			a, b := policyBuildA, policyBuildB
			a.loop, b.loop = loop, loop
			r.deploy(a)
			r.ref = r.begin("Item")
			r.lookNow()
			r.deploy(b)
			return r
		}
		lift := func(r *operationRig) {
			r.t.Helper()
			w05Exec(r.t, r.Client, policyFloorLift)
		}
		migratedOperations := func(r *operationRig) int {
			r.t.Helper()
			return countResource(r.t, r.Client, `SELECT count(*) FROM (`+strings.TrimSuffix(policyFloorOpen, ";")+`) open_ones`)
		}

		t.Run("without a declared version", func(t *testing.T) {
			r := begun(t, loopAt{name: "Item"})
			if name := r.olderLoom(1); name != "" {
				t.Fatalf("refused before the migration, by %q", name)
			}

			// with the migration or not at all
			if _, err := r.migrate(func(req *OperationMigrationRequest) { req.DryRun = true }); err != nil {
				t.Fatal(err)
			}
			r.refused("needs a reason", func(req *OperationMigrationRequest) { req.Reason = "" })
			before, whole := r.stored(), r.db
			r.db = brokenCommit{whole}
			if _, err := r.migrate(nil); err == nil {
				t.Fatal("migrated")
			}
			r.db = whole
			if r.stored() != before || r.policyFloor() != -1 {
				t.Fatalf("a migration that failed left the floor %d", r.policyFloor())
			}

			r.migrated(nil)
			if got := r.policyFloor(); got != 2 {
				t.Fatalf("the floor is %d, want release 2", got)
			}
			if name := r.olderLoom(1); name != policyFloorName {
				t.Fatalf("an older Loom starts, or is refused by %q", name)
			}
			if name := r.olderLoom(2); name != "" {
				t.Errorf("release 2 is refused by %q", name)
			}

			// A build of an older release with this Loom starts, and holds.
			r.deploy(policyBuildA)
			r.release = 1
			if err := r.checkFloor(t.Context()); err != nil {
				t.Errorf("a build that holds the operation is refused: %v", err)
			}
			r.finish("first", g02Result)
			r.lookNow()
			if h := r.view().Hold; h == nil || h.Code != UnreadPolicyRevision {
				t.Fatalf("hold %+v", h)
			}
			if n := migratedOperations(r); n != 1 {
				t.Errorf("%d operations keep the floor, want 1", n)
			}

			// The way back leaves the floor, and an operator lifts it.
			r.migrated(toFrozen)
			if n := migratedOperations(r); n != 0 {
				t.Errorf("%d operations keep the floor after the return", n)
			}
			if name := r.olderLoom(1); name != policyFloorName {
				t.Errorf("the return lifted the floor: %q", name)
			}
			lift(r)
			if name := r.olderLoom(1); name != "" {
				t.Errorf("still refused, by %q", name)
			}

			// The next migration writes it again, and a later one does not move it.
			r.deploy(policyBuildB)
			r.migrated(nil)
			if got := r.policyFloor(); got != 4 {
				t.Errorf("the floor is %d, want release 4", got)
			}
			r.release = 9
			r.migrated(toFrozen)
			r.migrated(nil)
			if got := r.policyFloor(); got != 4 {
				t.Errorf("a later migration moved the floor to %d", got)
			}
			// On one client, too: a return writes none, a migration does.
			lift(r)
			r.migrated(toFrozen)
			if got := r.policyFloor(); got != -1 {
				t.Errorf("a return wrote the floor %d", got)
			}
			r.migrated(nil)
			if got := r.policyFloor(); got != 9 {
				t.Errorf("the floor is %d, want release 9", got)
			}
		})

		t.Run("with a declared version", func(t *testing.T) {
			r := begun(t, loopAt{name: "Item", version: 1})
			r.migrated(nil)
			if got := r.policyFloor(); got != 2 {
				t.Errorf("the floor is %d, want release 2", got)
			}
		})

		t.Run("without a release", func(t *testing.T) {
			r := begun(t, loopAt{name: "Item"})
			r.release = 0
			r.migrated(nil)
			if got := r.policyFloor(); got != -1 {
				t.Fatalf("a build that states no release wrote the floor %d", got)
			}
			r.migrated(toFrozen)
			r.release = 5
			r.migrated(nil)
			if got := r.policyFloor(); got != 5 {
				t.Errorf("the floor is %d, want release 5", got)
			}
		})
	})

	t.Run("the guide has the statements", func(t *testing.T) {
		guide, err := os.ReadFile("docs/notes/workflow-recovery.md")
		if err != nil {
			t.Fatal(err)
		}
		for _, statement := range []string{policyFloorOpen, policyFloorLift} {
			if !strings.Contains(string(guide), statement) {
				t.Errorf("the guide does not have\n%s", statement)
			}
		}
	})
}
