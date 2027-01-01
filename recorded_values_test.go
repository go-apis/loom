package loom

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// The product's code in these tests changes what an operation, a migration or
// Rewrap gave it. What Loom records afterwards is as it was stored.

// TestALookThatChangesItsOperationChangesNoRecord: Supports and the command
// builder of AdvanceOperation change the policy, the child and the finish.
func TestALookThatChangesItsOperationChangesNoRecord(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		begun := func(t *testing.T, children ...string) *operationRig {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(24*time.Hour), children...), policyDispatch)
			r.deploy(opBuild{})
			r.ref = r.begin("Item")
			return r
		}
		advance := func(r *operationRig, supports func(OperationPolicy, OperationChild) error, build func(OperationAction) error) {
			r.say = func(ctx context.Context, _ int) ([]Command, error) {
				if _, found, err := LoadOperationPlan(ctx, "A"); err != nil || !found {
					if err := errors.Join(err, FreezeOperationPlan(ctx, r.plan)); err != nil {
						return nil, err
					}
				}
				opts := r.opts
				opts.Supports = supports
				_, err := AdvanceOperation(ctx, "A", opts, func(a OperationAction) (Command, error) {
					if build != nil {
						if err := build(a); err != nil {
							return nil, err
						}
					}
					return &g02WorkCommand{CommandBase: CommandBase{Namespace: r.ref.Namespace, AggregateID: r.ref.ID}, Action: a}, nil
				})
				return nil, err
			}
		}

		t.Run("Supports", func(t *testing.T) {
			r := begun(t, "a zone", "b zone", "c zone a")
			var kinds []string
			advance(r, func(policy OperationPolicy, child OperationChild) error {
				kinds = append(kinds, r.kindOf(policy.Policy, child.ID))
				overwrite(policy.Policy, "zone", "lost")
				if len(child.DependsOn) > 0 {
					child.DependsOn[0] = "b"
				}
				return nil
			}, nil)
			r.lookNow()
			if !slices.Equal(kinds, []string{"zone", "zone", "zone"}) {
				t.Errorf("asked about kinds %v", kinds)
			}
			r.finish("b", g02Result)
			r.lookNow()
			r.is(OperationRunning, "a") // and not c, which needs it
			r.planIsFrozen()
		})

		t.Run("the command builder of a held operation", func(t *testing.T) {
			r := begun(t, "a zone")
			advance(r, nil, nil)
			r.lookNow()
			r.fails("a", true)
			before := r.child("a")
			r.opts.Close = &OperationClose{Mode: OperationCloseTransfer, Owner: "people"}
			advance(r, nil, func(a OperationAction) error {
				a.Child.Finish.Failure.Code = "changed"
				return UnsupportedChild("nobody takes it")
			})
			r.lookNow()
			if r.run().Hold == nil {
				t.Fatal("not held")
			}
			if got := r.child("a"); !reflect.DeepEqual(got, before) {
				t.Errorf("the hold stored %+v, finish %+v", got, got.Finish.Failure)
			}
		})
	})
}

// TestAMigrationThatChangesWhatIsOpen: the names that it has to give, and the
// record of what was open, are those of the store.
func TestAMigrationThatChangesWhatIsOpen(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		first, both := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2, carries: []int{1}}
		r := newVersionRig(t, store, first)
		ref := r.begin("Item")
		until := r.clock.Now().Add(time.Hour).UTC()
		r.say = func(ctx context.Context, _ int) ([]Command, error) {
			return nil, errors.Join(WaitFor(ctx, Wait{Name: "bill", Owner: "billing", Deadline: until}),
				AskApproval(ctx, Approval{Name: "pay", What: "the bill", Role: "owner", AtDeadline: AtDeadlineExpire, Deadline: until}))
		}
		r.pollsTo(1, "Item@1")
		want := r.inspected(ref).Open
		if len(want.Waits) != 1 || len(want.Approvals) != 1 || want.Approvals[0].Deadline == nil {
			t.Fatalf("open %+v", want)
		}
		spoil := func(ctx context.Context) {
			m, _ := Migrating(ctx)
			m.Open.Waits[0].Name = "changed"
			m.Open.Approvals[0].Name = "changed"
			*m.Open.Approvals[0].Deadline = until.Add(time.Hour)
		}

		r.moves(both, 1, 2, func(ctx context.Context) ([]Command, error) {
			spoil(ctx)
			return nil, KeepOpen(ctx, Keeping{Waits: []string{"changed"}, Approvals: []string{"changed"}})
		})
		if last := r.refused(ref, 2, "bill", "pay"); !reflect.DeepEqual(*last.Before, want) {
			t.Errorf("the refusal recorded\n%+v\nopen was\n%+v", *last.Before, want)
		}

		r.moves(both, 1, 2, func(ctx context.Context) ([]Command, error) {
			spoil(ctx)
			return nil, KeepOpen(ctx, Keeping{Waits: []string{"bill"}, Approvals: []string{"pay"}})
		})
		if done := r.migrated(ref, 2); !reflect.DeepEqual(*done.Before, want) {
			t.Errorf("the migration recorded\n%+v\nopen was\n%+v", *done.Before, want)
		}
		if got := r.inspected(ref).Open; !reflect.DeepEqual(got, want) {
			t.Errorf("open is\n%+v\nand was\n%+v", got, want)
		}
	})
}

// inPlace is a key wrapper that writes over what it was given to open.
type inPlace struct {
	KeyWrapper
	calls int
}

func (k *inPlace) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if k.calls++; k.calls > 3 {
		return nil, errors.New("asked again and again")
	}
	dek, err := k.KeyWrapper.Unwrap(ctx, wrapped)
	clear(wrapped)
	return dek, err
}

// TestAKeyWrapperThatChangesWhatItOpens: Rewrap replaces the key that it read.
func TestAKeyWrapperThatChangesWhatItOpens(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB == nil {
			t.Skip("Rewrap is for PostgreSQL")
		}
		s := replacedClient(t, e2e.ResourceStore{DB: store.Another(t).DB}, 100)
		s.tell(uuid.New(), "a")
		master, err := LocalKeys(bytes.Repeat([]byte("n"), 32))
		s.ok(err)
		if n, err := Rewrap(t.Context(), s.pool, &inPlace{KeyWrapper: s.keys}, master); err != nil || n != 1 {
			t.Errorf("rewrapped %d, %v", n, err)
		}
		if n, err := Rewrap(t.Context(), s.pool, &inPlace{KeyWrapper: s.keys}, master); err != nil || n != 1 { // by one that has the old keys only
			t.Errorf("rewrapped %d again, %v", n, err)
		}
	})
}
