package e2e_test

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/go-apis/loom"
)

type fleetState struct{}

func (*fleetState) Fold(string, any) error { return nil }

type noteItem struct{ loom.CommandBase }

func (*noteItem) LoomCommand() string { return "NoteItem" }

type itemNoted struct{}

func (*itemNoted) LoomEvent() string { return "ItemNoted" }

// TestWorkflowVersionElectionIsUnchanged: which versions a build carries has no
// part in who leads (ADR 0022, design A). The newest generation takes the
// lease and does all looks, also when only the older one could run the work,
// which is then held. The older one leads again once the newer has gone, and
// then releases what it fits. The same steps without versions elect the same.
//
// It needs PostgreSQL, and fails without LOOM_TEST_PG: SQLite has no election.
func TestWorkflowVersionElectionIsUnchanged(t *testing.T) {
	dsn := os.Getenv("LOOM_TEST_PG")
	if dsn == "" {
		t.Fatal("this test needs a PostgreSQL server at LOOM_TEST_PG")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("no PostgreSQL server at LOOM_TEST_PG: %v", err)
	}
	_ = conn.Close(ctx)
	noAmbientGeneration(t)

	elected := map[string][]string{}
	for _, declared := range []string{"without versions", "with versions"} {
		t.Run(declared, func(t *testing.T) {
			versions := declared == "with versions"
			pool := testDB(t, ctx)
			// start runs a build whose loop is at version, and counts its work.
			start := func(gen int64, version int, migrate bool) (c *loom.Client, stop context.CancelFunc, looks, reactions *atomic.Int64) {
				t.Helper()
				looks, reactions = new(atomic.Int64), new(atomic.Int64)
				look := func(context.Context) ([]loom.Command, error) { looks.Add(1); return nil, nil }
				item := &loom.AggregateDef{Name: "Item", NewState: func() loom.AggregateState { return &fleetState{} }, Look: look,
					Commands: []*loom.CommandDef{{Name: "NoteItem", Emits: []string{"ItemNoted"},
						Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
							return []any{&itemNoted{}}, nil
						}}}}
				if versions {
					item.Version, item.Looks = version, map[int]loom.LookFunc{version: look}
				}
				c, err := loom.New(loom.Config{DB: pool, Generation: gen, Logger: slog.New(slog.DiscardHandler), Registry: &loom.Registry{
					Service: "fleet", Aggregates: []*loom.AggregateDef{item},
					Events: []*loom.EventDef{{Name: "ItemNoted", New: func() any { return &itemNoted{} }}},
					Processes: []*loom.ReactorDef{{Name: "watch", From: loom.FromOrigin, Events: []string{"ItemNoted"},
						React: func(context.Context, *loom.Event) ([]loom.Command, error) { reactions.Add(1); return nil, nil }}},
				}})
				if err != nil {
					t.Fatal(err)
				}
				if migrate {
					if err := c.Migrate(ctx); err != nil {
						t.Fatal(err)
					}
				}
				ictx, stop := context.WithCancel(ctx)
				t.Cleanup(stop)
				if err := c.Start(ictx, genPoll); err != nil {
					t.Fatal(err)
				}
				return c, stop, looks, reactions
			}
			id := uuid.New()
			note := func(c *loom.Client) {
				t.Helper()
				if err := c.Dispatch(ctx, &noteItem{loom.CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
					t.Fatal(err)
				}
			}
			due := func(c *loom.Client) loom.LoopDue {
				t.Helper()
				d, ok, err := c.LoopDue(ctx, "Item", "ns", id)
				if err != nil || !ok {
					t.Fatalf("no loop: %v", err)
				}
				return d
			}
			var steps []string
			leader := func(old, newer *loom.Client) {
				t.Helper()
				who := "nobody"
				switch o, n := old.Leading(), newer != nil && newer.Leading(); {
				case o && n:
					who = "both"
				case o:
					who = "older"
				case n:
					who = "newer"
				}
				steps = append(steps, who)
			}

			older, _, oldLooks, oldReactions := start(genEarlier, 1, true)
			waitFor(t, ctx, "the older build leads", older.Leading)
			note(older)
			waitFor(t, ctx, "the older build looks and reacts", func() bool { return oldLooks.Load() > 0 && oldReactions.Load() == 1 })
			leader(older, nil)

			// The newer build carries only version 2. The instance is at 1.
			newer, stopNewer, newLooks, newReactions := start(genLater, 2, false)
			waitFor(t, ctx, "the newer build leads", newer.Leading)
			waitFor(t, ctx, "the older build knows it", func() bool {
				st, err := older.Status(ctx)
				return err == nil && !st.HereNewest
			})
			time.Sleep(3 * genPoll) // a look that the older one had claimed ends
			looked := oldLooks.Load()
			note(older)
			waitFor(t, ctx, "the newer build has claimed the instance", func() bool { return due(newer).Parked || newLooks.Load() > 0 })
			if held := due(newer); versions && (held.NextAction.Kind != loom.ResolveVersion || newLooks.Load() != 0) {
				t.Fatalf("not held: %+v, %d looks", held.NextAction, newLooks.Load())
			}
			neverLeads(t, older, 15*genPoll, "the older build, with the newer alive,")
			leader(older, newer)
			waitFor(t, ctx, "the newer build reacts", func() bool { return newReactions.Load() == 1 })
			if oldLooks.Load() != looked || oldReactions.Load() != 1 {
				t.Fatalf("the older build worked beside the newer: %d looks, then %d, and %d reactions", looked, oldLooks.Load(), oldReactions.Load())
			}
			if versions && !due(newer).Parked {
				t.Fatal("the hold did not last")
			}

			stopNewer()
			waitFor(t, ctx, "the older build leads again", older.Leading)
			note(older)
			waitFor(t, ctx, "the older build looks again", func() bool { return oldLooks.Load() > looked && !due(older).Parked })
			waitFor(t, ctx, "the older build reacts again", func() bool { return oldReactions.Load() == 2 })
			leader(older, newer)
			elected[declared] = steps
		})
	}
	if got, want := elected["with versions"], elected["without versions"]; !slices.Equal(got, want) || !slices.Equal(want, []string{"older", "newer", "older"}) {
		t.Fatalf("with versions %v led, without %v", got, want)
	}
}
