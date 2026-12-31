package loom

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// floorConfig is a service of release 5 with one event type, LeaseNoted. Its
// command is refused if it says so.
func floorConfig(store e2e.ResourceStore) Config {
	cfg := closeConfig(store)
	cfg.Release = 5
	cfg.Registry.Aggregates[0].Commands[0].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
		if cmd.(*intentCommand).Refuse {
			return nil, errIntentCommand
		}
		return []any{&intentEvent{}}, nil
	}
	return cfg
}

func refusedLease() Command {
	return &intentCommand{CommandBase: CommandBase{Namespace: "ns", AggregateID: uuid.New()}, Refuse: true}
}

func foreignLease(seq int64) *Envelope {
	return &Envelope{
		Type: "LeaseNoted", Namespace: "ns", AggregateID: uuid.NewString(), AggregateType: "Lease", Version: 1,
		GlobalSeq: seq, Service: "remote", At: time.Now().Format(time.RFC3339Nano), SchemaVersion: 1, Data: []byte(`{}`),
	}
}

// wantLeaseFloor checks that the store holds LeaseNoted back to release 5: the
// row is there, and an older build does not start.
func wantLeaseFloor(t *testing.T, c *Client, store e2e.ResourceStore) {
	t.Helper()
	floors, err := c.EventFloors(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(floors) != 1 || floors[0].EventType != "LeaseNoted" || floors[0].Release != 5 {
		t.Errorf("the log holds LeaseNoted, first written by release 5, and the floors are %+v", floors)
	}
	cfg := floorConfig(store)
	cfg.Release = 3
	var floor *FloorError
	if err := openResourceTest(t, cfg).checkFloor(t.Context()); !errors.As(err, &floor) {
		t.Errorf("release 3 may start on a log that release 5 wrote a new type to: %v", err)
	}
}

// onCommit calls after once the next transaction has committed, before
// whoever committed it goes on.
type onCommit struct {
	Storage
	after func()
}

type onCommitTx struct {
	Tx
	s *onCommit
}

func (s *onCommit) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &onCommitTx{tx, s}, nil
}

func (tx *onCommitTx) Commit(ctx context.Context) error {
	err := tx.Tx.Commit(ctx)
	if after := tx.s.after; err == nil && after != nil {
		tx.s.after = nil
		after()
	}
	return err
}

// TestAFloorSurvivesARollback: whatever became of the units of work before, the
// first one that commits an event of a new type leaves the floor of it. Each
// case begins on an empty store, with a client that has written nothing.
func TestAFloorSurvivesARollback(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, before := range map[string]func(*testing.T, *Client){
			"the dispatch is refused": func(t *testing.T, c *Client) {
				if err := c.Dispatch(t.Context(), noteLease(), noteLease(), refusedLease()); !errors.Is(err, errIntentCommand) {
					t.Fatalf("the dispatch ended with %v, want the refusal", err)
				}
			},
			"the dispatch does not commit": func(t *testing.T, c *Client) {
				db := c.db
				c.db = brokenCommit{db}
				err := c.Dispatch(t.Context(), noteLease(), noteLease())
				c.db = db
				if err == nil {
					t.Fatal("a dispatch succeeded on a store that commits nothing")
				}
			},
			"the dispatch is only planned": func(t *testing.T, c *Client) {
				p := &ReactorDef{Name: "again", Events: []string{"LeaseNoted"}}
				p.React = func(_ context.Context, evt *Event) ([]Command, error) {
					if evt.Meta.CausationID != "" {
						return nil, nil
					}
					return []Command{noteLease()}, nil
				}
				c.reg.Policies = []*ReactorDef{p}
				plan, err := c.Plan(t.Context(), noteLease(), time.Minute)
				c.reg.Policies = nil
				if err != nil || len(plan.Events) != 2 {
					t.Fatalf("planned %+v, %v; want two events", plan, err)
				}
			},
			"the store is reset once it has committed": func(t *testing.T, c *Client) {
				db := c.db
				c.db = &onCommit{Storage: db, after: func() {
					c.db = db
					if _, err := c.Reset(t.Context()); err != nil {
						t.Error(err)
					}
				}}
				if err := c.Dispatch(t.Context(), noteLease()); err != nil {
					t.Fatal(err)
				}
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				store := store.Own(t)
				c := openCloseTest(t, floorConfig(store))
				before(t, c)
				if floors, err := c.EventFloors(t.Context()); err != nil || len(floors) != 0 {
					t.Fatalf("no event is in the log, and the floors are %+v, %v", floors, err)
				}
				if err := c.Dispatch(t.Context(), noteLease()); err != nil {
					t.Fatal(err)
				}
				wantLeaseFloor(t, c, store)
			})
		}
	})
}

// knownFloorStatements is what each unit of work sent at commit f8e2dfe, once
// the client knew the floor: this same test, run there, gave these numbers.
var knownFloorStatements = map[string]int{"dispatch": 3, "dispatch of three": 9, "foreign event": 5, "fork": 5}

// TestAKnownFloorSendsNothing: once a unit of work that wrote or saw the floor
// of a type has committed, appending the type again sends nothing for it, and
// one unit asks once, however often it appends the type.
func TestAKnownFloorSendsNothing(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		foreign := &EventDef{Name: "LeaseNoted", Service: "remote", SchemaVersion: 1, New: func() any { return &intentEvent{} }}
		source := noteLease() // of the fork
		ns, id := source.CommandTarget()
		for name, unit := range map[string]func(context.Context, *Client, int) error{
			"dispatch": func(ctx context.Context, c *Client, _ int) error { return c.Dispatch(ctx, noteLease()) },
			"dispatch of three": func(ctx context.Context, c *Client, _ int) error {
				return c.Dispatch(ctx, noteLease(), noteLease(), noteLease())
			},
			"foreign event": func(ctx context.Context, c *Client, n int) error {
				return c.ingestProjection(ctx, foreign, foreignLease(int64(n)))
			},
			"fork": func(ctx context.Context, c *Client, _ int) error {
				_, err := c.ForkStream(ctx, ForkOptions{Aggregate: "Lease", Namespace: ns, ID: id, ToNamespace: uuid.NewString()})
				return err
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				cfg := floorConfig(store.Own(t))
				writer := openCloseTest(t, cfg)
				if name == "fork" { // so its client sees a floor that another wrote
					if err := writer.Dispatch(t.Context(), source); err != nil {
						t.Fatal(err)
					}
				}
				c := openResourceTest(t, cfg)
				counted := &countedStorage{Storage: c.db}
				c.db = counted
				for n := 1; n <= 3; n++ {
					if err := unit(t.Context(), c, n); err != nil {
						t.Fatal(err)
					}
					all, floors := 0, 0
					for _, sql := range counted.take() {
						if strings.Contains(sql, "pg_notify") { // after the commit, on a goroutine of its own
							continue
						}
						all++
						if strings.Contains(sql, "INTO loom_event_floors") {
							floors++
						}
					}
					if n == 1 {
						if floors != 1 {
							t.Errorf("the first unit asked for the floor %d times, want once", floors)
						}
						continue
					}
					if want := knownFloorStatements[name]; floors != 0 || all > want {
						t.Errorf("unit %d sent %d statements, %d of them for the floor that is known; want %d and none", n, all, floors, want)
					}
				}
			})
		}
	})
}

// floorsAsked runs a unit of work and answers how many statements it sent, and how many of them for a floor.
func floorsAsked(counted *countedStorage, unit func()) (all, floors int) {
	counted.take()
	unit()
	for _, sql := range counted.take() {
		all++
		if strings.Contains(sql, "INTO loom_event_floors") {
			floors++
		}
	}
	return all, floors
}

// TestAFloorOfAnotherIsKnownAtOnce: the floor of a type that another client has committed is known once a unit of work has met it, whatever
// becomes of that unit. So the next one sends nothing for it, as with v0.225.1.
func TestAFloorOfAnotherIsKnownAtOnce(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		cfg := floorConfig(store)
		if err := openCloseTest(t, cfg).Dispatch(t.Context(), noteLease()); err != nil {
			t.Fatal(err)
		}
		c := openResourceTest(t, cfg)
		counted := &countedStorage{Storage: c.db}
		c.db = counted
		if _, floors := floorsAsked(counted, func() {
			if err := c.Dispatch(t.Context(), noteLease(), refusedLease()); !errors.Is(err, errIntentCommand) {
				t.Fatalf("the dispatch ended with %v, want the refusal", err)
			}
		}); floors != 1 {
			t.Errorf("the refused dispatch asked for the floor %d times, want once", floors)
		}
		if all, floors := floorsAsked(counted, func() {
			if err := c.Dispatch(t.Context(), noteLease()); err != nil {
				t.Fatal(err)
			}
		}); floors != 0 || all > knownFloorStatements["dispatch"] {
			t.Errorf("the next dispatch sent %d statements, %d of them for the floor; v0.225.1 sends %d and none", all, floors, knownFloorStatements["dispatch"])
		}
		wantLeaseFloor(t, c, store)
	})
}

// TestAFloorThatIsMetIsCommitted: on PostgreSQL the insert of a floor waits for a transaction that has written the same one and is still open.
// So the row that it meets is committed, and if that transaction is undone the floor is its own, to be remembered only after its commit.
func TestAFloorThatIsMetIsCommitted(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // it has one writer
		}
		for name, commits := range map[string]bool{"the other commits": true, "the other is undone": false} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				store := store.Own(t)
				c := openCloseTest(t, floorConfig(store))
				counted := &countedStorage{Storage: c.db}
				c.db = counted
				other, err := c.pool.Begin(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer other.Rollback(context.Background())
				if _, err := other.Exec(t.Context(), `INSERT INTO loom_event_floors (service, event_type, release) VALUES ($1, 'LeaseNoted', 5)`, c.reg.Service); err != nil {
					t.Fatal(err)
				}
				refused := make(chan error, 1)
				go func() { refused <- c.Dispatch(t.Context(), noteLease(), refusedLease()) }()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				awaitBackground(t, ctx, "the dispatch to wait for the other's floor", func() bool {
					var waits int
					err := c.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE '%INTO loom_event_floors%' AND $1=ANY(pg_blocking_pids(pid))`,
						other.Conn().PgConn().PID()).Scan(&waits)
					return err == nil && waits == 1
				})
				if commits {
					err = other.Commit(t.Context())
				} else {
					err = other.Rollback(t.Context())
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := <-refused; !errors.Is(err, errIntentCommand) {
					t.Fatalf("the dispatch ended with %v, want the refusal", err)
				}
				want := map[bool]int{true: 0, false: 1}[commits]
				if _, floors := floorsAsked(counted, func() {
					if err := c.Dispatch(t.Context(), noteLease()); err != nil {
						t.Fatal(err)
					}
				}); floors != want {
					t.Errorf("the next dispatch asked for the floor %d times, want %d", floors, want)
				}
				wantLeaseFloor(t, c, store)
			})
		}
	})
}
