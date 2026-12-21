package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

type dispatchRegister struct {
	CommandBase
	Email string
}

func (*dispatchRegister) LoomCommand() string { return "Register" }

type dispatchConfirm struct{ CommandBase }

func (*dispatchConfirm) LoomCommand() string { return "Confirm" }

type dispatchRegistered struct {
	Email string `json:"email"`
}
type dispatchConfirmed struct {
	Email string `json:"email"`
}

func (*dispatchRegistered) LoomEvent() string { return "Registered" }
func (*dispatchConfirmed) LoomEvent() string  { return "Confirmed" }

type dispatchProfile struct {
	Email     string `json:"email"`
	Confirmed bool   `json:"confirmed"`
}

func (s *dispatchProfile) Fold(_ string, data any) error {
	switch e := data.(type) {
	case *dispatchRegistered:
		s.Email = e.Email
	case *dispatchConfirmed:
		if e.Email != s.Email {
			return errors.New("confirmation email differs from registration")
		}
		s.Confirmed = true
	default:
		return fmt.Errorf("unexpected event payload %T", data)
	}
	return nil
}

type dispatchCase struct {
	name              string
	encrypted, policy bool
}

var dispatchCases = []dispatchCase{{name: "Baseline"}, {name: "PII", encrypted: true}, {name: "PIIPolicy", encrypted: true, policy: true}}
var errDispatchEmail = errors.New("cannot confirm an empty email")

func (d dispatchCase) client(t testing.TB, store string) *Client {
	t.Helper()
	db := newScaleDB(t, store == "PostgreSQL")
	var pii []string
	var keys KeyWrapper
	if d.encrypted {
		pii = []string{"email"}
		var err error
		keys, err = LocalKeys(make([]byte, 32)) // disposable test database only
		if err != nil {
			t.Fatal(err)
		}
	}
	agg := &AggregateDef{Name: "Profile", NewState: func() AggregateState { return &dispatchProfile{} },
		Commands: []*CommandDef{{Name: "Register", New: func() Command { return &dispatchRegister{} }, Emits: []string{"Registered"},
			Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				return []any{&dispatchRegistered{cmd.(*dispatchRegister).Email}}, nil
			}}}}
	proj := &ProjectionDef{Name: "Profiles", Entity: "ProfileView", Events: []string{"Registered"}, PII: pii,
		NewState: func() EntityState { return &dispatchProfile{} }, EntityID: func(e *Event) uuid.UUID { return e.AggregateID }}
	reg := &Registry{Service: "dispatchbench", Aggregates: []*AggregateDef{agg}, Projections: []*ProjectionDef{proj},
		Events: []*EventDef{{Name: "Registered", SchemaVersion: 1, New: func() any { return &dispatchRegistered{} }, PII: pii}}}
	if d.policy {
		reg.Events = append(reg.Events, &EventDef{Name: "Confirmed", SchemaVersion: 1, New: func() any { return &dispatchConfirmed{} }, PII: pii})
		proj.Events = append(proj.Events, "Confirmed")
		agg.Commands = append(agg.Commands, &CommandDef{Name: "Confirm", New: func() Command { return &dispatchConfirm{} }, Emits: []string{"Confirmed"},
			Handle: func(_ context.Context, state AggregateState, _ Command) ([]any, error) {
				email := state.(*dispatchProfile).Email
				if email == "" {
					return nil, errDispatchEmail
				}
				return []any{&dispatchConfirmed{email}}, nil
			}})
		reg.Policies = []*ReactorDef{{Name: "ConfirmRegistration", Events: []string{"Registered"},
			React: func(_ context.Context, e *Event) ([]Command, error) {
				return []Command{&dispatchConfirm{CommandBase{Namespace: e.Namespace, AggregateID: e.AggregateID}}}, nil
			}}}
	}
	c, err := New(Config{Registry: reg, Keys: keys, DB: db.pool, SQLitePath: db.path})
	if err != nil {
		t.Fatal(err)
	}
	if db.pool == nil {
		t.Cleanup(func() {
			if err := c.db.(*sqliteStorage).db.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func dispatchInputs(n int) []dispatchRegister {
	cmds := make([]dispatchRegister, n)
	for i := range cmds {
		cmds[i] = dispatchRegister{CommandBase{Namespace: "bench", AggregateID: scaleID(i)}, fmt.Sprintf("person-%d@example.invalid", i)}
	}
	return cmds
}

// Each writer owns disjoint streams. A fixed concurrency makes runs comparable
// across machines with different GOMAXPROCS.
func dispatchWrites(ctx context.Context, c *Client, cmds []dispatchRegister, writers int) error {
	group, ctx := errgroup.WithContext(ctx)
	for w := 0; w < min(len(cmds), writers); w++ {
		group.Go(func() error {
			for i := w; i < len(cmds); i += writers {
				if err := c.Dispatch(ctx, &cmds[i]); err != nil {
					return fmt.Errorf("dispatch %d: %w", i, err)
				}
			}
			return nil
		})
	}
	return group.Wait()
}

func dispatchCatchUp(t testing.TB, c *Client) (time.Duration, int) {
	t.Helper()
	ctx := t.Context()
	head, err := c.maxLogSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c.fan.setHead(head)
	p := c.reg.Projections[0]
	pos := newRunnerPos("projection:"+p.Name, nil)
	step := c.projectionStep(p, pos)
	steps := 0
	start := time.Now()
	for pos.persisted < head {
		before := pos.persisted
		if _, err := step(ctx); err != nil {
			t.Fatal(err)
		}
		if pos.persisted <= before {
			t.Fatalf("projection stalled at %d before head %d", before, head)
		}
		steps++
	}
	elapsed := time.Since(start)
	if head > 0 {
		var persisted int64
		err := c.db.QueryRow(ctx, `SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$2`, c.reg.Service, pos.runner).Scan(&persisted)
		if err != nil || persisted != head {
			t.Fatalf("checkpoint %d, want %d: %v", persisted, head, err)
		}
	}
	return elapsed, steps
}

// Inspect every stored event and entity document independently of typed reads.
// The baseline uses the same field with encryption disabled.
func (d dispatchCase) checkDocs(t testing.TB, c *Client, query string, want int) int {
	t.Helper()
	rows, err := c.db.Query(t.Context(), query, c.reg.Service)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var doc dispatchProfile
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if d.encrypted {
			if !strings.HasPrefix(doc.Email, piiPrefix) || strings.Contains(string(raw), "@example.invalid") {
				t.Fatalf("row %d lacks sealed email", n)
			}
		} else if !strings.HasSuffix(doc.Email, "@example.invalid") {
			t.Fatalf("row %d lacks baseline email", n)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if n != want {
		t.Fatalf("%s returned %d documents, want %d", query, n, want)
	}
	return n
}

func (d dispatchCase) verify(t testing.TB, c *Client, cmds []dispatchRegister) int {
	t.Helper()
	version := 1
	if d.policy {
		version = 2
	}
	n := d.checkDocs(t, c, `SELECT data FROM loom_events WHERE service=$1`, len(cmds)*version)
	d.checkDocs(t, c, `SELECT data FROM loom_entities WHERE service=$1`, len(cmds))
	for _, cmd := range cmds {
		want := dispatchProfile{Email: cmd.Email, Confirmed: d.policy}
		state, v, err := c.Load(t.Context(), "Profile", cmd.Namespace, cmd.AggregateID)
		if err != nil || v != version || *state.(*dispatchProfile) != want {
			t.Fatalf("aggregate %s: got %+v version %d, want %+v version %d: %v", cmd.AggregateID, state, v, want, version, err)
		}
		view, err := c.Entity(t.Context(), "ProfileView", cmd.Namespace, cmd.AggregateID)
		if err != nil || view == nil || *view.(*dispatchProfile) != want {
			t.Fatalf("projection %s: got %+v, want %+v: %v", cmd.AggregateID, view, want, err)
		}
	}
	return n
}

func TestRoadmapDispatchPaths(t *testing.T) {
	for _, store := range []string{"SQLite", "PostgreSQL"} {
		for _, d := range dispatchCases {
			t.Run(store+"/"+d.name, func(t *testing.T) {
				c := d.client(t, store)
				cmds := dispatchInputs(5)
				if err := dispatchWrites(t.Context(), c, cmds, 4); err != nil {
					t.Fatal(err)
				}
				dispatchCatchUp(t, c)
				d.verify(t, c, cmds)
			})
		}
	}
}

func TestRoadmapDispatchFollowupRollback(t *testing.T) {
	for _, store := range []string{"SQLite", "PostgreSQL"} {
		t.Run(store, func(t *testing.T) {
			d := dispatchCase{encrypted: true, policy: true}
			c := d.client(t, store)
			cmds := dispatchInputs(1)
			bad := cmds[0]
			bad.Email = ""
			if err := c.Dispatch(t.Context(), &bad); !errors.Is(err, errDispatchEmail) {
				t.Fatalf("got %v, want rejected confirmation", err)
			}
			d.verify(t, c, nil)
			var keys int
			if err := c.db.QueryRow(t.Context(), `SELECT count(*) FROM loom_keys WHERE service=$1`, c.reg.Service).Scan(&keys); err != nil || keys != 0 {
				t.Fatalf("keys after rollback: %d, %v", keys, err)
			}
			if err := dispatchWrites(t.Context(), c, cmds, 4); err != nil {
				t.Fatal(err)
			}
			dispatchCatchUp(t, c)
			d.verify(t, c, cmds)
		})
	}
}

func BenchmarkCommandPathDispatch(b *testing.B) {
	for _, store := range []string{"SQLite", "PostgreSQL"} {
		for _, d := range dispatchCases {
			for _, writers := range []int{1, 4} {
				b.Run(fmt.Sprintf("%s/%s/writers=%d", store, d.name, writers), func(b *testing.B) {
					c := d.client(b, store)
					cmds := dispatchInputs(b.N)
					b.ReportAllocs()
					b.ResetTimer()
					err := dispatchWrites(b.Context(), c, cmds, writers)
					b.StopTimer()
					if err != nil {
						b.Fatal(err)
					}
					elapsed, steps := dispatchCatchUp(b, c)
					events := d.verify(b, c, cmds)
					b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "dispatches/s")
					b.ReportMetric(float64(events)/float64(b.N), "events/op")
					b.ReportMetric(float64(events)/elapsed.Seconds(), "projection-events/s")
					b.ReportMetric(float64(steps), "projection-steps")
				})
			}
		}
	}
}
