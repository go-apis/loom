package loom

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// The service without a ledger, for law 11. It has a counter that amounts are added to.
type (
	lawCount struct{ Sum int64 }
	lawAdd   struct {
		CommandBase
		Amount int64 `json:"amount"`
	}
	lawAdded struct {
		Amount int64 `json:"amount"`
	}
)

func (*lawAdd) LoomCommand() string { return "Add" }
func (*lawAdded) LoomEvent() string { return "Added" }

func (s *lawCount) Fold(_ string, data any) error {
	s.Sum += data.(*lawAdded).Amount
	return nil
}

func lawPlainRegistry() *Registry {
	return &Registry{
		Service: "plain",
		Events:  []*EventDef{{Name: "Added", SchemaVersion: 1, New: func() any { return &lawAdded{} }}},
		Aggregates: []*AggregateDef{{Name: "Counter", NewState: func() AggregateState { return &lawCount{} }, Commands: []*CommandDef{{
			Name: "Add", New: func() Command { return &lawAdd{} }, Emits: []string{"Added"},
			Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				return []any{&lawAdded{Amount: cmd.(*lawAdd).Amount}}, nil
			},
		}}}},
	}
}

// lawStatements is what the service sent for each call at commit cf79ada, the last one before there were ledgers. TestLawStatements
// with LOOM_LAWS_STATEMENTS=1 counts it: this file and the turns were copied to that commit for it, with internal/ledgerlaws.
var lawStatements = map[string]map[string]int{
	"postgres": {"add": 7, "again": 3, "plan": 6, "planned": 15, "read": 1, "preview": 12, "delete": 19},
	"sqlite":   {"add": 7, "plan": 6, "planned": 15, "read": 1, "preview": 12, "delete": 18},
}

// lawID is an id that has a number in it, so that it can be read back.
func lawID(kind byte, space, n int) (id uuid.UUID) {
	id[0], id[6], id[8] = kind, 0x40, 0x80
	binary.BigEndian.PutUint32(id[1:], uint32(space))
	binary.BigEndian.PutUint32(id[12:], uint32(n))
	return id
}

func lawNumber(id uuid.UUID) int { return int(binary.BigEndian.Uint32(id[12:])) }

// lawPlain makes the calls of a case to the service without a ledger.
type lawPlain struct {
	c     *Client
	space int // that no other case has
	added map[int]int
	known map[int]bool
	// forgets is SQLite, on which Loom forgets an idempotency key after 7 microseconds and not after 7 days: claimIdempotency takes
	// '7 days'::interval from the time, of which SQLite only sees the 7. It did so before there were ledgers.
	forgets bool
}

func (p *lawPlain) call(ctx context.Context, call *ledgerlaws.Plain) (string, error) {
	id := lawID('p', p.space, call.ID)
	add := func(amount int64) *lawAdd {
		return &lawAdd{CommandBase{AggregateID: id, Namespace: "eu"}, amount}
	}
	keyed := func() context.Context {
		ctx, _ := WithIdempotencyKey(ctx, fmt.Sprintf("%d %d %d", p.space, call.ID, p.added[call.ID]))
		return ctx
	}
	switch call.What {
	case "add":
		p.added[call.ID]++
		p.known[call.ID] = true
		return "done", p.c.Dispatch(keyed(), add(call.Amount))
	case "again":
		if !p.known[call.ID] {
			return "none", nil
		}
		if p.added[call.ID] == 0 || p.forgets { // only a plan has added to it
			return "done", nil
		}
		return "done", p.c.Dispatch(keyed(), add(call.Amount))
	case "plan":
		_, err := p.c.Plan(ctx, add(call.Amount), 0)
		return "done", err
	case "planned":
		plan, err := p.c.Plan(ctx, add(call.Amount), 0)
		if err == nil {
			p.known[call.ID] = true
			err = p.c.RunPlan(ctx, "eu", plan.ID)
		}
		return "done", err
	case "read":
		state, version, err := p.c.Load(ctx, "Counter", "eu", id)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d in %d", state.(*lawCount).Sum, version), nil
	}
	remove := p.c.DeleteStream
	if call.What == "preview" {
		remove = p.c.PreviewDeleteStream
	}
	was, err := remove(ctx, "eu", id)
	if err != nil && strings.Contains(err.Error(), "no such stream") {
		return "none", nil
	}
	if err != nil || was == nil {
		return "", errors.Join(err, errors.New("it removed nothing"))
	}
	return fmt.Sprintf("%d events", was.Events), nil
}

// TestLawStatements: the service without a ledger sends no more statements than before there were ledgers, beside a service that has some.
// With LOOM_LAWS_STATEMENTS=1 it prints how many it sends, for lawStatements.
func TestLawStatements(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		h := newLawHome(t, store)
		for _, what := range []string{"add", "again", "plan", "planned", "read", "preview", "delete"} {
			if what == "again" && store == "sqlite" {
				continue // see lawPlain.forgets
			}
			says, sent, err := h.sendPlain(&ledgerlaws.Plain{What: what, ID: 1, Amount: 1})
			if err != nil {
				t.Fatalf("%s: %s, %v", what, says, err)
			}
			if os.Getenv("LOOM_LAWS_STATEMENTS") != "" {
				fmt.Printf("%s %q: %d,\n", store, what, len(sent))
			} else if most := lawStatements[store][what]; len(sent) == 0 || len(sent) > most {
				t.Errorf("%s sent %d statements, and %d before there were ledgers:\n  %s", what, len(sent), most, strings.Join(sent, "\n  "))
			}
		}
	})
}

// TestLawStatementsOfADeletion: also to delete a stream with an event that is named as one of a ledger, or that is in the archive, a service
// without a ledger sends no more statements than before there were ledgers. Another service of the same store has one.
func TestLawStatementsOfADeletion(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		h := newLawHome(t, store)
		other := h.open(lawRegistry("other", &ledgerlaws.Rules{}), h.path("plain"), nil)
		h.migrate(other.c)
		t.Cleanup(func() { h.close(other) })
		for i, set := range []string{`type='CounterFailed'`, `type='CounterPending'`, `archive_state=1`} {
			for _, what := range []string{"add", "preview", "delete"} {
				says, sent, err := h.sendPlain(&ledgerlaws.Plain{What: what, ID: i + 1, Amount: 1})
				if want := map[string]string{"add": "done"}[what]; err != nil || says != cmp.Or(want, "1 events") {
					t.Fatalf("%s, %s: %q, %v", set, what, says, err)
				}
				if most := lawStatements[store][what]; len(sent) == 0 || len(sent) > most {
					t.Errorf("%s of an event with %s sent %d statements, and %d before there were ledgers:\n  %s", what, set, len(sent), most, strings.Join(sent, "\n  "))
				}
				if what == "add" {
					execResource(t, h.plain.c, `UPDATE loom_events SET `+set+` WHERE service='plain' AND aggregate_id=$1`, lawID('p', h.calls.space, i+1))
				}
			}
		}
	})
}

// TestLawTurnsEndTogether has two calls that wait for a lock and end at once, as those of a process that was killed do. That is no deadlock.
func TestLawTurnsEndTogether(t *testing.T) {
	var locked atomic.Int64
	turns := newLawTurns(func() (int, error) { return int(locked.Load()), nil })
	tasks := []*lawTask{{process: &lawProcess{}}, {process: &lawProcess{}}}
	killed := make(chan struct{})
	go func() {
		defer close(killed)
		for t.Context().Err() == nil {
			turns.mu.Lock()
			both := len(turns.tasks) == 2 && tasks[0].at == lawWaits && tasks[1].at == lawWaits
			turns.mu.Unlock()
			if both {
				return
			}
			runtime.Gosched()
		}
	}()
	began := time.Now()
	err := turns.run(t.Context(), 1, tasks, func(ctx context.Context, i int) {
		if err := tasks[i].next("select"); err != nil {
			t.Error(err)
		}
		locked.Add(1)
		<-killed
	})
	if err != nil {
		t.Errorf("after %v: %v", time.Since(began), err)
	}
}

// TestLawFileNames has the file that is called file5000.db, in a run of 20 minutes. Its name is none of the settings of SQLite.
func TestLawFileNames(t *testing.T) {
	h := newLawHome(t, "sqlite")
	h.files = 4999
	s := h.begin(&ledgerlaws.Rules{}, 1)
	defer s.end()
	if filepath.Base(s.file) != "file5000.db" {
		t.Errorf("it is called %s", s.file)
	}
}
