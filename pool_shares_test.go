package loom

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// sharedCommand's handler reads through the client, not through its context: it
// keeps the connection of its transaction and waits for another.
type sharedCommand struct{ CommandBase }

func (*sharedCommand) LoomCommand() string { return "ReadLease" }

// readsInside is the namespace of those that read in their transaction instead, and need no other connection.
const readsInside = "inside"

type sharedEvent struct{}

func (*sharedEvent) LoomEvent() string { return "LeaseRead" }

func sharedRead() Command {
	return &sharedCommand{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}
}

// sharedConfig has processes that each answer LeaseNoted with a command that
// reads. reads counts the reads.
func sharedConfig(store e2e.ResourceStore, processes int, client **Client, reads *atomic.Int64) Config {
	cfg := closeConfig(store)
	agg := cfg.Registry.Aggregates[0]
	agg.Commands = append(agg.Commands, &CommandDef{
		Name: "ReadLease", New: func() Command { return &sharedCommand{} }, Emits: []string{"LeaseRead"},
		Handle: func(ctx context.Context, _ AggregateState, cmd Command) ([]any, error) {
			time.Sleep(5 * time.Millisecond) // so that others get their first connection too
			ns, id := cmd.CommandTarget()
			load := (*client).Load
			if ns == readsInside {
				load = Load
			}
			if _, _, err := load(ctx, "Lease", ns, id); err != nil {
				return nil, err
			}
			reads.Add(1)
			return []any{&sharedEvent{}}, nil
		},
	})
	cfg.Registry.Events = append(cfg.Registry.Events, &EventDef{Name: "LeaseRead", SchemaVersion: 1, New: func() any { return &sharedEvent{} }})
	for i := range processes {
		cfg.Registry.Processes = append(cfg.Registry.Processes, &ReactorDef{
			Name: fmt.Sprint("reads", i), Events: []string{"LeaseNoted"}, From: FromOrigin,
			React: func(context.Context, *Event) ([]Command, error) { return []Command{sharedRead()}, nil },
		})
	}
	return cfg
}

// TestTimersAndStepsShareThePool runs everything that may keep a connection
// while it waits for another, all at once, on each size of pool with the default
// settings. With as many of them as there are connections it stops for ever.
//
// On 4, 5 and 6 that can happen with the default settings, as in v0.223.0: as many processes react there as did, and a timer
// beside them, and if each holds one connection and waits for a second one, none is left
// (docs/cloud-run.md). So there the commands of the first attempts at a reaction read in their own transaction, with loom.Load, and wait for no
// second connection. That alone breaks the cycle. All else is as on a larger pool: timers, the
// schedule, functions and durable retries still hold one and wait for another, beside as many reactions. With fewer reactions at a
// time 5 and 6 have room for that wait too, so those sizes run once more with it.
func TestTimersAndStepsShareThePool(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // Loom opens the connections there, as many as it needs
		}
		least := int32(1)
		for ; ; least++ {
			var c *Client
			cfg := sharedConfig(store.Another(t), 8, &c, new(atomic.Int64))
			cfg.DB = timerPool(t, e2e.ResourceStore{DB: cfg.DB}, least)
			c = openCloseTest(t, cfg)
			err := c.Start(context.Background(), closePoll)
			if closed := c.Close(context.Background()); closed != nil {
				t.Fatal(closed)
			}
			if err == nil {
				break
			}
			if !strings.Contains(err.Error(), "MaxConns") {
				t.Fatalf("a pool of %d: %v", least, err)
			}
		}
		if least != 4 { // CHANGELOG.md: LISTEN, the process lease, one that holds and one to work with
			t.Errorf("the least pool that Start accepts is %d, want 4", least)
		}
		for _, is := range []struct {
			conns  int32
			steps  int  // Config.StepConcurrency
			inside bool // the commands of a reaction read in their transaction
		}{{4, 0, true}, {5, 0, true}, {6, 0, true}, {7, 0, false}, {10, 0, false}, {16, 0, false}, {5, 1, false}, {6, 2, false}} {
			t.Run(fmt.Sprintf("MaxConns %d, StepConcurrency %d", is.conns, is.steps), func(t *testing.T) {
				t.Parallel()
				own := store.Another(t)
				sharePool(t, own, timerPool(t, own, is.conns), is.steps, is.inside)
			})
		}
	})
}

// sharePool puts 100 events before 8 processes, one of which goes through its
// durable retry, beside 800 due commands, a schedule and functions that keep a
// transaction open. If inside is set, the commands of the other processes read in their own transaction.
func sharePool(t *testing.T, store e2e.ResourceStore, pool *pgxpool.Pool, steps int, inside bool) {
	const events, processes, timers, functions = 100, 8, 800, 8
	const limit = 90 * time.Second
	seed := openCloseTest(t, closeConfig(store))

	var c *Client
	var reads, held, retried atomic.Int64
	cfg := sharedConfig(store, processes, &c, &reads)
	cfg.DB, cfg.StepConcurrency = pool, steps
	retries := cfg.Registry.Processes[0]
	retries.Retry = &RetryPolicy{Max: 5, Min: time.Millisecond, MaxBackoff: 10 * time.Millisecond}
	retries.React = func(ctx context.Context, evt *Event) ([]Command, error) {
		if armed, err := c.retryArmed(ctx, retries, evt); err != nil {
			return nil, err
		} else if !armed {
			return nil, NotYet("the first time")
		}
		retried.Add(1)
		return []Command{sharedRead()}, nil
	}
	if inside {
		for _, p := range cfg.Registry.Processes[1:] {
			p.React = func(context.Context, *Event) ([]Command, error) {
				return []Command{&sharedCommand{CommandBase{Namespace: readsInside, AggregateID: uuid.New()}}}, nil
			}
		}
	}
	cfg.Registry.Schedules = []*ScheduleDef{{Name: "scheduled", Every: time.Hour, New: sharedRead}}
	c = openResourceTest(t, cfg)
	for i := range functions {
		if err := c.Every(fmt.Sprint("holds ", i), time.Hour, func(ctx context.Context) error {
			tx, err := c.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(context.Background())
			time.Sleep(5 * time.Millisecond)
			if _, _, err := c.Load(ctx, "Lease", "ns", uuid.New()); err != nil {
				return err
			}
			held.Add(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for range events {
		if err := seed.Dispatch(t.Context(), noteLease()); err != nil {
			t.Fatal(err)
		}
	}
	due := make([]Command, timers)
	for i := range due {
		due[i] = At(sharedRead(), nowUTC().Add(-time.Hour))
	}
	if err := c.Dispatch(t.Context(), due...); err != nil {
		t.Fatal(err)
	}

	const all = events*processes + timers + 1
	done := func() bool { return reads.Load() >= all && held.Load() >= functions && retried.Load() >= events }
	began := time.Now()
	// Canceled on every way out, or a pool that is stuck would never close.
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		if err := c.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if err := c.Start(ctx, closePoll); err != nil {
		t.Fatal(err)
	}
	for !done() {
		if time.Since(began) > limit {
			t.Fatalf("after %s: %d of %d commands, %d of %d functions, %d of %d retries, %d of %d connections taken",
				limit, reads.Load(), all, held.Load(), functions, retried.Load(), events, pool.Stat().AcquiredConns(), pool.Config().MaxConns)
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Logf("MaxConns %d: %s", pool.Config().MaxConns, time.Since(began).Round(time.Millisecond))
}
