package loom

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom/internal/e2e"
)

// A runner that lacks a driver leaves the resource lead to one of an older
// generation, and does not take it straight back.
func TestAResourceLeadIsLeftToAnOlderGeneration(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // nothing is elected on SQLite
		}
		const poll = 100 * time.Millisecond
		runner := func(generation int64) (*Client, context.CancelFunc) {
			cfg := resourceTestConfig(store, &inventoryTestDriver{})
			cfg.Generation, cfg.ResourceRunner, cfg.Logger = generation, true, slog.New(slog.DiscardHandler)
			pool := store.DB.Config()
			pool.MaxConns = 3
			own, err := pgxpool.NewWithConfig(t.Context(), pool)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(own.Close)
			cfg.DB = own
			c := openResourceTest(t, cfg)
			ctx, stop := context.WithCancel(t.Context())
			t.Cleanup(stop)
			go c.runElection(ctx, c.resourceLead(), poll)
			return c, stop
		}
		older, stopOlder := runner(1)
		eventually(t, "the older to lead", older.resourceLeader.Load)
		newer, _ := runner(2)
		eventually(t, "the newer to take the lead", newer.resourceLeader.Load)

		// Nobody is offered a lead that has only just been taken.
		newer.offerResourceLead(true, true)
		if newer.resourceLeader.aside.Load() {
			t.Fatal("offered at once")
		}
		newer.resourceLeader.since.Add(-int64(resourceTurn))
		newer.offerResourceLead(false, false)
		if newer.resourceLeader.aside.Load() {
			t.Fatal("offered without a reason")
		}
		newer.offerResourceLead(true, false)
		eventually(t, "the older to lead again", older.resourceLeader.Load)
		term := older.resourceLeader.term.Load()
		for deadline := time.Now().Add(15 * poll); time.Now().Before(deadline); time.Sleep(poll / 4) {
			if newer.resourceLeader.Load() || !older.resourceLeader.Load() || older.resourceLeader.term.Load() != term {
				t.Fatal("the newer took the lead straight back")
			}
		}
		// It is there when the older one goes, and alone it offers less often.
		stopOlder()
		eventually(t, "the newer to lead", newer.resourceLeader.Load)
		if n := newer.resourceLeader.alone.Load(); n != 0 {
			t.Fatalf("offered in vain %d times, but the older one took it", n)
		}
		for n := range int32(3) {
			newer.resourceLeader.since.Store(time.Now().Add(-resourceTurn<<n + 10*time.Second).UnixNano())
			newer.offerResourceLead(true, false)
			if newer.resourceLeader.aside.Load() {
				t.Fatalf("offered again too soon after %d times in vain", n)
			}
			newer.resourceLeader.since.Store(time.Now().Add(-resourceTurn << n).UnixNano())
			newer.offerResourceLead(true, false)
			eventually(t, "it to lead again", func() bool { return newer.resourceLeader.Load() && newer.resourceLeader.alone.Load() == n+1 })
		}
		newer.offerResourceLead(false, false)
		if n := newer.resourceLeader.alone.Load(); n != 0 {
			t.Fatalf("still counts %d", n)
		}
	})
}

// The gauge of a client that learns later is that of one that knew at Start.
func TestAResourceFoundLaterIsCounted(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// The global provider hands what was made before to the first one set.
		measure(t)
		h := newBuilds(t, store.Another(t))
		h.running()
		m := measure(t) // of the clients made from here on
		h.change = withoutAnything
		late := h.client()
		late.log = slog.New(slog.DiscardHandler)
		run, stop := context.WithCancel(t.Context())
		defer stop()
		// The fixture is bound: hide that from Start, as if it came later.
		execResource(t, late, `UPDATE loom_resource_bindings SET service='hidden'`)
		if err := late.Start(run, time.Hour); err != nil {
			t.Fatal(err)
		}
		if got := m.counts(); len(got) != 0 {
			t.Fatalf("measured %v", got)
		}
		execResource(t, late, `UPDATE loom_resource_bindings SET service='Lease'`)
		q := late.newResourceQuestion(run)
		defer q.stop()
		if q.due(run) == nil {
			t.Fatal("nothing is asked")
		}
		q.ask(run)
		if q.due(run) != nil {
			t.Fatal("it is asked on")
		}
		m.want("held fake running 2")
		if got := late.resourceInstallation(); got != h.resourceInstallationID {
			t.Fatalf("reads installation %s", got)
		}
	})
}

// A configuration that Start would have refused is reported, and not followed.
func TestALateResourceBindingThatDoesNotFitIsReported(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newBuilds(t, store.Another(t))
		h.deploy(func(cfg *Config) { undeclared(cfg); cfg.ResourceInstallationID[0]++ })
		logs := &reportedLog{}
		h.log = slog.New(slog.NewTextHandler(logs, nil))
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); h.learnResources(ctx, time.Second, false) }()
		eventually(t, "the report", func() bool { return strings.Contains(logs.String(), "its configuration does not fit") })
		stop()
		<-done
		if h.resourcesLeft.Load() != nil && len(*h.resourcesLeft.Load()) > 0 {
			t.Fatal("it went on")
		}
	})
}

type reportedLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *reportedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *reportedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}
