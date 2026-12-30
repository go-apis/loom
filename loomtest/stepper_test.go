package loomtest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"reflect"
	"regexp"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
)

// A machine is ordered, and provisioned by a process with two effects: it is
// reserved, then booted. An hour later a timer has it checked.

type machine struct{ Checked bool }

func (m *machine) Fold(_ string, event any) error {
	if _, ok := event.(*machineChecked); ok {
		m.Checked = true
	}
	return nil
}

type orderMachine struct{ loom.CommandBase }
type checkMachine struct{ loom.CommandBase }
type machineOrdered struct{}
type machineChecked struct{}

func (*orderMachine) LoomCommand() string { return "OrderMachine" }
func (*checkMachine) LoomCommand() string { return "CheckMachine" }
func (*machineOrdered) LoomEvent() string { return "MachineOrdered" }
func (*machineChecked) LoomEvent() string { return "MachineChecked" }

// machineHost stands in for the provider that the effects call.
type machineHost struct {
	reserved, booted int // the calls
	bootFails        int // how many of the next boots fail
	receipts         []string
	entered          chan struct{} // set: a reaction signals here, then waits for its context
}

func (h *machineHost) provision(ctx context.Context, evt *loom.Event) ([]loom.Command, error) {
	if h.entered != nil {
		h.entered <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	receipt, err := loom.Once(ctx, "reserve", func(context.Context) (string, error) {
		h.reserved++
		return "receipt-1", nil
	})
	if err != nil {
		return nil, err
	}
	h.receipts = append(h.receipts, receipt)
	if err := loom.Do(ctx, "boot", func(context.Context) error {
		h.booted++
		if h.bootFails > 0 {
			h.bootFails--
			return errors.New("the host is down")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return []loom.Command{loom.After(&checkMachine{CommandBase: loom.CommandBase{Namespace: evt.Namespace, AggregateID: evt.AggregateID}}, time.Hour)}, nil
}

func (h *machineHost) registry() *loom.Registry {
	emit := func(event any) func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
		return func(context.Context, loom.AggregateState, loom.Command) ([]any, error) { return []any{event}, nil }
	}
	return &loom.Registry{
		Service: "machines",
		Events: []*loom.EventDef{
			{Name: "MachineOrdered", SchemaVersion: 1, New: func() any { return &machineOrdered{} }},
			{Name: "MachineChecked", SchemaVersion: 1, New: func() any { return &machineChecked{} }},
		},
		Aggregates: []*loom.AggregateDef{{
			Name: "Machine", NewState: func() loom.AggregateState { return &machine{} },
			Commands: []*loom.CommandDef{
				{Name: "OrderMachine", New: func() loom.Command { return &orderMachine{} }, Emits: []string{"MachineOrdered"}, Handle: emit(&machineOrdered{})},
				{Name: "CheckMachine", New: func() loom.Command { return &checkMachine{} }, Emits: []string{"MachineChecked"}, Handle: emit(&machineChecked{})},
			},
		}},
		Processes: []*loom.ReactorDef{{
			Name: "provision", Events: []string{"MachineOrdered"}, Effects: []string{"reserve", "boot"},
			Retry: &loom.RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute},
			React: h.provision,
		}},
	}
}

func (h *machineHost) config() loom.Config {
	return loom.Config{Registry: h.registry(), Generation: -1, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// polls answers with checks of what the next poll of each kind does.
func polls(t *testing.T, s *loomtest.Stepper) (processes, timers func(want int)) {
	processes = func(want int) {
		t.Helper()
		if n, err := s.PollProcesses(t.Context()); err != nil || n != want {
			t.Fatalf("poll of processes read %d events, %v; want %d", n, err, want)
		}
	}
	timers = func(want int) {
		t.Helper()
		if n, err := s.PollTimers(t.Context(), 10); err != nil || n != want {
			t.Fatalf("poll of timers fired %d, %v; want %d", n, err, want)
		}
	}
	return processes, timers
}

func orderAMachine(t *testing.T, s *loomtest.Stepper) uuid.UUID {
	t.Helper()
	id := uuid.New()
	if err := s.Client.Dispatch(t.Context(), &orderMachine{CommandBase: loom.CommandBase{Namespace: "acme", AggregateID: id}}); err != nil {
		t.Fatal(err)
	}
	return id
}

// effectsOf is the journal by the effect's key.
func effectsOf(t *testing.T, s *loomtest.Stepper) map[string]loom.EffectRecord {
	t.Helper()
	records, err := s.Client.Effects(t.Context(), "", 10)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]loom.EffectRecord{}
	for _, r := range records {
		out[r.Key] = r
	}
	return out
}

func checkpointOf(t *testing.T, s *loomtest.Stepper) (seq, latest int64) {
	t.Helper()
	status, err := s.Client.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range status.Runners {
		if r.Runner == "process:provision" {
			return r.Seq, status.Latest
		}
	}
	t.Fatal("the process has no status")
	return 0, 0
}

func machineIsChecked(t *testing.T, s *loomtest.Stepper, id uuid.UUID) bool {
	t.Helper()
	state, _, err := s.Client.Load(t.Context(), "Machine", "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	return state.(*machine).Checked
}

// retryAProvision has a journaled effect fail, and succeed on the retry that
// is due a minute later, after the store was reopened.
func retryAProvision(t *testing.T, s *loomtest.Stepper, h *machineHost) {
	processes, timers := polls(t, s)
	id := orderAMachine(t, s)
	h.bootFails = 3 // as many as the immediate attempts

	// nothing runs by itself, and a restart before the first poll loses nothing
	s.Reopen()
	if h.reserved != 0 {
		t.Fatal("the reaction ran without a poll")
	}

	began := time.Now()
	failedAt := s.Now()
	processes(1)
	if h.reserved != 1 || h.booted != 3 {
		t.Fatalf("after the immediate attempts: reserved %d times and booted %d, want 1 and 3", h.reserved, h.booted)
	}
	journal := effectsOf(t, s)
	reserve, boot := journal["reserve"], journal["boot"]
	if reserve.Status != "done" || reserve.Attempts != 1 || boot.Status != "failed" || boot.Attempts != 3 {
		t.Fatalf("journal after the failure: %+v", journal)
	}
	if !reserve.StartedAt.Equal(failedAt) || reserve.SettledAt == nil || !reserve.SettledAt.Equal(failedAt) {
		t.Fatalf("reserve is dated %v to %v, want the test clock's %v", reserve.StartedAt, reserve.SettledAt, failedAt)
	}
	if seq, latest := checkpointOf(t, s); seq != latest || seq == 0 {
		t.Fatalf("checkpoint %d of %d: the retry owns the event, so the process has passed it", seq, latest)
	}
	status, err := s.Client.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if due := status.Timers.OldestDue; status.Timers.Pending != 1 || due == nil || !due.Equal(failedAt.Add(time.Minute)) {
		t.Fatalf("timers %+v, want one retry a minute after %v", status.Timers, failedAt)
	}

	// the retry is due by the test clock, and by nothing else
	processes(0)
	timers(0)
	s.Advance(time.Minute - time.Microsecond)
	timers(0)
	s.Advance(time.Microsecond)
	s.Reopen()
	if h.booted != 3 {
		t.Fatal("the retry ran without a poll")
	}
	timers(1)
	if h.reserved != 1 || h.booted != 4 {
		t.Fatalf("after the retry: reserved %d times and booted %d, want 1 and 4", h.reserved, h.booted)
	}
	if last := h.receipts[len(h.receipts)-1]; len(h.receipts) != 4 || last != "receipt-1" {
		t.Fatalf("receipts %v, want the retry to read the journaled one", h.receipts)
	}
	journal = effectsOf(t, s)
	if got := journal["reserve"]; got.Status != "done" || got.Attempts != 1 || !got.StartedAt.Equal(reserve.StartedAt) || !got.SettledAt.Equal(*reserve.SettledAt) {
		t.Fatalf("the completed effect changed from %+v to %+v", reserve, got)
	}
	if got := journal["boot"]; got.Status != "done" || got.Attempts != 4 || !got.SettledAt.Equal(s.Now()) {
		t.Fatalf("the retried effect is %+v", got)
	}

	// the timer that the reaction returned counts from the test clock too
	timers(0)
	s.Advance(time.Hour - time.Microsecond)
	timers(0)
	if machineIsChecked(t, s, id) {
		t.Fatal("the timer fired early")
	}
	s.Advance(time.Microsecond)
	s.Reopen()
	timers(1)
	if !machineIsChecked(t, s, id) {
		t.Fatal("the timer did not fire")
	}

	// and all of it stays complete
	processes(1) // MachineChecked, which it does not subscribe to
	s.Reopen()
	s.Advance(24 * time.Hour)
	processes(0)
	timers(0)
	if h.reserved != 1 || h.booted != 4 {
		t.Fatalf("after completion: reserved %d times and booted %d, want 1 and 4", h.reserved, h.booted)
	}
	if dead, err := s.Client.DeadLetters(t.Context(), 10); err != nil || len(dead) != 0 {
		t.Fatalf("dead letters %v, %v", dead, err)
	}
	if took := time.Since(began); took > 30*time.Second {
		t.Fatalf("a day on the test clock took %s", took)
	}
}

// closeUnderAPoll closes the stepper while a reaction runs, and has the event
// handled after that.
func closeUnderAPoll(t *testing.T, s *loomtest.Stepper, h *machineHost, before map[string]string) {
	t.Helper()
	orderAMachine(t, s)
	h.entered = make(chan struct{})
	reserved := h.reserved
	polled := make(chan error, 1)
	go func() {
		_, err := s.PollProcesses(t.Context())
		polled <- err
	}()
	<-h.entered
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	noneLeft(t, before)
	if err := <-polled; !errors.Is(err, context.Canceled) {
		t.Fatalf("the poll that Close ended returned %v", err)
	}
	if _, err := s.PollProcesses(t.Context()); !errors.Is(err, loom.ErrClosed) {
		t.Fatalf("poll of processes after Close: %v", err)
	}
	if _, err := s.PollTimers(t.Context(), 1); !errors.Is(err, loom.ErrClosed) {
		t.Fatalf("poll of timers after Close: %v", err)
	}
	h.entered = nil
	s.Reopen()
	processes, _ := polls(t, s)
	processes(1)
	if h.reserved != reserved+1 {
		t.Fatal("the event of the interrupted poll was not handled")
	}
}

// closeAfterReads closes the stepper right after a plan of its migration, and
// with two watches of its log: one that the test ended, and one that it did not.
func closeAfterReads(t *testing.T, s *loomtest.Stepper, before map[string]string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ended, err := s.Client.WatchChanges(ctx, loom.ChangeFilter{})
	if err != nil {
		t.Fatal(err)
	}
	watched, err := s.Client.WatchChanges(t.Context(), loom.ChangeFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if plan, err := s.Client.MigrationPlan(t.Context()); err != nil || len(plan.Changes) != 0 {
		t.Fatalf("migration plan of the migrated store: %+v, %v", plan, err)
	}
	// Close finds a watch's goroutine by this label
	var running bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&running, 1); err != nil {
		t.Fatal(err)
	}
	for _, record := range strings.Split(running.String(), "\n\n") {
		if strings.Contains(record, "watchChanges") && !strings.Contains(record, "loom_stepper") {
			t.Fatalf("Close does not wait for this goroutine to return:\n%s", record)
		}
	}
	cancel()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	noneLeft(t, before)
	// a plan is made on the stepper's own connections, which Close has closed
	if _, err := s.Client.MigrationPlan(t.Context()); err == nil {
		t.Fatal("a closed stepper opened its store again")
	}
	for _, changes := range []<-chan loom.Change{ended, watched} {
		if _, open := <-changes; open {
			t.Fatal("a watch outlived its stepper")
		}
	}
	s.Reopen()
}

// closeUnderAQuery closes the stepper while a poll waits for the server, which
// has pgx close that connection in the background.
func closeUnderAQuery(t *testing.T, s *loomtest.Stepper, pool *pgxpool.Pool, before map[string]string) {
	t.Helper()
	id := orderAMachine(t, s)
	lock, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(t.Context())
	if _, err := lock.Exec(t.Context(), `LOCK TABLE loom_events`); err != nil {
		t.Fatal(err)
	}
	// a read that the test itself gives up
	brief, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.Client.InspectHistory(brief, loom.HistoryRequest{Namespace: "acme", Aggregate: "Machine", ID: id, Sequence: 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read of a locked log: %v", err)
	}
	go s.PollProcesses(t.Context())
	for waiting := false; !waiting; time.Sleep(time.Millisecond) {
		if err := lock.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND relation = 'loom_events'::regclass)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	noneLeft(t, before)
	noneToCome(t, s)
}

// noneToCome fails if the stepper's pool has ever set the timer that starts a
// goroutine half a second after a broken connection came back. Closing the
// pool does not stop it, and no look at the goroutines there are can show it.
func noneToCome(t *testing.T, s *loomtest.Stepper) {
	t.Helper()
	timer := reflect.ValueOf(s.Client).Elem().FieldByName("pool").Elem().FieldByName("healthCheckTimer")
	if !timer.IsValid() {
		t.Fatal("pgxpool.Pool has no healthCheckTimer any more: see how it now looks after its connections")
	}
	if !timer.IsNil() {
		t.Error("the pool has set its health check's timer")
	}
}

// slowConn holds up its writes while stall is set, for longer than pgx waits
// before it starts to read in the background.
type slowConn struct {
	net.Conn
	stall, readerSeen *atomic.Bool
}

func (c *slowConn) Write(p []byte) (int, error) {
	if c.stall.Load() {
		time.Sleep(25 * time.Millisecond)
		for _, stack := range goroutines() {
			if strings.Contains(stack, "bgRead(") {
				c.readerSeen.Store(true)
			}
		}
	}
	return c.Conn.Write(p)
}

// noneLeft fails for every goroutine that was not there before, but for the
// one in which the test itself polls. It looks once: Close has waited.
func noneLeft(t *testing.T, before map[string]string) {
	t.Helper()
	for id, stack := range goroutines() {
		if _, was := before[id]; !was && !strings.Contains(stack, "created by github.com/go-apis/loom/loomtest_test.") {
			t.Errorf("left running after Close:\n%s", stack)
		}
	}
}

var goroutineHeader = regexp.MustCompile(`^goroutine (\d+) `)

// goroutines is every goroutine's stack, by its number.
func goroutines() map[string]string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	out := map[string]string{}
	for _, stack := range strings.Split(string(buf), "\n\n") {
		if m := goroutineHeader.FindStringSubmatch(stack); m != nil {
			out[m[1]] = stack
		}
	}
	return out
}

func TestProductGapG55(t *testing.T) {
	stores := map[string]func(*testing.T, *loom.Config){
		"postgres": func(t *testing.T, cfg *loom.Config) { cfg.DB = loomtest.Postgres(t) },
		"sqlite":   func(t *testing.T, cfg *loom.Config) { cfg.SQLitePath = loomtest.SQLitePath(t) },
	}
	for name, use := range stores {
		t.Run(name, func(t *testing.T) {
			h := &machineHost{}
			cfg := h.config()
			use(t, &cfg)
			before := goroutines()
			s := loomtest.OpenStepper(t, cfg)
			retryAProvision(t, s, h)
			for range 10 {
				closeUnderAPoll(t, s, h, before)
			}
			for range 20 {
				closeAfterReads(t, s, before)
			}
			if len(goroutines()) <= len(before) {
				t.Fatal("an open stepper has no goroutine: the check below shows nothing")
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			noneLeft(t, before)
			if err := s.Close(); err != nil {
				t.Fatalf("second Close: %v", err)
			}
			if cfg.DB != nil {
				before := goroutines() // the test's own pool may open a connection
				s.Reopen()
				closeUnderAQuery(t, s, cfg.DB, before)
			}
		})
	}

	t.Run("postgres with slow writes", func(t *testing.T) {
		var stall, readerSeen atomic.Bool
		slow := loomtest.Postgres(t).Config()
		dial := slow.ConnConfig.DialFunc
		slow.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &slowConn{conn, &stall, &readerSeen}, nil
		}
		pool, err := pgxpool.NewWithConfig(t.Context(), slow)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		h := &machineHost{}
		cfg := h.config()
		cfg.DB = pool
		before := goroutines()
		s := loomtest.OpenStepper(t, cfg)
		for range 5 {
			orderAMachine(t, s)
			stall.Store(true)
			processes, _ := polls(t, s)
			processes(1)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			stall.Store(false)
			noneLeft(t, before)
			noneToCome(t, s)
			s.Reopen()
		}
		if !readerSeen.Load() {
			t.Fatal("pgx has not read in the background: the checks above show nothing")
		}
	})

	// A bubble fails when a goroutine started in it outlives it.
	t.Run("sqlite in a bubble", func(t *testing.T) {
		path := loomtest.SQLitePath(t)
		bubble(t, time.Minute, func(t *testing.T) {
			h := &machineHost{}
			cfg := h.config()
			cfg.SQLitePath = path
			s := loomtest.OpenStepper(t, cfg)
			retryAProvision(t, s, h)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		})
	})

	t.Run("refusals", func(t *testing.T) {
		h := &machineHost{}
		cfg := h.config()
		cfg.SQLitePath = loomtest.SQLitePath(t)
		s := loomtest.OpenStepper(t, cfg)
		if _, err := s.PollTimers(t.Context(), 0); err == nil {
			t.Error("a poll of no timers was accepted")
		}
		if err := s.Client.Start(t.Context(), time.Second); err == nil {
			t.Error("a stepper's client was started")
		}
	})
}
