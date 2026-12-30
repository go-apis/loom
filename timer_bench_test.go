package loom

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// BenchmarkTimers measures a started client that fires up to four timers side by side on a backlog of due commands, each
// to an instance of its own, and the most connections it had in use. With a
// wait, each command waits that long before its transaction, as one does that
// asks another service. With processes, each of them reacts to every command's
// event meanwhile, and shares the pool with the timers. The results are in
// docs/measurements/timers.md.
//
//	go test -run '^$' -bench '^BenchmarkTimers$' -benchtime 3x .
func BenchmarkTimers(b *testing.B) {
	const timers, conns = 500, 10
	for _, is := range []struct {
		store     string
		processes int
	}{{"postgres", 0}, {"postgres", 8}, {"sqlite", 0}} {
		store := is.store
		for _, wait := range []time.Duration{0, 5 * time.Millisecond} {
			name := fmt.Sprintf("%s/wait=%s", store, wait)
			if is.processes > 0 {
				name += fmt.Sprintf("/processes=%d", is.processes)
			}
			b.Run(name, func(b *testing.B) {
				on := e2e.BenchmarkStore(b, store)
				cfg := timerConfig(on)
				cfg.DB, cfg.TimerConcurrency = timerPool(b, on, conns), 4
				for i := range is.processes {
					cfg.Registry.Processes = append(cfg.Registry.Processes, &ReactorDef{
						Name: fmt.Sprint("reacts", i), Events: []string{"LeaseNoted"},
						React: func(context.Context, *Event) ([]Command, error) { return nil, nil },
					})
				}
				cfg.Logger = slog.New(slog.DiscardHandler)
				var most atomic.Int64
				var spent time.Duration
				seed := openResourceTest(b, cfg)
				if err := seed.Migrate(b.Context()); err != nil {
					b.Fatal(err)
				}
				for range b.N {
					var fired atomic.Int64
					all := make(chan struct{})
					for i := range timers {
						note := timerNoteTo(b, func(string) error {
							time.Sleep(wait)
							if fired.Add(1) == timers {
								close(all)
							}
							return nil
						})
						if err := seed.Schedule(b.Context(), At(note(""), nowUTC().Add(-time.Hour+time.Duration(i)*time.Millisecond))); err != nil {
							b.Fatal(err)
						}
					}
					c := openResourceTest(b, cfg)
					stop := make(chan struct{})
					sampled := make(chan struct{})
					go func() {
						defer close(sampled)
						for {
							select {
							case <-stop:
								return
							case <-time.After(100 * time.Microsecond):
							}
							if c.pool != nil {
								most.Store(max(most.Load(), int64(c.pool.Stat().AcquiredConns())))
							} else {
								most.Store(max(most.Load(), int64(c.sqlite.Stats().InUse)))
							}
						}
					}()
					began := time.Now()
					if err := c.Start(context.Background(), 50*time.Millisecond); err != nil {
						b.Fatal(err)
					}
					<-all
					spent += time.Since(began)
					close(stop)
					<-sampled
					if err := c.Close(context.Background()); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.N*timers)/spent.Seconds(), "timers/s")
				b.ReportMetric(float64(most.Load()), "conns")
			})
		}
	}
}

// BenchmarkTimerBacklog measures a started client that fires up to four timers side by side on a large backlog of due
// commands, all to one instance or each to one of its own, for a few seconds.
// The commands to one instance take turns, so only one of them runs at a time.
// The results are in docs/measurements/timers.md.
//
//	go test -run '^$' -bench '^BenchmarkTimerBacklog$' -benchtime 1x .
func BenchmarkTimerBacklog(b *testing.B) {
	const window, conns = 5 * time.Second, 10
	for _, store := range []string{"postgres", "sqlite"} {
		for _, due := range []int{20_000, 100_000} {
			for _, instances := range []int{1, due} {
				name := map[bool]string{true: "one", false: "many"}[instances == 1]
				b.Run(fmt.Sprintf("%s/due=%d/instances=%s", store, due, name), func(b *testing.B) {
					var fired int64
					var spent time.Duration
					for range b.N {
						on := e2e.BenchmarkStore(b, store)
						cfg := timerConfig(on)
						cfg.DB, cfg.TimerConcurrency = timerPool(b, on, conns), 4
						var n atomic.Int64
						all := make(chan struct{})
						notes := cfg.Registry.Aggregates[0].Commands
						notes[len(notes)-1].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
							if n.Add(1) == int64(due) {
								close(all)
							}
							return []any{&intentEvent{}}, nil
						}
						c := openResourceTest(b, cfg)
						if err := c.Migrate(b.Context()); err != nil {
							b.Fatal(err)
						}
						timerBacklogOf(b, c, due, instances, nowUTC().Add(-time.Hour))
						if c.pool != nil { // or the planner knows nothing of them yet
							if _, err := c.db.Exec(b.Context(), `ANALYZE loom_timers`); err != nil {
								b.Fatal(err)
							}
						}
						began := time.Now()
						if err := c.Start(context.Background(), 0); err != nil {
							b.Fatal(err)
						}
						select {
						case <-all:
						case <-time.After(window):
						}
						fired += n.Load()
						spent += time.Since(began)
						if err := c.Close(context.Background()); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(fired)/spent.Seconds(), "timers/s")
				})
			}
		}
	}
}

// BenchmarkOneTimer measures a started client with nothing set, so that it fires one timer at a time, on 2,500 due commands on
// PostgreSQL, each to an instance of its own. With processes, each of them reacts to every command's event meanwhile.
// The results are in docs/measurements/timers.md.
//
//	go test -run '^$' -bench '^BenchmarkOneTimer$' -benchtime 1x .
func BenchmarkOneTimer(b *testing.B) {
	const timers, conns = 2500, 20
	for _, processes := range []int{0, 8} {
		b.Run(fmt.Sprintf("processes=%d", processes), func(b *testing.B) {
			var spent time.Duration
			for range b.N {
				on := e2e.BenchmarkStore(b, "postgres")
				cfg := timerConfig(on)
				cfg.DB = timerPool(b, on, conns)
				for i := range processes {
					cfg.Registry.Processes = append(cfg.Registry.Processes, &ReactorDef{
						Name: fmt.Sprint("reacts", i), Events: []string{"LeaseNoted"},
						React: func(context.Context, *Event) ([]Command, error) { return nil, nil },
					})
				}
				var fired atomic.Int64
				all := make(chan struct{})
				notes := cfg.Registry.Aggregates[0].Commands
				notes[len(notes)-1].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
					if fired.Add(1) == timers {
						close(all)
					}
					return []any{&intentEvent{}}, nil
				}
				c := openResourceTest(b, cfg)
				if err := c.Migrate(b.Context()); err != nil {
					b.Fatal(err)
				}
				timerBacklogOf(b, c, timers, timers, nowUTC().Add(-time.Hour))
				if _, err := c.db.Exec(b.Context(), `ANALYZE loom_timers`); err != nil {
					b.Fatal(err)
				}
				began := time.Now()
				if err := c.Start(context.Background(), 0); err != nil {
					b.Fatal(err)
				}
				<-all
				spent += time.Since(began)
				if err := c.Close(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.N*timers)/spent.Seconds(), "timers/s")
		})
	}
}
