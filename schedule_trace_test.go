package loom

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// g19Logs keeps the span each record was logged in, by message.
type g19Logs struct {
	mu    sync.Mutex
	spans map[string][]trace.SpanContext
}

func (*g19Logs) Enabled(context.Context, slog.Level) bool { return true }
func (l *g19Logs) WithAttrs([]slog.Attr) slog.Handler     { return l }
func (l *g19Logs) WithGroup(string) slog.Handler          { return l }
func (l *g19Logs) Handle(ctx context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.spans[r.Message] = append(l.spans[r.Message], trace.SpanContextFromContext(ctx))
	return nil
}

// in reports whether a record whose message starts with prefix was logged in sc.
func (l *g19Logs) in(prefix string, sc trace.SpanContext) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for message, spans := range l.spans {
		for _, got := range spans {
			if strings.HasPrefix(message, prefix) && got.TraceID() == sc.TraceID() && got.SpanID() == sc.SpanID() {
				return true
			}
		}
	}
	return false
}

// g19Claims says when the lag check claims a runner to report.
type g19Claims struct {
	Storage
	claiming func()
}

func (s *g19Claims) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	if strings.Contains(query, "SET lag_notified_at=now()") {
		s.claiming()
	}
	return s.Storage.Exec(ctx, query, args...)
}

// g19Notes fails the first note a projection step makes of itself.
type g19Notes struct {
	Storage
	failed atomic.Bool
}

func (s *g19Notes) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	if strings.Contains(query, "SET step_trace=$3") && s.failed.CompareAndSwap(false, true) {
		return nil, errors.New("connection lost")
	}
	return s.Storage.Exec(ctx, query, args...)
}

// A tick and what comes of it share a trace, and a hook is given the span of
// the work it is told about.
func TestProductGapG19(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		open := func(t *testing.T) (*Client, *tracetest.SpanRecorder, *g19Logs) {
			t.Helper()
			spans := tracetest.NewSpanRecorder()
			was := otel.GetTracerProvider()
			otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
			t.Cleanup(func() { otel.SetTracerProvider(was) })
			c := workflowClient(t, store) // it takes its tracer from the provider
			logs := &g19Logs{spans: map[string][]trace.SpanContext{}}
			c.log = slog.New(logs)
			c.reg = retentionTestRegistry(c.reg.Service)
			c.lagThreshold = time.Minute
			return c, spans, logs
		}
		named := func(spans *tracetest.SpanRecorder, name string) (out []sdktrace.ReadOnlySpan) {
			for _, s := range spans.Ended() {
				if s.Name() == name {
					out = append(out, s)
				}
			}
			return out
		}
		one := func(t *testing.T, spans *tracetest.SpanRecorder, name string) sdktrace.ReadOnlySpan {
			t.Helper()
			got := named(spans, name)
			if len(got) != 1 {
				t.Fatalf("%d %s spans, want 1", len(got), name)
			}
			return got[0]
		}
		// told checks that a hook was called once, in the span want.
		told := func(t *testing.T, got []trace.SpanContext, want trace.SpanContext) {
			t.Helper()
			if len(got) != 1 || !want.IsValid() || got[0].TraceID() != want.TraceID() || got[0].SpanID() != want.SpanID() {
				t.Fatalf("hook called in %+v, want once in %s/%s", got, want.TraceID(), want.SpanID())
			}
		}
		note := func(got *[]trace.SpanContext, ctx context.Context) {
			*got = append(*got, trace.SpanContextFromContext(ctx))
		}
		must := func(t *testing.T, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		hourAgo := func() time.Time { return nowUTC().Add(-time.Hour) }

		for _, tick := range []struct {
			name string
			end  func() error
			fail string // in the span's status
		}{
			{"succeeds", func() error { return nil }, ""},
			{"fails", func() error { return errors.New("sweep refused") }, "sweep refused"},
			{"panics", func() error { panic("sweep broke") }, "sweep broke"},
		} {
			t.Run("tick "+tick.name, func(t *testing.T) {
				c, spans, logs := open(t)
				service := c.reg.Service
				c.reg = snapshotDispatchRegistry(0)
				c.reg.Service = service
				must(t, c.Every("sweep", time.Hour, func(ctx context.Context) error {
					if err := c.Dispatch(ctx, &plannedCmd{CommandBase: CommandBase{Namespace: "ns", AggregateID: uuid.New()}}); err != nil {
						t.Error(err)
					}
					return tick.end()
				}))
				must(t, c.ensureSchedules(t.Context()))
				if n, err := c.fireDueTimers(t.Context(), 10); n != 1 || err != nil {
					t.Fatalf("fired %d, %v", n, err)
				}
				span := one(t, spans, "loom.schedule.tick")
				var schedule string
				for _, a := range span.Attributes() {
					if a.Key == "loom.schedule" {
						schedule = a.Value.AsString()
					}
				}
				if schedule != "sweep" {
					t.Fatalf("tick attributes = %v", span.Attributes())
				}
				status := span.Status()
				if (status.Code == codes.Error) != (tick.fail != "") || !strings.Contains(status.Description, tick.fail) {
					t.Fatalf("tick status = %+v, want %q", status, tick.fail)
				}
				command := one(t, spans, "loom.dispatch")
				if command.SpanContext().TraceID() != span.SpanContext().TraceID() || command.Parent().SpanID() != span.SpanContext().SpanID() {
					t.Fatalf("command ran in %s, tick in %s", command.SpanContext().TraceID(), span.SpanContext().TraceID())
				}
				if got := logs.in("scheduled work failed", span.SpanContext()); got != (tick.fail != "") {
					t.Fatalf("failure logged in the tick's span: %v", got)
				}
			})
		}

		t.Run("dead letter of a process", func(t *testing.T) {
			c, spans, _ := open(t)
			var got []trace.SpanContext
			c.onDeadLetter = func(ctx context.Context, _ DeadLetter) { note(&got, ctx) }
			p := w05Reaction(c, func(context.Context, *Event) ([]Command, error) { return nil, Persistent(errors.New("refused")) })
			startWorkflow(t, t.Context(), c, "ns", nowUTC())
			_, err := w05Step(c, p)(t.Context())
			must(t, err)
			must(t, c.notifyDeadLetters(t.Context()))
			told(t, got, one(t, spans, "loom.process.step").SpanContext())
		})

		t.Run("dead letter of a timer", func(t *testing.T) {
			c, spans, logs := open(t)
			var got []trace.SpanContext
			c.onDeadLetter = func(ctx context.Context, _ DeadLetter) { note(&got, ctx) }
			w05Exec(t, c, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at)
				VALUES ($1,'ns','gone','Gone','{}','{}',$2)`, c.reg.Service, hourAgo())
			_, err := c.fireDueTimers(t.Context(), 10)
			must(t, err)
			must(t, c.notifyDeadLetters(t.Context()))
			span := one(t, spans, "loom.timer.fire")
			told(t, got, span.SpanContext())
			if span.Status().Code != codes.Error || !logs.in("timer dispatch failed", span.SpanContext()) {
				t.Fatalf("timer span = %+v, or its failure was logged outside it", span.Status())
			}
		})

		t.Run("dead letter of a retry that cannot fire", func(t *testing.T) {
			c, spans, _ := open(t)
			var got []trace.SpanContext
			c.onDeadLetter = func(ctx context.Context, _ DeadLetter) { note(&got, ctx) }
			w05Exec(t, c, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at)
				VALUES ($1,'ns','lost',$2,'[]','{}',$3)`, c.reg.Service, retryTimerType, hourAgo())
			_, err := c.fireDueTimers(t.Context(), 10)
			must(t, err)
			must(t, c.notifyDeadLetters(t.Context()))
			told(t, got, one(t, spans, "loom.retry.fire").SpanContext())
		})

		t.Run("stalled projection", func(t *testing.T) {
			c, spans, logs := open(t)
			var lagged, parked []trace.SpanContext
			c.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(&lagged, ctx) }
			c.onDeadLetter = func(ctx context.Context, _ DeadLetter) { note(&parked, ctx) }
			p := c.reg.Projections[0]
			p.Fold = func(EntityState, *Event) error { return errors.New("cannot fold") }
			_, seq := startWorkflow(t, t.Context(), c, "ns", hourAgo())
			c.fan.setHead(seq)
			if _, err := c.projectionStep(p, newRunnerPos("projection:"+p.Name, nil))(t.Context()); err == nil {
				t.Fatal("the projection did not stall")
			}
			stalled := one(t, spans, "loom.projection.step").SpanContext()
			must(t, c.checkLag(t.Context()))
			told(t, lagged, stalled)
			if !logs.in("runner behind", stalled) {
				t.Fatal("the lag was logged outside the stalled step's span")
			}
			_, err := c.SkipStalled(t.Context(), "projection:"+p.Name)
			must(t, err)
			must(t, c.notifyDeadLetters(t.Context()))
			told(t, parked, stalled)
		})

		// A projection folds its first event until leave is called.
		folding := func(t *testing.T, c *Client) (leave func(), ended chan error) {
			t.Helper()
			p := c.reg.Projections[0]
			entered := make(chan struct{})
			left := make(chan struct{})
			leave, ended = sync.OnceFunc(func() { close(left) }), make(chan error, 1)
			t.Cleanup(leave) // before the store closes, however the test ends
			p.Fold = func(EntityState, *Event) error { close(entered); <-left; return nil }
			w05Exec(t, c, `INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,$2,0,now()) ON CONFLICT DO NOTHING`, c.reg.Service, "projection:"+p.Name)
			_, seq := startWorkflow(t, t.Context(), c, "ns", hourAgo())
			c.fan.setHead(seq)
			step := c.projectionStep(p, newRunnerPos("projection:"+p.Name, nil))
			go func() { _, err := step(t.Context()); ended <- err }()
			<-entered
			return leave, ended
		}

		t.Run("projection at work", func(t *testing.T) {
			c, spans, logs := open(t)
			var got []trace.SpanContext
			c.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(&got, ctx) }
			leave, ended := folding(t, c)
			// SQLite has one writer: the step ends before the lag is claimed
			c.db = &g19Claims{Storage: c.db, claiming: leave}
			must(t, c.checkLag(t.Context()))
			must(t, <-ended)
			span := one(t, spans, "loom.projection.step").SpanContext()
			told(t, got, span)
			if !logs.in("runner behind", span) || len(named(spans, "loom.runner.lag")) != 0 {
				t.Fatal("the lag was not logged in the step's span alone")
			}
			c.atWork.Range(func(at, _ any) bool {
				t.Errorf("%v is still noted once folded", at)
				return true
			})
		})

		if store == "postgres" { // a SQLite store's projections run where the watchdog does
			t.Run("projection at work on another instance", func(t *testing.T) {
				c, spans, _ := open(t)
				c.onRunnerLag = func(context.Context, RunnerLag) {}
				leave, ended := folding(t, c)
				watchdog := w05Open(t, c, false)
				watchdog.lagThreshold = time.Minute
				var got []trace.SpanContext
				watchdog.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(&got, ctx) }
				// from the step's first moment on, as the watchdog sweeps
				var err error
				for deadline := time.Now().Add(20 * time.Second); len(got) == 0 && err == nil && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					err = watchdog.checkLag(t.Context())
				}
				leave()
				must(t, <-ended)
				must(t, err)
				told(t, got, one(t, spans, "loom.projection.step").SpanContext())
				if len(named(spans, "loom.runner.lag")) != 0 {
					t.Fatal("the lag check had a span of its own")
				}
			})

			for _, tc := range []struct {
				name  string
				setup func(t *testing.T, c *Client)
			}{
				{"without the hook", func(*testing.T, *Client) {}},
				{"that began before an earlier report was cleared", func(t *testing.T, c *Client) {
					w05Exec(t, c, `UPDATE loom_checkpoints SET lag_notified_at=now() WHERE service=$1`, c.reg.Service)
				}},
				{"whose first note fails", func(t *testing.T, c *Client) {
					c.db = &g19Notes{Storage: c.db}
				}},
			} {
				t.Run("projection at work on another instance "+tc.name, func(t *testing.T) {
					c, spans, _ := open(t) // it has no OnRunnerLag
					watchdog := w05Open(t, c, false)
					watchdog.lagThreshold = time.Minute
					var got []trace.SpanContext
					watchdog.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(&got, ctx) }
					w05Exec(t, c, `INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,$2,0,now())`, c.reg.Service, "projection:"+c.reg.Projections[0].Name)
					tc.setup(t, c)
					leave, ended := folding(t, c)
					time.Sleep(3 * stepNoteAfter)
					w05Exec(t, c, `UPDATE loom_checkpoints SET lag_notified_at=NULL WHERE service=$1`, c.reg.Service)
					var err error
					for deadline := time.Now().Add(lagWait + 5*time.Second); len(got) == 0 && err == nil && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
						err = watchdog.checkLag(t.Context())
					}
					leave()
					must(t, <-ended)
					must(t, err)
					told(t, got, one(t, spans, "loom.projection.step").SpanContext())
				})
			}

			t.Run("projection held by an older build", func(t *testing.T) {
				c, spans, _ := open(t)
				var got []trace.SpanContext
				c.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(&got, ctx) }
				runner := "projection:" + c.reg.Projections[0].Name
				w05Exec(t, c, `INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,$2,0,now())`, c.reg.Service, runner)
				startWorkflow(t, t.Context(), c, "ns", hourAgo())
				tx, err := c.db.Begin(t.Context())
				must(t, err)
				defer tx.Rollback(context.Background())
				if locked, err := c.tryRunnerLock(t.Context(), tx, runner); !locked || err != nil {
					t.Fatalf("locked %v, %v", locked, err)
				}
				must(t, c.checkLag(t.Context()))
				if len(got) != 0 {
					t.Fatal("reported without waiting for the step's note")
				}
				c.lagWaits.Store(runner, time.Now().Add(-lagWait))
				must(t, c.checkLag(t.Context()))
				told(t, got, one(t, spans, "loom.runner.lag").SpanContext())
			})

			t.Run("projection done on another instance as its lag is checked", func(t *testing.T) {
				c, spans, _ := open(t)
				c.onRunnerLag = func(context.Context, RunnerLag) {}
				leave, ended := folding(t, c)
				watchdog := w05Open(t, c, false)
				watchdog.lagThreshold = time.Minute
				var got []trace.SpanContext
				watchdog.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(&got, ctx) }
				time.AfterFunc(20*time.Millisecond, leave) // before the step notes itself
				err := watchdog.checkLag(t.Context())
				must(t, <-ended)
				must(t, err)
				must(t, watchdog.checkLag(t.Context()))
				if len(got) != 0 || len(named(spans, "loom.runner.lag")) != 0 {
					t.Fatalf("hook called in %+v for a projection that caught up", got)
				}
			})
		}

		t.Run("projection nobody runs", func(t *testing.T) {
			c, spans, logs := open(t)
			var got []trace.SpanContext
			c.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(&got, ctx) }
			w05Exec(t, c, `INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,$2,0,now())`, c.reg.Service, "projection:"+c.reg.Projections[0].Name)
			startWorkflow(t, t.Context(), c, "ns", hourAgo())
			for range 2 {
				must(t, c.checkLag(t.Context()))
			}
			span := one(t, spans, "loom.runner.lag").SpanContext()
			told(t, got, span)
			if !logs.in("runner behind", span) {
				t.Fatal("the lag was logged outside its span")
			}
		})

		// A process stands at its first event, known to have a checkpoint.
		behind := func(t *testing.T, c *Client, react func(context.Context, *Event) ([]Command, error)) (*ReactorDef, *[]trace.SpanContext) {
			t.Helper()
			c.reg.Projections = nil
			p := w05Reaction(c, react)
			got := new([]trace.SpanContext)
			c.onRunnerLag = func(ctx context.Context, _ RunnerLag) { note(got, ctx) }
			w05Exec(t, c, `INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,$2,0,now())`, c.reg.Service, "process:"+p.Name)
			startWorkflow(t, t.Context(), c, "ns", hourAgo())
			return p, got
		}
		for _, concurrent := range []bool{false, true} {
			name := "process at work"
			if concurrent {
				name = "concurrent " + name
			}
			t.Run(name, func(t *testing.T) {
				c, spans, _ := open(t)
				entered, leave := make(chan struct{}), make(chan struct{})
				p, got := behind(t, c, func(context.Context, *Event) ([]Command, error) {
					close(entered)
					<-leave
					return nil, nil
				})
				ended := make(chan error, 1)
				if concurrent {
					evts, err := c.readLog(t.Context(), c.db, 0, 1)
					must(t, err)
					f := &processFlight{c: c, p: p, local: p.Events, pos: newRunnerPos("process:"+p.Name, nil)}
					_, epoch := c.fan.readPosition()
					go func() {
						_, err := f.deliver(t.Context(), instanceKey{}, &flightItem{seq: evts[0].GlobalSeq, evt: evts[0], epoch: epoch})
						ended <- err
					}()
				} else {
					step := w05Step(c, p)
					go func() { _, err := step(t.Context()); ended <- err }()
				}
				<-entered
				err := c.checkLag(t.Context())
				close(leave)
				must(t, <-ended)
				must(t, err)
				told(t, *got, one(t, spans, "loom.process.step").SpanContext())
				c.atWork.Range(func(at, _ any) bool {
					t.Errorf("%v is still noted once handled", at)
					return true
				})
			})
		}

		t.Run("process nobody runs", func(t *testing.T) {
			c, spans, logs := open(t)
			_, got := behind(t, c, func(context.Context, *Event) ([]Command, error) { return nil, nil })
			must(t, c.checkLag(t.Context()))
			span := one(t, spans, "loom.runner.lag").SpanContext()
			told(t, *got, span)
			if !logs.in("runner behind", span) {
				t.Fatal("the lag was logged outside its span")
			}
		})

		for _, traced := range []bool{true, false} {
			name := "effect in doubt"
			if !traced {
				name += " from an older build"
			}
			t.Run(name, func(t *testing.T) {
				c, spans, _ := open(t)
				var got []trace.SpanContext
				c.onEffectInDoubt = func(ctx context.Context, _ EffectRecord) { note(&got, ctx) }
				var lost trace.SpanContext
				p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
					if lost.IsValid() {
						return nil, Do(ctx, "submit", func(context.Context) error { return nil })
					}
					// the instance dies in the call: its claim is all there is
					ctx, end := c.tel.span(ctx, "lost call")
					defer end(nil)
					lost = trace.SpanContextFromContext(ctx)
					es := ctx.Value(effectScopeKey{}).(*effectScope)
					_, _, err := c.claimEffect(ctx, es.p, es.scope, "submit")
					if err != nil {
						t.Error(err)
					}
					if !traced {
						w05Exec(t, c, `UPDATE loom_effects SET trace=NULL WHERE service=$1`, c.reg.Service)
					}
					return nil, Do(ctx, "submit", func(context.Context) error { return nil })
				})
				startWorkflow(t, t.Context(), c, "ns", nowUTC())
				_, err := w05Step(c, p)(t.Context())
				must(t, err)
				must(t, c.notifyInDoubt(t.Context()))
				want := lost
				if !traced { // the call that found it
					want = named(spans, "loom.effect")[0].SpanContext()
				}
				told(t, got, want)
			})
		}

		t.Run("loop acting", func(t *testing.T) {
			c, spans, logs := open(t)
			service := c.reg.Service
			c.reg = snapshotDispatchRegistry(0)
			c.reg.Service = service
			target := uuid.New()
			c.reg.Aggregates = append(c.reg.Aggregates, &AggregateDef{
				Name: "Item", NewState: func() AggregateState { return &retentionAggState{} },
				Look: func(context.Context) ([]Command, error) {
					return []Command{&plannedCmd{CommandBase: CommandBase{Namespace: "ns", AggregateID: target}}}, nil
				},
			})
			var got []trace.SpanContext
			c.onLoopActing = func(ctx context.Context, _ LoopActing) { note(&got, ctx) }
			seedWorkflow(t, c, hourAgo())
			for range LoopActingFrom {
				w05Exec(t, c, `UPDATE loom_loop_due SET next_look=$2 WHERE service=$1`, c.reg.Service, hourAgo())
				pollWorkflow(t, c, 1, 1)
			}
			looks := named(spans, "loom.loop.look")
			if len(looks) != LoopActingFrom {
				t.Fatalf("%d look spans, want %d", len(looks), LoopActingFrom)
			}
			last := looks[len(looks)-1].SpanContext()
			told(t, got, last)
			if !logs.in("loop keeps acting", last) {
				t.Fatal("the spell was logged outside the look's span")
			}
		})

		t.Run("store of an older build", func(t *testing.T) {
			c, _, _ := open(t)
			for table, column := range map[string]string{"loom_dead_letters": "trace", "loom_effects": "trace", "loom_checkpoints": "step_trace"} {
				w05Exec(t, c, "ALTER TABLE "+table+" DROP COLUMN "+column)
			}
			w05Exec(t, c, `ALTER TABLE loom_checkpoints DROP COLUMN step_seq`)
			w05Exec(t, c, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ($1,'timer',$2,'old',1)`, c.reg.Service, []byte("{}"))
			c = w05Open(t, c, true)
			for range 2 {
				must(t, c.Migrate(t.Context()))
			}
			var got []trace.SpanContext
			c.onDeadLetter = func(ctx context.Context, _ DeadLetter) { note(&got, ctx) }
			must(t, c.notifyDeadLetters(t.Context()))
			if len(got) != 1 || got[0].IsValid() {
				t.Fatalf("hook called in %+v, want once with no span", got)
			}
		})
	})
}
