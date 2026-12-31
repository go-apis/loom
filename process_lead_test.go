package loom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// statementHook calls before each statement, and before each transaction, of who has a context
// with hookedKey.
type statementHook struct {
	Storage
	before func()
}

type hookedKey struct{}

func (s *statementHook) sees(ctx context.Context) {
	if ctx.Value(hookedKey{}) != nil {
		s.before()
	}
}

func (s *statementHook) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.sees(ctx)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *statementHook) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.sees(ctx)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *statementHook) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.sees(ctx)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *statementHook) Begin(ctx context.Context) (Tx, error) {
	s.sees(ctx)
	return s.Storage.Begin(ctx)
}

// leadRig is a build whose process loses the lease at a moment that the test chooses.
type leadRig struct {
	*deliveryRig
	began int64 // the term in which the step under way began
}

func newLeadRig(t *testing.T, store e2e.ResourceStore, version int, retry *RetryPolicy) *leadRig {
	r := &leadRig{deliveryRig: newDeliveryRig(t, store)}
	r.retry = retry
	r.deploy(r.process(r.reaction(version, "Paid")))
	r.Client.log = slog.New(&leaseLog{slog.DiscardHandler, r})
	beaten := make(chan struct{})
	close(beaten)
	r.setBeatReady(beaten) // as in a client that was started
	r.say = r.leads
	return r
}

// leads fails the test if a reaction begins without the lead that its step began with.
func (r *leadRig) leads(context.Context, int, *Event) error {
	if !r.leading() || r.leader.term.Load() != r.began {
		r.t.Error("a reaction began after the lead was lost")
	}
	return nil
}

func (r *leadRig) lose() { r.leader.Store(false) }
func (r *leadRig) lead() { r.beatStale.Store(false); r.leader.term.Add(1); r.leader.Store(true) }

// loseLogging has the lead go at the next look at the generation, while that waits for its line to be logged.
func (r *leadRig) loseLogging() { r.beatStale.Store(true) }

// leaseLog is a log that takes long: the lead is lost while newest writes to it.
type leaseLog struct {
	slog.Handler
	rig *leadRig
}

func (*leaseLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *leaseLog) Handle(_ context.Context, r slog.Record) error {
	if strings.HasPrefix(r.Message, "generation check refreshed") {
		l.rig.lose()
	}
	return nil
}

// losses are the ways to lose the lead at a moment.
var losses = map[string]func(*leadRig){
	"lost":                      (*leadRig).lose,
	"lost and taken again":      func(r *leadRig) { r.lose(); r.lead() },
	"lost in the next log call": (*leadRig).loseLogging,
}

// steps makes one step, which begins with the lead.
func (r *leadRig) steps(ctx context.Context) {
	r.t.Helper()
	r.began = r.leader.term.Load()
	if _, err := r.take(ctx); err != nil {
		r.t.Error(err)
	}
}

// goesOn has an instance take the lead, which comes to the event that the last one left.
func (r *leadRig) goesOn(want ...string) {
	r.t.Helper()
	r.lead()
	r.began = r.leader.term.Load()
	r.step(want...)
	for _, table := range []string{"loom_dead_letters", "loom_timers"} {
		if n := countResource(r.t, r.Client, `SELECT count(*) FROM `+table); n != 0 {
			r.t.Fatalf("%d rows in %s", n, table)
		}
	}
}

// TestALostLeadStartsNoReaction has a process lose the lease while it waits: for its share of
// the pool, for its turn among the steps, for each single statement that it sends, and between two
// attempts. Whoever leads next may react to the event already, so nothing begins here any more. The event
// is left to that one, and is handled once.
func TestALostLeadStartsNoReaction(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, version := range []int{0, 1} {
			ran := fmt.Sprintf("Paid@%d", version)
			for how, lost := range losses {
				t.Run(fmt.Sprintf("version %d, %s at a statement", version, how), func(t *testing.T) {
					t.Parallel()
					for _, retry := range []*RetryPolicy{nil, {Max: 3}} {
						r := newLeadRig(t, store, version, retry)
						statements, at := 0, 0
						r.db = &statementHook{r.db, func() {
							if statements++; statements == at {
								lost(r)
							}
						}}
						hooked := context.WithValue(t.Context(), hookedKey{}, true)
						for n := 2; ; n++ { // the rig sends the first, before the step
							if n > 100 {
								t.Fatal("a step has no end of statements")
							}
							r.pay()
							statements, at = 0, n
							r.steps(hooked)
							through := statements < n // the whole step came before that one
							r.mu.Lock()
							began := len(r.runs)
							r.mu.Unlock()
							if began > 1 {
								t.Fatalf("statement %d: %d reactions", n, began)
							}
							r.goesOn(ran) // in all: what was begun before the loss is not begun again
							if through {
								if n < 5 {
									t.Fatalf("a step sent only %d statements", n-2)
								}
								break
							}
						}
					}
				})
			}

			// The step waits for a share, and then for its turn, which a projection has.
			for _, during := range []string{"share", "turn"} {
				t.Run(fmt.Sprintf("version %d, waiting for its %s", version, during), func(t *testing.T) {
					t.Parallel()
					r := newLeadRig(t, store, version, nil)
					r.pay()
					r.steps(t.Context()) // what a new leader does first is done
					r.ran(ran)
					r.pay()
					r.Client.shares = poolPlan{timers: 1, steps: 1}.open()
					r.Client.stepSem = make(chan struct{}, 1)
					shares := r.Client.shares
					another, err := shares.forStep(t.Context(), nil)
					if err != nil {
						t.Fatal(err)
					}
					turn := &stepTurn{slots: r.stepSem}
					if err := turn.take(t.Context()); err != nil {
						t.Fatal(err)
					}
					var ended atomic.Bool
					go func() {
						defer ended.Store(true)
						defer turn.end()
						r.steps(context.WithValue(t.Context(), stepTurnKey{}, turn))
					}()
					eventually(t, "the step to wait for a share, and lend its turn", func() bool { return len(r.stepSem) == 0 })
					projection := &stepTurn{slots: r.stepSem}
					if err := projection.take(t.Context()); err != nil {
						t.Fatal(err)
					}
					if during == "share" {
						r.lose()
					}
					another()
					if during == "turn" {
						eventually(t, "the step to have the share", func() bool { return len(shares.steps) == 1 })
						if n := r.procSteps.Load(); n != 0 {
							t.Errorf("a leader that yields would wait for %d steps, which wait themselves", n)
						}
						r.lose()
					}
					projection.end()
					eventually(t, "the step to end", ended.Load)
					r.ran()
					if len(shares.steps)+len(r.stepSem) != 0 {
						t.Error("the step has kept a share or its turn")
					}
					r.goesOn(ran)
				})
			}

			t.Run(fmt.Sprintf("version %d, between two attempts", version), func(t *testing.T) {
				t.Parallel()
				r := newLeadRig(t, store, version, &RetryPolicy{Max: 3})
				r.pay()
				r.say = func(context.Context, int, *Event) error {
					r.lose()
					return errors.New("not now")
				}
				r.steps(t.Context())
				r.ran(ran)
				r.say = r.leads
				r.goesOn(ran)
			})
		}
	})
}

// TestALostLeadStartsNoRedrive has the watchdog lose the lease at each statement of a sweep that redrives two
// dead letters of a process. No reaction begins after that, no step of the ladder is taken, and
// the next leader redrives what is left, each once.
func TestALostLeadStartsNoRedrive(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, version := range []int{0, 1} {
			for how, lost := range losses {
				t.Run(fmt.Sprintf("version %d, %s", version, how), func(t *testing.T) {
					t.Parallel()
					ran := fmt.Sprintf("Paid@%d", version)
					r := newLeadRig(t, store, version, nil)
					r.Client.ladder = []time.Duration{time.Hour, time.Hour}
					statements, at := 0, 0
					r.db = &statementHook{r.db, func() {
						if statements++; statements == at {
							lost(r)
						}
					}}
					hooked := context.WithValue(t.Context(), hookedKey{}, true)
					sweep := func(ctx context.Context) {
						r.began = r.leader.term.Load()
						r.watch(ctx)
					}
					for n := 1; ; n++ {
						if n > 100 {
							t.Fatal("a sweep has no end of statements")
						}
						r.say = func(context.Context, int, *Event) error { return Persistent(errors.New("not now")) }
						r.pay()
						r.pay()
						r.step(ran, ran)
						r.letters(2)
						execResource(t, r.Client, `UPDATE loom_dead_letters SET redrive_at = $1`, nowUTC().AddDate(-20, 0, 0))
						r.say = r.leads
						statements, at = 0, n
						sweep(hooked)
						through := statements < n
						if left := countResource(t, r.Client, `SELECT count(*) FROM loom_dead_letters WHERE redrives <> 0`); left != 0 {
							t.Fatalf("statement %d: a step of the ladder was taken", n)
						}
						r.lead()
						sweep(t.Context())
						r.ran(ran, ran) // in all
						r.letters(0)
						if through {
							if n < 5 {
								t.Fatalf("a sweep sent only %d statements", n-1)
							}
							return
						}
					}
				})
			}
		}
	})
}
