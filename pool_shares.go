package loom

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
)

// Work that keeps one connection and waits for another can stop for ever: once
// as many do so as the pool has connections, each waits for the others. A timer
// may (its command's handler runs in a transaction and may read through the
// client, and an Every function may open a transaction of its own), and so may
// the reaction of a process.
//
// One timer fires at a time, and beside that as many processes react as Config.StepConcurrency lets step. That is
// so on every pool and on both stores, as up to v0.223.0, and neither ever waits for the other: one may be waiting
// for what the other does. Timers may wait for each other in the same way, through what their own code waits for,
// and no count of connections can rule that out. So more of them fire at once only if a service asks for it with
// Config.TimerConcurrency, and then only if the pool still has a connection to work with when all timers and
// reactions have what they may hold (needs, in planPool).
//
// Both keep their place until what they did is recorded. A statement needs one connection,
// but it can wait for a row that a command under way has locked. If it were not counted,
// it could hold the connection that this command waits for.
//
// Projections are not counted. A step of theirs does with one connection, so it ends
// by itself.

// heldConnections is how many connections a timer or a reaction may hold at once on PostgreSQL: a transaction of its
// own, and that of a command that it dispatches, which may wait for a lock. On SQLite Loom
// opens the connections, and neither has a way to them.
const heldConnections = 2

// poolPlan is how a started client divides its pool.
type poolPlan struct {
	timers int // how many fire at a time
	steps  int // how many processes react at a time; 0 if none has local events
}

// poolShares is a poolPlan in use. Whoever waits for a share is served in turn. A
// client that was not started has none, and what it is made to do by hand waits
// for nothing.
type poolShares struct {
	timers, steps chan struct{}
	waiting       atomic.Int64 // how many wait for a timer's
}

func (p poolPlan) open() *poolShares {
	return &poolShares{timers: make(chan struct{}, p.timers), steps: make(chan struct{}, p.steps)}
}

// forTimer takes the share of one timer.
func (s *poolShares) forTimer(ctx context.Context, waits func() (goesOn func())) (end func(), err error) {
	if s == nil {
		return func() {}, nil
	}
	return take(ctx, func() func() {
		s.waiting.Add(1)
		goesOn := waits()
		return func() { s.waiting.Add(-1); goesOn() }
	}, s.timers)
}

// wanted says whether somebody waits for a timer's share that another one has.
func (s *poolShares) wanted() bool { return s != nil && s.waiting.Load() > 0 }

// forStep takes the share of one reaction of a process.
func (s *poolShares) forStep(ctx context.Context, waits func() (goesOn func())) (end func(), err error) {
	if s == nil {
		return func() {}, nil
	}
	return take(ctx, waits, s.steps)
}

// take takes a slot. waits is called only if none is free now, and what it answers once one is
// taken or ctx has ended.
func take(ctx context.Context, waits func() (goesOn func()), slots chan struct{}) (end func(), err error) {
	taken := true
	end = func() { // again does nothing
		if taken {
			<-slots
		}
		taken = false
	}
	select {
	case slots <- struct{}{}:
		return end, nil
	default:
	}
	defer waits()()
	select {
	case slots <- struct{}{}:
		return end, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// stepTurn is a runner's place among those that Config.StepConcurrency lets
// step at once.
type stepTurn struct {
	slots chan struct{}
	held  bool
}

type stepTurnKey struct{}

func (t *stepTurn) take(ctx context.Context) error {
	select {
	case t.slots <- struct{}{}:
		t.held = true
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *stepTurn) end() {
	if t.held {
		<-t.slots
		t.held = false
	}
}

// reactionShare waits for a share for a process step's next reaction. ok is
// false if leads says that the process is no longer this instance's to run, which
// is only asked if it had to wait.
//
// Who waits here does nothing, so it holds up nobody: it lends its turn to the
// projections, and a leader that yields the lease does not wait for it.
func (c *Client) reactionShare(ctx context.Context, leads func() bool) (end func(), ok bool, err error) {
	turn, _ := ctx.Value(stepTurnKey{}).(*stepTurn)
	waited := false
	end, err = c.shares.forStep(ctx, func() func() {
		waited = true
		if turn != nil {
			turn.end()
		}
		c.procSteps.Add(-1)
		return func() {}
	})
	if !waited {
		return end, err == nil, err
	}
	if err == nil && turn != nil && leads() {
		if err = turn.take(ctx); err != nil {
			end()
		}
	}
	c.procSteps.Add(1) // before the lease is read, as in processStep
	if err != nil {
		return nil, false, err
	}
	if !leads() {
		end()
		return nil, false, nil
	}
	return end, true, nil
}

// withShare has a process step do something with a share. ok is as reactionShare has it.
func (c *Client) withShare(ctx context.Context, leads func() bool, do func() error) (ok bool, err error) {
	end, ok, err := c.reactionShare(ctx, leads)
	if err != nil || !ok {
		return ok, err
	}
	defer end()
	return true, do()
}

// keptConnections is what this client keeps of its pool for as long as it runs
// or leads. A client that may find resources later counts the lease for them.
func (c *Client) keptConnections(stands bool) (n int, what string) {
	var each []string
	if c.pool != nil {
		each = append(each, "one to LISTEN")
	}
	if stands {
		each = append(each, "one for the process lease")
	}
	if c.pool != nil && c.runsResources() && !c.localResources() {
		each = append(each, "one for the resource lease")
	}
	return len(each), strings.Join(each, ", ")
}

// stepping is how many processes react to this service's own events. Each does
// so to one event at a time.
func (c *Client) stepping() (n int) {
	for _, p := range c.reg.Processes {
		if local, _ := c.splitSubscriptions(p); len(local) > 0 {
			n++
		}
	}
	return n
}

// outsideThePlan names what reacts or dispatches in the background without a share. The plan cannot count
// it: a bus may bring any number of deliveries at once. Requests and batches are not here, since
// nothing says before they come that a client has them (docs/cloud-run.md).
func (c *Client) outsideThePlan() (what []string) {
	if slices.ContainsFunc(c.reg.Processes, func(p *ReactorDef) bool {
		_, foreign := c.splitSubscriptions(p)
		return len(foreign) > 0
	}) {
		what = append(what, "deliveries from the bus")
	}
	if len(c.ladder) > 0 {
		what = append(what, "redrives of Config.RedriveLadder")
	}
	if c.loops() {
		what = append(what, "looks of loops")
	}
	return what
}

// planPool divides the pool. As many processes react at a time as in v0.223.0, whatever Config.TimerConcurrency
// says: one reaction may be waiting for another. Beside them one timer fires, or more, up to that setting, if it is set
// and the pool has room for them (needs). A setting that does not fit is lowered, with a warning.
//
// What reacts outside the plan (outsideThePlan) comes on top of more than one timer. No size of pool is enough for any
// number of them, so who sets it has to add what they need, and a line in the log says how much.
//
// A Config.StepConcurrency above 1 has to fit, or Start refuses the pool. Otherwise it takes any pool with a
// connection for one timer and one for a reaction, as v0.223.0 did. If that leaves none to work with, handlers
// that wait for a second connection can take all of them and wait for ever, as they
// could there. Start logs a warning then.
func (c *Client) planPool(ctx context.Context, stands bool) (poolPlan, error) {
	kept, what := c.keptConnections(stands)
	have, holds := 0, heldConnections
	if c.pool != nil {
		have = int(c.pool.Config().MaxConns)
	} else {
		have, holds = c.sqlite.Stats().MaxOpenConnections, 1
	}
	processes := c.stepping()
	// needs is the least pool for these. With more than one timer they cannot wait for each other for ever. Proof:
	// each of them holds two connections at most (heldConnections) when it waits. So if all of them wait, the pool still
	// has one, and whoever waits for a connection gets it, reads, and gives it back. The others wait for rows. Whoever has such a row
	// waits for a row too, and PostgreSQL ends a circle of those, or for a connection, and goes on. So one always goes on.
	// The timers include the writing of the schedules, which holds one and waits for a row: it
	// takes the slot and the share of one (timerRunner.writeSchedules). On top of them it would take the last connection.
	// With one timer it is the count of v0.223.0, one for each, which leaves the limits in docs/cloud-run.md.
	needs := func(timers, steps int) int {
		if timers > 1 {
			return kept + holds*(steps+timers) + 1
		}
		return kept + steps + timers + 1
	}

	plan := poolPlan{timers: 1, steps: min(cap(c.stepSem), processes)}
	least := kept + 2 // one for a timer, and one for a reaction or to work with
	if c.stepsAsked && plan.steps > 1 {
		least = needs(1, plan.steps)
	}
	if have < least {
		reacts, lower := "", ""
		if processes > 0 {
			reacts = " and 1 process reaction"
		}
		if least > kept+2 {
			reacts = fmt.Sprintf(" and %d process reactions", plan.steps)
			lower = fmt.Sprintf(", or Config.StepConcurrency lower (with 1, a pool of %d is enough)", kept+2)
		}
		return poolPlan{}, fmt.Errorf("loom: this client may keep %d connections of its pool (%s), and may run 1 of its timers%s at a time, which may hold connections and wait for one more: MaxConns is %d, set it to at least %d%s",
			kept, what, reacts, have, least, lower)
	}

	outside := strings.Join(c.outsideThePlan(), ", ")
	for plan.timers < c.timerConcurrency && needs(plan.timers+1, plan.steps) <= have {
		plan.timers++
	}
	// room is the least pool from this size on that has room for them, and for the steps it gets then.
	room := func(timers int) int {
		for size := have; ; size++ {
			steps := cap(c.stepSem)
			if !c.stepsAsked {
				steps = max(2, size/2)
			}
			if needs(timers, min(steps, processes)) <= size {
				return size
			}
		}
	}
	var warns []string
	attrs := []any{"max_conns", have}
	if plan.timers < c.timerConcurrency {
		warns = append(warns, "the pool has no room for Config.TimerConcurrency beside what else needs connections, so fewer timers fire at a time")
		attrs = append(attrs, "asked", c.timerConcurrency, "timers", plan.timers, "enough_for_asked", room(c.timerConcurrency))
	}
	if enough := room(1); plan.timers == 1 && enough > have {
		warns = append(warns, "handlers that read through the client in their transaction can take every connection of this pool and wait for each other for ever")
		attrs = append(attrs, "enough", enough, "enough_with_step_concurrency_1", needs(1, 1))
	}
	if plan.timers > 1 && outside != "" && c.pool != nil {
		c.log.InfoContext(ctx, "more than one timer fires at a time, and what reacts outside the process steps comes on top: add to MaxConns for each that can run at once",
			"outside", outside, "add_for_each", heldConnections, "max_conns", have, "timers", plan.timers)
	}
	if len(warns) > 0 {
		c.log.WarnContext(ctx, strings.Join(warns, ", and ")+": set MaxConns higher", attrs...)
	}
	if c.timerConcurrency == 0 && c.mayFireTimers(ctx) {
		var attrs []any
		if c.pool != nil {
			attrs = append(attrs, "max_conns", have, "for_two", room(2))
		}
		if outside != "" {
			attrs = append(attrs, "outside", outside)
		}
		c.log.InfoContext(ctx, "this client fires one timer at a time, and a slow one delays the rest: set Config.TimerConcurrency above 1 to fire them side by side", attrs...)
	}
	return plan, nil
}

// mayFireTimers says whether this client has anything to fire: schedules or functions, processes, which may arm
// timers and retry with one, transfers that time out, or timers in the store. If it cannot look there it may.
func (c *Client) mayFireTimers(ctx context.Context) (may bool) {
	if len(c.allSchedules()) > 0 || len(c.reg.Processes) > 0 || slices.ContainsFunc(c.reg.Ledgers, func(l *LedgerDef) bool {
		return slices.ContainsFunc(l.Transfers, func(t LedgerTransferDef) bool { return t.Timeout > 0 })
	}) {
		return true
	}
	err := c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_timers WHERE service=$1)`, c.reg.Service).Scan(&may)
	return may || err != nil
}
