package loom

import (
	"context"
	"fmt"
	"strings"
)

// Work that keeps one connection and waits for another can stop for ever: once
// as many do so as the pool has connections, each waits for the others. A timer
// may (its command's handler runs in a transaction and may read through the
// client, and an Every function may open a transaction of its own), and so may
// the reaction of a process. So each of them takes a share before it can take
// its first connection, and there are fewer shares than connections: one is
// always left, and whoever gets it can finish (docs/cloud-run.md).
//
// Projections take none. A step of theirs does with one connection, so it ends
// by itself.

// timerConcurrencyMax is the most that Config.TimerConcurrency defaults to.
const timerConcurrencyMax = 8

// poolPlan is how a started client divides its pool.
type poolPlan struct {
	shares int // how many timers and reactions together
	timers int // how many of them may be timers
	steps  int // how many may be reactions; 0 if no process has local events
}

// poolShares is a poolPlan in use. Whoever waits for a share is served in turn. A
// client that was not started has none, and what it is made to do by hand waits
// for nothing.
type poolShares struct{ all, steps chan struct{} }

func (p poolPlan) open() *poolShares {
	return &poolShares{all: make(chan struct{}, p.shares), steps: make(chan struct{}, p.steps)}
}

// forTimer takes a share for one timer. The timer runner bounds how many ask.
func (s *poolShares) forTimer(ctx context.Context, waits func() (goesOn func())) (end func(), err error) {
	if s == nil {
		return func() {}, nil
	}
	return takeSlots(ctx, waits, s.all)
}

// tryTimer is forTimer for who does not wait. end does nothing without ok.
func (s *poolShares) tryTimer() (end func(), ok bool) {
	if s == nil {
		return func() {}, true
	}
	select {
	case s.all <- struct{}{}:
		return func() { <-s.all }, true
	default:
		return func() {}, false
	}
}

// forStep takes a share for one reaction of a process.
func (s *poolShares) forStep(ctx context.Context, waits func() (goesOn func())) (end func(), err error) {
	if s == nil {
		return func() {}, nil
	}
	return takeSlots(ctx, waits, s.steps, s.all)
}

// takeSlots takes one of each of slots, in this order. waits is called only if
// one of them is not free now, and what it answers once they are taken or ctx
// has ended.
func takeSlots(ctx context.Context, waits func() (goesOn func()), slots ...chan struct{}) (end func(), err error) {
	taken := 0
	end = func() {
		for ; taken > 0; taken-- {
			<-slots[taken-1]
		}
	}
	for _, s := range slots {
		select {
		case s <- struct{}{}:
			taken++
			continue
		default:
		}
		break
	}
	if taken == len(slots) {
		return end, nil
	}
	defer waits()()
	for _, s := range slots[taken:] {
		select {
		case s <- struct{}{}:
			taken++
		case <-ctx.Done():
			end()
			return nil, ctx.Err()
		}
	}
	return end, nil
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
// false if the process is no longer this instance's to run, which can only be
// found if it had to wait.
//
// Who waits here does nothing, so it holds up nobody: it lends its turn to the
// projections, and a leader that yields the lease does not wait for it.
func (c *Client) reactionShare(ctx context.Context) (end func(), ok bool, err error) {
	turn, _ := ctx.Value(stepTurnKey{}).(*stepTurn)
	waited, term := false, c.leader.term.Load()
	end, err = c.shares.forStep(ctx, func() func() {
		waited = true
		if turn != nil {
			turn.end()
		}
		c.procSteps.Add(-1)
		return func() { c.procSteps.Add(1) } // before the lease is read, as in processStep
	})
	if err != nil || !waited {
		return end, err == nil, err
	}
	if !c.leading() || !c.newest() || c.leader.term.Load() != term {
		end()
		return nil, false, nil
	}
	if turn != nil {
		if err := turn.take(ctx); err != nil {
			end()
			return nil, false, err
		}
	}
	return end, true, nil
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

// planPool divides the pool. It has to have the connections that are kept for
// good, one for each share, and one more. With that every lease gets its
// connection whatever the timers and the reactions do, and of those that wait
// for a second connection one always gets it. With one less, all of them can
// wait for each other for ever.
//
// What Config sets has to fit as it is, or Start refuses the pool. What it
// leaves open is made to fit: timers and reactions each have a share that the
// others cannot take, if there are two. If there is only one, they take turns.
func (c *Client) planPool(ctx context.Context, stands bool) (poolPlan, error) {
	kept, what := c.keptConnections(stands)
	var have int
	if c.pool != nil {
		have = int(c.pool.Config().MaxConns)
	} else {
		have = c.sqlite.Stats().MaxOpenConnections
	}
	room := have - kept - 1 // for shares

	// what has to fit side by side
	timers, steps, processes := max(1, c.timerConcurrency), 0, c.stepping()
	if processes > 0 {
		steps = 1
		if c.stepsAsked {
			steps = min(cap(c.stepSem), processes)
		}
	}
	need := timers + steps
	if timers == 1 && steps == 1 {
		need = 1 // in turn
	}
	if room < need {
		return poolPlan{}, fmt.Errorf("loom: this client may keep %d connections of its pool (%s), may run %s at a time, each of which may hold one, and needs one more to work with: MaxConns is %d, set it to at least %d%s",
			kept, what, sharers(timers, steps, need), have, kept+need+1, c.askedLess(need, kept))
	}

	// By default no more at once than when timers fired in turn: half the pool
	// for the processes, and one timer. The rest is for all other work.
	plan := poolPlan{shares: min(room, max(need, have/2+1)), timers: timers, steps: steps}
	if c.timerConcurrency == 0 {
		plan.timers = max(1, min(timerConcurrencyMax, have/2, plan.shares-steps))
	}
	if processes > 0 && !c.stepsAsked {
		plan.steps = max(1, min(cap(c.stepSem), processes, plan.shares-timers))
	}

	switch {
	case steps > 0 && plan.shares == 1:
		c.log.WarnContext(ctx, "the pool leaves room for one timer or one process reaction at a time, so a slow one delays all others: set MaxConns higher", "max_conns", have, "for_two", kept+3)
	case plan.timers == 1 && c.timerConcurrency == 0:
		c.log.WarnContext(ctx, "the pool leaves room for one timer at a time, so a slow one delays the rest: set MaxConns higher", "max_conns", have, "for_two", max(kept+steps+3, 2*(steps+1)))
	}
	return plan, nil
}

func sharers(timers, steps, need int) string {
	switch {
	case steps == 0:
		return fmt.Sprintf("%d of its timers", timers)
	case need == 1:
		return "1 of its timers and process reactions"
	}
	return fmt.Sprintf("%d of its timers and %d process reactions", timers, steps)
}

// askedLess names the settings that a smaller pool would do without.
func (c *Client) askedLess(need, kept int) string {
	if need == 1 {
		return ""
	}
	var asked []string
	if c.timerConcurrency > 1 {
		asked = append(asked, "Config.TimerConcurrency")
	}
	if c.stepsAsked && cap(c.stepSem) > 1 && c.stepping() > 1 {
		asked = append(asked, "Config.StepConcurrency")
	}
	return fmt.Sprintf(", or %s lower (with 1, a pool of %d is enough)", strings.Join(asked, " and "), kept+2)
}
