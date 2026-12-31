package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/replay"
)

func init() { replay.RegisterOpener(newReplayClient) }

// replayRun does the work of a client's runners in one goroutine, always in
// the same order, on a simulated clock that starts when the fixture was
// captured. It is what makes two replays of one fixture equal.
type replayRun struct {
	c     *Client
	i     *isolation
	clock *faultschedule.Clock
	steps []replayStep
	began time.Time // as the clock was made

	deadlines []replay.Deadline
	seen      map[string]bool // the deadlines collected
}

type replayStep struct {
	runner string
	step   func(context.Context) (int, error)
}

// newReplayClient migrates an empty store, loads the fixture into it, and
// answers a client on it that makes no live call. A store with data is refused
// before there is a client, and so before anything can write to it.
func newReplayClient(ctx context.Context, cfg Config, f *InstanceFixture) (_ *Client, _ *replay.Driver, err error) {
	if f == nil {
		return nil, nil, errors.New("loom: replay: no fixture")
	}
	clock := faultschedule.NewClock(f.At)
	i := &isolation{refused: map[replay.Call]int{}, effects: map[[2]string]effectAsked{}, offered: map[string]bool{},
		now: func() time.Time { return clock.Now().UTC().Truncate(time.Microsecond) }}
	if cfg, err = isolatedConfig(cfg, i, f); err != nil {
		return nil, nil, err
	}
	if err := refuseUsedStore(ctx, cfg); err != nil {
		return nil, nil, err
	}
	c, err := newSimulatedClient(cfg, clock)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, c.Close(context.WithoutCancel(ctx)))
		}
	}()
	c.isolated = i
	if err := c.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	if err := c.LoadFixture(ctx, f); err != nil {
		return nil, nil, err
	}
	r := &replayRun{c: c, i: i, clock: clock, began: clock.Now(), seen: map[string]bool{}}
	if err := r.start(ctx, f.Head); err != nil {
		return nil, nil, err
	}
	return c, &replay.Driver{Run: r.run, Record: r.record, Now: i.now}, nil
}

// start prepares what Client.Start would, in the same way.
func (r *replayRun) start(ctx context.Context, head int64) error {
	c := r.c
	c.leader.Store(true)
	c.fan.setHead(math.MaxInt64) // nothing is tailed: every step reads the log
	for _, p := range c.reg.Projections {
		name := "projection:" + p.Name
		r.steps = append(r.steps, replayStep{name, c.projectionStep(p, newRunnerPos(name, nil))})
	}
	for _, p := range c.reg.Processes {
		local, foreign := c.splitSubscriptions(p)
		if len(local) > 0 {
			if err := c.seedProcessCheckpoint(ctx, p, head); err != nil {
				return err
			}
			name := "process:" + p.Name
			r.steps = append(r.steps, replayStep{name, c.processStep(p, local, newRunnerPos(name, nil))})
		}
		if len(foreign) > 0 {
			if err := c.subscribeForeign(ctx, p, foreign); !errors.Is(err, ErrLiveCallRefused) {
				return fmt.Errorf("loom: replay: a subscription of %s was not refused: %w", p.Name, err)
			}
		}
	}
	if err := c.subscribeProjectionInbox(ctx, nil); err != nil && !errors.Is(err, ErrLiveCallRefused) {
		return err
	}
	r.steps = append(r.steps,
		replayStep{"timers", r.fireTimer},
		replayStep{"loops", r.look},
		replayStep{"batches", c.batchTurn},
		replayStep{"relay", r.relay},
		replayStep{"resources", r.workResources},
		replayStep{"watchdog", r.watch},
	)
	if err := c.releaseVersionHolds(ctx, true); err != nil {
		return err
	}
	if err := c.resumeDeliveries(ctx); err != nil {
		return err
	}
	return r.collect(ctx)
}

// replayRounds bounds how often everything is done at one instant. Only a
// build that keeps causing work for itself without any delay gets there.
const replayRounds = 10000

// run does all that is due, moves the clock to what is due next, and so on
// for span of the replay's time. It ends at that time, with nothing left that is due by then. The
// stores keep whole microseconds, and so does the replay's time: a part of one is cut off span, since
// no time that it leads to could be told from the one before.
func (r *replayRun) run(ctx context.Context, span time.Duration) error {
	if span < 0 {
		return errors.New("loom: replay: cannot run backwards")
	}
	end := r.i.now().Add(span.Truncate(time.Microsecond))
	if end.Sub(r.began) == math.MaxInt64 { // which is what Sub says of anything longer
		return fmt.Errorf("loom: replay: a run of %s would end more than %s after the capture, which is as far as its clock goes", span, time.Duration(math.MaxInt64))
	}
	for {
		if err := r.settle(ctx); err != nil {
			return err
		}
		next, err := r.next(ctx)
		if err != nil {
			return err
		}
		now := r.i.now()
		if !now.Before(end) {
			return nil
		}
		if next.IsZero() || next.After(end) {
			next = end
		}
		r.clock.Jump(next.Sub(r.clock.Now()))
	}
}

// settle repeats every step until none has work left at this instant. A step
// that fails may have made work for the others before that, so they get another turn, and so does it, as
// a runner does at its next poll. If it only fails again it is left at that until the next instant.
func (r *replayRun) settle(ctx context.Context) error {
	failed := map[string]bool{}
	for range replayRounds {
		worked := false
		for _, s := range r.steps {
			n, err := s.step(ctx)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			did := n > 0
			if err != nil && !failed[s.runner] {
				failed[s.runner], did = true, true
				r.i.failed(s.runner, err)
			}
			if did {
				worked = true
				if err := r.collect(ctx); err != nil {
					return err
				}
			}
		}
		if !worked {
			return nil
		}
	}
	return fmt.Errorf("loom: replay: there is still work after %d rounds at %s", replayRounds, r.i.now().Format(time.RFC3339Nano))
}

// fireTimer fires the timers that are due, one after another. One that fails keeps no other from firing.
func (r *replayRun) fireTimer(ctx context.Context) (n int, err error) {
	t := r.c.newTimerRunner(1)
	for {
		if e := t.fillAll(ctx); e != nil || len(t.firing) == 0 {
			return n, errors.Join(err, e)
		}
		select {
		case f := <-t.done:
			if f.err != nil {
				err = errors.Join(err, fmt.Errorf("timer %s: %w", f.row.key, f.err))
			}
			t.finished(f)
			if _, still := t.firing[f.row.key]; !still && !f.lost && f.err == nil {
				n++
			}
		case <-ctx.Done():
			return n, ctx.Err()
		}
	}
}

// look makes the first look that is due.
func (r *replayRun) look(ctx context.Context) (int, error) {
	c := r.c
	var in loopInstance
	err := c.db.QueryRow(ctx, `SELECT aggregate_type, namespace, aggregate_id FROM loom_loop_due
		WHERE service=$1 AND next_look <= now() AND (leased_until IS NULL OR leased_until < now()) AND `+loopRetryReady+`
		ORDER BY next_look, aggregate_type, namespace, aggregate_id LIMIT 1`, c.reg.Service).Scan(&in.aggregate, &in.namespace, &in.id)
	if errors.Is(err, ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	l, claimed, err := c.claimLook(ctx, in, c.workflowNow().Add(loopLease))
	if err != nil || !claimed {
		return 0, err
	}
	if err := c.look(ctx, l); err != nil {
		// The row has its next look already, so the others go on.
		r.i.failed("loop:"+in.aggregate+"/"+in.id.String(), err)
	}
	return 1, nil
}

// relay offers each unpublished event to the bus once. It is refused, so the
// row stays as it was.
func (r *replayRun) relay(ctx context.Context) (int, error) {
	rows, err := r.c.db.Query(ctx, `SELECT id, envelope FROM loom_outbox WHERE service=$1 AND published_at IS NULL ORDER BY id`, r.c.reg.Service)
	if err != nil {
		return 0, err
	}
	envelopes, err := collectRows(rows, func(row ScanRow) (env Envelope, err error) {
		var id int64
		var raw []byte
		if err := row.Scan(&id, &raw); err != nil {
			return env, err
		}
		return env, json.Unmarshal(raw, &env)
	})
	if err != nil {
		return 0, err
	}
	for _, env := range envelopes {
		if r.i.first(fmt.Sprintf("bus %s:%d", env.Service, env.GlobalSeq)) {
			if err := r.c.bus.Publish(ctx, &env); !errors.Is(err, ErrLiveCallRefused) {
				return 0, fmt.Errorf("loom: replay: a publish was not refused: %w", err)
			}
		}
	}
	return 0, nil
}

// workResources asks for the driver call that each attempt needs next, once.
// It is refused, and the attempt stays as it was: a refusal says nothing of
// the instance, and must not become an observation.
func (r *replayRun) workResources(ctx context.Context) (int, error) {
	c := r.c
	due, err := c.dueResourceAttempts(ctx, math.MaxInt32)
	if err != nil {
		return 0, err
	}
	for _, a := range due {
		d, key := c.resourceDrivers[a.driver], a.key(c.reg.Service)
		h := ResourceHandle{Key: key, Ref: a.ref}
		op, call := "find", func() error { _, _, err := c.findResource(ctx, d, key); return err }
		switch {
		case a.desired == resourceRelease && len(a.ref) > 0:
			op, call = "stop", func() error { return c.stopInstance(ctx, d, h) }
		case !a.uncertainStart && a.status == ResourceRequested && a.desired == resourceRelease:
			continue // never started: a release of it calls nobody
		case !a.uncertainStart && a.status == ResourceRequested:
			op, call = "start", func() error { _, err := c.startInstance(ctx, d, key, a.spec); return err }
		case len(a.ref) > 0:
			op, call = "alive", func() error { _, err := c.resourceAlive(ctx, d, h); return err }
		}
		if r.i.first("resource " + op + " " + a.driver + " " + a.outside) {
			if err := call(); !errors.Is(err, ErrLiveCallRefused) {
				return 0, fmt.Errorf("loom: replay: %s of %s was not refused: %w", op, a.outside, err)
			}
		}
	}
	return 0, nil
}

// watch is one sweep of the watchdog, in the order of Client.watch. A sweep that fails keeps none of the others from its turn, as there.
// Its work is the letters that it redrives and those that it tells the hooks of: each sweep takes
// one page, and there may be more. checkLag goes through all runners.
func (r *replayRun) watch(ctx context.Context) (n int, err error) {
	if !r.c.watching() {
		return 0, nil
	}
	for _, sweep := range []func(context.Context) (int, error){
		r.c.stepLadder, r.c.tellDeadLetters, func(ctx context.Context) (int, error) { return 0, r.c.checkLag(ctx) }, r.c.tellInDoubt,
	} {
		did, e := sweep(ctx)
		n, err = n+did, errors.Join(err, e)
	}
	return n, err
}

// refusedCall reports that err comes from a call this replay refused.
func (c *Client) refusedCall(err error) bool {
	return c.isolated != nil && errors.Is(err, ErrLiveCallRefused)
}

// refuseOffer offers an agent request to the replay's Mesh, which refuses it.
// The request stays open, so it is asked for once.
func (c *Client) refuseOffer(ctx context.Context, r AgentRecord) {
	o, err := r.MeshOffer(c.reg.Service)
	if err != nil {
		if c.isolated.first("agent " + r.IdempotencyKey(c.reg.Service)) {
			c.isolated.failed("agent:"+r.Name, err)
		}
		return
	}
	if c.isolated.first("agent " + o.IdempotencyKey) {
		_, _ = c.mesh.OfferJob(ctx, o)
	}
}

// next is the first time after now at which something is due, or zero. It is that of a look, a timer, a
// letter to redrive or a batch, and for each the first at which the condition of whoever claims it holds,
// also if a process had claimed it when it was captured. The calls to drivers and hooks are asked for at the
// next of these or at the end: they are refused, and nothing comes of them.
func (r *replayRun) next(ctx context.Context) (next time.Time, err error) {
	now := r.i.now()
	take := func(at time.Time) {
		if at.After(now) && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	service := r.c.reg.Service
	rows, err := r.c.db.Query(ctx, `SELECT next_look, leased_until, workflow_retry_at, workflow_failure IS NOT NULL, parked FROM loom_loop_due WHERE service=$1`, service)
	if err != nil {
		return next, err
	}
	if _, err := collectRows(rows, func(row ScanRow) (_ struct{}, err error) {
		var look time.Time
		var leased, retry *time.Time
		var classified, parked bool
		if err := row.Scan(&look, &leased, &retry, &classified, &parked); err != nil {
			return struct{}{}, err
		}
		if classified && parked {
			return struct{}{}, nil // held until somebody resumes it
		}
		if classified && retry != nil && retry.After(look) {
			look = *retry
		}
		if leased != nil && !leased.Before(look) {
			look = leased.Add(time.Microsecond) // a claim holds until just after it
		}
		take(look)
		return struct{}{}, nil
	}); err != nil {
		return next, err
	}
	type source struct {
		query string
		after time.Duration // from the time read until it is due
	}
	sources := []source{
		{`SELECT fire_at FROM loom_timers WHERE service=$1`, 0},
		// a claim lapses just after its time (batchStep)
		{`SELECT claimed_at FROM loom_batch_items WHERE service=$1 AND status='working' AND claimed_at IS NOT NULL ORDER BY claimed_at LIMIT 1`, batchStaleReclaim + time.Microsecond},
	}
	if len(r.c.ladder) > 0 {
		sources = append(sources,
			source{`SELECT redrive_at FROM loom_dead_letters WHERE service=$1 AND redrive_at IS NOT NULL AND (redriving_until IS NULL OR redriving_until <= redrive_at)`, 0},
			source{`SELECT redriving_until FROM loom_dead_letters WHERE service=$1 AND redriving_until > redrive_at`, 0})
	}
	for _, s := range sources {
		rows, err := r.c.db.Query(ctx, s.query, service)
		if err != nil {
			return next, err
		}
		times, err := collectRows(rows, func(row ScanRow) (at time.Time, err error) { return at, row.Scan(&at) })
		if err != nil {
			return next, err
		}
		for _, at := range times {
			take(at.Add(s.after))
		}
	}
	return next, nil
}

// collect notes the deadlines that stand now and were not seen before.
func (r *replayRun) collect(ctx context.Context) error {
	c, service, now := r.c, r.c.reg.Service, r.i.now()
	add := func(in replay.Instance, kind, name, status string, at time.Time) {
		key := strings.Join([]string{in.Aggregate, in.Namespace, in.ID, kind, name, status, at.UTC().Format(time.RFC3339Nano)}, "\x00")
		if !r.seen[key] {
			r.seen[key] = true
			r.deadlines = append(r.deadlines, replay.Deadline{Instance: in, Kind: kind, Name: name, Status: status, At: at.UTC(), Seen: now})
		}
	}
	instance := func(aggregate, namespace string, id uuid.UUID) replay.Instance {
		return replay.Instance{Aggregate: aggregate, Namespace: namespace, ID: id.String()}
	}
	each := func(query string, scan func(ScanRow) error) error {
		rows, err := c.db.Query(ctx, query, service)
		if err != nil {
			return err
		}
		_, err = collectRows(rows, func(row ScanRow) (struct{}, error) { return struct{}{}, scan(row) })
		return err
	}
	if err := each(`SELECT aggregate_type, namespace, aggregate_id, next_look, waits, parked FROM loom_loop_due WHERE service=$1`, func(row ScanRow) error {
		var aggregate, namespace string
		var id uuid.UUID
		var next time.Time
		var raw []byte
		var parked bool
		if err := row.Scan(&aggregate, &namespace, &id, &next, &raw, &parked); err != nil {
			return err
		}
		status := ""
		if parked {
			status = "parked"
		}
		add(instance(aggregate, namespace, id), "look", "", status, next)
		var waits []Wait
		if err := json.Unmarshal(raw, &waits); err != nil {
			return err
		}
		for _, w := range waits {
			add(instance(aggregate, namespace, id), "wait", w.Name, w.Owner, w.Deadline)
		}
		return nil
	}); err != nil {
		return err
	}
	named := func(kind string) func(ScanRow) error {
		return func(row ScanRow) error {
			var aggregate, namespace, name, status string
			var id uuid.UUID
			var at time.Time
			if err := row.Scan(&aggregate, &namespace, &id, &name, &status, &at); err != nil {
				return err
			}
			add(instance(aggregate, namespace, id), kind, name, status, at)
			return nil
		}
	}
	if err := each(`SELECT aggregate_type, namespace, aggregate_id, name, status, deadline FROM loom_approvals WHERE service=$1`, named("approval")); err != nil {
		return err
	}
	if err := each(`SELECT aggregate_type, namespace, aggregate_id, name, status, deadline FROM loom_agents WHERE service=$1`, named("agent")); err != nil {
		return err
	}
	if err := each(`SELECT aggregate_type, namespace, aggregate_id, 'ending', 'open', deadline FROM loom_resource_endings
		WHERE service=$1 AND escalated_at IS NULL AND completed_at IS NULL`, named("ending")); err != nil {
		return err
	}
	asked, err := r.c.askedCommands(ctx, r.c.db)
	if err != nil {
		return err
	}
	if err := each(`SELECT `+r.c.timerSQL().namespace+`, `+r.c.timerSQL().target+`, key, command_type, fire_at, command_version, command FROM loom_timers WHERE service=$1`, func(row ScanRow) error {
		var namespace, target, key, command string
		var at time.Time
		var version int
		var stored []byte
		if err := row.Scan(&namespace, &target, &key, &command, &at, &version, &stored); err != nil {
			return err
		}
		if target == "" || slices.Contains(asked, command) { // as isAsked
			if to, _, ok := r.c.storedTarget(command, version, stored); ok {
				namespace = to
			}
		}
		add(replay.Instance{Namespace: namespace}, "timer", key, command, at)
		return nil
	}); err != nil {
		return err
	}
	return each(`SELECT aggregate_type, namespace, aggregate_id, operation_id, state FROM loom_operation_runs WHERE service=$1`, func(row ScanRow) error {
		var aggregate, namespace, operation string
		var id uuid.UUID
		var raw []byte
		if err := row.Scan(&aggregate, &namespace, &id, &operation, &raw); err != nil {
			return err
		}
		var run OperationControlledRun
		if err := json.Unmarshal(raw, &run); err != nil {
			return err
		}
		for _, child := range run.Children {
			status := string(child.Status)
			if control := run.Controls[child.ID]; control != "" {
				status += ", " + string(control)
			}
			add(instance(aggregate, namespace, id), "operation", operation+"/"+child.ID, status, child.Deadline)
		}
		return nil
	})
}

// record is what the replay did so far.
func (r *replayRun) record(ctx context.Context) (*replay.Record, error) {
	rec := &replay.Record{Refused: r.i.calls(), Deadlines: slices.Clone(r.deadlines)}
	rows, err := r.c.db.Query(ctx, `SELECT scope, key, COALESCE(provider_key, ''), status, result FROM loom_effects WHERE service=$1`, r.c.reg.Service)
	if err != nil {
		return nil, err
	}
	if rec.Effects, err = collectRows(rows, func(row ScanRow) (e replay.Effect, err error) {
		var result []byte
		if err := row.Scan(&e.Scope, &e.Key, &e.ProviderKey, &e.Status, &result); err != nil {
			return e, err
		}
		e.Result = result
		return e, nil
	}); err != nil {
		return nil, err
	}
	r.i.mu.Lock()
	rec.Commands = slices.Clone(r.i.commands)
	rec.Failures = slices.Clone(r.i.failures)
	for at, asked := range r.i.effects {
		i := slices.IndexFunc(rec.Effects, func(e replay.Effect) bool { return e.Scope == at[0] && e.Key == at[1] })
		if i < 0 {
			i = len(rec.Effects)
			rec.Effects = append(rec.Effects, replay.Effect{Scope: at[0], Key: at[1], ProviderKey: asked.provider, Status: replay.EffectNew})
		}
		rec.Effects[i].Refused, rec.Effects[i].Replayed = asked.refused, asked.replayed
	}
	r.i.mu.Unlock()

	rows, err = r.c.db.Query(ctx, `SELECT aggregate_type, namespace, aggregate_id, state FROM loom_operation_repairs WHERE service=$1`, r.c.reg.Service)
	if err != nil {
		return nil, err
	}
	if rec.Repairs, err = collectRows(rows, func(row ScanRow) (out replay.Repair, err error) {
		var id uuid.UUID
		var raw []byte
		if err := row.Scan(&out.Aggregate, &out.Namespace, &id, &raw); err != nil {
			return out, err
		}
		repair, err := decodeOperationRepair(raw)
		if err != nil {
			return out, err
		}
		out.ID, out.OperationID, out.InputDigest = id.String(), repair.OperationID, repair.InputDigest
		out.ReplacementID, out.ReplacementDigest = repair.ReplacementID, repair.ReplacementDigest
		for _, f := range repair.Findings {
			out.Findings = append(out.Findings, f.ID)
		}
		return out, nil
	}); err != nil {
		return nil, err
	}
	rec.Sort()
	return rec, nil
}
