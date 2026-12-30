package loom

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Status is what a service's background work is doing right now: which
// instance leads its processes, how far each projection and process is
// behind the log, and what is waiting — timers, effects, the outbox,
// dead letters, held plans. It is read from the database, so any
// instance answers for the whole service, not for itself.
type Status struct {
	Service string `json:"service"`
	// Latest is the newest event's position in the log.
	Latest int64 `json:"latest"`
	// Lease is the instance running the service's processes.
	Lease LeaseStatus `json:"lease"`
	// Instances is the builds with a live instance, newest first: after
	// a deploy, the old revision's line is how long it lingers. Only
	// the newest fires timers. Empty for a service with no generation.
	Instances []InstanceStatus `json:"instances"`
	// HereNewest is whether the instance that answered is of the newest
	// generation alive, as it last saw: false on an old revision's
	// instance once it has learned of the deploy, and from then it
	// leaves timers, batches and projections to the newer build.
	HereNewest bool `json:"here_newest"`
	// HereGenerationStale means work is paused for an expired/missing
	// successful generation check, not because a newer build was observed.
	HereGenerationStale bool       `json:"here_generation_stale"`
	HereLastBeat        *time.Time `json:"here_last_beat,omitempty"`
	// Runners is every projection and process with its position.
	Runners []RunnerStatus `json:"runners"`
	// Behind counts the runners with events still to handle, and Stalled
	// those halted on one they cannot.
	Behind  int `json:"behind"`
	Stalled int `json:"stalled"`

	// Claims is the work held under a lease now, and which client holds
	// it. None is left of a client that Close has shut down.
	Claims []ClaimStatus `json:"claims"`

	Timers TimerStatus `json:"timers"`
	// Schedules is the commands dispatched on an interval, and when
	// each is next due.
	Schedules []ScheduleStatus `json:"schedules"`
	// Loops is the durable backlog of active @loop instances.
	Loops LoopsStatus `json:"loops"`
	// EffectsRunning and EffectsFailed count journaled outside calls in
	// flight and given up on.
	EffectsRunning int64 `json:"effects_running"`
	EffectsFailed  int64 `json:"effects_failed"`
	// OutboxDepth is events not yet published to the bus, and
	// OutboxOldest when the oldest of them was written.
	OutboxDepth  int64      `json:"outbox_depth"`
	OutboxOldest *time.Time `json:"outbox_oldest,omitempty"`
	// DeadLetters counts what was parked for a person to look at.
	DeadLetters int64 `json:"dead_letters"`
	// Plans counts commands held for RunPlan and not yet expired.
	Plans int64 `json:"plans"`
}

// LeaseStatus is who holds the process lease (election.go).
type LeaseStatus struct {
	// Needed is whether the service has processes that react to its own
	// events: only those run under the lease. A service with none
	// elects nobody, and Held is false for it by design.
	Needed bool `json:"needed"`
	// Held is false when no instance leads: where a lease is Needed,
	// nothing is reacting to local events until one takes it.
	Held bool `json:"held"`
	// Generation and Revision are the leader's build, as its lease
	// session names it; zero and empty for a leader with no generation.
	Generation int64  `json:"generation,omitempty"`
	Revision   string `json:"revision,omitempty"`
	// Yielding marks a leader handing over to a newer generation.
	Yielding bool `json:"yielding,omitempty"`
	// Here is whether the instance that answered is the leader, and
	// HereGeneration and HereRevision that instance's own build: a
	// leader on an older build than the one answering is a deploy whose
	// hand-over has not happened.
	Here           bool   `json:"here"`
	HereGeneration int64  `json:"here_generation,omitempty"`
	HereRevision   string `json:"here_revision,omitempty"`
}

// TimerStatus is the pending schedule.
type TimerStatus struct {
	Pending int64 `json:"pending"`
	// Overdue is those whose time has passed and have not fired, and
	// OldestDue the earliest fire time of any.
	Overdue   int64      `json:"overdue"`
	OldestDue *time.Time `json:"oldest_due,omitempty"`
}

// RunnerStatus is one projection or process against the log.
type RunnerStatus struct {
	Runner string `json:"runner"`
	// Kind: projection | process | process(bus) — bus consumers have no
	// checkpoint, they dedup instead.
	Kind      string     `json:"kind"`
	Seq       int64      `json:"seq"`
	Latest    int64      `json:"latest"`
	Lag       int64      `json:"lag"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
	// BehindSince is when the oldest event this runner has not handled
	// was written: how long it has been behind, where Lag is how far.
	// Nil for a runner that is caught up.
	BehindSince *time.Time `json:"behind_since,omitempty"`
	// Stalled: a projection halted on an event it cannot fold or write —
	// FailingSeq is that event, LastError why, StalledSince the first
	// failure. POST /runners/{name}/skip parks it and moves on.
	Stalled      bool       `json:"stalled"`
	FailingSeq   int64      `json:"failing_seq,omitempty"`
	Attempts     int        `json:"attempts,omitempty"`
	LastError    string     `json:"last_error,omitempty"`
	StalledSince *time.Time `json:"stalled_since,omitempty"`
}

// LoopsStatus counts durable @loop instances in the inspected scope.
type LoopsStatus struct {
	Instances int64 `json:"instances"`
	// Ready counts looks eligible to claim by their durable schedule.
	// ExpiredLeases counts ready looks that still carry an expired claim.
	// Leased counts live claims. Handoff pacing carries no claim.
	Ready         int64      `json:"ready"`
	Leased        int64      `json:"leased"`
	ExpiredLeases int64      `json:"expired_leases"`
	OldestReady   *ReadyLoop `json:"oldest_ready,omitempty"`
	// OldestDue includes due looks with live claims. Both oldest samples
	// order by the effective schedule, including retry and pacing floors.
	OldestDue *ReadyLoop `json:"oldest_due,omitempty"`
	// Failing and Parked can overlap each other and the claim counts.
	Failing     int64     `json:"failing"`
	Parked      int64     `json:"parked"`
	ParkedLoops []LoopDue `json:"parked_loops,omitempty"`
}

// ReadyLoop identifies one due look and its effective schedule.
type ReadyLoop struct {
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	NextLook  time.Time `json:"next_look"`
}

const (
	loopObservation = `WITH observation AS MATERIALIZED (SELECT clock_timestamp() AS at)`
	loopLiveClaim   = `(NOT handoff_pacing AND coalesce(leased_until >= observed_at, false))`
	loopDueNow      = `next_look <= observed_at AND ` + loopRetryAllowed + `
		AND (workflow_failure IS NULL OR workflow_retry_at IS NULL OR workflow_retry_at <= observed_at)
		AND (NOT handoff_pacing OR leased_until < observed_at)`
	loopUnclaimed = ` AND (leased_until IS NULL OR leased_until < observed_at)`

	loopRetrySchedule = `CASE WHEN workflow_failure IS NOT NULL AND workflow_retry_at > next_look
		THEN workflow_retry_at ELSE next_look END`
	loopEffectiveSchedule = `CASE WHEN handoff_pacing AND leased_until > (` + loopRetrySchedule + `)
		THEN leased_until ELSE (` + loopRetrySchedule + `) END`
)

// W06 stored handoff pacing in leased_until. A later claim can retain
// contention history, so the deadline must match the current token.
func (c *Client) loopInspectionSQL(scope string) string {
	deadline := `(handoff_contention->>'deadline')::timestamptz`
	if c.pool == nil {
		deadline = `CASE WHEN json_valid(handoff_contention)
			THEN loom_rfc3339_micros(json_extract(handoff_contention, '$.deadline')) END`
	}
	return loopObservation + `, inspected AS (
		SELECT loom_loop_due.*, observation.at AS observed_at,
			CASE WHEN leased_until IS NOT NULL AND handoff_contention IS NOT NULL
				THEN coalesce(leased_until = (` + deadline + `), false)
				ELSE false END AS handoff_pacing
		FROM loom_loop_due CROSS JOIN observation WHERE service=$1` + scope + `
	)`
}

func effectiveLoopSchedule(next time.Time, retry, pace *time.Time) time.Time {
	if retry != nil && retry.After(next) {
		next = *retry
	}
	if pace != nil && pace.After(next) {
		next = *pace
	}
	return next
}

// LoopsStatus reports this service's durable workflow backlog on either
// store, including up to 20 parked instances. Samples are read separately
// from counts, so concurrent claims or settlements can change them.
func (c *Client) LoopsStatus(ctx context.Context) (LoopsStatus, error) {
	return c.loopsStatus(ctx, "", []any{c.reg.Service})
}

// NamespaceLoopsStatus reports the backlog for one exact namespace of this
// service. The caller must authorize the namespace and any fields it returns.
// ParkedLoops can contain application error text for trusted operators.
func (c *Client) NamespaceLoopsStatus(ctx context.Context, namespace string) (LoopsStatus, error) {
	if strings.TrimSpace(namespace) == "" || namespace == "*" {
		return LoopsStatus{}, errors.New("loom: workflow status needs one exact namespace")
	}
	return c.loopsStatus(ctx, " AND namespace=$2", []any{c.reg.Service, namespace})
}

func (c *Client) loopsStatus(ctx context.Context, scope string, args []any) (LoopsStatus, error) {
	var st LoopsStatus
	inspection := c.loopInspectionSQL(scope)
	var due int64
	err := c.db.QueryRow(ctx, inspection+`
		SELECT count(*), count(*) FILTER (WHERE failures > 0), count(*) FILTER (WHERE parked),
			count(*) FILTER (WHERE `+loopLiveClaim+`),
			count(*) FILTER (WHERE `+loopDueNow+`),
			count(*) FILTER (WHERE `+loopDueNow+loopUnclaimed+`),
			count(*) FILTER (WHERE `+loopDueNow+` AND NOT handoff_pacing AND leased_until < observed_at)
		FROM inspected`, args...).
		Scan(&st.Instances, &st.Failing, &st.Parked, &st.Leased, &due, &st.Ready, &st.ExpiredLeases)
	if err != nil {
		return st, err
	}
	oldest := func(filter string) (*ReadyLoop, error) {
		var sample ReadyLoop
		var retry, lease *time.Time
		var classified, pacing bool
		err := c.db.QueryRow(ctx, inspection+`
			SELECT aggregate_type, namespace, aggregate_id, next_look, workflow_retry_at, leased_until,
				workflow_failure IS NOT NULL, handoff_pacing
			FROM inspected WHERE `+loopDueNow+filter+`
			ORDER BY `+loopEffectiveSchedule+`, aggregate_type, namespace, aggregate_id LIMIT 1`, args...).
			Scan(&sample.Aggregate, &sample.Namespace, &sample.ID, &sample.NextLook, &retry, &lease, &classified, &pacing)
		if errors.Is(err, ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if !classified {
			retry = nil
		}
		if !pacing {
			lease = nil
		}
		sample.NextLook = effectiveLoopSchedule(sample.NextLook, retry, lease)
		return &sample, nil
	}
	if due > 0 {
		if st.OldestDue, err = oldest(""); err != nil {
			return st, err
		}
	}
	if st.Ready > 0 {
		if st.OldestReady, err = oldest(loopUnclaimed); err != nil {
			return st, err
		}
	}
	if st.Parked == 0 {
		return st, nil
	}
	rows, err := c.db.Query(ctx, inspection+loopDueSelect+` WHERE parked
		ORDER BY looked_at, aggregate_type, namespace, aggregate_id LIMIT 20`, args...)
	if err != nil {
		return st, err
	}
	defer rows.Close()
	for rows.Next() {
		sample, err := scanLoopDue(rows)
		if err != nil {
			return st, err
		}
		st.ParkedLoops = append(st.ParkedLoops, sample)
	}
	return st, rows.Err()
}

// Status reads the service's background work.
func (c *Client) Status(ctx context.Context) (*Status, error) {
	latest, runners, err := c.runners(ctx)
	if err != nil {
		return nil, err
	}
	st := &Status{Service: c.reg.Service, Latest: latest, Runners: runners, HereNewest: c.newest(), HereGenerationStale: c.generationStale(), HereLastBeat: c.beatAt.Load()}
	if st.Instances, err = c.instances(ctx); err != nil {
		return nil, err
	}
	if st.Schedules, err = c.schedules(ctx); err != nil {
		return nil, err
	}
	if st.Loops, err = c.LoopsStatus(ctx); err != nil {
		return nil, err
	}
	for _, r := range runners {
		if r.Lag > 0 {
			st.Behind++
		}
		if r.Stalled {
			st.Stalled++
		}
	}

	st.Lease = LeaseStatus{Here: c.Leading(), HereGeneration: c.gen.n, HereRevision: c.gen.revision}
	for _, p := range c.reg.Processes {
		if local, _ := c.splitSubscriptions(p); len(local) > 0 {
			st.Lease.Needed = true
		}
	}
	if c.pool == nil {
		// One process has the database, and no session of another could
		// hold the lease.
		if st.Lease.Held = st.Lease.Here; st.Lease.Held {
			st.Lease.Generation, st.Lease.Revision = c.gen.n, c.gen.revision
		}
	} else if err := c.readLeaseHolder(ctx, &st.Lease); err != nil {
		return nil, err
	}
	if st.Claims, err = c.Claims(ctx); err != nil {
		return nil, err
	}

	if err := c.db.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE fire_at <= now()), min(fire_at)
		FROM loom_timers WHERE service=$1`, c.reg.Service).
		Scan(&st.Timers.Pending, &st.Timers.Overdue, aggregateTime{&st.Timers.OldestDue}); err != nil {
		return nil, err
	}
	if err := c.db.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status='running'), count(*) FILTER (WHERE status='failed')
		FROM loom_effects WHERE service=$1 AND status <> 'done'`, c.reg.Service).Scan(&st.EffectsRunning, &st.EffectsFailed); err != nil {
		return nil, err
	}
	if err := c.db.QueryRow(ctx, `
		SELECT count(*), min(created_at) FROM loom_outbox
		WHERE service=$1 AND published_at IS NULL`, c.reg.Service).Scan(&st.OutboxDepth, aggregateTime{&st.OutboxOldest}); err != nil {
		return nil, err
	}
	if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_dead_letters WHERE service=$1`, c.reg.Service).Scan(&st.DeadLetters); err != nil {
		return nil, err
	}
	if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_plans WHERE service=$1 AND expires_at > now()`, c.reg.Service).Scan(&st.Plans); err != nil {
		return nil, err
	}
	return st, nil
}

// readLeaseHolder asks PostgreSQL whose session holds the process lease.
func (c *Client) readLeaseHolder(ctx context.Context, lease *LeaseStatus) error {
	var pid int32
	var app string
	switch err := c.db.QueryRow(ctx, leaseHolder, c.processLead().key(c.reg.Service)).Scan(&pid, &app); {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return err
	default:
		lease.Held = true
		if g, yielding, ok := parseLeaseName(app); ok {
			lease.Generation, lease.Revision, lease.Yielding = g.n, g.revision, yielding
		}
	}
	return nil
}

// runners is every projection and process against the log's head.
func (c *Client) runners(ctx context.Context) (latest int64, out []RunnerStatus, err error) {
	if err := c.db.QueryRow(ctx, `SELECT coalesce(max(global_seq),0) FROM loom_events WHERE service=$1`, c.reg.Service).Scan(&latest); err != nil {
		return 0, nil, err
	}
	type cp struct {
		seq        int64
		at         time.Time
		failingSeq int64
		attempts   int
		lastError  string
		since      *time.Time
	}
	cps := map[string]cp{}
	rows, err := c.db.Query(ctx, `
		SELECT runner, global_seq, updated_at, failing_seq, attempts, last_error, stalled_since
		FROM loom_checkpoints WHERE service=$1`, c.reg.Service)
	if err != nil {
		return 0, nil, err
	}
	for rows.Next() {
		var name string
		var v cp
		if err := rows.Scan(&name, &v.seq, &v.at, &v.failingSeq, &v.attempts, &v.lastError, &v.since); err != nil {
			rows.Close()
			return 0, nil, err
		}
		cps[name] = v
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, nil, err
	}

	out = []RunnerStatus{}
	// runners behind at the same position share one look-up of when the
	// next event was written
	since := map[int64]*time.Time{}
	behindSince := func(seq int64) (*time.Time, error) {
		if at, ok := since[seq]; ok {
			return at, nil
		}
		var at time.Time
		err := c.db.QueryRow(ctx, `
			SELECT at FROM loom_events WHERE service=$1 AND global_seq > $2
			ORDER BY global_seq LIMIT 1`, c.reg.Service, seq).Scan(&at)
		if errors.Is(err, pgx.ErrNoRows) {
			since[seq] = nil
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		since[seq] = &at
		return &at, nil
	}
	add := func(runner, kind string, checkpointed bool) error {
		st := RunnerStatus{Runner: runner, Kind: kind, Latest: latest}
		if v, ok := cps[runner]; ok {
			at := v.at
			st.Seq, st.UpdatedAt = v.seq, &at
			st.Stalled = v.since != nil
			st.FailingSeq, st.Attempts, st.LastError, st.StalledSince = v.failingSeq, v.attempts, v.lastError, v.since
		}
		if checkpointed {
			st.Lag = latest - st.Seq
			if st.Lag > 0 {
				at, err := behindSince(st.Seq)
				if err != nil {
					return err
				}
				st.BehindSince = at
			}
		}
		out = append(out, st)
		return nil
	}
	for _, p := range c.reg.Projections {
		if err := add("projection:"+p.Name, "projection", true); err != nil {
			return 0, nil, err
		}
	}
	for _, p := range c.reg.Processes {
		local, foreign := c.splitSubscriptions(p)
		if len(local) > 0 {
			if err := add("process:"+p.Name, "process", true); err != nil {
				return 0, nil, err
			}
		}
		if len(foreign) > 0 {
			if err := add("process:"+p.Name+" (bus)", "process(bus)", false); err != nil {
				return 0, nil, err
			}
		}
	}
	return latest, out, nil
}
