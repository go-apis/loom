package loom

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// A deploy leaves the previous revision's instances alive for a while:
// Cloud Run idles them with CPU allocated, keeps one for a traffic tag,
// or lets a deleted revision run on for minutes. The process lease
// already moves to the newest build (election.go). Timers did not: they
// fire on every instance, so an old instance went on firing them, and
// running the commands they hold, with the old code.
//
// So every instance with a generation says it is alive — a row in
// loom_instances, refreshed every beat — and an instance fires timers
// only while no live instance is of a newer generation than its own.
// Liveness, not a high-water mark: when traffic is shifted back to an
// older revision and the newer one's instances are gone, the older
// instances are the newest alive and fire again within a few beats.
//
// The same goes for the other work whose outcome a build's code
// decides, and the same rule covers it (newest):
//
//   - batches hold commands, as timers do;
//   - a projection is folded by whichever instance takes its step lock,
//     and one of an older build steps over events only the newer build's
//     projection subscribes to, moving the checkpoint past them: the
//     read model is short of those events until it is rebuilt.
//
//   - the outbox is published by the newest build, because on an
//     in-process bus a relay delivers to its own instance's consumers;
//   - a consumer of another service's events hands an event back to
//     the bus (ErrSuperseded) rather than look at it: an older build
//     would ack a type only the newer build subscribes to, park one it
//     cannot decode, or react with old code.
//
// What an older instance still does: answer requests and keep series
// partitions. It also works on held resources until a newer one that has
// Config.ResourceRunner takes that lead from it (election.go): a newer
// instance without it would not do the work.
//
// With no generation none of this happens: every instance does all of
// it, as it always did.

// instanceArrived is the payload an instance sends on the service's
// channel after its first beat. An older loom on that channel reads it
// as a log wake-up, which costs it one empty poll.
const instanceArrived = "instance"

// instanceBeat is how often an instance refreshes its row and looks for
// a newer generation, for the poll interval it was started with: the
// poll itself, kept between a tenth of a second and five.
func instanceBeat(poll time.Duration) time.Duration {
	return min(max(poll, 100*time.Millisecond), 5*time.Second)
}

// instanceAlive is how long after its last beat an instance still
// counts. Keep a 30s floor independent of a low-latency event poll: pool
// acquisition and a remote database round trip can exceed one fast poll.
func instanceAlive(beat time.Duration) time.Duration { return max(4*beat, 30*time.Second) }

// instanceBeatTimeout is a database budget, not the event polling interval.
const instanceBeatTimeout = 5 * time.Second

// runInstances keeps this instance's row fresh and c.superseded true
// while a newer generation is alive. It closes ready after the first
// beat, which the timer runner waits for: an old instance woken after a
// deploy learns it is superseded before it fires anything.
func (c *Client) runInstances(ctx context.Context, poll time.Duration, ready chan<- struct{}) {
	c.resolveGeneration(ctx)
	if c.gen.n <= 0 {
		close(ready)
		return
	}
	id := uuid.New()
	every := instanceBeat(poll)
	c.beatFreshFor = instanceAlive(every)
	alive := c.beatFreshFor.Seconds()
	beat := func() {
		checkedAt := time.Now()
		look, cancel := context.WithTimeout(ctx, instanceBeatTimeout)
		defer cancel()
		var newest int64
		// kept is whether this instance's last beat still counted, for every
		// other instance, until the end of this one.
		var kept bool
		err := c.db.QueryRow(look, `
			WITH me AS (
				INSERT INTO loom_instances (service, instance, generation, revision, seen_at)
				VALUES ($1,$2,$3,$4, now())
				ON CONFLICT (service, instance) DO UPDATE SET seen_at = now()
			), gone AS (
				DELETE FROM loom_instances WHERE service=$1 AND seen_at < now() - make_interval(secs => 10 * $5::float8)
			)
			SELECT coalesce(max(generation) FILTER (WHERE instance <> $2), 0),
			       coalesce(bool_or(instance = $2 AND seen_at > now() - make_interval(secs => $6::float8)), false)
			FROM loom_instances
			WHERE service=$1 AND seen_at > now() - make_interval(secs => $5::float8)`,
			c.reg.Service, id, c.gen.n, c.gen.revision, alive, (c.beatFreshFor-instanceBeatTimeout).Seconds()).Scan(&newest, &kept)
		if err != nil {
			if ctx.Err() == nil {
				// Keep the last answer, but newest stops trusting it once
				// it is older than the instance liveness window.
				c.log.WarnContext(ctx, "instance beat", "error", err)
			}
			return
		}
		was := c.superseded.Swap(newest > c.gen.n)
		// The answer describes the query's start, not when a paused process
		// finally got CPU to receive it. Never renew freshness with an old answer.
		priorBeat := c.beatAt.Swap(&checkedAt)
		recovered := priorBeat == nil || !kept || checkedAt.Sub(*priorBeat) >= c.beatFreshFor || c.beatStale.Load()
		switch now := newest > c.gen.n; {
		case now && !was:
			c.log.InfoContext(ctx, "a newer generation is alive: this instance leaves timers, batches and projections to it",
				append(c.genAttrs(), "newer_generation", newest)...)
		case was && !now:
			c.log.InfoContext(ctx, "no newer generation is alive: this instance takes timers, batches and projections up again", c.genAttrs()...)
			if !c.usesResources() {
				// The newer build may have opened the service's first ones. If
				// this fails, resourceQuestion asks again.
				if _, err := c.findStoredResources(look, c.db, ""); err != nil && ctx.Err() == nil {
					c.log.WarnContext(ctx, resourceQuestionFailed, "error", err)
				}
			}
		}
		if newest <= c.gen.n && (was || recovered) {
			// Another build may have held what this one fits, or left what it
			// lacks. An older one may have been the newest while !kept.
			c.askHolds.Store(true)
			// A superseded or stale runner may be asleep on a long idle poll.
			// The successful refresh restores its work now, not at that poll.
			c.fan.wakeAll()
		}
	}
	beat()
	close(ready)
	c.fan.wakeAll() // runners that reached the first-beat barrier can step now
	// tell the instances already running, so an older build stands down
	// now rather than at its next beat: the gap between a new build's
	// first event and an old build's last fold is the one this closes
	if _, err := c.db.Exec(ctx, `SELECT pg_notify($1, $2)`, "loom_"+c.reg.Service, instanceArrived); err != nil && ctx.Err() == nil {
		c.log.WarnContext(ctx, "instance arrival not announced; older builds learn at their next beat", "error", err)
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-c.beatNudge:
			beat()
		case <-ctx.Done():
			// say so on the way out, so the instances left do not wait
			// out the liveness window for this one
			bye, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = c.db.Exec(bye, `DELETE FROM loom_instances WHERE service=$1 AND instance=$2`, c.reg.Service, id)
			cancel()
			return
		case <-t.C:
			beat()
		}
	}
}

// ErrSuperseded is what a bus consumer answers on an instance a newer
// generation has superseded: the event is not this instance's to
// handle. A Bus redelivers on a handler's error, and an instance of the
// newest generation takes it; a transport may treat this error as
// routine rather than as a failure to log.
var ErrSuperseded = errors.New("loom: this instance is superseded by a newer generation: the event is the newest build's to handle")

// newest reports whether this instance may do the work the newest build
// alive is to do: its first beat is in, and no newer generation was
// alive at its last. With generations, that beat must have succeeded and
// still be within the liveness window. A CPU-throttled instance resumed
// after a long pause must learn where it stands before it runs old work.
// An instance never started has no beat to wait for.
func (c *Client) beatReady() chan struct{} {
	if p := c.beaten.Load(); p != nil {
		return *p
	}
	return nil
}

func (c *Client) setBeatReady(ready chan struct{}) { c.beaten.Store(&ready) }

func (c *Client) newest() bool { return c.beatFresh() && !c.superseded.Load() }

// beatFresh is newest without regard to other generations: the first beat is
// in, and the last is recent enough to rely on.
func (c *Client) beatFresh() bool {
	ready := c.beatReady()
	if ready == nil {
		return !c.started.Load()
	}
	select {
	case <-ready:
	default:
		return false
	}
	if c.generationStale() {
		if !c.beatStale.Swap(true) && c.log != nil {
			c.log.Error("generation check stale: background work paused until a successful refresh", "fresh_for", c.beatFreshFor.String())
		}
		return false
	}
	if c.beatStale.Swap(false) && c.log != nil {
		c.log.Info("generation check refreshed: background work may resume")
	}
	return true
}

func (c *Client) generationStale() bool {
	ready := c.beatReady()
	if ready == nil {
		return false
	}
	select {
	case <-ready:
	default:
		return false
	}
	if c.beatFreshFor <= 0 {
		return false
	}
	at := c.beatAt.Load()
	return at == nil || time.Since(*at) >= c.beatFreshFor
}

// InstanceStatus is the live instances of one build.
type InstanceStatus struct {
	Generation int64     `json:"generation"`
	Revision   string    `json:"revision,omitempty"`
	Count      int       `json:"count"`
	SeenAt     time.Time `json:"seen_at"`
	// Newest is whether this is the newest generation alive: the one
	// whose instances fire timers, run batches and fold projections.
	Newest bool `json:"newest"`
}

// instances is the builds with an instance seen in the last minute,
// newest first. Instances with no generation keep no row and are not
// listed.
func (c *Client) instances(ctx context.Context) ([]InstanceStatus, error) {
	rows, err := c.db.Query(ctx, `
		SELECT generation, revision, count(*), max(seen_at) FROM loom_instances
		WHERE service=$1 AND seen_at > now() - interval '1 minute'
		GROUP BY generation, revision ORDER BY generation DESC, revision`, c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []InstanceStatus{}
	for rows.Next() {
		var s InstanceStatus
		var seen *time.Time
		if err := rows.Scan(&s.Generation, &s.Revision, &s.Count, aggregateTime{&seen}); err != nil {
			return nil, err
		}
		s.SeenAt = *seen // a group has a row, and no row is without it
		s.Newest = len(out) == 0 || s.Generation == out[0].Generation
		out = append(out, s)
	}
	return out, rows.Err()
}
