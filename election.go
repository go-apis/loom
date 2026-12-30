package loom

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// Local-event processes are elected per service: one instance leads and
// its process runners step; the rest yield. The lease is a session-scoped
// advisory lock held on a dedicated connection for as long as this
// instance leads — Postgres releases it the moment that session ends, so
// a crashed or scaled-down leader is replaced at the followers' next try
// (one poll interval). A projection's exclusion is per step, in the
// transaction its folds already use; a process reacts outside any
// transaction — an external call may take seconds — so its exclusion
// must not hold a pool connection through the reaction, and one lease
// per instance costs one connection, only while leading.
//
// A leader that stops keeps the lease until the event that it was on is
// finished and its checkpoint is written (drain), so the next one starts behind that
// event. Both may react to it only if the leader's process or its session dies before that, or
// if it takes longer than handoverDrain. That is at-least-once, the guarantee processes carry anyway (effects are
// journaled, commands converge, redeliveries dedup). In steady state exactly one
// instance reacts.
//
// # A newer generation takes the lease (ADR 0010)
//
// A session lock knows nothing of builds: an instance of the previous
// revision that is still alive after a deploy (Cloud Run keeps it for a
// traffic tag, idles it with CPU always allocated, or lets a deleted
// revision run on for minutes) keeps the lease, and the processes run the
// old code and configuration until its session ends. So an instance with
// a generation (generation.go: Config.Generation, LOOM_GENERATION, or the
// Cloud Run revision's createTime) names it on its lease session
// (application_name "loom lease g<generation> <revision>"), and a
// follower of a strictly newer generation takes the lease over:
//
//  1. It finds the leader's session (pg_locks joined to pg_stat_activity)
//     and reads its generation. An equal or newer one, or a session that
//     names none (an older loom, an instance with no generation), is left
//     alone: an older generation never takes the lease from a newer one.
//     A loom v0.85.0 leader names a bare Cloud Run revision sequence,
//     which orders nothing: any deploy generation takes the lease from it.
//  2. It asks the leader to yield: NOTIFY on loom.process_lease. The
//     leader LISTENs on its lease session, so it hears at once. It marks
//     its session yielding, stops its process runners taking another
//     event, waits for the reaction in flight to checkpoint (at most
//     handoverDrain), releases the lock, and stays out of the election
//     for two polls.
//  3. Meanwhile the newer follower tries the lock every fastPoll, so it
//     leads within milliseconds of the release.
//  4. A leader that does not answer — a CPU-throttled or wedged instance
//     — is not waited for: if its session is not marked yielding within
//     two polls (or is still held handoverDrain after it was), the newer
//     follower ends it (pg_terminate_backend). That is a crash as far as
//     the processes are concerned, the at-least-once hand-over above.
//
// With no generation nothing of this happens: the election is as it
// always was.
//
// # Resource work has a lead of its own
//
// The process lease goes to any instance with a local process or a hook,
// also one that does not call resource drivers. So the instances with
// Config.ResourceRunner elect the one that works on the service's held
// resources among themselves (electsResourceRunner): the same election,
// take-over included, for another lock and on another channel. The two
// leases may be on different instances, and one that has both holds two
// connections. Only a service with remote resource drivers on PostgreSQL has
// this election.
//
// The runners need not have the same drivers. One that leads and finds held
// attempts of a driver it does not register gives this lead up for two polls, so
// that another can take it (offerResourceLead). That is the only lease a
// leader gives up without being asked.

// lease is one of the elections a service holds.
type lease struct {
	name     string // in logs
	lock     string // what the lock's key has before the service's name
	channel  string // where a newer generation asks for it
	flag     *leaderFlag
	draining func() int64 // steps in flight that a yielding leader waits for
	changed  func()       // called once this instance leads: it is new work
}

func (c *Client) processLead() lease {
	return lease{
		name: "process", lock: "loom_processes_", channel: leaseChannel, flag: &c.leader,
		draining: c.procSteps.Load, changed: c.fan.wakeAll,
	}
}

// resourceLead is the lead for resource work. Yielding it waits for no
// driver call: a call's own claim keeps the next leader off its attempt or
// orphan, and it may take minutes.
func (c *Client) resourceLead() lease {
	return lease{
		name: "resource", lock: "loom_resources_", channel: resourceLeaseChannel, flag: &c.resourceLeader,
		draining: func() int64 { return 0 }, changed: c.nudgeResources,
	}
}

// key is what the lease's advisory lock is the hash of.
func (l lease) key(service string) string { return l.lock + service }

// Leading reports whether this instance holds the service's process
// lease — the one whose local-event processes are reacting. Exposed for
// health pages and tests; nothing in the runtime needs it outside the
// process runners.
func (c *Client) Leading() bool { return c.leader.Load() }

func (c *Client) leading() bool { return c.Leading() }

// leadsSince reports whether this instance is of the newest build, and still leads in the term of the lease
// that it began with. If the lease was lost and taken again, another instance may have reacted
// meanwhile. newest comes first, since it may wait for the log to be written. After it nothing waits.
func (c *Client) leadsSince(term int64) bool {
	return c.newest() && c.leading() && c.leader.term.Load() == term
}

// leaseChannel carries "<service> <generation>" from a newer follower to
// the leader it asks to yield. The dot keeps it apart from the per-service
// "loom_<service>" log channels.
const leaseChannel = "loom.process_lease"

// resourceLeaseChannel is the same for the lead of resource work.
const resourceLeaseChannel = "loom.resource_lease"

// handoverDrain bounds how long a leader that yields or stops waits for the reaction
// in flight before it releases the lease anyway, and so how long a newer
// follower waits on a leader that said it is yielding before it ends the
// leader's session. Only a test has another (Client.leaseDrain).
const handoverDrain = 30 * time.Second

// leaseName is the application_name of a leader's lease session:
// "loom lease g<generation> <revision>". Postgres keeps 63 bytes of it;
// the generation comes first so a long revision loses only its tail. The
// "g" marks a deploy generation (generation.go): loom v0.85.0 named its
// lease with a bare Cloud Run revision sequence, which it cannot parse
// this as, so a v0.85.0 follower never takes the lease from this one.
func leaseName(g generation, yielding bool) string {
	s := "loom lease g" + strconv.FormatInt(g.n, 10)
	if yielding {
		s += " yielding"
	}
	if g.revision != "" {
		s += " " + g.revision
	}
	return s
}

// leaseGen is a lease holder's generation as its session names it.
type leaseGen struct {
	n        int64
	legacy   bool   // a bare number: loom v0.85.0's Cloud Run revision sequence
	revision string // may be empty
}

// parseLeaseName reads a lease session's application_name. ok is false for
// one that is not loom's: a leader with no generation, or a loom older than
// v0.85.0, which is never preempted.
func parseLeaseName(app string) (g leaseGen, yielding, ok bool) {
	f := strings.Fields(app)
	if len(f) < 3 || f[0] != "loom" || f[1] != "lease" {
		return leaseGen{}, false, false
	}
	num, legacy := strings.CutPrefix(f[2], "g")
	legacy = !legacy
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil || n <= 0 || strings.HasPrefix(num, "+") {
		return leaseGen{}, false, false
	}
	rest := f[3:]
	if len(rest) > 0 && rest[0] == "yielding" {
		yielding, rest = true, rest[1:]
	}
	if len(rest) > 0 {
		g.revision = rest[0]
	}
	g.n, g.legacy = n, legacy
	return g, yielding, true
}

// outranks reports whether this instance, of generation mine, takes the
// lease from a holder of generation theirs. Like compares with like: a
// strictly newer deploy generation outranks an older one, and any deploy
// generation outranks a v0.85.0 holder's revision sequence. Cloud Run's
// revision numbers are not ordered by deploy, and every build that has a
// deploy generation is a later loom than v0.85.0, so a v0.85.0 holder
// is taken from by the first deploy onto this loom.
func outranks(mine generation, theirs leaseGen) bool {
	if mine.n <= 0 {
		return false
	}
	return theirs.legacy || theirs.n < mine.n
}

// askPayload is what a follower of generation mine sends a holder of
// generation theirs on the lease channel. A v0.85.0 leader reads a bare
// number and yields to one larger than its own, so it is asked in its
// own terms and hands over cooperatively rather than being ended.
func askPayload(service string, mine generation, theirs leaseGen) string {
	if theirs.legacy {
		return service + " " + strconv.FormatInt(max(mine.n, theirs.n+1), 10)
	}
	return service + " g" + strconv.FormatInt(mine.n, 10)
}

// sqliteGenerationRefused is Client.Start's refusal for Config.SQLitePath
// paired with a generation — Config.Generation, LOOM_GENERATION, or a
// Cloud Run deploy that would look one up (generation.go). A generation
// exists to order this instance against a second one, read from the
// store: instances.go's loom_instances row, or lead's (above)
// leaseChannel LISTEN for a newer follower's ask. Both assume a second
// instance can be heard through the store, which a single SQLite file
// never can; worse, lead reaches a *pgx.Conn through Conn(), which
// sqliteConn always answers nil (sqlite.go), so the first LISTEN with a
// generation set would panic rather than simply do nothing. A SQLite
// deployment is always one instance — say so with a negative
// Config.Generation (or LOOM_GENERATION), which turns the election off.
type sqliteGenerationRefused struct {
	source string // genFromConfig, genFromEnv, or "" for a pending Cloud Run lookup
	n      int64
}

func (e *sqliteGenerationRefused) Error() string {
	if e.source == "" {
		return "loom: Config.SQLitePath on Cloud Run (K_SERVICE and K_REVISION are set, with no Config.Generation or LOOM_GENERATION): the election would look up a generation and start ordering instances and LISTENing for a lease hand-off that a single SQLite file has no second instance to speak with — set a negative Config.Generation to run as one instance"
	}
	return fmt.Sprintf("loom: Config.SQLitePath with a generation (%s=%d): the process election and instance liveness it drives assume a second instance is reachable through the store, which a single SQLite file never is — set a negative Config.Generation (or LOOM_GENERATION) to run as one instance", e.source, e.n)
}

// refuseMultiInstanceSQLite is Client.Start's check, before any runner
// starts: see sqliteGenerationRefused.
func (c *Client) refuseMultiInstanceSQLite() error {
	if c.pool != nil || !c.gen.handover() {
		return nil
	}
	return &sqliteGenerationRefused{source: c.gen.source, n: c.gen.n}
}

// runElection keeps trying for a lease; while held, keeps the
// connection alive and watches for its loss — or, with a generation, for
// a newer generation asking for it. One that gave a lease up because it cannot
// do all of its work (leaderFlag.aside) tries for it again as ever, but does not
// ask an older generation for it for a while: that one may be able to.
func (c *Client) runElection(ctx context.Context, l lease, poll time.Duration) {
	c.resolveGeneration(ctx)
	var to takeover
	var leaves time.Time // until when an older generation may keep it
	for ctx.Err() == nil {
		held, yielded, err := c.lead(ctx, l, poll)
		if err != nil && ctx.Err() == nil {
			c.log.WarnContext(ctx, l.name+" election", "error", err)
		}
		if held {
			c.log.InfoContext(ctx, l.name+" lease released")
		}
		wait := poll
		switch {
		case yielded:
			// the newer follower is trying every fastPoll: stay out of
			// its way. Should it be gone by then, this instance leads
			// again until a newer one returns.
			wait = 2 * poll
			if l.flag.left.Load() {
				leaves = c.clock.Now().Add(resourceReportEvery)
			}
		case !held && c.gen.n > 0 && !c.clock.Now().Before(leaves):
			fast, err := c.takeOver(ctx, l, &to, poll)
			if err != nil && ctx.Err() == nil {
				c.log.WarnContext(ctx, l.name+" lease take-over", "error", err)
			}
			if fast {
				wait = fastPoll(poll)
			}
		}
		t := c.clock.NewTimer(ctx, wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
	}
}

// fastPoll is how often a follower taking the lease over tries for it.
func fastPoll(poll time.Duration) time.Duration {
	return min(max(poll/20, 10*time.Millisecond), 250*time.Millisecond)
}

// lead tries the lease once. A follower returns at once, holding nothing.
// A leader keeps the connection until ctx ends, the connection fails, or
// it yields to a newer generation, and reports held so the caller can log
// the hand-back, and yielded when it gave the lease to a newer one, or to
// whoever wants it (leaderFlag.aside).
func (c *Client) lead(ctx context.Context, l lease, poll time.Duration) (held, yielded bool, err error) {
	conn, err := c.db.Acquire(ctx)
	if err != nil {
		return false, false, err
	}
	defer conn.Release()
	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext($1))`, l.key(c.reg.Service)).Scan(&got); err != nil {
		return false, false, err
	}
	if !got {
		l.flag.left.Store(false)
		l.flag.alone.Store(0)
		return false, false, nil
	}
	if c.gen.n > 0 {
		// name the session and listen for a newer generation before the
		// runners start; on the way out the connection goes back to the
		// pool as it came, or not at all
		defer func() {
			reset, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if _, err := conn.Exec(reset, `UNLISTEN *; RESET application_name`); err != nil {
				_ = conn.Conn().Close(reset)
			}
		}()
		_, err := conn.Exec(ctx, `SELECT set_config('application_name', $1, false)`, leaseName(c.gen, false))
		if err == nil {
			_, err = conn.Exec(ctx, "LISTEN "+pgIdent(l.channel))
		}
		if err != nil {
			// the session holds the lock: it must not go back to the pool
			_ = conn.Conn().Close(context.Background())
			return false, false, err
		}
	}
	if l.flag.left.Swap(false) {
		l.flag.alone.Add(1)
	}
	l.flag.aside.Store(false)
	l.flag.since.Store(c.clock.Now().UnixNano())
	l.flag.term.Add(1)
	l.flag.Store(true)
	defer l.flag.Store(false)
	defer func() {
		// Even a canceled heartbeat can leave the session alive. Release
		// its lock before returning it to the pool on every exit path.
		release, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := conn.Exec(release, `SELECT pg_advisory_unlock(hashtext($1))`, l.key(c.reg.Service)); err != nil {
			if session := conn.Conn(); session != nil {
				_ = session.Close(release)
			}
		}
	}()
	if l.flag == &c.resourceLeader {
		// Until this is known the sweep takes the lead for lost.
		l.flag.pid.Store(0)
		var pid int32
		if err := conn.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			return true, false, err
		}
		l.flag.pid.Store(pid)
	}
	c.log.InfoContext(ctx, l.name+" lease acquired", c.genAttrs()...)
	// the runners may be asleep on their tick: the lease is new work
	l.changed()

	t := c.clock.NewTicker(ctx, poll)
	defer t.Stop()
	for {
		if c.gen.n > 0 {
			wait, cancel := context.WithTimeout(ctx, poll)
			n, err := conn.Conn().WaitForNotification(wait)
			cancel()
			switch {
			case ctx.Err() != nil:
				c.drain(ctx, l, conn)
				return true, false, nil
			case err == nil:
				if newer, ok := c.newerAsking(n.Payload); ok {
					c.yield(ctx, l, conn, newer)
					return true, true, nil
				}
				continue
			case !errors.Is(err, context.DeadlineExceeded):
				return true, false, err
			}
		} else {
			select {
			case <-ctx.Done():
				c.drain(ctx, l, conn)
				return true, false, nil
			case <-t.C():
			}
		}
		if l.flag.aside.Swap(false) {
			c.log.InfoContext(ctx, l.name+" lease given up for a while: another may be able to do what this instance cannot", c.genAttrs()...)
			l.flag.left.Store(true)
			l.flag.Store(false)
			return true, true, nil
		}
		// Check that the session still answers before continuing to lead. A statement that
		// the stop cuts off would end the session, and the lease with it.
		past, cancel := pastStop(ctx, c.stopGrace)
		_, err := conn.Exec(past, `SELECT 1`)
		cancel()
		if err != nil {
			return true, false, err
		}
	}
}

// newerAsking reads a lease-channel payload: a follower of this service
// whose deploy generation is strictly newer than this instance's. A bare
// number is a v0.85.0 follower asking by Cloud Run revision sequence,
// which does not compare with a deploy generation: it is not answered.
func (c *Client) newerAsking(payload string) (int64, bool) {
	svc, n, ok := strings.Cut(payload, " ")
	if !ok || svc != c.reg.Service {
		return 0, false
	}
	n, ok = strings.CutPrefix(n, "g")
	if !ok || strings.HasPrefix(n, "+") {
		return 0, false
	}
	gen, err := strconv.ParseInt(n, 10, 64)
	if err != nil || gen <= c.gen.n {
		return 0, false
	}
	return gen, true
}

// yield gives the lease to a newer generation, which starts where this one
// stopped, without the two reacting at once.
func (c *Client) yield(ctx context.Context, l lease, conn Conn, newer int64) {
	c.log.InfoContext(ctx, l.name+" lease yielding to a newer generation", append(c.genAttrs(), "newer", newer)...)
	c.drain(ctx, l, conn)
}

// drain stops this instance's process runners taking another event and
// waits for the reaction in flight (each checkpoints per event) before
// the caller releases the lease, also if ctx has ended or ends meanwhile: a stop does not keep
// what has run from being recorded (recording), and whoever leads next is to find that. A
// reaction that never returns keeps the lease for no longer than handoverDrain, stop or not.
func (c *Client) drain(ctx context.Context, l lease, conn Conn) {
	if c.gen.n > 0 {
		// tell a newer follower that it is heard, so it waits for the drain rather
		// than ending this session
		past, cancel := pastStop(ctx, c.stopGrace)
		_, _ = conn.Exec(past, `SELECT set_config('application_name', $1, false)`, leaseName(c.gen, true))
		cancel()
	}
	l.flag.Store(false)
	deadline := time.Now().Add(c.leaseDrain)
	for l.draining() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := l.draining(); n > 0 {
		c.log.WarnContext(ctx, l.name+" lease given up with reactions in flight", "steps", n, "drain", c.leaseDrain.String())
	}
}

func (c *Client) genAttrs() []any {
	if c.gen.n <= 0 {
		return nil
	}
	return []any{"generation", c.gen.n, "generation_source", c.gen.source, "revision", c.gen.revision}
}

// leaseHolder finds the session holding a lease, by its key: loom takes it
// with pg_try_advisory_lock(hashtext(...)), the int4 widened to a bigint
// key, which pg_locks splits into classid (high half) and objid (low).
const leaseHolder = `
	SELECT a.pid, coalesce(a.application_name, '')
	FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
	WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
	  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
	  AND l.classid = ((hashtext($1)::bigint >> 32) & 4294967295)::oid
	  AND l.objid = (hashtext($1)::bigint & 4294967295)::oid`

// takeover is a follower's progress taking the lease from one older
// leader's session.
type takeover struct {
	pid      int32
	since    time.Time // first seen holding it
	notified time.Time // last asked to yield
}

// takeOver looks at who leads; when it is an older generation, asks it to
// yield, and ends its session when it does not answer in time. fast is
// true while the lease is about to come free, so the caller tries for it
// again within fastPoll rather than a whole poll.
func (c *Client) takeOver(ctx context.Context, l lease, to *takeover, poll time.Duration) (fast bool, err error) {
	var pid int32
	var app string
	if err := c.db.QueryRow(ctx, leaseHolder, l.key(c.reg.Service)).Scan(&pid, &app); err != nil {
		*to = takeover{}
		if errors.Is(err, pgx.ErrNoRows) {
			return true, nil // free: the next try takes it
		}
		return false, err
	}
	theirs, yielding, ok := parseLeaseName(app)
	if !ok || !outranks(c.gen, theirs) {
		*to = takeover{} // an equal or newer generation, or one with none
		return false, nil
	}
	now := time.Now()
	if to.pid != pid {
		*to = takeover{pid: pid, since: now}
		c.log.InfoContext(ctx, l.name+" lease held by an older generation: asking it to yield",
			append(c.genAttrs(), "from_generation", theirs.n, "from_legacy", theirs.legacy, "from_revision", theirs.revision)...)
	}
	if now.Sub(to.notified) >= poll {
		if _, err := c.db.Exec(ctx, `SELECT pg_notify($1, $2)`, l.channel,
			askPayload(c.reg.Service, c.gen, theirs)); err != nil {
			return true, err
		}
		to.notified = now
	}
	patience := 2 * poll
	if yielding {
		patience += c.leaseDrain
	}
	if now.Sub(to.since) < patience {
		return true, nil
	}
	var ended bool
	if err := c.db.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&ended); err != nil {
		return true, err
	}
	c.log.WarnContext(ctx, l.name+" lease taken from an older generation that did not yield",
		append(c.genAttrs(), "from_generation", theirs.n, "from_legacy", theirs.legacy, "from_revision", theirs.revision,
			"yielding", yielding, "ended", ended, "waited", now.Sub(to.since).String())...)
	*to = takeover{}
	return true, nil
}

// leaderFlag is a lease as this instance sees it. term counts the
// times it was acquired, and pid is the PostgreSQL session that acquired it
// last, kept for the resource lease alone (resource_sweep.go).
type leaderFlag struct {
	atomic.Bool
	term  atomic.Int64
	pid   atomic.Int32
	since atomic.Int64 // when it was last acquired, in Unix nanoseconds

	// Only the resource lease is given up without being asked for
	// (offerResourceLead).
	aside atomic.Bool  // asks the leader to do so, at its next poll
	left  atomic.Bool  // it did, and has not tried for the lease since
	alone atomic.Int32 // how many times in a row nobody took it
}
