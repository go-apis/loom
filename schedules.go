package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/panics"
	"go.opentelemetry.io/otel/attribute"
)

// A schedule is a command the service dispatches every so often for as
// long as it runs (schema `schedule`, ScheduleDef). It rides the timer
// table: one row per schedule, keyed by its name, that the timer runner
// claims and fires like any timer — on the newest generation alive, one
// instance at a time. What is different is what happens after it fires.
// A timer is spent. A schedule's row is moved on to its next time,
// whether the command succeeded or not: nothing the tick causes arms
// the next one, so a tick whose handler refuses, whose reaction fails
// or whose process is not deployed does not end the series. That is
// the difference from a command that re-arms itself with loom.After,
// which stops for good the first time its chain breaks.
//
// A schedule that was not running — the service was down, the timer
// runner was behind — fires once when it can and then every interval
// from there. Missed ticks are not made up. So one whose interval is
// shorter than the runner's poll ticks about as often as the runner polls
// (timer_runner.go), not as fast as it can.
//
// A schedule that names a time of day (ScheduleDef.Daily) is the other
// kind: daily.go.

// scheduleKeyPrefix marks a loom_timers row as a schedule's.
const scheduleKeyPrefix = "loom:schedule:"

// scheduleEnsure is how often the newest generation re-reads the
// registry's schedules into the timer table.
const scheduleEnsure = time.Minute

// tickType is the command_type of a row that calls a function (Every)
// rather than dispatching a command. No command type can carry a ':'.
const tickType = "loom:tick"

// Every calls fn every interval for as long as the service runs: the
// schedule for recurring work that is not a command — a sweep of an
// outside system, a report, a cache another service reads. It is called
// on one instance at a time, of the newest generation alive, and like a
// schedule's command it is called again at the next interval whatever
// came of the last call: an error is logged, and the next call is the
// retry. Each call runs in a loom.schedule.tick span, which ctx carries: what
// fn dispatches with ctx, and the log of its error, share its trace.
//
// If fn opens a transaction, it must not wait in it for something that another
// timer or a process has to do first, also with one timer at a time: the store
// cannot see such a wait, and it can last for ever (At). Commit first, then wait.
//
// It is for work the service does once, wherever it runs. A cache each
// instance keeps in its own memory is not that: every instance must
// refresh its own, and a plain ticker in the instance is the right tool.
//
// TickTime(ctx) is when the call was due. For a call at a set time of day,
// whenever the service was deployed, use Daily.
//
// Functions, schedules, due commands and @retry reactions run one after
// the other, unless Config.TimerConcurrency is set above 1. Then fn may run at
// the same time as others of them, but never as itself. One that hangs keeps
// its slot, the only one by default, so give what it calls a deadline.
//
// ctx ends when the client is closed. No call begins after that, and one that then
// returns nil counts as made. One that returns an error counts as cut off, and
// is made again as soon as a client runs.
//
// Call Every before Start. name is the schedule's, unique among the
// service's schedules and the schema's; it is how the work is told
// apart in Status and the timer table, so keep it across builds.
func (c *Client) Every(name string, interval time.Duration, fn func(ctx context.Context) error) error {
	if name == "" || interval <= 0 || fn == nil {
		return fmt.Errorf("loom: Every wants a name, a positive interval and a function")
	}
	return c.addSchedule(&ScheduleDef{Name: name, Every: interval, Run: fn})
}

func (c *Client) addSchedule(def *ScheduleDef) error {
	for _, s := range c.allSchedules() {
		if s.Name == def.Name {
			return fmt.Errorf("loom: a schedule named %q is already declared", def.Name)
		}
	}
	c.every = append(c.every, def)
	return nil
}

// allSchedules is the schema's schedules and the functions added with
// Every and Daily.
func (c *Client) allSchedules() []*ScheduleDef {
	return append(append([]*ScheduleDef(nil), c.reg.Schedules...), c.every...)
}

func (c *Client) scheduleDef(key string) *ScheduleDef {
	name := strings.TrimPrefix(key, scheduleKeyPrefix)
	for _, s := range c.allSchedules() {
		if s.Name == name {
			return s
		}
	}
	return nil
}

// ensureSchedules makes the timer table hold exactly the registry's
// schedules. A new one gets a row due now: its first tick is the
// deploy's. One whose command changed gets the new command, and what
// was claimed was the old one (timerClaimed). One whose
// interval shrank is pulled in to no later than one interval from now
// (plus the claim's lease, so a row being fired is left alone). A daily
// one is due at its time of day, not now (ensureDaily). One the
// schema no longer declares loses its row. Only the newest generation
// alive does this: an older build's registry is not the schedule.
func (c *Client) ensureSchedules(ctx context.Context) (err error) {
	defer c.caught(ctx, "a schedule's command", &err)
	keys := make([]string, 0, len(c.reg.Schedules)+len(c.every))
	for _, s := range c.allSchedules() {
		// a function's row holds nothing to dispatch: the function is in
		// the build, and the row is only its clock
		ns, cmdType, raw, version := "", tickType, []byte("{}"), 1
		if s.Run == nil {
			cmd := s.New()
			var err error
			if raw, err = json.Marshal(cmd); err != nil {
				return err
			}
			ns, _ = cmd.CommandTarget()
			cmdType = cmd.LoomCommand()
			version = c.commandVersion(cmdType)
		}
		key := scheduleKeyPrefix + s.Name
		keys = append(keys, key)
		if s.Daily {
			if err := c.ensureDaily(ctx, s, key, ns, cmdType, raw, version); err != nil {
				return err
			}
			continue
		}
		_, err := c.db.Exec(ctx, `
			INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at, command_version)
			VALUES ($1,$2,$3,$4,$5,'{}', now(), $7)
			ON CONFLICT (service, key) DO UPDATE SET
				namespace = EXCLUDED.namespace,
				command_type = EXCLUDED.command_type,
				command = EXCLUDED.command,
				command_version = EXCLUDED.command_version,
				meta = CASE WHEN loom_timers.command = EXCLUDED.command THEN loom_timers.meta ELSE EXCLUDED.meta END,
				fire_at = LEAST(loom_timers.fire_at, now() + make_interval(secs => $6))`,
			c.reg.Service, ns, key, cmdType, raw, (s.Every + timerLease).Seconds(), version)
		if err != nil {
			return err
		}
	}
	if c.pool == nil {
		return c.pruneSchedulesSQLite(ctx, keys)
	}
	_, err = c.db.Exec(ctx, `
		DELETE FROM loom_timers
		WHERE service=$1 AND key LIKE $2 AND NOT (key = ANY($3))`,
		c.reg.Service, scheduleKeyPrefix+"%", keys)
	return err
}

// pruneSchedulesSQLite is ensureSchedules' trailing DELETE on SQLite,
// where database/sql has nothing to bind a []string to (pgx's native
// array support, which "= ANY($3)" above rides, is Postgres-only): read
// the schedule rows' own keys and delete, one statement each, those
// keys no longer declares.
func (c *Client) pruneSchedulesSQLite(ctx context.Context, keys []string) error {
	declared := make(map[string]bool, len(keys))
	for _, k := range keys {
		declared[k] = true
	}
	rows, err := c.db.Query(ctx, `SELECT key FROM loom_timers WHERE service=$1 AND key LIKE $2`,
		c.reg.Service, scheduleKeyPrefix+"%")
	if err != nil {
		return err
	}
	var stale []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			rows.Close()
			return err
		}
		if !declared[key] {
			stale = append(stale, key)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, key := range stale {
		if _, err := c.db.Exec(ctx, `DELETE FROM loom_timers WHERE service=$1 AND key=$2`, c.reg.Service, key); err != nil {
			return err
		}
	}
	return nil
}

// fireSchedule fires one claimed schedule row and moves it on. The
// command's failure is logged and counted, not parked: the next tick is
// the retry, and a dead letter per failed tick would bury the ones that
// need a person. The tick and the log of its failure share one span.
func (c *Client) fireSchedule(ctx context.Context, d dueTimer) error {
	def := c.scheduleDef(d.key)
	if def == nil {
		// not in this build's schema: ensureSchedules removes it
		return nil
	}
	ctx, end := c.tel.span(ctx, "loom.schedule.tick", attribute.String("loom.schedule", def.Name))
	var tickErr error
	defer func() { end(tickErr) }()
	if def.Daily {
		var err error
		tickErr, err = c.fireDaily(ctx, def, d)
		return err
	}
	if tickErr = c.tick(ctx, def, d); cutOff(ctx, tickErr) {
		return ctx.Err()
	}
	// a store's time is in whole microseconds: a shorter interval would
	// round to none, and the row would never stop being due
	every := max(def.Every, time.Microsecond)
	// only if it is still the row the claim leased: ensureSchedules may
	// have pulled it in meanwhile, and that time stands
	_, err := c.db.Exec(recording(ctx), `
		UPDATE loom_timers SET fire_at = now() + make_interval(secs => $4),
			claimed_by = NULL, claimed_until = NULL, claimed_due = NULL
		WHERE service=$1 AND key=$2 AND fire_at=$3`,
		c.reg.Service, d.key, d.leasedAt, every.Seconds())
	return err
}

// tick does a claimed schedule's work, which can ask TickTime when it was
// due, and logs its failure unless ctx has ended.
func (c *Client) tick(ctx context.Context, def *ScheduleDef, d dueTimer) (err error) {
	work := context.WithValue(ctx, tickTimeKey{}, d.dueAt.UTC())
	if def.Run != nil {
		err = c.runTick(WithMeta(work, Metadata{Actor: "schedule:" + def.Name}), def)
	} else {
		meta, _ := json.Marshal(Metadata{Actor: "schedule:" + def.Name})
		err = c.fireTimer(work, d.key, d.cmdType, d.cmdVersion, d.cmd, meta, sealedWhen{at: d.storedAt})
	}
	if err != nil && ctx.Err() == nil {
		c.log.ErrorContext(ctx, "scheduled work failed; the next tick tries again",
			"schedule", def.Name, "command", d.cmdType, "every", def.Every.String(), "due", d.dueAt.UTC(), "error", err)
	}
	return err
}

type tickTimeKey struct{}

// TickTime is the time the schedule's tick that ctx belongs to was due,
// in UTC, however late it runs and however often it is tried. A function
// given to Every or Daily has it on its context, and so does the handler
// of a scheduled command. ok is false outside a tick.
func TickTime(ctx context.Context) (at time.Time, ok bool) {
	at, ok = ctx.Value(tickTimeKey{}).(time.Time)
	return at, ok
}

// runTick calls a schedule's function. A panic in it is the tick's
// failure, not the timer runner's end.
func (c *Client) runTick(ctx context.Context, def *ScheduleDef) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %s", panics.Text(r))
		}
	}()
	if err := ctx.Err(); err != nil { // it may have ended since the timer was claimed
		return err
	}
	return def.Run(ctx)
}

// ScheduleStatus is one schedule and when it next fires.
type ScheduleStatus struct {
	Name string `json:"name"`
	// Command is the command dispatched; empty for a function (Every, Daily).
	Command string `json:"command"`
	// Every is the interval, in seconds.
	Every float64 `json:"every_seconds"`
	// DailyAt is the UTC time of day of a daily schedule ("06:30:00");
	// empty for one that only has an interval.
	DailyAt string `json:"daily_at,omitempty"`
	// NextAt is when it is next due; nil for a schedule with no row yet
	// (no instance of the newest generation has started). A row being
	// fired shows its claim's lease, a few minutes out, until it lands.
	NextAt *time.Time `json:"next_at,omitempty"`
}

func (c *Client) schedules(ctx context.Context) ([]ScheduleStatus, error) {
	out := []ScheduleStatus{}
	if len(c.allSchedules()) == 0 {
		return out, nil
	}
	next := map[string]time.Time{}
	rows, err := c.db.Query(ctx, `SELECT key, fire_at FROM loom_timers WHERE service=$1 AND key LIKE $2`, c.reg.Service, scheduleKeyPrefix+"%")
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var key string
		var at time.Time
		if err := rows.Scan(&key, &at); err != nil {
			rows.Close()
			return nil, err
		}
		next[strings.TrimPrefix(key, scheduleKeyPrefix)] = at
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, s := range c.allSchedules() {
		st := ScheduleStatus{Name: s.Name, Command: s.Command, Every: s.Every.Seconds()}
		if s.Daily {
			st.DailyAt = time.Time{}.Add(s.At).Format("15:04:05.999999")
		}
		if at, ok := next[s.Name]; ok {
			st.NextAt = &at
		}
		out = append(out, st)
	}
	return out, nil
}
