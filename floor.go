package loom

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"
)

// Event floors. A build that predates an event type cannot decode it, so
// a store that holds the type must never be started by such a build —
// the rule "never roll back past new event types". loom keeps, for each
// event type in a service's log, the release that first wrote it
// (loom_event_floors), and a Client whose Config.Release is older than
// any of them refuses to Start, naming the type and the release to
// start instead.
//
// A release is not a generation. Config.Generation grows with every
// deploy, a rollback included: it orders instances. Config.Release
// belongs to the code: the same number every time one build is
// deployed, and a larger one for every later build.

// workflowVersionFloor stands in loom_event_floors, where an event type does,
// for the first release that declared a workflow version (@v on a loop or a
// process, ADR 0022). An older Loom does not read the version of an instance
// or a plan, and would run all of them with its one handler; the floor keeps
// it from starting, since every Loom that has floors checks all rows of its
// service. No event has this name: an event's is an identifier.
const workflowVersionFloor = "workflow versions (@v)"

// policyMigrationFloor is another such name, for the release that first moved the
// policy of an operation (Client.MigrateOperation). A Loom from before that
// starts the children that are left under the frozen policy, so it must not
// start. One that knows this name holds the operation instead, also in a build
// that cannot read the new policy (UnreadPolicyRevision). So checkFloor passes
// the row by, and a rollback between two such builds is not refused.
const policyMigrationFloor = "operation policy migrations"

// EventFloor is the release that first wrote an event type to the store.
type EventFloor struct {
	// EventType is "workflow versions (@v)" for the first release that
	// declared a version of a loop or a process, and "operation policy
	// migrations" for the first that migrated one. The second refuses only a
	// Loom from before such migrations.
	EventType string `json:"event_type"`
	// Release is the first writer's Config.Release. Zero is a type first
	// written by a build that stated none, or before floors were kept:
	// it holds no build back. For an event of a ledger it is the first
	// release that wrote any event of that ledger.
	Release int64     `json:"release"`
	At      time.Time `json:"at"`
}

// FloorError is a Start refused because the store holds an event type
// first written by a later release than this build's.
type FloorError struct {
	Service string
	// Release is this build's; Floor the oldest release that may start.
	Release int64
	Floor   int64
	// EventType is an event type release Floor first wrote, and Others
	// how many more types this build is also too old for.
	EventType string
	Others    int
}

func (e *FloorError) Error() string {
	more := ""
	if e.Others > 0 {
		more = fmt.Sprintf(" (and %d more event types)", e.Others)
	}
	why := "does not know every event stored"
	if e.EventType == workflowVersionFloor {
		why = "may run work of every version with one handler"
	}
	return fmt.Sprintf("loom: %s release %d cannot start: the store holds %s, first written by release %d%s — a build older than release %d %s. Start release %d or newer",
		e.Service, e.Release, e.EventType, e.Floor, more, e.Floor, why, e.Floor)
}

// releaseFrom is Config.Release, or LOOM_RELEASE when it is not set.
func releaseFrom(release int64) int64 {
	if release != 0 {
		return release
	}
	n, err := strconv.ParseInt(os.Getenv("LOOM_RELEASE"), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// floors is what a Client knows of the floors table.
type floors struct {
	mu sync.Mutex
	// kept is whether the table is there: 0 not yet looked, 1 yes, -1 no
	// (a store Migrate has not run on since floors arrived)
	kept int
	// seen is the event types whose floor is known to be committed
	seen map[string]bool
	// forgets counts the times that seen was emptied (Reset)
	forgets int
}

// floorsKept reports whether the store has the floors table, looking
// once. A store without it records nothing and holds no build back.
func (c *Client) floorsKept(ctx context.Context, q querier) (bool, error) {
	c.floors.mu.Lock()
	defer c.floors.mu.Unlock()
	if c.floors.kept != 0 {
		return c.floors.kept > 0, nil
	}
	var there bool
	if err := q.QueryRow(ctx, `SELECT to_regclass('loom_event_floors') IS NOT NULL`).Scan(&there); err != nil {
		return false, err
	}
	c.floors.kept = -1
	if there {
		c.floors.kept = 1
	} else {
		c.log.WarnContext(ctx, "loom: no loom_event_floors table — run Migrate; until then no event floor is recorded or checked", "service", c.reg.Service)
	}
	return there, nil
}

// floorUse is the event types whose floor one transaction has asked for. It
// asks once for each, so a row that its insert meets is another's, and is
// committed: PostgreSQL waits for a transaction that has written the same row
// and is still open, and SQLite has one writer. That floor is known at once,
// whatever becomes of this transaction. One that it wrote itself is known only
// once it has committed.
type floorUse struct {
	types []string
	// forgets is floors.forgets when the transaction began
	forgets int
}

type floorUseKey struct{}

// trackFloors begins the unit of work of one transaction: call it before the
// transaction begins, and floorsCommitted once it has committed.
func (c *Client) trackFloors(ctx context.Context) (context.Context, *floorUse) {
	c.floors.mu.Lock()
	use := &floorUse{forgets: c.floors.forgets}
	c.floors.mu.Unlock()
	return context.WithValue(ctx, floorUseKey{}, use), use
}

// floorsCommitted remembers the floors that a committed transaction asked for,
// unless a Reset may have deleted them since.
func (c *Client) floorsCommitted(use *floorUse) { c.floorsKnown(use, use.types...) }

func (c *Client) floorsKnown(use *floorUse, types ...string) {
	if len(types) == 0 {
		return
	}
	c.floors.mu.Lock()
	defer c.floors.mu.Unlock()
	if use.forgets != c.floors.forgets {
		return
	}
	for _, typ := range types {
		c.floors.sawLocked(typ)
	}
}

// recordFloors writes the floor of each event type in evts that has
// none, on the transaction appending them: the floor commits with the
// type's first event or not at all. The first write wins, so a later
// release appending the same type changes nothing. A transaction asks once
// for each type (trackFloors): it rolls back no append but with all of itself.
// A plan's is never committed, so it writes no floor.
func (c *Client) recordFloors(ctx context.Context, tx Tx, evts []*Event) error {
	if Planning(ctx) {
		return nil
	}
	use, _ := ctx.Value(floorUseKey{}).(*floorUse)
	tracked := use != nil
	if !tracked {
		use = new(floorUse) // nobody says when it commits, or what it asked for before: nothing is remembered
	}
	var fresh []string
	c.floors.mu.Lock()
	for _, e := range evts {
		if !c.floors.seen[e.Type] && !contains(use.types, e.Type) && !contains(fresh, e.Type) {
			fresh = append(fresh, e.Type)
		}
	}
	c.floors.mu.Unlock()
	if len(fresh) == 0 {
		return nil
	}
	kept, err := c.floorsKept(ctx, tx)
	if err != nil || !kept {
		return err
	}
	for _, typ := range fresh {
		var tag CommandTag
		if l := c.reg.ledgerOfEvent(typ); l != nil {
			tag, err = c.recordLedgerFloor(ctx, tx, l, typ)
		} else {
			tag, err = tx.Exec(ctx, `
			INSERT INTO loom_event_floors (service, event_type, release)
			VALUES ($1,$2,$3)
			ON CONFLICT DO NOTHING`,
				c.reg.Service, typ, c.release)
		}
		if err != nil {
			return err
		}
		use.types = append(use.types, typ)
		if tracked && tag.RowsAffected() == 0 {
			c.floorsKnown(use, typ)
		}
	}
	return nil
}

// ledgerOfEvent is the ledger that has the event, nil for any other event.
func (r *Registry) ledgerOfEvent(typ string) *LedgerDef {
	for _, l := range r.Ledgers {
		if typ == l.Pending || typ == l.Settle.Event || typ == l.Fail.Event || typ == l.Return.Event {
			return l
		}
	}
	return nil
}

// recordLedgerFloor is recordFloors for an event of a ledger. A build has all four events of a ledger or none, so the
// release that wrote the first of them knows the others too. If a later one takes the first return, it is that
// earlier release that the return needs, and a rollback to it is not refused. A release of zero says nothing of who knows them, so
// it is passed over: after a first transfer by a build without a number, the first step of a kind by one with a number has that one's (ADR 0013).
func (c *Client) recordLedgerFloor(ctx context.Context, tx Tx, l *LedgerDef, typ string) (CommandTag, error) {
	return tx.Exec(ctx, `
		INSERT INTO loom_event_floors (service, event_type, release)
		SELECT $1, $2, COALESCE((SELECT MIN(release) FROM loom_event_floors
			WHERE service=$1 AND event_type IN ($4,$5,$6,$7) AND release>0 AND release<$3), $3)
		WHERE true
		ON CONFLICT DO NOTHING`,
		c.reg.Service, typ, c.release, l.Pending, l.Settle.Event, l.Fail.Event, l.Return.Event)
}

// keepVersionFloor writes the floor of workflow versions, if this build
// declares any and states a release. Call it before a transaction that can
// create versioned work, never inside one: it commits by itself, so the floor
// is there before the first such work, whatever becomes of that. The first
// write wins. It sends nothing for a service without versions, and one
// statement in the life of a client that has them.
//
// A build that states no release writes no row, where recordFloors writes a
// zero: a zero would stay, and a later build that does state one could then
// never protect the service.
func (c *Client) keepVersionFloor(ctx context.Context) error {
	if c.release == 0 || !c.reg.declaresVersions() {
		return nil
	}
	c.floors.mu.Lock()
	seen := c.floors.seen[workflowVersionFloor]
	c.floors.mu.Unlock()
	if seen {
		return nil
	}
	kept, err := c.floorsKept(ctx, c.db)
	if err != nil || !kept {
		return err
	}
	if _, err := c.db.Exec(ctx, `
		INSERT INTO loom_event_floors (service, event_type, release)
		VALUES ($1,$2,$3)
		ON CONFLICT DO NOTHING`, c.reg.Service, workflowVersionFloor, c.release); err != nil {
		return fmt.Errorf("loom: recording the release that first declared a workflow version: %w", err)
	}
	c.floors.saw(workflowVersionFloor)
	return nil
}

// keepPolicyFloor writes the floor of policy migrations on the transaction of
// one, so the floor is there if and only if the first migration is. It asks the
// store each time, and remembers nothing: migrations are rare, and an operator
// may have lifted the floor meanwhile. As for keepVersionFloor, a build that
// states no release writes none.
func (c *Client) keepPolicyFloor(ctx context.Context, tx Tx) error {
	if c.release == 0 {
		return nil
	}
	kept, err := c.floorsKept(ctx, tx)
	if err != nil || !kept {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_event_floors (service, event_type, release)
		VALUES ($1,$2,$3)
		ON CONFLICT DO NOTHING`, c.reg.Service, policyMigrationFloor, c.release); err != nil {
		return fmt.Errorf("loom: recording the release that first migrated a policy: %w", err)
	}
	return nil
}

func (f *floors) saw(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sawLocked(name)
}

func (f *floors) sawLocked(name string) {
	if f.seen == nil {
		f.seen = map[string]bool{}
	}
	f.seen[name] = true
}

// checkFloor refuses a build older than the store's floor: a *FloorError
// naming the newest release that first wrote a type this build predates.
// A build that states no release is not checked. The floor of policy migrations
// is for a Loom that does not know them, which this one does.
func (c *Client) checkFloor(ctx context.Context) error {
	if c.release == 0 {
		return nil
	}
	kept, err := c.floorsKept(ctx, c.db)
	if err != nil || !kept {
		return err
	}
	fe := &FloorError{Service: c.reg.Service, Release: c.release}
	var ahead int
	err = c.db.QueryRow(ctx, `
		SELECT event_type, release, count(*) OVER ()
		FROM loom_event_floors
		WHERE service=$1 AND release > $2 AND event_type <> $3
		ORDER BY release DESC, event_type
		LIMIT 1`,
		c.reg.Service, c.release, policyMigrationFloor).Scan(&fe.EventType, &fe.Floor, &ahead)
	if errors.Is(err, ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	fe.Others = ahead - 1
	return fe
}

// EventFloors lists the release that first wrote each event type in the
// service's log, by event type.
func (c *Client) EventFloors(ctx context.Context) ([]EventFloor, error) {
	rows, err := c.db.Query(ctx, `
		SELECT event_type, release, recorded_at FROM loom_event_floors
		WHERE service=$1 ORDER BY event_type`, c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []EventFloor{}
	for rows.Next() {
		var f EventFloor
		if err := rows.Scan(&f.EventType, &f.Release, &f.At); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// seedFloors gives every event type already in the log a floor of zero,
// once: the first Migrate after floors arrive. What wrote those types
// first is not known, so they hold no build back; every type written
// from then on gets its floor with its first event. The floors of workflow
// versions and of policy migrations say nothing of the event types, so they do
// not count.
func (c *Client) seedFloors(ctx context.Context) error {
	_, err := c.db.Exec(ctx, `
		INSERT INTO loom_event_floors (service, event_type, release)
		SELECT $1, t.type, 0
		FROM (SELECT DISTINCT type FROM loom_events WHERE service=$1) t
		WHERE NOT EXISTS (SELECT 1 FROM loom_event_floors WHERE service=$1 AND event_type NOT IN ($2,$3))
		ON CONFLICT DO NOTHING`, c.reg.Service, workflowVersionFloor, policyMigrationFloor)
	if err != nil {
		return err
	}
	c.floors.mu.Lock()
	c.floors.kept = 1
	c.floors.mu.Unlock()
	return nil
}
