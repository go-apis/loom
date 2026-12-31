package loom

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

// The lane of a timer, which fires one row at a time in due order, and the claim, which
// keeps it so for every instance of the service.
//
// A row's lane is read from the command it has now, never from what the row was when it was
// armed first: a key can be armed again for another instance or namespace. v0.223.0
// left the namespace column of such a row as it was, and may do so beside this release.
//
// The claim is where the order is kept. What a runner remembers may be out of date by the
// time a row has its slot: a stopping instance has given an earlier one back, or a key has
// been armed again. So the statement that claims a row checks that it still is in the
// lane it was read in, that it is the first there, and that no other of the lane is claimed.
//
// On PostgreSQL that statement sees what was committed when it began, and so not what
// another instance is claiming. A row that moves to the lane just then, due before that one, would
// be the first of it to whoever claims it. So the claims of a lane take turns, by a lock
// that lasts as long as the claim (laneLock).

// timerSQL is what a statement asks of a row's command and meta. namespace and target are the instance that the command goes to, or
// whose event a durable retry reacts to. process and eventOf are of a retry.
//
// SQLite stores a command as a text and parses it when it is asked, and nothing asked before v0.225.0. It gives up at 1,000 levels, where Go
// reads 10,000. An index on what fails could not be made, and no such row be written. So it asks first whether it can read the text. If it cannot, target
// is empty, as it is if the command names none: the row's instance is not known (Client.widen). A number that stands for a name is
// one to SQLite, and never equal to the text that was read of it, so it is made a text.
//
// On SQLite the index loom_timers_lane is on target, namespace and claimText, and loom_timers_claimed on until.
// On PostgreSQL an entry of an index has room for about 2,700 bytes, so there it is on timerHash. Two instances may
// have the same one, so whoever asks for that asks for the instance too.
type timerSQL struct {
	readable, namespace, target, process, eventOf string
	until, by                                     string // timerClaimed and timerClaimedBy
	claimText                                     string // see there
}

const (
	timerNamespace = `COALESCE(command->>'namespace', command->'event'->>'namespace', namespace)`
	timerTarget    = `COALESCE(command->>'aggregate_id', command->'event'->>'aggregate_id', '')`
	timerProcess   = `COALESCE(command->>'process', '')`
	timerEventOf   = `COALESCE(command->'event'->>'aggregate_type', '')`
	timerHash      = `hashtextextended(service || ' ' || ` + timerTarget + ` || ' ' || ` + timerNamespace + `, 0)`

	sqliteReads     = `CAST(CASE WHEN json_valid(command) THEN `
	sqliteNamespace = sqliteReads + timerNamespace + ` ELSE namespace END AS TEXT)`
	sqliteTarget    = sqliteReads + timerTarget + ` ELSE '' END AS TEXT)`
	sqliteUntil     = `CASE WHEN json_valid(meta) THEN meta->>'` + timerClaimed + `' END`
	sqliteClaimText = `COALESCE(` + sqliteUntil + `, 'waits')`
)

var (
	timerPostgres = timerSQL{`true`, timerNamespace, timerTarget, timerProcess, timerEventOf,
		`meta->>'` + timerClaimed + `'`, `meta->>'` + timerClaimedBy + `'`, timerClaimText}
	timerSQLite = timerSQL{`json_valid(command)`, sqliteNamespace, sqliteTarget, sqliteReads + timerProcess + ` ELSE '' END AS TEXT)`, sqliteReads + timerEventOf + ` ELSE '' END AS TEXT)`,
		sqliteUntil, `CASE WHEN json_valid(meta) THEN meta->>'` + timerClaimedBy + `' END`, sqliteClaimText}
)

func (c *Client) timerSQL() *timerSQL {
	if c.pool == nil {
		return &timerSQLite
	}
	return &timerPostgres
}

// timerKeyStart and timerKeyHash are what the indexes on PostgreSQL have of a key, for the same reason.
const (
	timerKeyStart = `left(key, 100)`
	timerKeyHash  = `hashtextextended(key, 0)`
)

// timerOrder is the due order, of the columns fire_at and key or of the place that two values
// name. Timers that are due at the same time go by their keys, and on PostgreSQL those whose first 100 characters are
// the same go by a hash: so the indexes have all of it, and no statement has to sort.
func (c *Client) timerOrder(at, key string) string {
	if c.pool == nil {
		return at + `, ` + key
	}
	return at + `, ` + strings.Replace(timerKeyStart, "key", key, 1) + `, ` + strings.Replace(timerKeyHash, "key", key, 1)
}

// timerOrdered is what a statement on PostgreSQL has to say of the service, which is $1, to be given the index loom_timers_order. That
// has no rows of a service with so long a name that an entry could have no room. Its statements do with loom_timers_due.
func (c *Client) timerOrdered() string {
	if c.pool == nil || len(c.reg.Service) >= 1000 {
		return ``
	}
	return ` AND octet_length(service) < 1000 `
}

// timerClaimed is the key in a row's meta that marks it as claimed, and not
// just due soon. Its value is the lease, as microseconds: the mark counts only
// while fire_at is still that, so whatever writes fire_at afterwards needs not
// know of it. A release without it neither sets nor heeds it.
//
// A marked row whose lease has run out is due, and the first of its lane: it was that when it
// was claimed.
const timerClaimed = "claimed_until"

const timerClaimMark = `((extract(epoch FROM fire_at) * 1000000)::bigint)::text`

// timerClaimText is that mark as the index loom_timers_lane has it, with a word for a row that was
// never claimed. That sorts behind each number: as text on PostgreSQL, and on SQLite,
// where the mark is a number, since every text does.
const timerClaimText = `COALESCE(meta->>'` + timerClaimed + `', 'waits')`

// timerMarked is the condition that a row's mark counts.
func (c *Client) timerMarked() string {
	if c.pool == nil {
		return `COALESCE(` + timerSQLite.until + ` = fire_at, false)`
	}
	return `COALESCE(meta->>'` + timerClaimed + `' = ` + timerClaimMark + `, false)`
}

// timerRows reads rows of the timer table for the runner, without what they
// would fire.
func (c *Client) timerRows(ctx context.Context, where string, args ...any) ([]timerRow, error) {
	q := c.timerSQL()
	rows, err := c.db.Query(ctx, `
		SELECT key, command_type, fire_at, `+q.namespace+`, `+q.target+`, `+q.process+`, `+q.eventOf+`,
		       COALESCE(`+q.by+`, ''), `+c.timerMarked()+`
		FROM loom_timers WHERE service = $1 AND `+where, append([]any{c.reg.Service}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []timerRow
	for rows.Next() {
		var row timerRow
		var cmdType, namespace, id, process, eventOf string
		if err := rows.Scan(&row.key, &cmdType, &row.at, &namespace, &id, &process, &eventOf, &row.claim, &row.marked); err != nil {
			return nil, err
		}
		switch cmdType {
		case tickType:
			row.lane = timerLane("tick", row.key)
		case retryTimerType:
			if row.lane = timerLane("retry", process, eventOf, namespace, id); id == "" {
				c.widen(retryOwner)
			}
			if c.wideLane(retryOwner) {
				row.lane = timerLane("retry")
			}
		default:
			owner := c.commandOwner(cmdType)
			row.lane, row.writes = timerLane("command", owner.kind, owner.name, namespace, id), true
			if id == "" {
				c.widen(owner)
			}
			if c.wideLane(owner) {
				row.lane = timerLane("command", owner.kind, owner.name)
			}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// timerLane names a lane by its parts, each behind its length. SQLite stores a text with any bytes, and a claim asks for the row by
// these very parts, so none may be changed on the way: JSON, for one, has no way to write a byte that is not UTF-8.
func timerLane(parts ...string) string {
	var lane strings.Builder
	for _, part := range parts {
		lane.WriteString(strconv.Itoa(len(part)))
		lane.WriteByte(':')
		lane.WriteString(part)
	}
	return lane.String()
}

// laneParts is the reverse of timerLane.
func laneParts(lane string) (parts []string, ok bool) {
	for lane != "" {
		size, rest, _ := strings.Cut(lane, ":")
		n, err := strconv.ParseUint(size, 10, 31)
		if err != nil || int(n) > len(rest) {
			return nil, false
		}
		parts, lane = append(parts, rest[:n]), rest[n:]
	}
	return parts, true
}

// laneWrites says whether the rows of a lane fire commands (timerRow.writes).
func laneWrites(lane string) bool { return strings.HasPrefix(lane, timerLane("command")) }

// timerOwner is what the timers that may share a lane belong to. Any name can be stored as the type of a command, so the kind is
// kept apart from it: no name is taken for one of another kind.
type timerOwner struct{ kind, name string }

const (
	ownerAggregate = "aggregate"
	ownerRecord    = "record"
	ownerUnknown   = "unknown" // a command that this build does not know, which is its own owner
)

// retryOwner has all durable retries.
var retryOwner = timerOwner{kind: "retry"}

// commandOwner is the aggregate or the record that a command is for. One
// that this build does not know is taken for its own.
func (c *Client) commandOwner(cmdType string) timerOwner {
	if agg, _ := c.reg.aggregateForCommand(cmdType); agg != nil {
		return timerOwner{ownerAggregate, agg.Name}
	}
	if rec, _ := c.reg.recordForCommand(cmdType); rec != nil {
		return timerOwner{ownerRecord, rec.Name}
	}
	return timerOwner{ownerUnknown, cmdType}
}

// ownedCommands is the reverse of commandOwner, made from its answers: every command that the registry holds is in the group of the
// owner that it has there, and so in one only, whatever the entries of the registry are. One that is in none is unknown, and
// stands for itself.
func (c *Client) ownedCommands(owner timerOwner) (names []string, defs []*CommandDef) {
	if owner.kind == ownerUnknown {
		return []string{owner.name}, nil
	}
	c.ownedOnce.Do(func() {
		c.owned = map[timerOwner][]*CommandDef{}
		seen := map[string]bool{}
		add := func(def *CommandDef) {
			if !seen[def.Name] { // the first of a name is the one that runs
				owner := c.commandOwner(def.Name)
				seen[def.Name], c.owned[owner] = true, append(c.owned[owner], def)
			}
		}
		for _, agg := range c.reg.Aggregates {
			for _, def := range agg.Commands {
				add(def)
			}
		}
		for _, rec := range c.reg.Records {
			for _, def := range rec.Commands {
				add(&CommandDef{Name: def.Name, New: def.New})
			}
		}
	})
	defs = c.owned[owner]
	for _, def := range defs {
		names = append(names, def.Name)
	}
	return names, defs
}

// wideLane says that all commands of an owner share a lane, since the store cannot tell
// where one of them goes. Only CommandTarget says that. A command that has it from the
// CommandBase it embeds stores what it answers. One that was written by hand may look elsewhere, or
// not always there. Then the row's namespace may be that of an earlier command, and its instance is not known.
func (c *Client) wideLane(owner timerOwner) bool {
	if wide, ok := c.wideLanes.Load(owner); ok {
		return wide.(bool)
	}
	_, defs := c.ownedCommands(owner)
	wide := slices.ContainsFunc(defs, func(def *CommandDef) bool { return !targetInJSON(def.New) })
	if known, ok := c.wideLanes.LoadOrStore(owner, wide); ok {
		return known.(bool)
	}
	return wide
}

// widen has all commands of an owner share a lane from now on, or all durable retries: of one of them it cannot be told where it goes.
// The runner forgets the lanes that it knows and reads them anew (timerRunner.relane), so that the others keep their order with that one.
func (c *Client) widen(owner timerOwner) {
	if !c.wideLane(owner) && c.wideLanes.CompareAndSwap(owner, false, true) {
		c.widened.Add(1)
	}
}

// widenLanes has the owner of a command share one lane also if a stored one says otherwise than CommandBase where it
// goes (spelledCommands). A runner asks once, before it reads any row: this build stores no such command, but for one that SQLite cannot
// read, and that shows when the row is read (timerRows).
func (c *Client) widenLanes(ctx context.Context) error {
	names, err := c.spelledCommands(ctx, c.db)
	if err != nil {
		return err
	}
	c.spelled.Store(&names)
	for _, name := range names {
		c.widen(c.commandOwner(name))
	}
	return nil
}

// spelledCommands are the types of the stored commands in which timerSQL may not find the target that
// Go does. CommandBase writes each of the two names once, and an ID in small letters with hyphens. So the type was
// written by hand when an older build stored such a command. It is decoded all the same: Go does not mind the case
// of a name, and takes an ID without hyphens, in capitals, in braces or as a URN.
func (c *Client) spelledCommands(ctx context.Context, q querier) ([]string, error) {
	asks := c.timerSQL()
	object, names := `jsonb_typeof(command) = 'object'`, `jsonb_object_keys(command) AS name(key)` // which fails for another
	if c.pool == nil {
		object, names = asks.readable, `json_each(command)`
	}
	rows, err := q.Query(ctx, `
		SELECT DISTINCT command_type FROM loom_timers WHERE service = $1 AND command_type <> $2 AND command_type <> $3 AND CASE WHEN `+object+` THEN (
			command->>'namespace' IS NULL OR length(COALESCE(command->>'aggregate_id', '')) <> 36
			OR command->>'aggregate_id' <> lower(command->>'aggregate_id')
			OR (SELECT count(*) FROM `+names+` WHERE lower(key) IN ('namespace', 'aggregate_id')) <> 2) ELSE true END`, c.reg.Service, tickType, retryTimerType)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(row ScanRow) (name string, err error) { return name, row.Scan(&name) })
}

// targetInJSON says whether whatever command is stored has its target in its JSON where
// timerSQL looks for it. No number of examples shows that of a CommandTarget written
// by hand, so it has to be the one of CommandBase, and no JSON method of the type may come
// between. Then where the fields of CommandBase are in the JSON is a matter of
// the type alone (another field may have their names), and one example shows it.
func targetInJSON(command func() Command) (is bool) {
	defer func() {
		if recover() != nil { // it cannot do without more than that
			is = false
		}
	}()
	cmd := command()
	t := reflect.TypeOf(cmd)
	if t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Struct || !baseTarget(t.Elem()) {
		return false
	}
	for _, own := range []reflect.Type{reflect.TypeFor[json.Marshaler](), reflect.TypeFor[json.Unmarshaler](),
		reflect.TypeFor[encoding.TextMarshaler](), reflect.TypeFor[encoding.TextUnmarshaler]()} {
		if t.Implements(own) {
			return false
		}
	}
	base := CommandBase{AggregateID: uuid.MustParse("6c1f3d0e-8a52-4b7c-9d3e-2f5a7b9c1d4e"), Namespace: "a namespace"}
	raw, err := json.Marshal(base)
	if err != nil {
		return false
	}
	if err := json.Unmarshal(raw, cmd); err != nil {
		return false
	}
	if ns, id := cmd.CommandTarget(); ns != base.Namespace || id != base.AggregateID {
		return false
	}
	if raw, err = json.Marshal(cmd); err != nil {
		return false
	}
	var stored map[string]any
	err = json.Unmarshal(raw, &stored)
	return err == nil && stored["namespace"] == base.Namespace && stored["aggregate_id"] == base.AggregateID.String()
}

// baseTarget says that the CommandTarget of a struct is that of the CommandBase it embeds.
// Reflection has no word for a promoted method, but the compiler writes the code of one itself, and
// so it is in no source file. If it is not certain, the answer is no.
func baseTarget(t reflect.Type) bool {
	base := reflect.TypeFor[CommandBase]()
	if t == base {
		return true
	}
	if field, ok := t.FieldByName("CommandBase"); !ok || !field.Anonymous || field.Type != base || len(field.Index) != 1 {
		return false
	}
	target, ok := t.MethodByName("CommandTarget")
	if !ok { // a pointer to it has its own
		return false
	}
	own, _ := base.MethodByName("CommandTarget")
	// More than one frame, if the call of another function was compiled into it.
	frames := runtime.CallersFrames([]uintptr{target.Func.Pointer() + 1})
	for {
		frame, more := frames.Next()
		if frame.File != "<autogenerated>" && frame.Function != runtime.FuncForPC(own.Func.Pointer()).Name() {
			return false
		}
		if !more {
			return true
		}
	}
}

// askedCommands are the commands that have to be asked where they go (storedTarget): all whose JSON
// may not say it (targetInJSON), or of which one is stored that does not (spelledCommands). The store is asked for those once, by
// whichever needs it first, and again when the timer runner starts.
func (c *Client) askedCommands(ctx context.Context, q querier) ([]string, error) {
	spelled := c.spelled.Load()
	if spelled == nil {
		names, err := c.spelledCommands(ctx, q)
		if err != nil {
			return nil, err
		}
		spelled = &names
		c.spelled.CompareAndSwap(nil, spelled)
	}
	names := append([]string{}, *spelled...) // and not nil, which is NULL to PostgreSQL
	for _, agg := range c.reg.Aggregates {
		for _, def := range agg.Commands {
			if !targetInJSON(def.New) {
				names = append(names, def.Name)
			}
		}
	}
	for _, rec := range c.reg.Records {
		for _, def := range rec.Commands {
			if !targetInJSON(def.New) {
				names = append(names, def.Name)
			}
		}
	}
	return names, nil
}

// storedTarget asks a stored command where it goes. It answers ok=false if this build cannot
// read the command: then timerSQL is the best there is. What a person protected in it stays so, and is not looked at.
func (c *Client) storedTarget(cmdType string, version int, raw []byte) (namespace string, id uuid.UUID, ok bool) {
	defer func() {
		if recover() != nil {
			namespace, id, ok = "", uuid.Nil, false
		}
	}()
	cmd, err := c.decodeStoredCommand(cmdType, version, raw)
	if err != nil {
		return "", uuid.Nil, false
	}
	namespace, id = cmd.CommandTarget()
	return namespace, id, true
}

// oneOf is the condition that a column is one of names. bind adds an argument to the statement
// and answers its placeholder. PostgreSQL has no text with a NUL or with bytes that are not UTF-8, and refuses a
// statement that asks for one, so there such a name is left out.
func (c *Client) oneOf(column string, names []string, bind func(any) string) string {
	if c.pool != nil {
		if odd := func(name string) bool { return !utf8.ValidString(name) || strings.Contains(name, "\x00") }; slices.ContainsFunc(names, odd) {
			names = slices.DeleteFunc(slices.Clone(names), odd)
		}
		return column + ` = ANY(` + bind(names) + `)`
	}
	in := make([]string, len(names))
	for i, name := range names {
		in[i] = bind(name)
	}
	return column + ` IN (` + strings.Join(in, `, `) + `)`
}

// isAsked is the condition that a row's command is one of those, or one that says nothing of where it goes, as if SQLite cannot read it.
func (c *Client) isAsked(names []string, bind func(any) string) string {
	return `(` + c.oneOf("command_type", names, bind) + ` OR ` + c.timerSQL().target + ` = '' AND command_type <> '` + retryTimerType + `')`
}

// timersOfLane is what a statement says of one lane.
type timersOfLane struct {
	is string // the condition that a row is in it, as timerRows has it
	// first is a query for the keys of those of its rows that are so: the ones that were ever claimed,
	// and of the others the first that is due before a time and key, if these are given. It
	// may answer more of them behind that. It is nil for a lane that has only one row.
	first func(before, so string) string

	// On PostgreSQL, the conditions that a row is one of it that was ever claimed, and one that was not.
	marked, waits string
	// over is the condition that a row is one of those that are passed over (timer_locked.go), if there are any.
	over string
}

// ofLane has the SQL for a lane. The service is $1, and bind adds an argument to the statement and
// answers its placeholder. The rows in over are not among its first.
func (c *Client) ofLane(lane string, bind func(any) string, over []timerRow) (timersOfLane, error) {
	parts, ok := laneParts(lane)
	if !ok {
		return timersOfLane{}, fmt.Errorf("loom: %q is no lane of timers", lane)
	}
	if len(parts) == 2 && parts[0] == "tick" { // the only row of its lane
		return timersOfLane{is: `command_type = ` + bind(tickType) + ` AND key = ` + bind(parts[1])}, nil
	}
	from, isOver := `SELECT key FROM loom_timers WHERE service = $1 AND `, ``
	if len(over) > 0 {
		isOver = overTimers(over, bind)
		from += `NOT (` + isOver + `) AND `
	}
	asks := c.timerSQL()
	inOrder := c.timerOrder(`fire_at`, `key`)
	var id, namespace, kind string
	switch {
	case len(parts) == 3 && parts[0] == "command", len(parts) == 1 && parts[0] == "retry": // a wide one (wideLane)
		types := []string{retryTimerType}
		if parts[0] == "command" {
			types, _ = c.ownedCommands(timerOwner{parts[1], parts[2]})
		}
		is := c.oneOf("command_type", types, bind)
		waits := func(before string) string {
			return from + is + c.timerOrdered() + ` AND ` + asks.claimText + ` = 'waits' AND (` + inOrder + `) < (` + before + `) ORDER BY ` + inOrder + ` LIMIT 1`
		}
		return timersOfLane{is: is, over: isOver, marked: asks.until + ` IS NOT NULL AND ` + is, waits: is + c.timerOrdered() + ` AND ` + asks.claimText + ` = 'waits'`, first: func(before, so string) string {
			// With the order PostgreSQL takes the index of the claimed rows. It expects many of them.
			claimed := from + asks.until + ` IS NOT NULL AND ` + is + ` AND ` + so + ` ORDER BY fire_at`
			if before == "" {
				return claimed
			}
			return `SELECT key FROM (` + claimed + ` LIMIT 1) c UNION ALL SELECT key FROM (` + waits(before) + `) w`
		}}, nil
	case len(parts) == 5 && parts[0] == "retry":
		namespace, id = bind(parts[3]), bind(parts[4])
		kind = `command_type = ` + bind(retryTimerType) +
			` AND ` + asks.process + ` = ` + bind(parts[1]) + ` AND ` + asks.eventOf + ` = ` + bind(parts[2])
	case len(parts) == 5 && parts[0] == "command":
		namespace, id = bind(parts[3]), bind(parts[4])
		types, _ := c.ownedCommands(timerOwner{parts[1], parts[2]})
		kind = c.oneOf("command_type", types, bind)
	default:
		return timersOfLane{}, fmt.Errorf("loom: %q is no lane of timers", lane)
	}
	instance := asks.target + ` = ` + id + ` AND ` + asks.namespace + ` = ` + namespace
	is := instance + ` AND ` + kind
	if c.pool == nil {
		waits := func(before string) string {
			return from + is + c.timerOrdered() + ` AND ` + asks.claimText + ` = 'waits' AND (` + inOrder + `) < (` + before + `) ORDER BY ` + inOrder + ` LIMIT 1`
		}
		return timersOfLane{is: is, first: func(before, so string) string {
			claimed := from + is + ` AND ` + asks.claimText + ` < 'waits' AND ` + so
			if before == "" {
				return claimed
			}
			return claimed + ` UNION ALL SELECT key FROM (` + waits(before) + `)`
		}}, nil
	}
	// Nearly always there is no such row, which PostgreSQL does not expect of a long lane:
	// it would look for one through the whole table. No other index has this order.
	// It has no figures for the instance either, but for the hash. It takes a plain condition on that for one that hardly any row
	// meets, and the order is worth nothing then.
	hashed := timerHash + ` = hashtextextended($1::text || ' ' || ` + id + `::text || ' ' || ` + namespace + `::text, 0) AND COALESCE(` + instance + `, false) AND ` + kind
	return timersOfLane{is: is, over: isOver, marked: hashed + ` AND ` + timerClaimText + ` < 'waits'`, waits: hashed + ` AND ` + timerClaimText + ` = 'waits'`, first: func(before, so string) string {
		end := `'claimed', ` + c.timerOrder(`'-infinity'`, `''`) // between the digits and 'waits'
		if before != "" {
			end = `'waits', ` + before
		}
		return from + hashed + ` AND (` + timerClaimText + `, ` + inOrder + `) < (` + end + `) AND ` + so +
			` ORDER BY ` + timerClaimText + `, ` + inOrder
	}}, nil
}

// firstOf is the condition, on a row with the key $2 that is due at $3, that nothing of
// its lane goes before it: no row that is claimed, and none that is due before it.
// isMarked is what was read of the row (timerRow.marked). Those that are passed over do not count, for as long as
// they are locked. It asks for the lock that the claim takes: a weaker one may be had where the claim gets none.
func (c *Client) firstOf(lane timersOfLane, isMarked bool) string {
	if lane.first == nil {
		return `true`
	}
	place := c.timerOrder(`$3`, `$2`)
	before := `(` + c.timerOrder(`fire_at`, `key`) + `) < (` + place + `)`
	marked := c.timerMarked()
	is, waits, goes := `NOT `+marked, place, marked+` OR `+before
	if isMarked { // it was the first when it was claimed, so it goes before all that wait
		is, waits, goes = marked, ``, marked+` AND (fire_at > now() OR `+before+`)`
	}
	// EXISTS would drop the order.
	first := is + ` AND (` + lane.first(waits, `(`+goes+`) AND key <> $2`) + ` LIMIT 1) IS NULL`
	if lane.over != "" {
		first += ` AND (SELECT key FROM loom_timers WHERE service = $1 AND ` + lane.over + ` AND (` + goes + `) AND key <> $2 LIMIT 1 FOR UPDATE SKIP LOCKED) IS NULL`
	}
	return first
}

// claimTimer leases one due row and commits that, if the row is still as it was read,
// also in its lane, and the first of that. SKIP LOCKED passes over one that
// somebody is writing, and the pushed-out fire_at keeps other pollers off it
// afterwards, with no lock held. hold is what holdTimer answered for the row.
//
// fired, on PostgreSQL, is the row before it, which is deleted first (deleteClaimed), in the
// same transaction. Somebody who cancels or arms both again can hold that row, for long, and waits for
// the next one. Neither that one nor the lane is locked meanwhile.
//
// The lease counts from when the row is locked, and no lock is waited for in between.
//
// ctx is not to end at once when the runner stops (pastStop): the claim could
// commit all the same, and nobody would know that it is to be given back.
func (c *Client) claimTimer(ctx context.Context, row timerRow, hold *timerHold, fired *dueTimer) (d dueTimer, ok bool, err error) {
	d = dueTimer{key: row.key, dueAt: row.at}
	args := []any{c.reg.Service, row.key, row.at}
	bind := func(arg any) string {
		args = append(args, arg)
		return "$" + strconv.Itoa(len(args))
	}
	lane, err := c.ofLane(row.lane, bind, row.over)
	if err != nil {
		return d, false, err
	}
	is := `service = $1 AND key = $2 AND fire_at = $3 AND ` + lane.is
	if c.pool == nil {
		// one writer, so nothing to skip: the condition on fire_at is enough.
		// SQLite gives a time in RETURNING no type, so the lease is bound.
		is += ` AND ` + c.firstOf(lane, row.marked)
		d.leasedAt = c.workflowNow().Add(timerLease)
		// Its text is long, and to compile that takes longer than to run it.
		err = c.db.QueryRow(withSQLiteKept(ctx), `
			UPDATE loom_timers SET fire_at = `+bind(d.leasedAt)+`, meta = json_set(CASE WHEN CASE WHEN json_valid(meta) THEN json_type(meta) END = 'object' THEN meta ELSE '{}' END, '$.`+timerClaimed+`', `+bind(d.leasedAt.UnixMicro())+`, '$.`+timerClaimedBy+`', `+bind(hold.id)+`),
				`+timerWorkerSet(bind(c.loopWorker), bind(d.leasedAt))+`
			WHERE `+is+`
			RETURNING command_type, command_version, command, meta, created_at, claimed_due`, args...).
			Scan(&d.cmdType, &d.cmdVersion, &d.cmd, &d.meta, &d.storedAt, &d.dueAt)
	} else {
		before := ctx
		switch {
		case fired != nil:
			before = withPGBefore(ctx, `WITH fired AS (`+timerDelete+` RETURNING 1) SELECT pg_advisory_xact_lock(hashtextextended($5, 0)) FROM (SELECT count(*) FROM fired) f`,
				c.reg.Service, fired.key, fired.leasedAt, fired.cmd, c.laneLock(row))
		case lane.first != nil:
			before = c.inLaneLock(ctx, row)
		}
		is += ` AND ` + c.firstOf(lane, row.marked)
		err = c.db.QueryRow(before, `
			UPDATE loom_timers t SET fire_at = due.lease, meta = CASE jsonb_typeof(t.meta) WHEN 'object' THEN t.meta ELSE '{}' END || jsonb_build_object('`+timerClaimed+`', `+
			strings.ReplaceAll(timerClaimMark, "fire_at", "due.lease")+`),
				`+timerWorkerSet(bind(c.loopWorker), "due.lease")+`
			FROM (
				SELECT at, clock_timestamp() + make_interval(secs => `+bind(timerLease.Seconds())+`) AS lease
				FROM (SELECT ctid AS at FROM loom_timers WHERE `+is+` FOR UPDATE SKIP LOCKED) locked
			) due
			WHERE t.ctid = due.at
			RETURNING t.command_type, t.command_version, t.command, t.meta, t.fire_at, t.created_at, t.claimed_due`, args...).
			Scan(&d.cmdType, &d.cmdVersion, &d.cmd, &d.meta, &d.leasedAt, &d.storedAt, &d.dueAt)
	}
	if errors.Is(err, ErrNoRows) {
		return d, false, nil
	}
	return d, err == nil, err
}

// timerWorkerSet records a claim for Client.Claims and for the release at Close
// (claims.go): which client has it, until when, and when the row was due. A row
// whose own claim ran out keeps the time it was due before that claim, so a
// tick that is tried again has the time it had (daily.go). The marks count only
// while claimed_until is fire_at, as the one in meta does. It reads the row as
// it was before the claim.
func timerWorkerSet(worker, lease string) string {
	return `claimed_by = ` + worker + `, claimed_until = ` + lease +
		`, claimed_due = CASE WHEN claimed_until = fire_at THEN COALESCE(claimed_due, fire_at) ELSE fire_at END`
}

// laneLock names the lock that a claim on PostgreSQL waits for before it looks at the lane, and holds
// until it has committed. It would not see what another instance is claiming there. A look for locked rows takes it too (lockedTimers). SQLite
// has one writer. An aggregate may have a name that PostgreSQL does not take as a text, so the lane is quoted.
func (c *Client) laneLock(row timerRow) string {
	return "loom:timers:" + c.reg.Service + ":" + strconv.QuoteToASCII(row.lane)
}

// inLaneLock has the next QueryRow wait for that lock first.
func (c *Client) inLaneLock(ctx context.Context, row timerRow) context.Context {
	return withPGBefore(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, c.laneLock(row))
}

// timerBefore is the row of the lane that goes next, or that fires, as it is now that
// row could not be claimed. It is nil if there is none, or if that cannot be told.
func (c *Client) timerBefore(ctx context.Context, row timerRow) *timerRow {
	var args []any
	lane, err := c.ofLane(row.lane, func(arg any) string {
		args = append(args, arg)
		return "$" + strconv.Itoa(len(args)+1) // after the service
	}, nil)
	if err != nil || lane.first == nil {
		return nil
	}
	// The claimed one is first, and else the first that is due.
	marked := c.timerMarked()
	rows, err := c.timerRows(ctx, `(
			key IN (`+lane.first(``, `(`+marked+` OR fire_at <= now())`)+`)
			OR key = (`+lane.first(c.timerOrder(`now()`, `''`), c.timerSQL().claimText+` = 'waits'`)+` LIMIT 1)
		) ORDER BY CASE WHEN `+marked+` THEN 0 ELSE 1 END, `+c.timerOrder(`fire_at`, `key`)+` LIMIT 1`, args...)
	if err != nil || len(rows) == 0 {
		return nil
	}
	return &rows[0]
}
