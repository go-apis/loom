package loom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// All of this is a trial and may change: capturing an instance, loading it, and
// replaying it. What does not hold yet is listed at LoadFixture and in
// docs/notes/instance-replay.md. Use a fixture for debugging, in a store of its
// own, never in one that holds real data.
//
// A fixture is what the store holds of one instance, as a value that can be
// written to a file and loaded into an empty store of either kind. It is the
// input of a replay (loomtest.OpenReplay): a build is run on what a real run
// left behind, to see what it does next (docs/notes/instance-replay.md).
//
// A fixture holds the instance's data as the store holds it: event payloads,
// messages, agent asks and answers, effect results and stored commands. That
// can be customer data. Most @pii fields stay sealed, but the wrapped data key
// that opens them is in the fixture as well, and the outbox holds published
// events as the bus gets them, opened. Loom therefore captures only when
// CaptureFixture is called. Nothing else calls it: no hook, no runner, no
// endpoint and no command.

// InstanceFixtureFormat is the format CaptureFixture writes, and the only one
// that LoadFixture reads. It is part of a trial and may change.
const InstanceFixtureFormat = 1

// CaptureOptions names what CaptureFixture captures. It is part of a trial and
// may change.
type CaptureOptions struct {
	Aggregate string
	Namespace string
	ID        uuid.UUID
	// Also names further instances to capture beside this one. The instances
	// it supervises are captured without being named, and theirs in turn, but
	// only while their loops run: Loom does not know of one that has ended.
	// Instances that share a data key, such as a stream and its fork, do not load
	// together yet (LoadFixture).
	Also []ChildRef
	// At is the time of the capture, which a replay starts from. Zero is the
	// store's time now. Set it to when the store was last in use to capture
	// from a copy or a backup.
	At time.Time
}

// InstanceFixture is one instance captured. It is part of a trial and may change,
// its file format too. It may contain customer data:
// treat a file of it as you would a copy of the store. Its JSON encoding is
// its file format.
type InstanceFixture struct {
	Format  int    `json:"format"`
	Service string `json:"service"`
	// Instances are those captured. The one asked for is the first.
	Instances []ChildRef `json:"instances"`
	At        time.Time  `json:"at"`
	// Head is the last global_seq of the store it was captured from. What is
	// appended after a load goes on from there.
	Head int64 `json:"head"`
	// Tables are the rows, by table.
	Tables map[string][]FixtureRow `json:"tables"`
}

// FixtureRow is one row, by column. A value is null, a boolean, a number or a
// string. A time is an RFC 3339 string. Bytes, and JSON as the store holds it,
// are {"blob": "text"}, or {"base64": "..."} if they are not UTF-8.
type FixtureRow map[string]json.RawMessage

// FixtureOmission is something of the store that a fixture deliberately does
// not hold. With no Column it is the whole table.
type FixtureOmission struct {
	Table  string
	Column string
	Why    string
}

// FixtureOmissions lists everything of Loom's tables that CaptureFixture
// leaves out. All else about the captured instances is in the fixture.
func FixtureOmissions() []FixtureOmission { return slices.Clone(fixtureOmissions) }

var fixtureOmissions = []FixtureOmission{
	{"loom_events", "archive_state", "an archived payload is captured in its event's data, so every event is loaded as not archived"},
	{"loom_event_archive", "", "archived payloads are captured in their events' data"},
	{"loom_checkpoints", "", "only the rows of projections are left out: a replay folds the captured events again"},
	{"loom_effects", "", "only those of reactions to other events are left out: a journal entry names its event and no instance"},
	{"loom_delivery_versions", "", "only those of deliveries of other events are left out: the row names its event and no instance"},
	{"loom_delivery_attempts", "", "it is of attempts that are under way in the store, and a loaded instance has none"},
	{"loom_batch_items", "", "only the items of other instances are left out: loom_batches still counts them"},
	{"loom_resource_audit", "", "only the entries that name no instance are left out: who bound and trusted the installation"},
	{"loom_entities", "", "projections write them, and fold them again from the captured events"},
	{"loom_records", "", "a record is not part of a workflow instance"},
	{"loom_entity_revisions", "", "bookkeeping of the read cache"},
	{"loom_page_scopes", "", "bookkeeping of paged lists"},
	{"loom_page_keys", "", "bookkeeping of paged lists"},
	{"loom_shred_epochs", "", "bookkeeping of the key cache"},
	{"loom_dedup", "", "receipts of other services' events, which belong to a process and to no instance"},
	{"loom_dedup_blocks", "", "receipts of other services' events, which belong to a process and to no instance"},
	{"loom_idempotency", "", "callers' keys, which are not linked to an instance"},
	{"loom_event_floors", "", "which release first wrote an event type, a fact of the store"},
	{"loom_setting_changes", "", "the audit of settings: their current values are captured"},
	{"loom_timer_files", "", "what tells the files beside a SQLite database from others, a fact of the store"},
	{"loom_instances", "", "the processes that were running, not workflow instances"},
	{"loom_ledgers", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_accounts", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_transfers", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_entries", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_balances", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_pending", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_batch_refusals", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_total_rules", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_total_steps", "", "a ledger is not part of a workflow instance"},
	{"loom_ledger_totals", "", "a ledger is not part of a workflow instance"},
}

// fixtureTables are the tables a fixture may hold rows of, each with the
// order its rows are captured in. Those that name the instance in
// aggregate_type, namespace and aggregate_id are keyed.
var fixtureTables = []struct {
	name, order string
	keyed       bool
}{
	{"loom_events", "global_seq", true},
	{"loom_snapshots", "version", true},
	{"loom_loop_due", "aggregate_id", true},
	{"loom_workflow_inbox", "cursor", true},
	{"loom_operation_plans", "operation_id", true},
	{"loom_operation_runs", "operation_id", true},
	{"loom_operation_repairs", "input_digest", true},
	{"loom_operation_interventions", "operation_id, revision", true},
	{"loom_operation_history", "operation_id, revision", true},
	{"loom_operation_migrations", "operation_id, revision", true},
	{"loom_workflow_audit", "id", true},
	{"loom_approvals", "name", true},
	{"loom_agents", "name", true},
	{"loom_resource_instances", "installation", true},
	{"loom_resource_owners", "installation, name", true},
	{"loom_resources", "installation, incarnation, name, attempt", true},
	{"loom_resource_endings", "installation, generation", true},
	{"loom_resource_archive", "installation, incarnation, name, attempt", true},
	{"loom_resource_audit", "id", true},
	{"loom_resource_bindings", "installation", false},
	{"loom_resource_cleanups", "installation, driver, outside, backend_id", false},
	{"loom_effects", "scope, key", false},
	{"loom_delivery_versions", "process, event_key", false},
	{"loom_timers", "fire_at, key", false},
	{"loom_plans", "created_at, id", false},
	{"loom_batches", "created_at, id", false},
	{"loom_batch_items", "batch_id, seq", false},
	{"loom_dead_letters", "id", false},
	{"loom_dismissed_letters", "seq", false},
	{"loom_outbox", "id", false},
	{"loom_keys", "namespace, stream_id", false},
	{"loom_key_aliases", "namespace, stream_id", false},
	{"loom_checkpoints", "runner", false},
	{"loom_settings", "namespace, name", false},
}

func fixtureTableOrder(table string) (order string, ok bool) {
	for _, t := range fixtureTables {
		if t.name == table {
			return t.order, true
		}
	}
	return "", false
}

// CaptureFixture is a trial and may change (what does not hold yet is at
// LoadFixture). Use what it answers for debugging, in a store of its own.
//
// It reads everything the store holds of an instance of an
// aggregate, and of those it supervises, in one transaction that writes
// nothing. FixtureOmissions lists what it leaves out. The result can hold
// customer data: capture an instance only when you need it, and keep the
// fixture where you may keep that data.
func (c *Client) CaptureFixture(ctx context.Context, opts CaptureOptions) (*InstanceFixture, error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if c.pool != nil {
		if _, err := tx.Exec(ctx, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`); err != nil {
			return nil, err
		}
	}
	r := fixtureCapture{c: c, tx: tx, seqs: map[int64]bool{}, columns: map[string][]fixtureColumn{},
		f: &InstanceFixture{Format: InstanceFixtureFormat, Service: c.reg.Service, At: opts.At.UTC(), Tables: map[string][]FixtureRow{}}}
	if opts.At.IsZero() {
		if r.f.At, err = c.agentClock(ctx, tx); err != nil {
			return nil, err
		}
		r.f.At = r.f.At.UTC()
	}
	if err := r.capture(ctx, append([]ChildRef{{opts.Aggregate, opts.Namespace, opts.ID}}, opts.Also...)); err != nil {
		return nil, fmt.Errorf("loom: capture %s %s: %w", opts.Aggregate, opts.ID, err)
	}
	return r.f, nil
}

type fixtureCapture struct {
	c       *Client
	tx      Tx
	f       *InstanceFixture
	seqs    map[int64]bool // the captured events
	columns map[string][]fixtureColumn
}

func (r *fixtureCapture) capture(ctx context.Context, named []ChildRef) error {
	if err := r.instances(ctx, named); err != nil {
		return err
	}
	service := r.c.reg.Service
	if err := r.tx.QueryRow(ctx, `SELECT COALESCE(MAX(global_seq), 0) FROM loom_events`).Scan(&r.f.Head); err != nil {
		return err
	}
	for _, in := range r.f.Instances {
		for _, t := range fixtureTables {
			if !t.keyed {
				continue
			}
			if err := r.add(ctx, t.name, `service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`, service, in.Aggregate, in.Namespace, in.ID); err != nil {
				return err
			}
		}
		if err := r.archived(ctx, in); err != nil {
			return err
		}
		if err := r.keys(ctx, in); err != nil {
			return err
		}
		if err := r.add(ctx, "loom_outbox", `service=$1 AND ordering_key=$2`, service,
			(&Envelope{Service: service, Namespace: in.Namespace, AggregateType: in.Aggregate, AggregateID: in.ID.String()}).OrderingKey()); err != nil {
			return err
		}
	}
	for _, step := range []func(context.Context) error{r.resources, r.effects, r.deliveries, r.commands, r.letters} {
		if err := step(ctx); err != nil {
			return err
		}
	}
	if err := r.add(ctx, "loom_checkpoints", `service=$1 AND runner LIKE 'process:%'`, service); err != nil {
		return err
	}
	for _, namespace := range append(r.namespaces(), EveryNamespace) {
		if err := r.add(ctx, "loom_settings", `service=$1 AND namespace=$2`, service, namespace); err != nil {
			return err
		}
	}
	return nil
}

// instances finds what to capture: the named instances, and those that they
// supervise.
func (r *fixtureCapture) instances(ctx context.Context, named []ChildRef) error {
	for _, in := range named {
		switch {
		case r.c.reg.aggregateDef(in.Aggregate) == nil:
			if err := r.c.reg.notForLedgers("capture", in.Aggregate, staysInItsStore); err != nil {
				return err
			}
			return fmt.Errorf("%s is not an aggregate of %s", in.Aggregate, r.c.reg.Service)
		case r.c.tables[in.Aggregate] != nil:
			return fmt.Errorf("%s is an @table aggregate, whose typed row a fixture cannot hold", in.Aggregate)
		}
		var exists bool
		if err := r.tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4)`,
			r.c.reg.Service, in.Namespace, in.Aggregate, in.ID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%s %s has no events in namespace %q", in.Aggregate, in.ID, in.Namespace)
		}
	}
	for next := named; len(next) > 0; next = next[1:] {
		in := next[0]
		if slices.Contains(r.f.Instances, in) {
			continue
		}
		r.f.Instances = append(r.f.Instances, in)
		rows, err := r.tx.Query(ctx, `SELECT aggregate_type, aggregate_id FROM loom_loop_due
			WHERE service=$1 AND namespace=$2 AND parent_type=$3 AND parent_id=$4 ORDER BY aggregate_type, aggregate_id`,
			r.c.reg.Service, in.Namespace, in.Aggregate, in.ID)
		if err != nil {
			return err
		}
		children, err := collectRows(rows, func(row ScanRow) (ChildRef, error) {
			child := ChildRef{Namespace: in.Namespace}
			return child, row.Scan(&child.Aggregate, &child.ID)
		})
		if err != nil {
			return err
		}
		next = append(next, children...)
	}
	return nil
}

func (r *fixtureCapture) namespaces() []string {
	var out []string
	for _, in := range r.f.Instances {
		if !slices.Contains(out, in.Namespace) {
			out = append(out, in.Namespace)
		}
	}
	return out
}

func (r *fixtureCapture) has(aggregate, namespace, id string) bool {
	parsed, err := uuid.Parse(id)
	return err == nil && slices.Contains(r.f.Instances, ChildRef{aggregate, namespace, parsed})
}

// archived puts back into the instance's events the payloads that retention
// has moved out of them, wherever they are.
func (r *fixtureCapture) archived(ctx context.Context, in ChildRef) error {
	rows := r.f.Tables["loom_events"]
	for _, row := range rows {
		delete(row, "archive_state")
		if seq, err := strconv.ParseInt(string(row["global_seq"]), 10, 64); err == nil {
			r.seqs[seq] = true
		}
	}
	if columns, err := r.columnsOf(ctx, "loom_events"); err != nil {
		return err
	} else if !slices.ContainsFunc(columns, func(c fixtureColumn) bool { return c.name == "archive_state" }) {
		return nil
	}
	found, err := r.tx.Query(ctx, `SELECT global_seq, `+eventPayloadSQL+` FROM loom_events
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND archive_state=1`,
		r.c.reg.Service, in.Aggregate, in.Namespace, in.ID)
	if err != nil {
		return err
	}
	type archived struct {
		seq         int64
		hot, packed []byte
	}
	events, err := collectRows(found, func(row ScanRow) (a archived, err error) {
		return a, row.Scan(&a.seq, &a.hot, &a.packed)
	})
	if err != nil {
		return err
	}
	for _, a := range events {
		data, err := r.c.payload(ctx, a.seq, a.hot, a.packed)
		if err != nil {
			return fmt.Errorf("archived event %d: %w", a.seq, err)
		}
		for _, row := range rows {
			if string(row["global_seq"]) == strconv.FormatInt(a.seq, 10) {
				row["data"] = fixtureBytes(data)
			}
		}
	}
	return nil
}

// keys takes the data key that the stream is sealed under, which a fork
// shares with its source (pii.go keyHome).
func (r *fixtureCapture) keys(ctx context.Context, in ChildRef) error {
	service := r.c.reg.Service
	if err := r.add(ctx, "loom_key_aliases", `service=$1 AND namespace=$2 AND stream_id=$3`, service, in.Namespace, in.ID); err != nil {
		return err
	}
	return r.add(ctx, "loom_keys", `service=$1 AND stream_id=$3 AND (namespace=$2 OR namespace IN (
		SELECT of_namespace FROM loom_key_aliases WHERE service=$1 AND namespace=$2 AND stream_id=$3))`, service, in.Namespace, in.ID)
}

// resources takes the binding that the captured attempts were made under, and
// the claims on instances that nothing accounted for under one of their names.
func (r *fixtureCapture) resources(ctx context.Context) error {
	outside := map[string]bool{}
	for _, table := range []string{"loom_resources", "loom_resource_archive"} {
		for _, row := range r.f.Tables[table] {
			outside[string(row["driver"])+string(row["outside"])] = true
		}
	}
	if len(r.f.Tables["loom_resource_instances"]) == 0 && len(r.f.Tables["loom_resource_owners"]) == 0 && len(outside) == 0 {
		return nil
	}
	if err := r.add(ctx, "loom_resource_bindings", `service=$1`, r.c.reg.Service); err != nil {
		return err
	}
	return r.addIf(ctx, "loom_resource_cleanups", func(row FixtureRow) bool {
		return outside[string(row["driver"])+string(row["outside"])]
	}, `service=$1`, r.c.reg.Service)
}

// effects takes the journal of every reaction to a captured event.
func (r *fixtureCapture) effects(ctx context.Context) error {
	return r.addIf(ctx, "loom_effects", func(row FixtureRow) bool {
		var scope string
		_ = json.Unmarshal(row["scope"], &scope)
		rest, ok := strings.CutPrefix(scope[strings.LastIndexByte(scope, '/')+1:], r.c.reg.Service+":")
		seq, err := strconv.ParseInt(rest, 10, 64)
		return ok && err == nil && r.seqs[seq]
	}, `service=$1`, r.c.reg.Service)
}

// deliveries takes the versions of unfinished deliveries of captured events.
func (r *fixtureCapture) deliveries(ctx context.Context) error {
	return r.addIf(ctx, "loom_delivery_versions", func(row FixtureRow) bool {
		rest, ok := strings.CutPrefix(fixtureText(row["event_key"]), r.c.reg.Service+":")
		seq, err := strconv.ParseInt(rest, 10, 64)
		return ok && err == nil && r.seqs[seq]
	}, `service=$1`, r.c.reg.Service)
}

// commands takes the commands stored for the captured instances: timers,
// plans and batches. A durable retry is a timer too, of the event it is for.
func (r *fixtureCapture) commands(ctx context.Context) error {
	service := r.c.reg.Service
	args := []any{service}
	bind := func(arg any) string { args = append(args, arg); return "$" + strconv.Itoa(len(args)) }
	names, err := r.c.askedCommands(ctx, r.tx)
	if err != nil {
		return err
	}
	if err := r.addIf(ctx, "loom_timers", func(row FixtureRow) bool {
		return r.goesTo(row, fixtureText(row["namespace"]))
	}, `service=$1 AND `+r.c.isAsked(names, bind), args...); err != nil {
		return err
	}
	for _, namespace := range r.namespaces() {
		args = []any{service, namespace}
		asked := r.c.isAsked(names, bind)
		if err := r.addIf(ctx, "loom_timers", func(row FixtureRow) bool {
			var stored struct {
				ID    string `json:"aggregate_id"`
				Event struct {
					Aggregate string `json:"aggregate_type"`
					ID        string `json:"aggregate_id"`
				} `json:"event"`
			}
			if fixtureJSON(row["command"], &stored) != nil {
				return false
			}
			if name := fixtureText(row["command_type"]); name != retryTimerType {
				return r.has(r.target(name), namespace, stored.ID)
			}
			return r.has(stored.Event.Aggregate, namespace, stored.Event.ID)
		}, `service=$1 AND `+r.c.timerSQL().namespace+`=$2 AND NOT `+asked, args...); err != nil {
			return err
		}
		if err := r.addIf(ctx, "loom_plans", func(row FixtureRow) bool {
			return r.has(r.target(fixtureText(row["command_type"])), namespace, fixtureText(row["target_id"]))
		}, `service=$1 AND namespace=$2`, service, namespace); err != nil {
			return err
		}
	}
	batches := map[string]bool{}
	if err := r.addIf(ctx, "loom_batch_items", func(row FixtureRow) bool {
		if !r.goesTo(row, "") {
			return false
		}
		batches[fixtureText(row["batch_id"])] = true
		return true
	}, `service=$1`, service); err != nil {
		return err
	}
	return r.addIf(ctx, "loom_batches", func(row FixtureRow) bool { return batches[fixtureText(row["id"])] }, `service=$1`, service)
}

// goesTo says whether the command that a row stores is for a captured instance.
func (r *fixtureCapture) goesTo(row FixtureRow, namespace string) bool {
	var version int
	_ = json.Unmarshal(row["command_version"], &version) // an older store may lack it
	return r.commandGoesTo(fixtureText(row["command_type"]), version, []byte(fixtureText(row["command"])), namespace)
}

// commandGoesTo asks a stored command itself, as whoever dispatches it does. If this build
// cannot read it, its JSON has to say it, as in timerSQL: namespace is for one that names none.
func (r *fixtureCapture) commandGoesTo(name string, version int, command []byte, namespace string) bool {
	if namespace, id, ok := r.c.storedTarget(name, version, command); ok {
		return r.has(r.target(name), namespace, id.String())
	}
	var stored struct {
		Namespace *string `json:"namespace"`
		ID        string  `json:"aggregate_id"`
	}
	if json.Unmarshal(command, &stored) != nil {
		return false
	}
	if stored.Namespace == nil {
		stored.Namespace = &namespace
	}
	return r.has(r.target(name), *stored.Namespace, stored.ID)
}

// target names the aggregate that a stored command is for, if it is one.
func (r *fixtureCapture) target(command string) string {
	if agg, _ := r.c.reg.aggregateForCommand(command); agg != nil {
		return agg.Name
	}
	return ""
}

// letters takes the dead letters of the captured events and commands, and
// the record of those dismissed.
func (r *fixtureCapture) letters(ctx context.Context) error {
	ours := func(row FixtureRow) bool {
		var parked struct {
			Aggregate   string          `json:"aggregate_type"`
			Namespace   string          `json:"namespace"`
			ID          string          `json:"aggregate_id"`
			CommandType string          `json:"command_type"`
			Version     int             `json:"command_version"` // absent (parked before it was kept): 1
			Command     json.RawMessage `json:"command"`
		}
		if fixtureJSON(row["envelope"], &parked) != nil {
			return false
		}
		if parked.CommandType != "" {
			return r.commandGoesTo(parked.CommandType, parked.Version, parked.Command, "")
		}
		return r.has(parked.Aggregate, parked.Namespace, parked.ID)
	}
	for _, table := range []string{"loom_dead_letters", "loom_dismissed_letters"} {
		if err := r.addIf(ctx, table, ours, `service=$1`, r.c.reg.Service); err != nil {
			return err
		}
	}
	return nil
}

func (r *fixtureCapture) columnsOf(ctx context.Context, table string) ([]fixtureColumn, error) {
	if columns, ok := r.columns[table]; ok {
		return columns, nil
	}
	columns, err := r.c.fixtureColumns(ctx, r.tx, table)
	r.columns[table] = columns
	return columns, err
}

func (r *fixtureCapture) add(ctx context.Context, table, where string, args ...any) error {
	return r.addIf(ctx, table, func(FixtureRow) bool { return true }, where, args...)
}

// addIf adds the rows that match where and that keep accepts. A store that an
// older release migrated may lack the table, which then has nothing to add.
func (r *fixtureCapture) addIf(ctx context.Context, table string, keep func(FixtureRow) bool, where string, args ...any) error {
	columns, err := r.columnsOf(ctx, table)
	if err != nil || len(columns) == 0 {
		return err
	}
	order, _ := fixtureTableOrder(table)
	var read []string
	for _, col := range columns {
		read = append(read, col.read(r.c.pool != nil))
	}
	rows, err := r.tx.Query(ctx, `SELECT `+strings.Join(read, ", ")+` FROM `+table+` WHERE `+where+` ORDER BY `+order, args...)
	if err != nil {
		return fmt.Errorf("reading %s: %w", table, err)
	}
	defer rows.Close()
	for rows.Next() {
		stored := make([]*string, 2*len(columns)) // of each column its class and its text
		dest := make([]any, len(stored))
		for i := range stored {
			dest[i] = &stored[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return fmt.Errorf("reading %s: %w", table, err)
		}
		row := FixtureRow{}
		for i, col := range columns {
			if row[col.name], err = col.captured(*stored[2*i], stored[2*i+1]); err != nil {
				return fmt.Errorf("reading %s.%s: %w", table, col.name, err)
			}
		}
		if keep(row) {
			r.f.Tables[table] = append(r.f.Tables[table], row)
		}
	}
	return rows.Err()
}

// fixtureColumn is a column as the store at hand declares it. An older or a
// newer release may have others.
type fixtureColumn struct {
	name, kind string
	identity   bool
}

func (c *Client) fixtureColumns(ctx context.Context, q querier, table string) ([]fixtureColumn, error) {
	query := `SELECT name, lower(type), pk=1 AND lower(type)='integer' FROM pragma_table_info($1) ORDER BY cid`
	if c.pool != nil {
		query = `SELECT attname, format_type(atttypid, NULL), attidentity<>'' FROM pg_attribute
			WHERE attrelid=to_regclass($1) AND attnum > 0 AND NOT attisdropped ORDER BY attnum`
	}
	rows, err := q.Query(ctx, query, table)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(row ScanRow) (col fixtureColumn, err error) {
		return col, row.Scan(&col.name, &col.kind, &col.identity)
	})
}

const (
	pgTimeKind     = "timestamp with time zone"
	sqliteTimeKind = "timestamp"
)

// read is the SQL of a column's storage class and its value as text. Bytes
// are read as hexadecimal digits and a time as microseconds. SQLite has a
// class for each value: text columns also hold blobs there, which do not equal
// the same text, so the class is part of what a fixture must keep.
func (col fixtureColumn) read(postgres bool) string {
	name := `"` + col.name + `"`
	if !postgres {
		return `typeof(` + name + `), CASE typeof(` + name + `) WHEN 'blob' THEN hex(` + name + `) ELSE CAST(` + name + ` AS TEXT) END`
	}
	switch col.kind {
	case "bytea":
		return `'blob', encode(` + name + `, 'hex')`
	case "jsonb", "json":
		return `'blob', encode(convert_to(` + name + `::text, 'UTF8'), 'hex')`
	case "bigint", "integer", "smallint":
		return `'integer', ` + name + `::text`
	case "boolean":
		return `'integer', ` + name + `::int::text`
	case pgTimeKind:
		return `'integer', (extract(epoch FROM ` + name + `) * 1000000)::bigint::text`
	}
	return `'text', ` + name + `::text`
}

func (col fixtureColumn) captured(class string, text *string) (json.RawMessage, error) {
	if text == nil {
		return json.RawMessage("null"), nil
	}
	switch class {
	case "blob":
		raw, err := hex.DecodeString(*text)
		return fixtureBytes(raw), err
	case "integer":
		n, err := strconv.ParseInt(*text, 10, 64)
		if err != nil {
			return nil, err
		}
		switch col.kind {
		case pgTimeKind, sqliteTimeKind:
			return json.Marshal(time.UnixMicro(n).UTC())
		case "boolean":
			return json.Marshal(n != 0)
		}
		return json.Marshal(n)
	case "text":
		return json.Marshal(*text)
	}
	return nil, fmt.Errorf("a value of class %s", class)
}

func fixtureBytes(raw []byte) json.RawMessage {
	value := map[string]string{"blob": string(raw)}
	if !utf8.Valid(raw) {
		value = map[string]string{"base64": base64.StdEncoding.EncodeToString(raw)}
	}
	out, _ := json.Marshal(value)
	return out
}

// fixtureValue is a captured value decoded: nil, a bool, an int64, a string,
// or []byte.
func fixtureValue(raw json.RawMessage) (any, error) {
	raw = bytes.TrimSpace(raw)
	switch {
	case len(raw) == 0 || string(raw) == "null":
		return nil, nil
	case raw[0] == '"':
		var s string
		err := json.Unmarshal(raw, &s)
		return s, err
	case raw[0] == 't' || raw[0] == 'f':
		var b bool
		err := json.Unmarshal(raw, &b)
		return b, err
	case raw[0] == '{':
		var value struct {
			Blob   *string `json:"blob"`
			Base64 *[]byte `json:"base64"`
		}
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, err
		}
		if value.Blob != nil {
			return []byte(*value.Blob), nil
		}
		if value.Base64 != nil {
			return *value.Base64, nil
		}
		return nil, errors.New("neither blob nor base64")
	}
	return strconv.ParseInt(string(raw), 10, 64)
}

func fixtureText(raw json.RawMessage) string {
	switch v, _ := fixtureValue(raw); v := v.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	}
	return ""
}

func fixtureJSON(raw json.RawMessage, into any) error {
	return json.Unmarshal([]byte(fixtureText(raw)), into)
}

// LoadFixture is a trial and may change. Use it for debugging, in a store of its
// own, never in one that holds real data. These do not hold yet
// (docs/notes/instance-replay.md says what you see and what to do instead):
//
//   - If the newest events of the store were deleted after a process had passed
//     them, that process passes over new events in silence.
//   - Instances that share a data key do not load together: a stream and its fork,
//     two forks of one, or two with the same ID in one namespace.
//   - A new dead letter can get the ID of a dismissed one, and then cannot be
//     dismissed.
//   - On PostgreSQL, an erased field can fail to open if v0.223.0 or older gave the
//     stream a new key less than 5 seconds after the event.
//
// It writes a fixture's rows into this client's store, exactly as
// they were captured: events keep their global_seq and times theirs. The
// store must be migrated and empty, and the client not started, so call it
// between Migrate and Start. Do not load a fixture into a store that a service
// uses. To run a build on it with no live call, use loomtest.OpenReplay: a
// started client carries on from the fixture and calls the outside world.
func (c *Client) LoadFixture(ctx context.Context, f *InstanceFixture) error {
	ctx, leave, err := c.enter(ctx, "load fixture")
	if err != nil {
		return err
	}
	defer leave()
	switch {
	case f == nil || f.Format != InstanceFixtureFormat:
		return fmt.Errorf("loom: load fixture: not of format %d", InstanceFixtureFormat)
	case f.Service != c.reg.Service:
		return fmt.Errorf("loom: load fixture: it is of service %s, not %s", f.Service, c.reg.Service)
	case len(f.Instances) == 0:
		return errors.New("loom: load fixture: it holds no instance")
	case c.started.Load():
		return errors.New("loom: load fixture: the client is started")
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	for _, t := range fixtureTables {
		var used bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+t.name+`)`).Scan(&used); err != nil {
			return fmt.Errorf("loom: load fixture (is the store migrated?): %w", err)
		}
		if used {
			return fmt.Errorf("loom: load fixture: the store is not empty: %s has rows", t.name)
		}
	}
	for _, table := range slices.Sorted(maps.Keys(f.Tables)) {
		if err := c.loadFixtureTable(ctx, tx, table, f.Tables[table], f.Head); err != nil {
			return fmt.Errorf("loom: load fixture: %s: %w", table, err)
		}
	}
	return tx.Commit(ctx)
}

func (c *Client) loadFixtureTable(ctx context.Context, tx Tx, table string, rows []FixtureRow, head int64) error {
	// The names go into the SQL, and the fixture is a file from elsewhere.
	if _, ok := fixtureTableOrder(table); !ok {
		return errors.New("not a table that a fixture holds")
	}
	columns, err := c.fixtureColumns(ctx, tx, table)
	if err != nil {
		return err
	}
	last := int64(0)
	if table == "loom_events" {
		last = head
	}
	identity := ""
	for i, row := range rows {
		var names, values []string
		var args []any
		for _, col := range columns {
			raw, ok := row[col.name]
			if !ok {
				continue // added since the capture: it takes its default
			}
			value, err := fixtureValue(raw)
			if err != nil {
				return fmt.Errorf("row %d, %s: %w", i, col.name, err)
			}
			bound, param, err := col.bind(c.pool != nil, value)
			if err != nil {
				return fmt.Errorf("row %d, %s: %w", i, col.name, err)
			}
			args = append(args, bound)
			names = append(names, `"`+col.name+`"`)
			values = append(values, `$`+strconv.Itoa(len(args))+param)
		}
		if len(names) != len(row) {
			return fmt.Errorf("row %d has a column that this release does not", i)
		}
		overriding := ""
		if c.pool != nil {
			overriding = ` OVERRIDING SYSTEM VALUE`
		}
		if _, err := tx.Exec(ctx, `INSERT INTO `+table+` (`+strings.Join(names, ", ")+`)`+overriding+` VALUES (`+strings.Join(values, ", ")+`)`, args...); err != nil {
			return fmt.Errorf("row %d: %w", i, err)
		}
	}
	for _, col := range columns {
		if !col.identity {
			continue
		}
		identity = col.name
		for _, row := range rows {
			if n, err := strconv.ParseInt(string(row[col.name]), 10, 64); err == nil {
				last = max(last, n)
			}
		}
	}
	if identity == "" || last == 0 {
		return nil
	}
	// What is written next must come after what was there, also after the
	// rows of other instances that the fixture leaves out.
	if c.pool != nil {
		_, err = tx.Exec(ctx, `SELECT setval(pg_get_serial_sequence($1, $2), $3)`, table, identity, last)
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM sqlite_sequence WHERE name=$1`, table); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO sqlite_sequence (name, seq) VALUES ($1, $2)`, table, last)
	return err
}

// bind is a value as this column takes it, and the cast of its parameter.
// The other kind of store may have captured it: PostgreSQL has booleans and
// JSON where SQLite has numbers, text and blobs.
func (col fixtureColumn) bind(postgres bool, value any) (bound any, param string, err error) {
	if !postgres {
		if text, ok := value.(string); ok {
			switch col.kind {
			case sqliteTimeKind:
				at, err := time.Parse(time.RFC3339Nano, text)
				return at.UnixMicro(), "", err
			case "blob":
				return []byte(text), "", nil
			}
		}
		if set, ok := value.(bool); ok {
			if set {
				return int64(1), "", nil
			}
			return int64(0), "", nil
		}
		return value, "", nil
	}
	if col.kind == "bytea" {
		if text, ok := value.(string); ok {
			value = []byte(text)
		}
		return value, "::bytea", nil
	}
	param = "::text::" + col.kind
	switch v := value.(type) {
	case nil:
		return (*string)(nil), param, nil
	case []byte:
		return string(v), param, nil
	case int64:
		return strconv.FormatInt(v, 10), param, nil
	case bool:
		if col.kind == "boolean" {
			return strconv.FormatBool(v), param, nil
		}
		if v {
			return "1", param, nil
		}
		return "0", param, nil
	}
	return value, param, nil
}
