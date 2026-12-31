package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Settings are the values a service's behaviour reads and a person may
// change while it runs: a cap, a switch, a choice. The schema declares
// each with its type and default (`setting build_cap: int @default(2)`),
// and the runtime keeps what each namespace has it set to.
//
// A change always says why. SetSetting and ResetSetting refuse an empty
// reason, and every change is kept — who made it, when, why, the value
// before and the value after — so a setting that surprises someone can
// be traced to the person and the reason. Each is also an event in the log
// (SettingChanged), and can be dispatched with other commands
// (SettingUpdate, SettingReset).
//
// Every change has a revision. A writer that read one can ask that its own
// change is made only if nothing changed since (ExpectRevision).
//
// A setting is read for a namespace. A namespace that has not set it
// takes the value set for every namespace (EveryNamespace), and failing
// that the schema's default.

// SettingDef is one declared setting.
type SettingDef struct {
	Name string
	// Type is string, int, bool, float, or enum.
	Type string
	// Default is of the Go type the setting reads as: string (an enum's
	// too), int64, bool or float64.
	Default any
	// Values is an enum setting's values.
	Values []string
	// Doc — see AggregateDef.Doc.
	Doc string
}

// EveryNamespace is the namespace a setting is set in to apply to every
// namespace that has not set it itself.
const EveryNamespace = "*"

// ErrNoReason is a change to a setting that does not say why.
var ErrNoReason = errors.New("loom: a setting is changed with a reason: say why")

// ErrSettingConflict is a change to a setting that expected a revision the
// setting is not at: someone else changed it. Nothing was written. Read the
// setting again before another try.
var ErrSettingConflict = errors.New("loom: setting revision conflict")

// NoSettingHistory is the revision of a setting that was never changed in a
// namespace. A reset is a change, so no reset brings it back.
const NoSettingHistory int64 = 0

// SettingValue is a setting as a namespace has it.
type SettingValue struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Value   any    `json:"value"`
	Default any    `json:"default"`
	// From is where Value comes from: the namespace's own setting, the
	// one set for every namespace, or the schema's default.
	From string `json:"from"`
	// Actor, Reason and At are the last change behind Value; empty for a
	// default.
	Actor  string    `json:"actor,omitempty"`
	Reason string    `json:"reason,omitempty"`
	At     time.Time `json:"at,omitempty"`
	Doc    string    `json:"doc,omitempty"`
	// Revision is that of the latest change in the namespace itself, a reset
	// too, whatever From says; NoSettingHistory if there is none. It is what
	// ExpectRevision takes to change the setting in this namespace.
	Revision int64 `json:"revision"`
}

// Where a setting's value comes from (SettingValue.From).
const (
	SettingFromNamespace = "namespace"
	SettingFromEvery     = "every_namespace"
	SettingFromDefault   = "default"
)

// SettingChange is one change to a setting.
type SettingChange struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	// Revision is the setting's in the namespace once this change was made.
	// Later changes have higher ones, not always the next number.
	Revision int64 `json:"revision"`
	// Old and New are the values before and after; nil is "not set here"
	// — the first change has no Old, and a reset has no New.
	Old    any    `json:"old"`
	New    any    `json:"new"`
	Actor  string `json:"actor"`
	Reason string `json:"reason"`
	// At is when the change took effect: for an imported one, when it did
	// so originally.
	At time.Time `json:"at"`
	// ImportedAt and ImportedBy are when SeedSetting wrote the change here
	// and who ran it; Actor, Reason and At are then the original's. Empty
	// for a change made through Loom.
	ImportedAt time.Time `json:"imported_at,omitzero"`
	ImportedBy string    `json:"imported_by,omitempty"`
}

func (r *Registry) setting(name string) *SettingDef {
	for _, s := range r.Settings {
		if s.Name == name {
			return s
		}
	}
	return nil
}

// coerce checks v against the setting's type and answers it as the Go
// type the setting reads as.
func (d *SettingDef) coerce(v any) (any, error) {
	wrong := func() (any, error) {
		return nil, fmt.Errorf("loom: setting %s is %s, and %v (%T) is not", d.Name, d.typeText(), v, v)
	}
	if n, ok := v.(json.Number); ok {
		f, err := n.Float64()
		if err != nil {
			return wrong()
		}
		v = f
	}
	switch d.Type {
	case "string":
		if s, ok := v.(string); ok {
			return s, nil
		}
	case "enum":
		if s, ok := v.(string); ok {
			if contains(d.Values, s) {
				return s, nil
			}
			return nil, fmt.Errorf("loom: setting %s is one of %s, and %q is not", d.Name, strings.Join(d.Values, ", "), s)
		}
	case "bool":
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case "int":
		switch n := v.(type) {
		case int:
			return int64(n), nil
		case int32:
			return int64(n), nil
		case int64:
			return n, nil
		case float64:
			if n == math.Trunc(n) && math.Abs(n) < 1<<53 {
				return int64(n), nil
			}
		}
	case "float":
		switch n := v.(type) {
		case float64:
			return n, nil
		case float32:
			return float64(n), nil
		case int:
			return float64(n), nil
		case int64:
			return float64(n), nil
		}
	}
	return wrong()
}

func (d *SettingDef) typeText() string {
	if d.Type == "enum" {
		return "one of " + strings.Join(d.Values, ", ")
	}
	if d.Type == "int" {
		return "an int"
	}
	return "a " + d.Type
}

// stored decodes a value as it rests, to the setting's Go type.
func (d *SettingDef) stored(raw []byte) (any, error) {
	if raw == nil {
		return nil, nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	return d.coerce(v)
}

// recorded is stored for a change's record. A value kept under an older
// declaration of the setting may no longer be of its type: the record
// shows it as it was written.
func (d *SettingDef) recorded(raw []byte) any {
	v, err := d.stored(raw)
	if err != nil {
		_ = json.Unmarshal(raw, &v)
	}
	return v
}

func (c *Client) settingDef(name string) (*SettingDef, error) {
	d := c.reg.setting(name)
	if d == nil {
		return nil, fmt.Errorf("loom: %s declares no setting %q", c.reg.Service, name)
	}
	return d, nil
}

// SettingValue reads a setting as a namespace has it: its value, where
// that comes from, and the change behind it.
func (c *Client) SettingValue(ctx context.Context, namespace, name string) (*SettingValue, error) {
	d, err := c.settingDef(name)
	if err != nil {
		return nil, err
	}
	out := &SettingValue{Name: d.Name, Type: d.Type, Value: d.Default, Default: d.Default, From: SettingFromDefault, Doc: d.Doc}
	var (
		ns, actor, reason *string // nil where nothing is set
		at                *time.Time
		raw               []byte
	)
	// One statement, so that the revision is never newer than the value. The
	// namespace's own row sorts before every namespace's.
	if err := c.db.QueryRow(ctx, `
		SELECT r.revision, s.namespace, s.value, s.actor, s.reason, s.updated_at
		FROM (
			SELECT COALESCE(max(id), 0) AS revision FROM loom_setting_changes
			WHERE service=$1 AND name=$2 AND namespace=$3
		) r
		LEFT JOIN loom_settings s ON s.service=$1 AND s.name=$2 AND s.namespace IN ($3, $4)
		ORDER BY (s.namespace = $3) DESC
		LIMIT 1`,
		c.reg.Service, name, namespace, EveryNamespace).Scan(&out.Revision, &ns, &raw, &actor, &reason, &at); err != nil {
		return nil, err
	}
	if ns == nil {
		return out, nil
	}
	if out.Value, err = d.stored(raw); err != nil {
		return nil, fmt.Errorf("loom: setting %s in %s: %w", name, *ns, err)
	}
	out.Actor, out.Reason, out.At = *actor, *reason, *at
	out.From = SettingFromNamespace
	if *ns != namespace {
		out.From = SettingFromEvery
	}
	return out, nil
}

// Setting reads a setting's value for a namespace: string (an enum's
// too), int64, bool or float64.
func (c *Client) Setting(ctx context.Context, namespace, name string) (any, error) {
	v, err := c.SettingValue(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	return v.Value, nil
}

// SettingString reads a string or enum setting.
func (c *Client) SettingString(ctx context.Context, namespace, name string) (string, error) {
	v, err := c.Setting(ctx, namespace, name)
	if err != nil {
		return "", err
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("loom: setting %s is not a string", name)
	}
	return s, nil
}

// SettingInt reads an int setting.
func (c *Client) SettingInt(ctx context.Context, namespace, name string) (int64, error) {
	v, err := c.Setting(ctx, namespace, name)
	if err != nil {
		return 0, err
	}
	n, ok := v.(int64)
	if !ok {
		return 0, fmt.Errorf("loom: setting %s is not an int", name)
	}
	return n, nil
}

// SettingBool reads a bool setting.
func (c *Client) SettingBool(ctx context.Context, namespace, name string) (bool, error) {
	v, err := c.Setting(ctx, namespace, name)
	if err != nil {
		return false, err
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("loom: setting %s is not a bool", name)
	}
	return b, nil
}

// SettingFloat reads a float setting.
func (c *Client) SettingFloat(ctx context.Context, namespace, name string) (float64, error) {
	v, err := c.Setting(ctx, namespace, name)
	if err != nil {
		return 0, err
	}
	f, ok := v.(float64)
	if !ok {
		return 0, fmt.Errorf("loom: setting %s is not a float", name)
	}
	return f, nil
}

// Settings lists every declared setting as a namespace has it, by name.
func (c *Client) Settings(ctx context.Context, namespace string) ([]SettingValue, error) {
	out := make([]SettingValue, 0, len(c.reg.Settings))
	for _, d := range c.reg.Settings {
		v, err := c.SettingValue(ctx, namespace, d.Name)
		if err != nil {
			return nil, err
		}
		out = append(out, *v)
	}
	return out, nil
}

// SettingUpdate is SetSetting as a command: pass it to Dispatch beside
// others to change a setting with them, or not at all. The value, its
// history row and the change event (SettingChanged) commit with the
// unit's other events, and wake the same watchers. The setting is checked
// when the command runs, as SetSetting checks it.
//
// A handler of the same unit that reads the setting through the client
// reads the value before the unit until it commits.
type SettingUpdate struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Value     any    `json:"value"`
	Reason    string `json:"reason"`
	// ExpectedRevision, if set, is the revision the setting must be at when
	// the command runs, else it is ErrSettingConflict. See ExpectRevision.
	ExpectedRevision *int64 `json:"expected_revision,omitempty"`
}

// SettingReset is ResetSetting as a command, see SettingUpdate. Where the
// namespace has no value of its own it changes and records nothing, but
// still checks ExpectedRevision.
type SettingReset struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Reason    string `json:"reason"`
	// ExpectedRevision — see SettingUpdate.
	ExpectedRevision *int64 `json:"expected_revision,omitempty"`
}

// The names a setting's change goes by in the log. No name a schema
// declares can carry a ':'.
const (
	SettingUpdateCommand = "loom:set_setting"
	SettingResetCommand  = "loom:reset_setting"
	// SettingChangedEvent is the type of a SettingChanged event, and
	// SettingAggregate the aggregate type of its stream.
	SettingChangedEvent = "loom:setting_changed"
	SettingAggregate    = "loom:setting"
)

func (s *SettingUpdate) LoomCommand() string { return SettingUpdateCommand }
func (s *SettingReset) LoomCommand() string  { return SettingResetCommand }

func (s *SettingUpdate) CommandTarget() (string, uuid.UUID) { return s.Namespace, SettingID(s.Name) }
func (s *SettingReset) CommandTarget() (string, uuid.UUID)  { return s.Namespace, SettingID(s.Name) }

// settingSpace is the uuid v5 namespace of setting stream ids.
var settingSpace = uuid.MustParse("b52c7c0e-6f0d-4c1b-9a37-3e1f8d2a5c64")

// SettingID is the id of the stream a setting's change events are on, in
// each namespace: what a ChangeFilter or LogQuery names to follow one
// setting.
func SettingID(name string) uuid.UUID {
	return uuid.NewSHA1(settingSpace, []byte(name))
}

// SettingChanged is the event of a change to a setting. The event's
// Metadata.Actor is who made it, or who imported it when Original is set.
type SettingChanged struct {
	Name string `json:"name"`
	// Old and New — see SettingChange.
	Old    any    `json:"old"`
	New    any    `json:"new"`
	Reason string `json:"reason"`
	// Original is set for a value SeedSetting imported.
	Original *SettingOriginal `json:"original,omitempty"`
}

func (*SettingChanged) LoomEvent() string { return SettingChangedEvent }

// settingChangedDef is known to every registry, also one that no longer
// declares a setting: its log may hold the changes of when it did.
var settingChangedDef = &EventDef{Name: SettingChangedEvent, SchemaVersion: 1, New: func() any { return &SettingChanged{} }}

// newSettingCommand is an empty setting command of the type named, nil for
// any other.
func newSettingCommand(name string) Command {
	switch name {
	case SettingUpdateCommand:
		return &SettingUpdate{}
	case SettingResetCommand:
		return &SettingReset{}
	}
	return nil
}

// SettingOption is a condition on SetSettingRevision or ResetSettingRevision.
type SettingOption func(*settingOptions)

type settingOptions struct{ expected *int64 }

// ExpectRevision makes the change only if the setting is at this revision in
// the namespace: the one a change returned, or SettingValue.Revision.
// ExpectRevision(NoSettingHistory) asks that it was never changed there.
// Otherwise nothing is written and the error is ErrSettingConflict.
func ExpectRevision(revision int64) SettingOption {
	return func(o *settingOptions) { o.expected = &revision }
}

func expectedRevision(opts []SettingOption) *int64 {
	var o settingOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o.expected
}

// SetSetting sets a setting for a namespace (EveryNamespace for all that
// have not set their own), and keeps the change: who (the context's
// Metadata.Actor), when, the reason and the value before. An empty
// reason is ErrNoReason; a value of the wrong type is refused. It is a
// Dispatch of a SettingUpdate, so not for use inside a handler.
//
// A repeat under an idempotency key (WithIdempotencyKey) changes nothing.
// SetSettingRevision does the same and also returns the revision.
func (c *Client) SetSetting(ctx context.Context, namespace, name string, value any, reason string) error {
	_, err := c.SetSettingRevision(ctx, namespace, name, value, reason)
	return err
}

// SetSettingRevision is SetSetting that answers the setting's revision in the
// namespace after the change. With ExpectRevision the change is made only if
// nobody changed it before.
//
// A repeat under an idempotency key (WithIdempotencyKey) changes nothing and
// returns NoSettingHistory: the setting may have changed since the first, so
// read it (SettingValue) before you change it again.
func (c *Client) SetSettingRevision(ctx context.Context, namespace, name string, value any, reason string, opts ...SettingOption) (revision int64, err error) {
	ctx, leave, err := c.enter(ctx, "change setting")
	if err != nil {
		return NoSettingHistory, err
	}
	defer leave()
	return c.dispatchSetting(ctx, name, &SettingUpdate{Namespace: namespace, Name: name, Value: value, Reason: reason, ExpectedRevision: expectedRevision(opts)})
}

// ResetSetting takes a namespace's own value away, so it reads as set
// for every namespace or by default again. The reset is kept as a
// change, and needs a reason like any other. It is a Dispatch of a
// SettingReset. ResetSettingRevision does the same and also returns the
// revision.
func (c *Client) ResetSetting(ctx context.Context, namespace, name, reason string) error {
	_, err := c.ResetSettingRevision(ctx, namespace, name, reason)
	return err
}

// ResetSettingRevision is ResetSetting that returns a revision and takes
// ExpectRevision as SetSettingRevision does; with no value to take away, the
// revision stays as it was.
func (c *Client) ResetSettingRevision(ctx context.Context, namespace, name, reason string, opts ...SettingOption) (revision int64, err error) {
	ctx, leave, err := c.enter(ctx, "change setting")
	if err != nil {
		return NoSettingHistory, err
	}
	defer leave()
	return c.dispatchSetting(ctx, name, &SettingReset{Namespace: namespace, Name: name, Reason: reason, ExpectedRevision: expectedRevision(opts)})
}

// dispatchSetting dispatches a change to the setting named, and answers the
// revision it left. The unit still holds the log lock when that is read, so it
// is the change's own.
func (c *Client) dispatchSetting(ctx context.Context, name string, cmd Command) (revision int64, err error) {
	namespace, _ := cmd.CommandTarget()
	err = c.dispatch(ctx, nil, func(ctx context.Context, tx Tx) (err error) {
		revision = NoSettingHistory
		if i, ok := ctx.Value(idempotencyKey{}).(*idempotency); ok && i.replayed {
			return nil
		}
		revision, err = c.settingRevision(ctx, tx, namespace, name)
		return err
	}, cmd)
	if err != nil {
		return NoSettingHistory, err
	}
	return revision, nil
}

// settingRevision is the revision a setting is at in a namespace: the id of
// its latest history row. History is never deleted and ids are not reused, so
// a revision never comes back.
func (c *Client) settingRevision(ctx context.Context, tx Tx, namespace, name string) (revision int64, err error) {
	err = tx.QueryRow(ctx, `
		SELECT COALESCE(max(id), 0) FROM loom_setting_changes
		WHERE service=$1 AND namespace=$2 AND name=$3`,
		c.reg.Service, namespace, name).Scan(&revision)
	return revision, err
}

// handleSettingCommand runs a SettingUpdate or SettingReset in a unit of
// work.
func (c *Client) handleSettingCommand(ctx context.Context, tx Tx, cmd Command, meta Metadata) ([]*Event, error) {
	var (
		name, reason string
		value        any
		expected     *int64
	)
	switch s := cmd.(type) {
	case *SettingUpdate:
		name, reason, value, expected = s.Name, s.Reason, s.Value, s.ExpectedRevision
	case *SettingReset:
		name, reason, expected = s.Name, s.Reason, s.ExpectedRevision
	default:
		return nil, fmt.Errorf("loom: command %s is a %T, not a setting's", cmd.LoomCommand(), cmd)
	}
	d, err := c.settingDef(name)
	if err != nil {
		return nil, err
	}
	if _, reset := cmd.(*SettingReset); !reset {
		if value, err = d.coerce(value); err != nil {
			return nil, err
		}
	}
	return c.changeSetting(ctx, tx, d, cmd, value, reason, meta, expected, nil)
}

// changeSetting writes a value (nil for a reset), its history row and its
// change event on tx. expected, if set, is the revision the setting must be
// at, also for a reset that has nothing to do. original is set for a value that is imported, which
// writes nothing if the setting has a newer change.
func (c *Client) changeSetting(ctx context.Context, tx Tx, d *SettingDef, cmd Command, value any, reason string, meta Metadata, expected *int64, original *SettingOriginal) ([]*Event, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return nil, ErrNoReason
	}
	namespace, id := cmd.CommandTarget()
	if namespace == "" {
		return nil, fmt.Errorf("loom: setting %s: no namespace (use loom.EveryNamespace for all)", d.Name)
	}
	var next []byte
	if value != nil {
		var err error
		if next, err = json.Marshal(value); err != nil {
			return nil, err
		}
	}
	// The log lock comes before the setting's row lock, never after: a unit
	// that appended before it changes a setting holds them in that order.
	// It also makes the value and version read here the latest.
	if !Planning(ctx) {
		if err := c.lockLog(ctx, tx); err != nil {
			return nil, err
		}
	}
	version, err := c.settingVersion(ctx, tx, namespace, id)
	if err != nil {
		return nil, err
	}
	if err := stalePlan(ctx, cmd, version); err != nil {
		return nil, err
	}
	if expected != nil {
		revision, err := c.settingRevision(ctx, tx, namespace, d.Name)
		if err != nil {
			return nil, err
		}
		if revision != *expected {
			return nil, fmt.Errorf("%w: %s in %s is at %d, not the expected %d", ErrSettingConflict, d.Name, namespace, revision, *expected)
		}
	}
	actor, importer := meta.Actor, ""
	var at *time.Time // nil is now
	if original != nil {
		newer, err := c.settingChangedSince(ctx, tx, namespace, d.Name, original.At)
		if err != nil || newer {
			return nil, err
		}
		actor, importer, at = original.Actor, meta.Actor, &original.At
	}
	var prev []byte
	err = tx.QueryRow(ctx, `
		SELECT value FROM loom_settings WHERE service=$1 AND namespace=$2 AND name=$3 FOR UPDATE`,
		c.reg.Service, namespace, d.Name).Scan(&prev)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return nil, err
	}
	if next == nil {
		if prev == nil {
			return nil, nil // nothing set here: nothing to reset, nothing to record
		}
		if _, err := tx.Exec(ctx, `DELETE FROM loom_settings WHERE service=$1 AND namespace=$2 AND name=$3`,
			c.reg.Service, namespace, d.Name); err != nil {
			return nil, err
		}
	} else if _, err := tx.Exec(ctx, `
		INSERT INTO loom_settings (service, namespace, name, value, actor, reason, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6, COALESCE($7::timestamptz, now()))
		ON CONFLICT (service, namespace, name)
		DO UPDATE SET value = EXCLUDED.value, actor = EXCLUDED.actor, reason = EXCLUDED.reason, updated_at = EXCLUDED.updated_at`,
		c.reg.Service, namespace, d.Name, next, actor, reason, at); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_setting_changes (service, namespace, name, old, new, actor, reason, at, imported_at, imported_by)
		VALUES ($1,$2,$3,$4,$5,$6,$7, COALESCE($8::timestamptz, now()), CASE WHEN $8::timestamptz IS NOT NULL THEN now() END, $9)`,
		c.reg.Service, namespace, d.Name, prev, next, actor, reason, at, importer); err != nil {
		return nil, err
	}
	events := []*Event{{
		Service:       c.reg.Service,
		Namespace:     namespace,
		AggregateType: SettingAggregate,
		AggregateID:   id,
		Version:       version + 1,
		Type:          SettingChangedEvent,
		SchemaVersion: settingChangedDef.SchemaVersion,
		At:            c.workflowNow(),
		Meta:          meta,
		Data:          &SettingChanged{Name: d.Name, Old: d.recorded(prev), New: value, Reason: reason, Original: original},
		Command:       cmd.LoomCommand(),
	}}
	return events, c.appendEvents(ctx, tx, events)
}

// settingVersion is the version a setting's stream is at.
func (c *Client) settingVersion(ctx context.Context, q dbConn, namespace string, id uuid.UUID) (version int, err error) {
	err = q.QueryRow(ctx, `
		SELECT COALESCE(max(version), 0) FROM loom_events
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`,
		c.reg.Service, namespace, SettingAggregate, id).Scan(&version)
	return version, err
}

// SettingHistory lists the changes to a setting in a namespace, newest
// first.
func (c *Client) SettingHistory(ctx context.Context, namespace, name string, limit int) ([]SettingChange, error) {
	d, err := c.settingDef(name)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := c.db.Query(ctx, `
		SELECT id, old, new, actor, reason, at, imported_at, imported_by FROM loom_setting_changes
		WHERE service=$1 AND namespace=$2 AND name=$3
		ORDER BY id DESC LIMIT $4`,
		c.reg.Service, namespace, name, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SettingChange{}
	for rows.Next() {
		ch := SettingChange{Name: name, Namespace: namespace}
		var (
			prev, next []byte
			imported   *time.Time
		)
		if err := rows.Scan(&ch.Revision, &prev, &next, &ch.Actor, &ch.Reason, &ch.At, &imported, &ch.ImportedBy); err != nil {
			return nil, err
		}
		if imported != nil {
			ch.ImportedAt = *imported
		}
		ch.Old, ch.New = d.recorded(prev), d.recorded(next)
		out = append(out, ch)
	}
	return out, rows.Err()
}
