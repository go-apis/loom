package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// SettingSeed is a value a setting had before Loom kept it, as the system
// that kept it then recorded the change. Every field is required.
type SettingSeed struct {
	Namespace string
	Name      string
	Value     any
	// At is when the value took effect, to the microsecond. It is not in
	// the future.
	At time.Time
	// Actor and Reason are who set the value then, and why.
	Actor  string
	Reason string
}

// SettingOriginal is who set an imported value and when it took effect,
// in the system it was imported from.
type SettingOriginal struct {
	Actor string    `json:"actor"`
	At    time.Time `json:"at"`
}

// SeedSetting imports a setting's value from before Loom kept it. The
// history keeps the original time, actor and reason (SettingChange.At,
// Actor, Reason), and beside them when it was imported and by whom:
// ImportedAt, and ImportedBy, the context's Metadata.Actor, which is
// required.
//
// A seed never replaces a newer value. If the setting was ever changed or
// reset through Loom in the namespace, or has an import that took effect at
// the same time or later, nothing is written and applied is false: an
// import can be run again. Import a setting's values oldest first, before
// its first change.
//
// It is privileged: it writes history in another's name. Only code that
// holds the Client can call it; it is no command that REST, the gateway, a
// batch or a timer could carry, so a service that offers it to callers
// authorizes them itself. It is a dispatch, so not for use inside a handler.
func (c *Client) SeedSetting(ctx context.Context, s SettingSeed) (applied bool, err error) {
	for _, required := range []struct{ value, what string }{
		{s.Actor, "Actor, who set the value"},
		{MetaFrom(ctx).Actor, "an actor in the context's Metadata, who imports it"},
	} {
		if strings.TrimSpace(required.value) == "" {
			return false, fmt.Errorf("loom: seeding setting %s needs %s", s.Name, required.what)
		}
	}
	// as both stores keep it, so that a repeat compares equal
	s.At = s.At.UTC().Truncate(time.Microsecond)
	if s.At.IsZero() {
		return false, fmt.Errorf("loom: seeding setting %s needs At, when the value took effect", s.Name)
	}
	if s.At.After(c.workflowNow()) {
		return false, fmt.Errorf("loom: seeding setting %s: %s is in the future", s.Name, s.At.Format(time.RFC3339Nano))
	}
	cmd := &settingSeed{SettingSeed: s}
	if err := c.Dispatch(ctx, cmd); err != nil {
		return false, err
	}
	return cmd.applied, nil
}

// settingSeed carries a SettingSeed through a dispatch. newSettingCommand
// does not know its name, so none can be made from outside.
type settingSeed struct {
	SettingSeed
	applied bool
}

func (s *settingSeed) LoomCommand() string                { return "loom:seed_setting" }
func (s *settingSeed) CommandTarget() (string, uuid.UUID) { return s.Namespace, SettingID(s.Name) }

func (c *Client) handleSettingSeed(ctx context.Context, tx Tx, s *settingSeed, meta Metadata) ([]*Event, error) {
	s.applied = false // a retried dispatch runs it again
	d, err := c.settingDef(s.Name)
	if err != nil {
		return nil, err
	}
	value, err := d.coerce(s.Value)
	if err != nil {
		return nil, err
	}
	events, err := c.changeSetting(ctx, tx, d, s, value, s.Reason, meta, nil, &SettingOriginal{Actor: s.Actor, At: s.At})
	s.applied = err == nil && len(events) > 0
	return events, err
}

// settingChangedSince reports whether a value that took effect at the time
// given is no newer than what the setting has. The caller holds the log
// lock. A change made through Loom is newer than any import, whatever the
// clocks say; imports only follow earlier imports, so the last row decides.
func (c *Client) settingChangedSince(ctx context.Context, tx Tx, namespace, name string, at time.Time) (bool, error) {
	var (
		last     time.Time
		imported *time.Time
	)
	err := tx.QueryRow(ctx, `
		SELECT at, imported_at FROM loom_setting_changes
		WHERE service=$1 AND namespace=$2 AND name=$3
		ORDER BY id DESC LIMIT 1`,
		c.reg.Service, namespace, name).Scan(&last, &imported)
	if errors.Is(err, ErrNoRows) {
		return false, nil
	}
	return err == nil && (imported == nil || !at.After(last)), err
}
