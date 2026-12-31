package loom

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/google/uuid"
)

// CommandResult is what a command of DispatchResults left its stream as,
// once the whole unit of work had run: policies, and later commands to the
// same stream, included.
type CommandResult struct {
	Namespace string
	ID        uuid.UUID
	// Version is the stream's (a record's: its row's). 0 means there is no
	// such stream.
	Version int
	// State is the generated state of the aggregate or record, @pii and
	// @secret fields included. Nil when there is no such stream, and for a
	// command that addresses none (a schedule, a batch, a setting, a series
	// append).
	State any
	// Changed reports whether the unit wrote to the stream: it emitted an
	// event or changed a record's state. A repeat under an idempotency key
	// changes nothing, and neither does a handler that found its work done.
	// It is always true for a command that addresses no stream, unless the
	// dispatch was a repeat.
	Changed bool
}

// DispatchResults is Dispatch that answers what each command left, in the
// order of cmds. The commands are one unit of work: they commit together or
// not at all, and a conflict on any of them runs all of them again on fresh
// state. The results are read in that unit, so they are what it committed
// and not what a later write made of it.
//
// A repeat under an idempotency key runs nothing and answers the streams as
// they are now. Unlike Dispatch, a record command whose handler emits
// nothing and leaves the state as it was does not advance the row's version.
func (c *Client) DispatchResults(ctx context.Context, cmds ...Command) ([]CommandResult, error) {
	left := &outcomes{}
	ctx = context.WithValue(ctx, outcomesKey{}, left)
	var results []CommandResult
	err := c.dispatch(ctx, func(_ context.Context, tx Tx) error {
		// each attempt starts over: the one before it was rolled back
		left.tx, left.streams = tx, map[outcomeKey]*CommandResult{}
		return nil
	}, func(ctx context.Context, tx Tx) error {
		i, _ := ctx.Value(idempotencyKey{}).(*idempotency)
		repeat := i != nil && i.replayed
		results = make([]CommandResult, len(cmds))
		for n, cmd := range cmds {
			ns, id := cmd.CommandTarget()
			results[n] = CommandResult{Namespace: ns, ID: id, Changed: !repeat}
			kind := c.streamKind(cmd)
			if kind == "" {
				continue
			}
			if out := left.streams[outcomeKey{kind, ns, id}]; out != nil {
				results[n] = *out
				continue
			}
			var err error
			if results[n].State, results[n].Version, err = c.streamState(ctx, tx, kind, ns, id); err != nil {
				return err
			}
		}
		return nil
	}, cmds...)
	if err != nil {
		return nil, err
	}
	return results, nil
}

type outcomesKey struct{}

type outcomeKey struct {
	kind, namespace string
	id              uuid.UUID
}

// outcomes collects what one attempt of a unit of work left each stream as.
type outcomes struct {
	tx      Tx
	streams map[outcomeKey]*CommandResult
}

// outcomesOf is the collector of the unit that runs on tx, nil when nobody
// asked for results. A handler may hand its ctx to a dispatch of its own,
// which runs on another transaction and is not part of this one's results.
func outcomesOf(ctx context.Context, tx Tx) *outcomes {
	if left, _ := ctx.Value(outcomesKey{}).(*outcomes); left != nil && left.tx == tx {
		return left
	}
	return nil
}

func (o *outcomes) left(kind, namespace string, id uuid.UUID, state any, version int, changed bool) {
	if o == nil {
		return
	}
	key := outcomeKey{kind, namespace, id}
	if before := o.streams[key]; before != nil {
		changed = changed || before.Changed
	}
	if version == 0 {
		state = nil
	}
	o.streams[key] = &CommandResult{Namespace: namespace, ID: id, Version: version, State: state, Changed: changed}
}

// recordBefore is a record's state before its command, to tell afterwards
// whether the command changed it. Nil when nobody asked for results.
func (o *outcomes) recordBefore(state any) ([]byte, error) {
	if o == nil {
		return nil, nil
	}
	return json.Marshal(state)
}

// untouched reports whether a record command did nothing at all.
func (o *outcomes) untouched(existed bool, events []*Event, before, after []byte) bool {
	return o != nil && existed && len(events) == 0 && bytes.Equal(before, after)
}

// streamKind is the aggregate or record cmd addresses, "" for a command that
// addresses neither.
func (c *Client) streamKind(cmd Command) string {
	switch cmd.(type) {
	case *scheduledCommand, *cancelTimer, *asBatch, *settingSeed, *SeriesAppend:
		return ""
	}
	name := cmd.LoomCommand()
	if newSettingCommand(name) != nil {
		return ""
	}
	if agg, def := c.reg.aggregateForCommand(name); def != nil {
		return agg.Name
	}
	if rec, def := c.reg.recordForCommand(name); def != nil {
		return rec.Name
	}
	return ""
}

// streamState reads a stream as it is on tx: nil and 0 when there is none.
func (c *Client) streamState(ctx context.Context, tx Tx, kind, namespace string, id uuid.UUID) (any, int, error) {
	if agg := c.reg.aggregateDef(kind); agg != nil {
		state, version, err := c.loadState(ctx, tx, agg, namespace, id)
		if err != nil || version == 0 {
			return nil, 0, err
		}
		return state, version, nil
	}
	return c.recordVersion(ctx, tx, kind, namespace, id)
}
