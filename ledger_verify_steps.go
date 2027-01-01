package loom

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// The log says all that the tables of a ledger hold: each event has both accounts, the amount of its
// step and the dates. So what a step wrote is worked out from its event alone.

// stepKey is a step of a transfer. Both the log and the entries can be read in this order.
type stepKey struct {
	id      uuid.UUID
	version int
}

func (k stepKey) after(o stepKey) bool { return k.compare(o) > 0 }

func (k stepKey) compare(o stepKey) int {
	if c := slices.Compare(k.id[:], o.id[:]); c != 0 {
		return c
	}
	return k.version - o.version
}

// entryOf is an entry by the step and the balance that it belongs to.
type entryOf struct {
	stepKey
	account string
	accountUnit
}

// entryRow is what else an entry says. The dates are in microseconds, as the stores keep them.
type entryRow struct {
	seq                  int64
	transfer, step       string
	counters             keptCounters
	at, countsFrom, when int64
	replaces             uuid.UUID // uuid.Nil for null
}

var entryNames = append([]string{"global_seq", "transfer", "step", "at", "counts_from", "recorded_at", "replaces"}, counterNames[:]...)

func (r *entryRow) words() []string {
	replaces := "none"
	if r.replaces != uuid.Nil {
		replaces = r.replaces.String()
	}
	return append([]string{strconv.FormatInt(r.seq, 10), r.transfer, r.step, microsWord(r.at), microsWord(r.countsFrom), microsWord(r.when), replaces}, r.counters.words()...)
}

type entry struct {
	of  entryOf
	row entryRow
}

// loggedEntries are the two entries of a step, the payer's first.
func loggedEntries(step TransferState, said *transferStep) [2]entry {
	evt := said.evt
	payer, receiver := stepCounters(step, evt.Version == 1, said.Amount)
	of := func(account string, id uuid.UUID, by ledgerCounters) entry {
		e := entry{of: entryOf{stepKey{evt.AggregateID, evt.Version}, account, accountUnit{id, said.Unit}}}
		e.row = entryRow{seq: evt.GlobalSeq, transfer: said.Transfer, step: string(step), at: said.At.UnixMicro(), countsFrom: said.CountsFrom.UnixMicro(), when: evt.At.UnixMicro(), replaces: said.Replaces}
		for i, n := range by.list() {
			e.row.counters[i] = kept64{n: n}
		}
		return e
	}
	return [2]entry{of(said.From, said.FromID, payer), of(said.To, said.ToID, receiver)}
}

// pendingRow is a row of the list of what is pending.
type pendingRow struct {
	seq      int64
	transfer string
	when     int64
}

func (r *pendingRow) words() []string {
	return []string{strconv.FormatInt(r.seq, 10), r.transfer, microsWord(r.when)}
}

var pendingNames = []string{"global_seq", "transfer", "recorded_at"}

const eventColumns = `global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, ` + eventPayloadSQL

const transferKey = `service=$1 AND namespace=$2 AND ledger=$3`

func (c *Client) hasStep(ctx context.Context, q querier, l ledgerOf, step stepKey) (there bool, err error) {
	err = q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND version=$5)`,
		c.reg.Service, l.namespace, l.name, step.id, step.version).Scan(&there)
	return there, err
}

// stepPage is what some steps in the log say that the tables have.
type stepPage struct {
	l ledgerOf
	// after is the last step of the page before, nil at the start, and last that of this one.
	after *stepKey
	last  stepKey
	// steps have the two entries of each, in this order.
	order []stepKey
	steps map[stepKey][2]entry
	// unread are the steps that are not sound, of which nobody can say what they wrote.
	unread map[stepKey]bool
	waits  map[uuid.UUID]pendingRow
}

// compareSteps compares the next steps in the log with what Loom writes, with their entries, and with the list of what is
// pending. after is the last one of the page before, nil at the start. It answers the last step that it has compared.
func (w *ledgerWalk) compareSteps(ctx context.Context, q querier, l ledgerOf, after *stepKey, steps *stepReader) (at *stepKey, done bool, err error) {
	place := sqlArgs{w.c.reg.Service, l.namespace, l.name}
	args, later := slices.Clone(place), func(string) string { return "" }
	if after != nil {
		than := args.add(after.id) + `,` + args.add(after.version)
		later = func(id string) string { return ` AND (` + id + `, version) > (` + than + `)` }
	}
	var events []*Event
	if steps.l != nil { // or else a row has the name of something that no table declares as a ledger, and each entry of it is one too many
		if events, err = w.c.queryEvents(ctx, q, `SELECT `+eventColumns+` FROM `+w.from(&eventTable)+`
			WHERE service=$1 AND namespace=$2 AND aggregate_type=$3`+later("aggregate_id")+fmt.Sprintf(` ORDER BY aggregate_id, version LIMIT %d`, walkSteps), args...); err != nil {
			return nil, false, err
		}
	}
	last := stepKey{uuid.Max, math.MaxInt32}
	if done = len(events) < walkSteps; !done {
		e := events[len(events)-1]
		last = stepKey{e.AggregateID, e.Version}
	}
	// a page ends earlier if there are more entries than its steps have
	var most stepKey
	err = q.QueryRow(ctx, `SELECT transfer_id, version FROM `+w.from(&entryTable)+` WHERE `+transferKey+later("transfer_id")+
		fmt.Sprintf(` ORDER BY transfer_id, version LIMIT 1 OFFSET %d`, 3*walkSteps), args...).Scan(&most.id, &most.version)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return nil, false, err
	}
	most.version = max(most.version, 1) // the first step decides what is pending
	if err == nil && last.after(most) {
		last, done = most, false
		events = slices.DeleteFunc(events, func(e *Event) bool { return stepKey{e.AggregateID, e.Version}.after(last) })
	}
	w.proof.Steps += int64(len(events))
	if len(events) > 0 {
		if err := steps.page(ctx, q, l, w.from(&eventTable), events); err != nil {
			return nil, false, err
		}
	}

	p := &stepPage{l: l, after: after, last: last, steps: map[stepKey][2]entry{}, unread: map[stepKey]bool{}, waits: map[uuid.UUID]pendingRow{}}
	for i, evt := range events {
		of := stepKey{evt.AggregateID, evt.Version}
		step, said, faults, err := steps.next(evt)
		for _, f := range faults {
			if err := w.found(LedgerDifference{Kind: DiffersLog, Namespace: l.namespace, Ledger: l.name, TransferID: f.id, Version: f.version, GlobalSeq: f.seq, Has: f.has, Want: f.want}); err != nil {
				return nil, false, err
			}
		}
		if err != nil {
			p.unread[of] = true
			continue
		}
		p.steps[of] = loggedEntries(step, &said)
		p.order = append(p.order, of)
		if step == TransferPending {
			over := i+1 < len(events) && events[i+1].AggregateID == of.id
			if i+1 == len(events) && !done {
				if over, err = w.c.hasStep(ctx, q, l, stepKey{of.id, 2}); err != nil {
					return nil, false, err
				}
			}
			if !over {
				p.waits[of.id] = pendingRow{evt.GlobalSeq, said.Transfer, evt.At.UnixMicro()}
			}
		}
	}
	if err := w.compareEntries(ctx, q, p); err != nil {
		return nil, false, err
	}
	return &last, done, w.comparePending(ctx, q, p)
}

func (w *ledgerWalk) compareEntries(ctx context.Context, q querier, p *stepPage) error {
	l := p.l
	differs := func(kind string, of entryOf, seq int64, has, want string) error {
		return w.found(LedgerDifference{Kind: kind, Namespace: l.namespace, Ledger: l.name, Account: of.account, AccountID: of.accountUnit.id, Unit: of.unit,
			TransferID: of.stepKey.id, Version: of.version, GlobalSeq: seq, Has: has, Want: want})
	}
	want := map[entryOf]entryRow{}
	for _, entries := range p.steps {
		for _, e := range entries {
			want[e.of] = e.row
		}
	}
	args := sqlArgs{w.c.reg.Service, l.namespace, l.name}
	in := ` AND (transfer_id, version) <= (` + args.add(p.last.id) + `,` + args.add(p.last.version) + `)`
	if p.after != nil {
		in += ` AND (transfer_id, version) > (` + args.add(p.after.id) + `,` + args.add(p.after.version) + `)`
	}
	rows, err := q.Query(ctx, `SELECT transfer_id, version, account, account_id, unit, global_seq, transfer, step, at, counts_from, recorded_at, replaces, `+counterColumns+`
		FROM `+w.from(&entryTable)+` WHERE `+transferKey+in+` ORDER BY transfer_id, version`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	orphans := false
	doubts := newLedgerDoubts(w, p)
	for rows.Next() {
		var of entryOf
		var has entryRow
		var at, countsFrom, when time.Time
		var replaces *uuid.UUID
		if err := rows.Scan(append([]any{&of.stepKey.id, &of.version, &of.account, &of.accountUnit.id, &of.unit,
			&has.seq, &has.transfer, &has.step, &at, &countsFrom, &when, &replaces}, has.counters.into()...)...); err != nil {
			return err
		}
		has.at, has.countsFrom, has.when = at.UnixMicro(), countsFrom.UnixMicro(), when.UnixMicro()
		if replaces != nil {
			has.replaces = *replaces
		}
		if p.unread[of.stepKey] {
			// nobody can say whether it is right, so neither is what its account has
			if err := differs(DiffersLog, of, has.seq, saidOf(entryNames, has.words(), nil), "a step in the log that is as Loom writes it"); err != nil {
				return err
			}
			continue
		}
		doubts.has(entry{of, has})
		right, there := want[of]
		delete(want, of)
		switch {
		case !there:
			err = differs(DiffersEntry, of, has.seq, saidOf(entryNames, has.words(), nil), "")
			if _, logged := p.steps[of.stepKey]; !logged {
				orphans = true
			}
		case right != has:
			err = differs(DiffersEntry, of, right.seq, saidOf(entryNames, has.words(), right.words()), saidOf(entryNames, right.words(), has.words()))
		}
		if err != nil {
			return err
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, step := range p.order {
		for _, e := range p.steps[step] {
			if right, missing := want[e.of]; missing {
				if err := differs(DiffersEntry, e.of, right.seq, "", saidOf(entryNames, right.words(), nil)); err != nil {
					return err
				}
			}
		}
	}
	if orphans {
		if err := w.orphans(ctx, q, p, in, args); err != nil {
			return err
		}
	}
	return doubts.compare(ctx, q)
}

// compareReplacements finds the transfers that have more than one live replacement, which no build with ledgers posts (refuseSecond). It goes
// by the log alone, in one pass over the first steps of the ledger, and looks for the end only of those that replace the same one.
func (w *ledgerWalk) compareReplacements(ctx context.Context, q querier, l ledgerOf) error {
	replaces, left := `data->>'replaces'`, `data->>'left'`
	if w.c.pool == nil {
		replaces = `CASE WHEN json_valid(data) THEN json_extract(data, '$.replaces') END`
		left = `CASE WHEN json_valid(data) THEN CAST(json_extract(data, '$.left') AS text) END`
	}
	rows, err := q.Query(ctx, `
		SELECT replaces, aggregate_id, global_seq, (
			SELECT COUNT(*) FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=f.aggregate_id AND (type=$4 OR type=$5 AND `+left+`='0'))
		FROM (SELECT replaces, aggregate_id, global_seq, COUNT(*) OVER (PARTITION BY replaces) AS n FROM (
			SELECT `+replaces+` AS replaces, aggregate_id, global_seq FROM `+w.from(&eventTable)+` WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND version=1) AS e
			WHERE replaces IS NOT NULL) AS f
		WHERE n>1 ORDER BY replaces, global_seq`, w.c.reg.Service, l.namespace, l.name, l.name+"Failed", l.name+"Returned")
	if err != nil {
		return err
	}
	defer rows.Close()
	var of string // the transfer that is replaced, and its first live replacement
	var live uuid.UUID
	for rows.Next() {
		var old string
		var by uuid.UUID
		var seq, over int64
		if err := rows.Scan(&old, &by, &seq, &over); err != nil {
			return err
		}
		switch {
		case over > 0:
		case live == uuid.Nil || old != of:
			of, live = old, by
		default:
			if err := w.found(LedgerDifference{Kind: DiffersReplaced, Namespace: l.namespace, Ledger: l.name, TransferID: by, Version: 1, GlobalSeq: seq,
				Has: fmt.Sprintf("it replaces transfer %s, as transfer %s does, and neither has failed or come back in full", old, live), Want: "one live replacement"}); err != nil {
				return err
			}
		}
	}
	return rows.Err()
}

// comparePending compares the rows of the transfers whose first step is in the page.
func (w *ledgerWalk) comparePending(ctx context.Context, q querier, p *stepPage) error {
	l, waits := p.l, p.waits
	differs := func(id uuid.UUID, seq int64, has, want string) error {
		return w.found(LedgerDifference{Kind: DiffersPending, Namespace: l.namespace, Ledger: l.name, TransferID: id, Version: 1, GlobalSeq: seq, Has: has, Want: want})
	}
	args := sqlArgs{w.c.reg.Service, l.namespace, l.name}
	in := ` AND transfer_id<=` + args.add(p.last.id)
	if p.after != nil {
		in += ` AND transfer_id>` + args.add(p.after.id)
	}
	rows, err := q.Query(ctx, `SELECT transfer_id, global_seq, transfer, recorded_at FROM `+w.from(&pendingTable)+`
		WHERE `+transferKey+in+` ORDER BY transfer_id`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var has pendingRow
		var when time.Time
		if err := rows.Scan(&id, &has.seq, &has.transfer, &when); err != nil {
			return err
		}
		has.when = when.UnixMicro()
		if p.unread[stepKey{id, 1}] {
			continue
		}
		right, there := waits[id]
		delete(waits, id)
		if !there {
			err = differs(id, has.seq, saidOf(pendingNames, has.words(), nil), "")
		} else if right != has {
			err = differs(id, right.seq, saidOf(pendingNames, has.words(), right.words()), saidOf(pendingNames, right.words(), has.words()))
		}
		if err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range sortedKeys(waits, func(a, b uuid.UUID) int { return slices.Compare(a[:], b[:]) }) {
		right := waits[id]
		if err := differs(id, right.seq, "", saidOf(pendingNames, right.words(), nil)); err != nil {
			return err
		}
	}
	return nil
}
