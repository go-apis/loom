package loom

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
)

// A step may have been changed into another one that Loom could have written: another amount, account, unit or namespace. The log
// is what is right, but a repair that believed such a step would give money back that was spent. The two entries of a step were
// written with it. If both say one and the same other step, or none that is left says this one, either they were changed or the
// step was, and only the balances can tell: they are the sum of what the log says, or it is the step that nobody can trust. If
// the entries name another transfer, no balance can tell.

// ledgerDoubts finds such steps in a page of them.
type ledgerDoubts struct {
	w    *ledgerWalk
	p    *stepPage
	rows map[stepKey][]entry
}

// newLedgerDoubts is nil if nobody asks for them.
func newLedgerDoubts(w *ledgerWalk, p *stepPage) *ledgerDoubts {
	if w.doubts == nil && w.sums == nil {
		return nil
	}
	return &ledgerDoubts{w: w, p: p, rows: map[stepKey][]entry{}}
}

// has notes an entry that the store has.
func (d *ledgerDoubts) has(e entry) {
	if d != nil {
		d.rows[e.of.stepKey] = append(d.rows[e.of.stepKey], e)
	}
}

// moves is what entries add to which balances.
func moves(l ledgerOf, entries []entry) map[balanceOf]keptCounters {
	by := map[balanceOf]keptCounters{}
	for _, e := range entries {
		by[balanceOf{l.namespace, l.name, e.of.account, e.of.accountUnit}] = e.row.counters
	}
	return by
}

// written reports whether an entry is what some step writes for one of its accounts, for which one, and of what amount.
func written(e *entry) (payer, receiver bool, amount int64) {
	for _, n := range e.row.counters {
		amount = max(amount, n.n, -max(n.n, -math.MaxInt64))
	}
	from, to := stepCounters(TransferState(e.row.step), e.of.version == 1, amount)
	is := func(by ledgerCounters) bool {
		for i, n := range by.list() {
			if e.row.counters[i] != (kept64{n: n}) {
				return false
			}
		}
		return amount > 0
	}
	return is(from), is(to), amount
}

// contradicts reports whether the entries say that the step was another one. Either they are the two of one step, which is not
// this one, or at least one is what some step writes, and none is of this one.
func contradicts(entries, step []entry) bool {
	some, agrees := false, false
	for i := range entries {
		e := &entries[i]
		payer, receiver, _ := written(e)
		some = some || payer || receiver
		agrees = agrees || slices.ContainsFunc(step, func(right entry) bool { return e.of == right.of && e.row.counters == right.row.counters })
	}
	if len(entries) != 2 || !agrees {
		return some && !agrees
	}
	a, b := &entries[0], &entries[1]
	aPays, aReceives, amount := written(a)
	bPays, bReceives, other := written(b)
	return a.row.seq == b.row.seq && a.row.step == b.row.step && a.of.unit == b.of.unit && amount == other && (aPays && bReceives || bPays && aReceives)
}

func (d *ledgerDoubts) compare(ctx context.Context, q querier) error {
	if d == nil {
		return nil
	}
	keys := map[stepKey]bool{}
	for of := range d.rows {
		keys[of] = true
	}
	for of := range d.p.steps {
		keys[of] = true
	}
	var orphans []int64
	for _, of := range sortedKeys(keys, stepKey.compare) {
		step, logged := d.p.steps[of]
		var writes []entry
		if logged {
			writes = step[:]
		}
		if name := d.otherName(of); name != "" && d.w.doubts != nil {
			if err := d.w.found(LedgerDifference{Kind: DiffersLog, Namespace: d.p.l.namespace, Ledger: d.p.l.name, TransferID: of.id, Version: of.version, GlobalSeq: step[0].row.seq,
				Has: "transfer " + step[0].row.transfer, Want: "transfer " + name + ", as its entries say"}); err != nil {
				return err
			}
		}
		has, want := moves(d.p.l, d.rows[of]), moves(d.p.l, writes)
		if maps.Equal(has, want) {
			continue
		}
		for at, n := range has {
			if sum := d.w.sums[at]; sum != nil {
				for i := range n {
					sum[i].add(kept64{n: -n[i].n})
				}
			}
		}
		for at, n := range want {
			if sum := d.w.sums[at]; sum != nil {
				for i := range n {
					sum[i].add(n[i])
				}
			}
		}
		if d.w.doubts == nil || !contradicts(d.rows[of], writes) {
			continue
		}
		if logged {
			d.doubt(d.p.l, step, d.p.l.name)
		} else {
			orphans = append(orphans, d.rows[of][0].row.seq)
		}
	}
	// the step of an entry may have another namespace or id than the entry
	slices.Sort(orphans)
	for some := range slices.Chunk(orphans, walkSteps) {
		args := sqlArgs{d.w.c.reg.Service}
		var in []string
		for _, seq := range some {
			in = append(in, args.add(seq))
		}
		events, err := d.w.c.queryEvents(ctx, q, `SELECT `+eventColumns+` FROM `+d.w.from(&eventTable)+` WHERE service=$1 AND global_seq IN (`+strings.Join(in, ",")+`)`, args...)
		if err != nil {
			return err
		}
		for _, evt := range events {
			if d.w.ledgers[evt.AggregateType] == nil {
				continue
			}
			step, said, err := d.w.reader(evt.AggregateType).content(evt)
			if err != nil {
				continue // the walk comes to it as well
			}
			l, writes := ledgerOf{evt.Namespace, evt.AggregateType}, loggedEntries(step, &said)
			for _, has := range d.rows {
				if has[0].row.seq == evt.GlobalSeq && !maps.Equal(moves(d.p.l, has), moves(l, writes[:])) {
					d.doubt(l, writes, d.p.l.name)
				}
			}
		}
	}
	return nil
}

// otherName is the transfer that the entries of a step name, if it is not that of the step.
func (d *ledgerDoubts) otherName(of stepKey) string {
	step, logged := d.p.steps[of]
	name := ""
	for i, e := range d.rows[of] {
		if !logged || e.row.step != step[0].row.step || e.row.transfer == step[0].row.transfer || i > 0 && e.row.transfer != name {
			return ""
		}
		name = e.row.transfer
	}
	return name
}

// doubt keeps a step for unconfirmed. If its entries are in another ledger the step may have been one of that, and then neither ledger is sound.
func (d *ledgerDoubts) doubt(l ledgerOf, step [2]entry, entries string) {
	for at := range moves(l, step[:]) {
		of := LedgerDifference{Kind: DiffersLog, Namespace: l.namespace, Ledger: l.name, TransferID: step[0].of.stepKey.id, Version: step[0].of.version, GlobalSeq: step[0].row.seq,
			Has: "a step that its entries contradict, and no balance confirms"}
		d.w.doubts[at] = []LedgerDifference{of}
		if entries != l.name {
			of.Ledger = entries
			d.w.doubts[at] = append(d.w.doubts[at], of)
		}
	}
}

func byBalance(a, b balanceOf) int {
	return cmp.Or(strings.Compare(a.ledger, b.ledger), strings.Compare(a.namespace, b.namespace), strings.Compare(a.account, b.account),
		bytes.Compare(a.id[:], b.id[:]), strings.Compare(a.unit, b.unit))
}

// unconfirmed are the steps in doubt whose accounts do not have the balance that the log says: the sum of the entries, and
// what the log says more than these.
func (w *ledgerWalk) unconfirmed(ctx context.Context, q querier, doubts map[balanceOf][]LedgerDifference) (out []LedgerDifference, err error) {
	for _, of := range sortedKeys(doubts, byBalance) {
		key := []any{w.c.reg.Service, of.namespace, of.ledger, of.account, of.id, of.unit}
		sum, err := w.c.entrySum(ctx, q, w.from(&entryTable), key)
		if err != nil {
			return nil, err
		}
		if sum == nil {
			sum = new([6]sum128)
		}
		for i := range sum {
			sum[i].plus(w.sums[of][i])
		}
		var has keptCounters
		if err := q.QueryRow(ctx, `SELECT `+counterColumns+` FROM `+w.from(&balanceTable)+` WHERE `+ledgerBalanceKey, key...).Scan(has.into()...); err != nil && !errors.Is(err, ErrNoRows) {
			return nil, fmt.Errorf("the balance of account %s: %w", of.account, err)
		}
		for _, d := range doubts[of] {
			if has != keptSums(sum) && !slices.Contains(out, d) {
				out = append(out, d)
			}
		}
	}
	return out, nil
}
