package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/ledgerbook"
	"github.com/go-apis/loom/internal/zone"
)

func init() {
	ledgerbook.RegisterOpener(func(reg *Registry) any { return &memoryLedgers{c: &Client{reg: reg}} })
}

// memoryLedgers are the ledgers of a service without a store, for loomtest. It keeps the steps and their entries in the
// order in which they were recorded, and adds up whatever it is asked for. What a command is, whether a transfer can take a
// step, what that says and changes, and what an account has room for is decided by the code that a Client uses.
type memoryLedgers struct {
	c *Client // which has a registry and no store

	mu      sync.Mutex
	steps   []*Event
	entries []memoryEntry
	// timeouts are of the transfers that were posted with one. What is not pending any more takes none.
	timeouts []memoryTimeout
}

type memoryEntry struct {
	ledgerEntry
	ledgerChange
}

type memoryTimeout struct {
	due time.Time
	cmd *transferTimeout
}

// Takes reports whether the command is one of a ledger.
func (m *memoryLedgers) Takes(cmd Command) bool {
	return m.c.reg.newLedgerCommand(cmd.LoomCommand()) != nil
}

// Dispatch runs the commands in one unit of work, and answers their events. If one is refused, nothing of it is kept.
func (m *memoryLedgers) Dispatch(cmds ...Command) (events []any, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, cmd := range cmds {
		if !m.Takes(cmd) {
			return nil, fmt.Errorf("no ledger has the command %s", cmd.LoomCommand())
		}
		if v, ok := m.c.reg.validator(cmd); ok {
			if err := v.Validate(); err != nil {
				return nil, fmt.Errorf("loom: %s: %w", cmd.LoomCommand(), err)
			}
		}
	}
	now := time.Now()
	if err := m.timeOut(now); err != nil {
		return nil, err
	}
	steps, entries, timeouts := len(m.steps), len(m.entries), len(m.timeouts)
	for _, cmd := range cmds {
		evt, err := m.run(cmd, now)
		if err != nil {
			m.steps, m.entries, m.timeouts = m.steps[:steps], m.entries[:entries], m.timeouts[:timeouts]
			return nil, fmt.Errorf("%s: %w", cmd.LoomCommand(), err)
		}
		if evt != nil {
			events = append(events, evt.Data)
		}
	}
	return events, nil
}

// timeOut fails what has been pending for too long, each at the moment when its time was up.
func (m *memoryLedgers) timeOut(now time.Time) error {
	slices.SortStableFunc(m.timeouts, func(a, b memoryTimeout) int { return a.due.Compare(b.due) })
	for len(m.timeouts) > 0 && !m.timeouts[0].due.After(now) {
		t := m.timeouts[0]
		m.timeouts = m.timeouts[1:]
		if _, err := m.run(t.cmd, t.due); err != nil {
			return err
		}
	}
	return nil
}

func (m *memoryLedgers) run(cmd Command, now time.Time) (*Event, error) {
	l := m.c.reg.ledgerForCommand(cmd.LoomCommand())
	if t := l.transferFor(cmd.LoomCommand()); t != nil {
		p, err := readPosting(l, t, cmd)
		if err != nil {
			return nil, err
		}
		return m.post(p, cmd, now)
	}
	s, err := readLaterStep(l, cmd)
	if err != nil {
		return nil, err
	}
	was, err := m.transfer(l, s.Namespace, s.TransferID)
	if err != nil {
		return nil, err
	}
	amount, takes, err := s.decide(was)
	if err != nil || !takes {
		return nil, err
	}
	entry, changes, err := m.c.laterEvent(s, was, amount, now, Metadata{})
	if err != nil {
		return nil, err
	}
	return entry.evt, m.record(entry, changes)
}

// post is postTransfer.
func (m *memoryLedgers) post(p *posting, cmd Command, now time.Time) (*Event, error) {
	was, err := m.transfer(p.ledger, p.namespace, p.id)
	if err != nil {
		return nil, err
	}
	if len(was.steps) > 0 {
		differs, err := p.differsFrom(was.steps[0].evt)
		if err == nil && len(differs) > 0 {
			err = &TransferMismatchError{Ledger: p.ledger.Name, TransferID: p.id, Fields: differs}
		}
		return nil, err
	}
	if err := p.check(cmd); err != nil {
		return nil, err
	}
	if p.replaces != uuid.Nil {
		if was, err = m.transfer(p.ledger, p.namespace, p.replaces); err == nil {
			err = p.mayReplace(was)
		}
		if err == nil {
			err = m.refuseSecond(p)
		}
		if err != nil {
			return nil, err
		}
	}
	var minimum *int64
	for _, a := range p.ledger.Accounts {
		if a.Name == p.from.Name {
			minimum = a.Min
		}
	}
	entry, changes, err := m.c.firstEvent(p, minimum, now, Metadata{})
	if err != nil {
		return nil, err
	}
	if entry.evt.raw, err = json.Marshal(entry.evt.Data); err != nil {
		return nil, err
	}
	if err := m.record(entry, changes); err != nil {
		return nil, err
	}
	if p.transfer.Timeout > 0 && !p.transfer.Instant {
		m.timeouts = append(m.timeouts, memoryTimeout{entry.evt.At.Add(p.transfer.Timeout),
			&transferTimeout{Ledger: p.ledger.Name, Namespace: p.namespace, TransferID: p.id}})
	}
	return entry.evt, nil
}

// refuseSecond is Client.refuseSecond.
func (m *memoryLedgers) refuseSecond(p *posting) error {
	for _, e := range m.entries {
		if e.replaces != p.replaces || e.evt.Version > 1 || e.evt.Namespace != p.namespace || e.evt.AggregateType != p.ledger.Name {
			continue
		}
		was, err := m.transfer(p.ledger, p.namespace, e.evt.AggregateID)
		if err != nil {
			return err
		}
		if was.state == TransferPending || was.state == TransferSettled {
			return &TransferReplacedError{Ledger: p.ledger.Name, TransferID: p.replaces, ReplacedBy: e.evt.AggregateID}
		}
	}
	return nil
}

// record is appendEvents and writeLedgerStep.
func (m *memoryLedgers) record(e ledgerEntry, changes []ledgerChange) error {
	slices.SortFunc(changes, byKey)
	for _, ch := range changes {
		var has [6]int64 // each sum was checked when it was added to
		for _, other := range m.of(e.evt.Namespace, ch.account, e.unit) {
			for i, by := range other.by.list() {
				has[i] += by
			}
		}
		for i, room := range ch.room(e.reported) {
			if has[i] < room[0] || has[i] > room[1] {
				return ch.refusal(e.unit, has[0])
			}
		}
	}
	m.steps = append(m.steps, e.evt)
	e.evt.GlobalSeq = int64(len(m.steps))
	for _, ch := range changes {
		m.entries = append(m.entries, memoryEntry{e, ch})
	}
	return nil
}

// of are the entries of an account, in the order in which they were recorded.
func (m *memoryLedgers) of(namespace string, account LedgerAccount, unit string) (out []memoryEntry) {
	for _, e := range m.entries {
		if e.evt.Namespace == namespace && e.account == account && (unit == "" || e.unit == unit) {
			out = append(out, e)
		}
	}
	return out
}

func (m *memoryLedgers) transfer(l *LedgerDef, namespace string, id uuid.UUID) (*transferSoFar, error) {
	var steps []*Event
	for _, evt := range m.steps {
		if evt.Namespace == namespace && evt.AggregateType == l.Name && evt.AggregateID == id {
			steps = append(steps, evt)
		}
	}
	return l.soFar(id, steps)
}

// reads begins a read, which ends with m.mu.Unlock. It is readsAccount.
func (m *memoryLedgers) reads(namespace, ledger string) (*LedgerDef, error) {
	m.mu.Lock()
	l := m.c.reg.ledger(ledger)
	switch {
	case namespace == "":
		return nil, errors.New("the namespace is missing")
	case l == nil:
		return nil, fmt.Errorf("this build has no ledger %q", ledger)
	}
	return l, m.timeOut(time.Now())
}

func (m *memoryLedgers) readsAccount(namespace string, ref AccountRef, unit string, needsUnit bool) (a LedgerAccount, in string, err error) {
	if ref != nil {
		a = ref.LoomAccount()
	}
	l, err := m.reads(namespace, a.Ledger)
	if ref == nil {
		err = errors.New("the account is missing")
	}
	if err == nil {
		in, err = l.asks(a, unit, needsUnit)
	}
	return a, in, err
}

// Balance is Client.Balance.
func (m *memoryLedgers) Balance(_ context.Context, namespace string, account AccountRef, unit string) (LedgerBalance, error) {
	defer m.mu.Unlock()
	a, unit, err := m.readsAccount(namespace, account, unit, true)
	if err != nil {
		return LedgerBalance{}, fmt.Errorf("loom: balance: %w", err)
	}
	return addUp(a, unit, m.of(namespace, a, unit), func(memoryEntry) bool { return true })
}

// BalanceAt is Client.BalanceAt.
func (m *memoryLedgers) BalanceAt(_ context.Context, query BalanceQuery) (LedgerBalance, error) {
	defer m.mu.Unlock()
	a, unit, err := m.readsAccount(query.Namespace, query.Account, query.Unit, true)
	if err == nil {
		err = query.problem()
	}
	if err != nil {
		return LedgerBalance{}, fmt.Errorf("loom: balance at a date: %w", err)
	}
	b, err := addUp(a, unit, m.of(query.Namespace, a, unit), func(e memoryEntry) bool {
		return !e.countsFrom.After(query.At) && recordedBy(e.evt, query.RecordedBy)
	})
	if err != nil {
		return b, fmt.Errorf("loom: balance at a date: %w", err)
	}
	return b, nil
}

func recordedBy(evt *Event, head *int64) bool { return head == nil || evt.GlobalSeq <= *head }

// addUp adds up the entries that count. Some that are left out may take a sum past 64 bits (ledgerParts).
func addUp(a LedgerAccount, unit string, entries []memoryEntry, counts func(memoryEntry) bool) (LedgerBalance, error) {
	var sums [4]big.Int
	for _, e := range entries {
		if counts(e) {
			for i := range sums {
				sums[i].Add(&sums[i], big.NewInt(e.by.list()[i]))
			}
		}
	}
	for i := range sums {
		if !sums[i].IsInt64() {
			return LedgerBalance{}, fmt.Errorf("%s had %s %s then, which does not fit 64 bits", a, &sums[i], unit)
		}
	}
	return LedgerBalance{Available: sums[0].Int64(), Balance: sums[1].Int64(), PendingIn: sums[2].Int64(), PendingOut: sums[3].Int64()}, nil
}

// Statement is Client.Statement.
func (m *memoryLedgers) Statement(_ context.Context, query StatementQuery) (out []StatementEntry, err error) {
	defer m.mu.Unlock()
	a, unit, err := m.readsAccount(query.Namespace, query.Account, query.Unit, false)
	if err == nil {
		err = query.problem()
	}
	if err != nil {
		return nil, fmt.Errorf("loom: statement: %w", err)
	}
	for _, e := range m.of(query.Namespace, a, unit) {
		if e.evt.GlobalSeq > query.After && len(out) < query.Limit {
			out = append(out, StatementEntry{
				GlobalSeq: e.evt.GlobalSeq, TransferID: e.evt.AggregateID, Version: e.evt.Version, Step: TransferState(e.step), Unit: e.unit,
				Change: LedgerBalance{Available: e.by.Available, Balance: e.by.Balance, PendingIn: e.by.PendingIn, PendingOut: e.by.PendingOut},
				At:     e.at.UTC(), CountsFrom: e.countsFrom.UTC(), RecordedAt: e.evt.At.UTC(),
			})
		}
	}
	return out, nil
}

// Transfer is Client.Transfer.
func (m *memoryLedgers) Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*LedgerTransfer, error) {
	defer m.mu.Unlock()
	l, err := m.reads(namespace, ledger)
	var was *transferSoFar
	if err == nil {
		was, err = m.transfer(l, namespace, id)
	}
	if err != nil {
		return nil, fmt.Errorf("loom: transfer: %w", err)
	}
	return m.c.transferView(ctx, l, namespace, id, was)
}

// Total is Client.Total. It counts as countStep does: in the year of the step that is counted, and what fails or comes back
// is taken off there. A store refuses a transfer for which a year has no room. Here it is posted, and the year is an error.
func (m *memoryLedgers) Total(_ context.Context, query TotalQuery) (t LedgerTotal, err error) {
	defer m.mu.Unlock()
	a, unit, err := m.readsAccount(query.Namespace, query.Account, query.Unit, true)
	var d *LedgerTotalDef
	if err == nil {
		_, d, err = m.c.totalOn(a, query.Total)
	}
	var z *zone.Zone
	if err == nil {
		z, err = zone.Load(d.Zone)
	}
	if err != nil {
		return t, fmt.Errorf("loom: total: %w", err)
	}
	var counted, takenOff big.Int
	years := map[uuid.UUID]int{} // in which a transfer was counted
	for _, e := range m.of(query.Namespace, a, unit) {
		if pays := e.by.MovedIn == 0 && e.by.PendingIn == 0; pays || !slices.Contains(d.Transfers, e.transfer) || !recordedBy(e.evt, query.RecordedBy) {
			continue
		}
		id, amount := e.evt.AggregateID, cmp.Or(max(e.by.MovedIn, -e.by.MovedIn), e.by.Available)
		year, was := years[id]
		switch TransferState(e.step) {
		case TransferPending, TransferSettled:
			if was || d.Step == TransferSettled && e.step != string(TransferSettled) {
				continue
			}
			year = z.Year(e.countsFrom)
			years[id] = year
			if year == query.Year {
				counted.Add(&counted, big.NewInt(amount))
			}
		default:
			if was && year == query.Year {
				takenOff.Add(&takenOff, big.NewInt(amount))
			}
		}
	}
	if !counted.IsInt64() { // what was taken off is no more than that
		return t, fmt.Errorf("loom: total: %s of %s counted %s %s in %d, which does not fit 64 bits", query.Total, a, &counted, unit, query.Year)
	}
	return ledgerTotal(counted.Int64(), takenOff.Int64()), nil
}
