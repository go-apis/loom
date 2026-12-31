package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// InsufficientError refuses a new transfer that would take the account it is
// paid from below its minimum. Nothing of its unit of work is kept.
type InsufficientError struct {
	Account LedgerAccount
	Unit    string
	// Available is what the account had, Asked the amount of the transfer and
	// Min what it must leave, all in the smallest part of the unit.
	Available, Asked, Min int64
}

func (e *InsufficientError) Error() string {
	return fmt.Sprintf("%s has %d %s available and must keep %d: %d is too much, all in smallest parts", e.Account, e.Available, e.Unit, e.Min, e.Asked)
}

// AccountHeldError refuses a new transfer out of an account that has a minimum, while loom ledger
// rebuild (Client.RebuildLedgers) holds it: its balance was not the sum of its entries, so what
// it has is not known until it is put right. If a rebuild was stopped, run it again. Nothing of the unit
// of work is kept. The later steps of a transfer, and what is paid in, are not refused.
type AccountHeldError struct {
	Account LedgerAccount
	Unit    string
}

func (e *AccountHeldError) Error() string {
	return fmt.Sprintf("%s is held in %s: its balance was not right, and nothing is taken from it until loom ledger rebuild has written it again", e.Account, e.Unit)
}

// TransferMismatchError refuses a transfer whose TransferID another one has. It also
// refuses a step that the transfer has taken already, if it was reported in another way:
// with another date or reason, or a return of another amount under the same ReturnID. The
// same transfer or step again is no error, and does nothing.
type TransferMismatchError struct {
	Ledger     string
	TransferID uuid.UUID
	// Step is the later step that is not the same: settled, failed or returned. It is
	// empty for the transfer itself.
	Step TransferState
	// ReturnID is the return, if Step is one.
	ReturnID uuid.UUID
	// Fields are what is not the same, by their names in the ledger's events.
	Fields []string
}

func (e *TransferMismatchError) Error() string {
	fields := strings.Join(e.Fields, ", ")
	switch e.Step {
	case "":
	case TransferReturned:
		return fmt.Sprintf("transfer %s of ledger %s has another return %s: it differs in %s", e.TransferID, e.Ledger, e.ReturnID, fields)
	default:
		return fmt.Sprintf("transfer %s of ledger %s has %s already, and not in this way: it differs in %s", e.TransferID, e.Ledger, e.Step, fields)
	}
	return fmt.Sprintf("ledger %s has another transfer %s: it differs in %s", e.Ledger, e.TransferID, fields)
}

// LedgerRangeError refuses a new transfer that would take the balance of an
// account, or what is available, pending in or pending out, past half of what 64
// bits hold (2^62-1 of the smallest part). It also refuses one with which all that ever
// came into the account, or went out of it, no longer fits 64 bits: what failed or came
// back does not count there. So a transfer that fails or comes back always fits.
type LedgerRangeError struct {
	Account LedgerAccount
	Unit    string
	Amount  int64
	// Total is the yearly total of the account that has no room, empty for the balance. What
	// a total counted in one year fits 64 bits, also what was taken off again.
	Total string
}

func (e *LedgerRangeError) Error() string {
	if e.Total != "" {
		return fmt.Sprintf("%d %s does not fit total %s of %s: what it counts in a year goes to %d, all in smallest parts", e.Amount, e.Unit, e.Total, e.Account, int64(math.MaxInt64))
	}
	return fmt.Sprintf("%d %s does not fit %s: a new transfer may take its balance to %d from zero, and all that came in or went out to %d, all in smallest parts",
		e.Amount, e.Unit, e.Account, int64(ledgerLimit), int64(math.MaxInt64))
}

// posting is a transfer as its command asks for it.
type posting struct {
	ledger    *LedgerDef
	transfer  *LedgerTransferDef
	namespace string
	id        uuid.UUID
	from, to  LedgerAccount
	amount    int64
	unit      string
	// replaces is the transfer that this one is posted in place of, uuid.Nil for none
	replaces uuid.UUID
	// anyway leaves out whether that one has a live replacement (takenID)
	anyway bool
	// at is nil if the caller gave no date. Whether they did is not asked of the
	// date itself: what is kept of the earliest ones is the zero time
	at *time.Time
	// content is the payload of the event, without its dates and without what the
	// caller did not set
	content map[string]json.RawMessage
}

var (
	errNoNamespace  = errors.New("the command has no namespace")
	errNoTransferID = errors.New("transfer_id is missing")
)

// handleLedgerCommand runs a command of a ledger. There is no handler: what a
// transfer does follows from its declaration.
func (c *Client) handleLedgerCommand(ctx context.Context, tx Tx, l *LedgerDef, cmd Command, meta Metadata) ([]*Event, error) {
	failed := &ledgerCommandError{c: c, ledger: l, command: cmd.LoomCommand()}
	failed.namespace, failed.transfer = cmd.CommandTarget()
	unit := ledgerUnitOf(ctx)
	failed.before = unit.done()
	var evt *Event
	var err error
	if t := l.transferFor(failed.command); t != nil {
		var p *posting
		if p, err = readPosting(l, t, cmd); err != nil {
			err = &ledgerAskError{err}
		} else {
			failed.accounts, failed.replaces = []LedgerAccount{p.from, p.to}, p.replaces
			evt, err = c.postTransfer(ctx, tx, p, cmd, meta)
		}
	} else {
		var s *laterStep
		if s, err = readLaterStep(l, cmd); err != nil {
			err = &ledgerAskError{err}
		} else {
			evt, err = c.takeStep(ctx, tx, s, cmd, meta)
		}
	}
	if err != nil {
		var stuck *LogLockError
		if errors.As(err, &stuck) {
			return nil, err // Dispatch still adds who holds the lock to its text
		}
		failed.err = err
		return nil, failed
	}
	unit.add(failed)
	if evt == nil {
		return nil, nil
	}
	return []*Event{evt}, nil
}

// readPosting takes the transfer out of its generated command, by the names that
// the command has in JSON. A command that cannot be written down is refused here, also
// if the ledger has its id: there is nothing to compare. Whether any other may be
// posted is asked later (problem), after an id that is there already is compared.
func readPosting(l *LedgerDef, t *LedgerTransferDef, cmd Command) (*posting, error) {
	p := &posting{ledger: l, transfer: t, unit: l.Unit}
	p.namespace, p.id = cmd.CommandTarget()
	var err error
	if p.content, err = ledgerContent(cmd); err != nil {
		return nil, err
	}
	take := func(field string, into any) {
		if v, ok := p.content[field]; ok && err == nil {
			err = json.Unmarshal(v, into)
		}
		delete(p.content, field)
	}
	from, to := l.accountFields(t)
	p.from = LedgerAccount{Ledger: l.Name, Name: t.From}
	p.to = LedgerAccount{Ledger: l.Name, Name: t.To}
	var at time.Time
	take("at", &at)
	p.at = givenDate(at)
	take("namespace", new(string))
	take("transfer_id", new(uuid.UUID))
	take("replaces", &p.replaces)
	if from != "" {
		take(from, &p.from.ID)
	}
	if to != "" {
		take(to, &p.to.ID)
	}
	take("amount", &p.amount)
	if l.UnitPerTransfer {
		p.unit = ""
		take("unit", &p.unit)
	}
	if err != nil {
		return nil, err
	}
	if p.namespace == "" {
		return nil, errNoNamespace
	}
	if p.id == uuid.Nil {
		return nil, errNoTransferID
	}
	// what is left are the declared fields
	return p, writeFields(p.content, p.own())
}

// own is what Loom itself writes of a transfer in its first step, besides the dates. Verify writes a step
// again with it (stepReader).
func (p *posting) own() map[string]any {
	own := map[string]any{
		"transfer": p.transfer.Name, "from": p.from.Name, "from_id": p.from.ID, "to": p.to.Name, "to_id": p.to.ID,
		"amount": p.amount, "unit": p.unit, "replaces": nil,
	}
	if p.replaces != uuid.Nil {
		own["replaces"] = p.replaces
	}
	return own
}

// writeFields writes fields of a step into its content, over those of the same name.
func writeFields(content map[string]json.RawMessage, fields map[string]any) (err error) {
	for field, v := range fields {
		if content[field], err = json.Marshal(v); err != nil {
			return err
		}
	}
	return nil
}

// problem is why a new transfer cannot be posted, whatever the balances are.
func (p *posting) problem() error {
	from, to := p.ledger.accountFields(p.transfer)
	switch {
	case p.amount <= 0:
		return fmt.Errorf("the amount of a transfer is above zero, not %d", p.amount)
	case p.amount > ledgerLimit:
		return &LedgerRangeError{Account: p.from, Unit: p.unit, Amount: p.amount}
	case strings.TrimSpace(p.unit) == "":
		return errors.New("unit is missing: each transfer of this ledger says what it moves, such as USD")
	case p.unit != strings.TrimSpace(p.unit):
		return fmt.Errorf("the unit %q has a space around it", p.unit)
	case from != "" && p.from.ID == uuid.Nil:
		return fmt.Errorf("%s is missing: the id of the account to take from", from)
	case to != "" && p.to.ID == uuid.Nil:
		return fmt.Errorf("%s is missing: the id of the account to pay into", to)
	case p.from == p.to:
		return fmt.Errorf("it is from and to one account, %s, so nothing would move", p.from)
	}
	return nil
}

// postTransfer records a transfer: its event, an entry for each of its accounts
// and their balances, on the transaction of the unit of work. The answer is nil
// if the same transfer is there already.
//
// The order is what keeps the money right. First the log lock, which every
// append of the service takes: whoever has it sees all transfers before its
// own, and nobody changes a balance beside it. Then what is decided on is read.
// Then the event is appended, and the balances are changed by adding.
func (c *Client) postTransfer(ctx context.Context, tx Tx, p *posting, cmd Command, meta Metadata) (*Event, error) {
	l := p.ledger
	totals, err := c.lockLedger(ctx, tx, l)
	if err != nil {
		return nil, err
	}

	first, err := c.queryEvents(ctx, tx, `
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, `+eventPayloadSQL+`
		FROM loom_events
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
		ORDER BY version LIMIT 1`, c.reg.Service, p.namespace, l.Name, p.id)
	if err != nil {
		return nil, err
	}
	if len(first) > 0 {
		if err := c.sameTransfer(ctx, tx, p, cmd, first[0]); err != nil {
			return nil, c.takenID(ctx, tx, p, p.id, cmd, meta, totals, err)
		}
		return nil, nil
	}
	return c.postNew(ctx, tx, p, cmd, meta, totals, false)
}

// sameTransfer refuses a transfer whose id is taken by another one.
func (c *Client) sameTransfer(ctx context.Context, tx Tx, p *posting, cmd Command, first *Event) error {
	version, err := c.transferVersion(ctx, tx, p.ledger, p.namespace, p.id)
	if err != nil {
		return err
	}
	if err := stalePlan(ctx, cmd, version); err != nil {
		return err
	}
	differs, err := p.differsFrom(first)
	if err != nil {
		return fmt.Errorf("transfer %s: %w", p.id, err)
	}
	if len(differs) > 0 {
		return &TransferMismatchError{Ledger: p.ledger.Name, TransferID: p.id, Fields: differs}
	}
	return nil
}

// takenID adds to a refusal that tells of another transfer, by, what the ledger says to the same one without that: with
// an id that is free, or in the place of a transfer that has no live replacement. That is for a caller from outside who may
// not know of by (forFreeID). It is tried in a savepoint, under the same lock, and rolled back.
func (c *Client) takenID(ctx context.Context, tx Tx, p *posting, by uuid.UUID, cmd Command, meta Metadata, totals []totalRule, refused error) error {
	if ledgerGate(ctx) == nil {
		return refused
	}
	try, err := tx.Begin(ctx)
	if err != nil {
		return refused
	}
	free := *p
	free.id, free.anyway = uuid.New(), by != p.id
	_, asNew := c.postNew(ctx, try, &free, cmd, meta, totals, true)
	if err := try.Rollback(ctx); err != nil {
		return errors.Join(refused, err)
	}
	return &takenIDError{err: refused, by: by, asNew: asNew}
}

// postNew posts a transfer that the log does not have. With try it appends no event, and leaves the
// balances in tx as they would be: whoever asks for that rolls back.
func (c *Client) postNew(ctx context.Context, tx Tx, p *posting, cmd Command, meta Metadata, totals []totalRule, try bool) (*Event, error) {
	l := p.ledger
	if err := stalePlan(ctx, cmd, 0); err != nil {
		return nil, err
	}
	if err := p.check(cmd); err != nil {
		return nil, err
	}
	if err := c.refuseLostTransfer(ctx, tx, l, p.namespace, p.id); err != nil {
		if try {
			return nil, err
		}
		return nil, c.takenID(ctx, tx, p, p.id, cmd, meta, totals, err)
	}
	if p.replaces != uuid.Nil {
		if err := c.refuseReplaces(ctx, tx, p); err != nil {
			return nil, err
		}
		if !p.anyway {
			err := c.refuseSecond(ctx, tx, p)
			var second *TransferReplacedError
			if errors.As(err, &second) {
				return nil, c.takenID(ctx, tx, p, second.ReplacedBy, cmd, meta, totals, err)
			}
			if err != nil {
				return nil, err
			}
		}
	}
	// an account that the store does not know may have a minimum that it does
	// not know either
	minimum, err := c.keptMinimum(ctx, tx, l.Name, p.from.Name)
	if err == nil {
		_, err = c.keptMinimum(ctx, tx, l.Name, p.to.Name)
	}
	if err != nil {
		return nil, fmt.Errorf("the accounts of transfer %s of ledger %s: %w", p.transfer.Name, l.Name, err)
	}

	entry, changes, err := c.firstEvent(p, minimum, c.workflowNow(), meta)
	if err != nil {
		return nil, err
	}
	evt := entry.evt
	if try {
		evt.GlobalSeq = math.MaxInt64 // no entry has it
	} else if err := c.appendEvents(ctx, tx, []*Event{evt}); err != nil {
		return nil, err
	}

	err = c.writeLedgerStep(ctx, tx, entry, changes)
	var refused refusedAccounts
	if errors.As(err, &refused) {
		// what a total of the receiver says may not depend on the payer either
		if total := c.countPosted(ctx, tx, totals, p, entry); total != nil && !refused.add(total) {
			return nil, total
		}
		return nil, refused
	}
	if err != nil {
		return nil, err
	}
	if err := c.countPosted(ctx, tx, totals, p, entry); err != nil {
		return nil, err
	}
	if !p.transfer.Instant && !try {
		if err := c.startsWaiting(ctx, tx, p, evt); err != nil {
			return nil, err
		}
	}
	return evt, nil
}

// check refuses a transfer that cannot be posted, whatever the balances are.
func (p *posting) check(cmd Command) error {
	if v, ok := cmd.(Validator); ok {
		if err := v.Validate(); err != nil {
			return &ledgerAskError{err}
		}
	}
	if err := p.problem(); err != nil {
		return &ledgerAskError{err}
	}
	return nil
}

// firstEvent is the event of a new transfer, and what it changes.
func (c *Client) firstEvent(p *posting, minimum *int64, now time.Time, meta Metadata) (entry ledgerEntry, changes []ledgerChange, err error) {
	at, recorded := stepDates(p.at, now)
	event, step := p.ledger.Pending, TransferPending
	if p.transfer.Instant {
		event, step = p.ledger.Settle.Event, TransferSettled
	}
	payload, err := c.ledgerEvent(event, p.content, at, at)
	if err != nil {
		return entry, nil, err
	}
	name, schemaVersion, err := c.eventNameOf(payload)
	if err != nil {
		return entry, nil, err
	}
	evt := &Event{
		Service: c.reg.Service, Namespace: p.namespace, AggregateType: p.ledger.Name, AggregateID: p.id, Version: 1,
		Type: name, SchemaVersion: schemaVersion, At: recorded, Meta: meta, Data: payload, Command: p.transfer.Command,
	}
	payer, receiver := stepCounters(step, true, p.amount)
	entry = ledgerEntry{evt: evt, transfer: p.transfer.Name, step: string(step), unit: p.unit, at: at, countsFrom: at, replaces: p.replaces}
	return entry, []ledgerChange{{account: p.from, by: payer, minimum: minimum}, {account: p.to, by: receiver}}, nil
}

// ledgerEvent makes the generated event of a step from its content, or refuses it if
// the event of this build cannot say all of that. A program may hand a build the
// command of a newer one. A field lost here would be lost for good, and the same command
// again would be another transfer.
func (c *Client) ledgerEvent(event string, content map[string]json.RawMessage, at, countsFrom time.Time) (any, error) {
	def := c.reg.eventDef(event)
	if def == nil {
		return nil, &UnknownEventError{Type: event}
	}
	content = maps.Clone(content)
	if err := writeFields(content, map[string]any{"at": at, "counts_from": countsFrom}); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(content)
	if err != nil {
		return nil, err
	}
	payload := def.New()
	err = json.Unmarshal(raw, payload)
	var again []byte
	if err == nil {
		again, err = json.Marshal(payload)
	}
	if err == nil {
		err = sameJSON(raw, again)
	}
	if err != nil {
		return nil, fmt.Errorf("the event %s of this build cannot say what was asked: %w", event, err)
	}
	return payload, nil
}

// decodeExact reads JSON with the digits of its numbers, of which a float would lose some.
func decodeExact(raw []byte) (content map[string]any, err error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	err = d.Decode(&content)
	return content, err
}

// differsFrom lists what the caller asks for that the transfer's first event does
// not say. A date that Loom filled in is not what a caller asked for (sameDate).
func (p *posting) differsFrom(first *Event) ([]string, error) {
	was, err := decodeExact(first.raw)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(p.content)
	if err != nil {
		return nil, err
	}
	asked, err := decodeExact(raw)
	if err != nil {
		return nil, err
	}
	text, _ := was["at"].(string)
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return nil, fmt.Errorf("the date of its first step: %w", err)
	}
	var out []string
	if !sameDate(p.at, at, first.At) {
		out = append(out, "at")
	}
	delete(was, "at")
	delete(was, "counts_from")
	return append(out, fieldsThatDiffer(was, asked)...), nil
}

// fieldsThatDiffer lists the fields that say something else than they did. Each kind
// of field that a transfer may have has one way to be written (ledgerContent), a date
// too, so the same JSON value is the same content. Null and a field that is not there are
// the same: neither is set.
func fieldsThatDiffer(was, asked map[string]any) (out []string) {
	fields := maps.Clone(was)
	maps.Copy(fields, asked)
	for _, field := range slices.Sorted(maps.Keys(fields)) {
		if !reflect.DeepEqual(was[field], asked[field]) {
			out = append(out, field)
		}
	}
	return out
}
