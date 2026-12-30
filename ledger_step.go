package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// TransferState is how far a transfer has come.
type TransferState string

const (
	// TransferPending is a transfer that was posted and waits.
	TransferPending TransferState = "pending"
	// TransferSettled is one that arrived, also when a part of it came back since.
	TransferSettled TransferState = "settled"
	// TransferFailed is one that failed while it was pending.
	TransferFailed TransferState = "failed"
	// TransferReturned is one that settled and came back, all of it.
	TransferReturned TransferState = "returned"
)

// TransferStateError refuses a step that a transfer cannot take from where it is, such as
// to settle one that failed, and a return of more than is left. Nothing of its unit of
// work is kept. The same step again is no error, and does nothing.
type TransferStateError struct {
	Ledger     string
	TransferID uuid.UUID
	// State is where the transfer is, empty if the ledger has none with this id.
	State TransferState
	// Asked is what it was to become: settled, failed, returned, or replaced for one
	// that a new transfer names in Replaces.
	Asked string
	// Amount is what a return asked for, and Left what may still come back.
	Amount, Left int64
}

func (e *TransferStateError) Error() string {
	switch {
	case e.State == "":
		return fmt.Sprintf("ledger %s has no transfer %s that could be %s", e.Ledger, e.TransferID, e.Asked)
	case e.State == TransferSettled && e.Asked == string(TransferReturned):
		return fmt.Sprintf("transfer %s of ledger %s has %d left that can come back: %d is too much, both in smallest parts", e.TransferID, e.Ledger, e.Left, e.Amount)
	}
	return fmt.Sprintf("transfer %s of ledger %s is %s, so it cannot be %s", e.TransferID, e.Ledger, e.State, e.Asked)
}

// TransferReplacedError refuses a new transfer that Replaces one which has a live replacement already: one that
// is pending, or that settled and has not come back in full. Both could then be paid. Nothing of its unit of work is kept.
// Once the first replacement failed or came back in full, a new one is taken. The first replacement again is no error,
// and does nothing.
type TransferReplacedError struct {
	Ledger string
	// TransferID is the transfer that both name in Replaces, and ReplacedBy its live replacement.
	TransferID, ReplacedBy uuid.UUID
}

func (e *TransferReplacedError) Error() string {
	return fmt.Sprintf("transfer %s of ledger %s is replaced by transfer %s already, which has not failed or come back in full", e.TransferID, e.Ledger, e.ReplacedBy)
}

// laterStep is a step of a transfer that was posted, as its command asks for it. The
// fields have the names that the generated commands have in JSON.
type laterStep struct {
	Namespace  string    `json:"namespace"`
	TransferID uuid.UUID `json:"transfer_id"`
	Reason     string    `json:"reason"`
	ReturnID   uuid.UUID `json:"return_id"`
	Amount     int64     `json:"amount"`
	At         time.Time `json:"at"`

	ledger *LedgerDef
	def    LedgerStepDef
	to     TransferState // settled, failed, or returned for a part as well
	// at is nil if the caller gave no date (posting.at)
	at *time.Time
	// ifPending is a step that is not reported by anybody: it does nothing if the transfer
	// is not pending any more
	ifPending bool
}

// readLaterStep takes the step out of its generated command. One that cannot be written
// down is refused here, as a new transfer is (readPosting).
func readLaterStep(l *LedgerDef, cmd Command) (*laterStep, error) {
	s := &laterStep{ledger: l}
	if t, ok := cmd.(*transferTimeout); ok {
		s.Namespace, s.TransferID, s.Reason = t.Namespace, t.TransferID, ReasonTimedOut
		s.def, s.to, s.ifPending = l.Fail, TransferFailed, true
		return s, nil
	}
	switch name := cmd.LoomCommand(); name {
	case l.Settle.Command:
		s.def, s.to = l.Settle, TransferSettled
	case l.Fail.Command:
		s.def, s.to = l.Fail, TransferFailed
	case l.Return.Command:
		s.def, s.to = l.Return, TransferReturned
	default:
		return nil, fmt.Errorf("ledger %s has no command %s", l.Name, name)
	}
	content, err := ledgerContent(cmd)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(content)
	if err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(s); err != nil {
		return nil, err
	}
	s.at = givenDate(s.At)
	switch {
	case s.Namespace == "":
		return nil, errNoNamespace
	case s.TransferID == uuid.Nil:
		return nil, errNoTransferID
	case s.to == TransferReturned && s.ReturnID == uuid.Nil:
		return nil, errors.New("return_id is missing: it tells this return from another, and from the same one again")
	}
	return s, nil
}

// refusal is the error for a transfer that cannot take the step from where it is.
func (s *laterStep) refusal(was *transferSoFar) error {
	err := &TransferStateError{Ledger: s.ledger.Name, TransferID: s.TransferID, State: was.state, Asked: string(s.to)}
	if s.to == TransferReturned {
		err.Amount, err.Left = s.Amount, was.left()
	}
	return err
}

// before finds the step in the transfer if it was taken already, nil if not. A transfer
// settles or fails once, and each return has its id. An instant transfer has settled
// in its first step, which nobody asked for by itself.
func (s *laterStep) before(was *transferSoFar) *transferStep {
	for i := range was.steps {
		step := &was.steps[i]
		if step.evt.Type == s.def.Event && step.evt.Version > 1 && step.ReturnID == s.ReturnID {
			return step
		}
	}
	return nil
}

// differsFrom lists what the caller reports otherwise than the step that was taken.
func (s *laterStep) differsFrom(step *transferStep) (out []string) {
	if s.to == TransferReturned && s.Amount != step.Amount {
		out = append(out, "amount")
	}
	if !sameDate(s.at, step.At, step.evt.At) {
		out = append(out, "at")
	}
	if s.Reason != step.Reason {
		out = append(out, "reason")
	}
	return out
}

// transferStep is a step of a transfer as the log has it.
type transferStep struct {
	Transfer   string    `json:"transfer"`
	From       string    `json:"from"`
	FromID     uuid.UUID `json:"from_id"`
	To         string    `json:"to"`
	ToID       uuid.UUID `json:"to_id"`
	Unit       string    `json:"unit"`
	Amount     int64     `json:"amount"`
	At         time.Time `json:"at"`
	CountsFrom time.Time `json:"counts_from"`
	Reason     string    `json:"reason"`
	ReturnID   uuid.UUID `json:"return_id"`
	Replaces   uuid.UUID `json:"replaces"`
	Returned   int64     `json:"returned"`
	Left       int64     `json:"left"`

	evt *Event
}

// transferSoFar is a transfer as its steps say it, in the order in which they were
// recorded. It has none if there is no such transfer.
type transferSoFar struct {
	state    TransferState
	returned int64
	steps    []transferStep
}

// left is what of a settled transfer may still come back.
func (was *transferSoFar) left() int64 {
	if was.state != TransferSettled {
		return 0
	}
	return was.steps[0].Amount - was.returned
}

// goesOn is what a later step says otherwise than the first one, or besides it, by its amount, date, reason and
// ReturnID. It sets the date from which the step counts. takeStep writes a step with it, and verify writes it again.
func (was *transferSoFar) goesOn(to TransferState, s *transferStep) map[string]any {
	first, last := &was.steps[0], &was.steps[len(was.steps)-1]
	s.CountsFrom = s.At
	if last.CountsFrom.After(s.At) {
		s.CountsFrom = last.CountsFrom
	}
	more := map[string]any{"amount": s.Amount, "at": s.At, "counts_from": s.CountsFrom}
	switch to {
	case TransferFailed:
		more["reason"] = s.Reason
	case TransferReturned:
		more["reason"], more["return_id"] = s.Reason, s.ReturnID
		more["returned"], more["left"] = was.returned+s.Amount, first.Amount-was.returned-s.Amount
	}
	return more
}

// goOn is the content of a later step: all that the first one says, and more. A field of the transfer that this
// build does not have stays.
func goOn(first json.RawMessage, more map[string]any) (json.RawMessage, error) {
	content := map[string]json.RawMessage{}
	if err := json.Unmarshal(first, &content); err != nil {
		return nil, err
	}
	if err := writeFields(content, more); err != nil {
		return nil, err
	}
	return json.Marshal(content)
}

// readTransfer reads a transfer from the log. Its state is worked out from the steps
// and kept nowhere else. For a decision, the caller holds the log lock.
func (c *Client) readTransfer(ctx context.Context, q querier, l *LedgerDef, namespace string, id uuid.UUID) (*transferSoFar, error) {
	events, err := c.queryEvents(ctx, q, `
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, `+eventPayloadSQL+`
		FROM loom_events
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
		ORDER BY version`, c.reg.Service, namespace, l.Name, id)
	if err != nil {
		return nil, err
	}
	return l.soFar(id, events)
}

// soFar is the transfer that these events are.
func (l *LedgerDef) soFar(id uuid.UUID, events []*Event) (*transferSoFar, error) {
	was := &transferSoFar{steps: make([]transferStep, len(events))}
	for i, evt := range events {
		step := &was.steps[i]
		if err := json.Unmarshal(evt.raw, step); err != nil {
			return nil, fmt.Errorf("step %d of transfer %s: %w", evt.Version, id, err)
		}
		step.evt = evt
		switch evt.Type {
		case l.Pending:
			was.state = TransferPending
		case l.Settle.Event:
			was.state = TransferSettled
		case l.Fail.Event:
			was.state = TransferFailed
		case l.Return.Event:
			if was.returned += step.Amount; was.returned == was.steps[0].Amount {
				was.state = TransferReturned
			}
		default:
			return nil, fmt.Errorf("step %d of transfer %s is a %s, which this build does not know", evt.Version, id, evt.Type)
		}
	}
	return was, nil
}

// takeStep records that a transfer settled, failed or came back: its event, an entry
// for each account and their balances, in the order that postTransfer has. The answer is
// nil if the same step was taken already.
//
// What it does follows from the transfer as the log has it, and not from what this
// build declares of it, which may have changed since.
func (c *Client) takeStep(ctx context.Context, tx Tx, s *laterStep, cmd Command, meta Metadata) (*Event, error) {
	l := s.ledger
	totals, err := c.lockLedger(ctx, tx, l)
	if err != nil {
		return nil, err
	}
	was, err := c.readTransfer(ctx, tx, l, s.Namespace, s.TransferID)
	if err != nil {
		return nil, err
	}
	if err := stalePlan(ctx, cmd, len(was.steps)); err != nil {
		return nil, err
	}
	amount, takes, err := s.decide(was)
	if err != nil || !takes {
		return nil, err
	}
	entry, changes, err := c.laterEvent(s, was, amount, c.workflowNow(), meta)
	if err != nil {
		return nil, err
	}
	if err := c.appendStep(ctx, tx, entry.evt); err != nil {
		return nil, err
	}
	err = c.writeLedgerStep(ctx, tx, entry, changes)
	if err == nil {
		err = c.countStep(ctx, tx, totals, l, was, s.to, entry, amount)
	}
	if err == nil && was.state == TransferPending {
		err = c.endsWaiting(ctx, tx, l, &was.steps[0])
	}
	if err != nil {
		return nil, err
	}
	return entry.evt, nil
}

// decide is the amount that the step moves, and whether there is anything to do, or why the transfer
// cannot take it.
func (s *laterStep) decide(was *transferSoFar) (amount int64, takes bool, err error) {
	if s.ifPending && was.state != TransferPending {
		return 0, false, nil
	}
	// a repeat gets its first answer, whatever has happened since
	if step := s.before(was); step != nil {
		if differs := s.differsFrom(step); len(differs) > 0 {
			err = &TransferMismatchError{Ledger: s.ledger.Name, TransferID: s.TransferID, Step: s.to, ReturnID: s.ReturnID, Fields: differs}
		}
		return 0, false, err
	}
	from := TransferPending
	if s.to == TransferReturned {
		from = TransferSettled
	}
	switch {
	case was.state != from:
		return 0, false, s.refusal(was)
	case s.to != TransferReturned:
		return was.steps[0].Amount, true, nil
	case s.Amount <= 0:
		return 0, false, &ledgerAskError{fmt.Errorf("what comes back is above zero, not %d", s.Amount)}
	case s.Amount > was.left():
		return 0, false, s.refusal(was)
	}
	return s.Amount, true, nil
}

// laterEvent is the event of a step that moves this amount, and what it changes. A
// field of the transfer that this build does not have is written all the same (goOn), so any
// build can record what has happened, and nothing of the transfer is lost. Its policies
// get the event as this build knows it.
func (c *Client) laterEvent(s *laterStep, was *transferSoFar, amount int64, now time.Time, meta Metadata) (entry ledgerEntry, changes []ledgerChange, err error) {
	l, first, last := s.ledger, &was.steps[0], &was.steps[len(was.steps)-1]
	at, recorded := stepDates(s.at, now)
	step := transferStep{Amount: amount, At: at, Reason: s.Reason, ReturnID: s.ReturnID}
	raw, err := goOn(first.evt.raw, was.goesOn(s.to, &step))
	if err != nil {
		return entry, nil, err
	}
	def := c.reg.eventDef(s.def.Event)
	if def == nil {
		return entry, nil, &UnknownEventError{Type: s.def.Event}
	}
	payload := def.New()
	if err := json.Unmarshal(raw, payload); err != nil {
		return entry, nil, fmt.Errorf("the event %s of this build cannot say what the transfer says: %w", s.def.Event, err)
	}
	evt := &Event{
		Service: c.reg.Service, Namespace: s.Namespace, AggregateType: l.Name, AggregateID: s.TransferID, Version: last.evt.Version + 1,
		At: recorded, Meta: meta, Command: s.def.Command, Data: payload, raw: raw,
	}
	if evt.Type, evt.SchemaVersion, err = c.eventNameOf(payload); err != nil {
		return entry, nil, err
	}
	payer, receiver := stepCounters(s.to, false, amount)
	entry = ledgerEntry{evt: evt, transfer: first.Transfer, step: string(s.to), unit: first.Unit, at: at, countsFrom: step.CountsFrom, replaces: first.Replaces, reported: true}
	return entry, []ledgerChange{
		{account: LedgerAccount{Ledger: l.Name, Name: first.From, ID: first.FromID}, by: payer},
		{account: LedgerAccount{Ledger: l.Name, Name: first.To, ID: first.ToID}, by: receiver},
	}, nil
}

// stepCounters is what a step adds to the two accounts of its transfer: the table of section 1 of
// the spec. first is the step that posts it. One that settles in that step is instant.
func stepCounters(step TransferState, first bool, amount int64) (payer, receiver ledgerCounters) {
	switch {
	case step == TransferPending:
		payer = ledgerCounters{Available: -amount, Balance: -amount, PendingOut: amount, MovedOut: amount}
		receiver = ledgerCounters{Balance: amount, PendingIn: amount, MovedIn: amount}
	case step == TransferSettled && first:
		payer = ledgerCounters{Available: -amount, Balance: -amount, MovedOut: amount}
		receiver = ledgerCounters{Available: amount, Balance: amount, MovedIn: amount}
	case step == TransferSettled:
		payer = ledgerCounters{PendingOut: -amount}
		receiver = ledgerCounters{Available: amount, PendingIn: -amount}
	case step == TransferFailed:
		payer = ledgerCounters{Available: amount, Balance: amount, PendingOut: -amount, MovedOut: -amount}
		receiver = ledgerCounters{Balance: -amount, PendingIn: -amount, MovedIn: -amount}
	case step == TransferReturned:
		payer = ledgerCounters{Available: amount, Balance: amount, MovedOut: -amount}
		receiver = ledgerCounters{Available: -amount, Balance: -amount, MovedIn: -amount}
	}
	return payer, receiver
}

// appendStep appends the event of a later step with all that it says, also what this build does not
// know (laterEvent).
func (c *Client) appendStep(ctx context.Context, tx Tx, evt *Event) error {
	payload := evt.Data
	evt.Data, evt.raw = json.RawMessage(evt.raw), nil
	err := c.appendEvents(ctx, tx, []*Event{evt})
	evt.Data = payload
	return err
}

// refuseReplaces refuses a new transfer in place of one that is not over: both could
// then be paid.
func (c *Client) refuseReplaces(ctx context.Context, tx Tx, p *posting) error {
	was, err := c.readTransfer(ctx, tx, p.ledger, p.namespace, p.replaces)
	if err != nil {
		return err
	}
	return p.mayReplace(was)
}

// mayReplace refuses to post the transfer in place of was, unless that is over.
func (p *posting) mayReplace(was *transferSoFar) error {
	if was.state == TransferFailed || was.state == TransferReturned {
		return nil
	}
	return fmt.Errorf("replaces must name a transfer that failed or came back in full: %w",
		&TransferStateError{Ledger: p.ledger.Name, TransferID: p.replaces, State: was.state, Asked: "replaced"})
}

// refuseSecond refuses a new transfer in place of one that has a live replacement: both could then be paid. The
// entries of a transfer say what it replaces and add up to what is left of it, which is nothing once it failed or
// came back in full. The caller holds the log lock, so no other replacement comes between.
func (c *Client) refuseSecond(ctx context.Context, tx Tx, p *posting) error {
	var by uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT transfer_id FROM loom_ledger_entries
		WHERE service=$1 AND namespace=$2 AND ledger=$3 AND replaces=$4
		GROUP BY transfer_id HAVING SUM(moved_out)>0 ORDER BY MIN(global_seq) LIMIT 1`,
		c.reg.Service, p.namespace, p.ledger.Name, p.replaces).Scan(&by)
	if errors.Is(err, ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return &TransferReplacedError{Ledger: p.ledger.Name, TransferID: p.replaces, ReplacedBy: by}
}

// lockLedger takes the log lock, before a command of the ledger reads anything that it
// decides on, and refuses a build that counts in other amounts than the store. The answer is
// the totals that the store has of the ledger, which the build need not know.
func (c *Client) lockLedger(ctx context.Context, tx Tx, l *LedgerDef) (totals []totalRule, err error) {
	if !Planning(ctx) { // see appendEvents
		if err := c.lockLog(ctx, tx); err != nil {
			return nil, err
		}
	}
	kept, err := c.keptLedger(ctx, tx, l)
	if err == nil && !kept.counts(l) {
		err = kept.differs(l)
	}
	if err == nil && kept.totals {
		totals, err = c.keptTotals(ctx, tx, l.Name)
	}
	if err != nil {
		return nil, fmt.Errorf("ledger %s: %w", l.Name, err)
	}
	return totals, nil
}

// givenDate is what the store keeps of a date, so that a repeat compares equal, and nil
// for none.
func givenDate(at time.Time) *time.Time {
	if at.IsZero() {
		return nil
	}
	return new(at.Truncate(time.Microsecond))
}

// stepDates are the date of a step and that of recording it. Only a date that Loom
// filled in is the date of recording: that is how sameDate tells it from one that was
// given.
func stepDates(given *time.Time, now time.Time) (at, recorded time.Time) {
	recorded = now.UTC().Truncate(time.Microsecond)
	if given == nil {
		return recorded, recorded
	}
	if given.Equal(recorded) {
		recorded = recorded.Add(time.Microsecond)
	}
	return *given, recorded
}

// sameDate reports whether a caller who gives this date, or none, asks for what a step
// of that date is, which was recorded then.
func sameDate(given *time.Time, at, recorded time.Time) bool {
	if at.Equal(recorded) {
		return given == nil
	}
	return given != nil && at.Equal(*given)
}
