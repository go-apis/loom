package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// The log is what all else is compared with, and is written again from. So what is read of it has to be what Loom wrote. A step
// is sound only if Loom would write the same for it: it is read, written again by the code that posts and goes on with a
// transfer (posting.own, goOn), and the two are compared as JSON values, where a field that is missing is not one that is
// null. Its columns, what the steps of one transfer say together and their order in the log are checked too, and that a transfer which
// is replaced was over before.
//
// Every form in which a transfer was declared is in the store (transferForm), and a step has to fit one of them as a whole. One that lacks a
// declared field is sound only if a form lacks it too, as that of a build from before the field was declared does.

// stepFields are the fields that Loom itself writes. No declared field has the name of one.
var stepFields = []string{"transfer", "from", "from_id", "to", "to_id", "unit", "amount", "at", "counts_from", "replaces",
	"reason", "return_id", "returned", "left"}

// ofStep are those in which a later step need not say what the first one does.
var ofStep = []string{"at", "counts_from", "reason", "return_id", "returned", "left"}

// stepReader reads the steps of a ledger by transfer and version, and keeps what it needs of the transfer that it is in: the
// first step, the last one, and the ids of its returns in this page.
type stepReader struct {
	c *Client
	l *declaredLedger

	id uuid.UUID
	// version and seq are those of the last step.
	version int
	seq     int64
	was     transferSoFar
	returns map[uuid.UUID]bool
	// asked is set once the store was asked which step is the first with the return_id of one before it (repeats, 0 for
	// none). That is for a transfer which goes on after a page: it may have any number of returns, so their ids are not kept.
	asked   bool
	repeats int
	// sound is false once a step of the transfer is not. Those after it are then checked by themselves.
	sound bool
	// told is set once the first step was named beside a later one that says something else.
	told bool
	// over is where in the log each transfer was over that a step of this page replaces (readReplaced).
	over map[uuid.UUID]int64
}

// stepFault is why a step is not sound: what it has, or what it lacks.
type stepFault struct {
	stepKey
	seq       int64
	has, want string
}

// next reads the next step. With an error it says nothing that can be used. The faults name each step that is not
// sound: of two that say different things nobody knows which one was changed.
func (r *stepReader) next(evt *Event) (step TransferState, said transferStep, faults []stepFault, err error) {
	if evt.AggregateID != r.id || r.version == 0 {
		*r = stepReader{c: r.c, l: r.l, over: r.over, id: evt.AggregateID, sound: true}
	}
	fault := func(evt *Event, has, want string) {
		faults = append(faults, stepFault{stepKey{evt.AggregateID, evt.Version}, evt.GlobalSeq, has, want})
	}
	if evt.Version > 1 && evt.Version != r.version+1 {
		fault(evt, "", fmt.Sprintf("a step %d before it", evt.Version-1))
		r.sound = false
	}
	before, follows := r.seq, evt.Version > 1 && evt.Version == r.version+1
	r.version, r.seq = evt.Version, evt.GlobalSeq
	var differs []string
	if err = r.columns(evt); err == nil && follows && evt.GlobalSeq <= before {
		err = fmt.Errorf("a %s at %d in the log, and step %d before it is at %d", evt.Type, evt.GlobalSeq, evt.Version-1, before)
	}
	if err == nil {
		if r.sound && evt.Version > 1 {
			step, said, differs, err = r.later(evt)
		} else {
			step, said, err = r.content(evt)
		}
	}
	if err == nil && said.Replaces != uuid.Nil {
		if at, over := r.over[said.Replaces]; !over || at >= evt.GlobalSeq {
			err = fmt.Errorf("a %s that replaces transfer %s, which had not failed or come back in full before it", evt.Type, said.Replaces)
		}
	}
	if err != nil {
		fault(evt, err.Error(), "")
		if len(differs) > 0 && !r.told {
			fault(r.was.steps[0].evt, fmt.Sprintf("it and step %d do not say the same: %s", evt.Version, strings.Join(differs, ", ")), "")
			r.told = true
		}
		r.sound = false
		return step, said, faults, err
	}
	if r.sound {
		r.keep(step, said)
	}
	return step, said, faults, nil
}

// page is called before the steps of a page, with what of the log can be read. The first one may go on with the transfer that the last page ended in.
func (r *stepReader) page(ctx context.Context, q querier, l ledgerOf, log string, events []*Event) error {
	if err := r.readReplaced(ctx, q, l, log, events); err != nil {
		return fmt.Errorf("the transfers that are replaced: %w", err)
	}
	if err := r.readReturns(ctx, q, l, events[0]); err != nil {
		return fmt.Errorf("the returns of transfer %s: %w", events[0].AggregateID, err)
	}
	return nil
}

// readReplaced looks up the transfers that the steps of a page replace, as refuseReplaces does when one is posted. A transfer that has failed or come
// back in full has no step after that, so its last one says whether it was over, and where in the log.
func (r *stepReader) readReplaced(ctx context.Context, q querier, l ledgerOf, log string, events []*Event) error {
	r.over = map[uuid.UUID]int64{}
	args := sqlArgs{r.c.reg.Service, l.namespace, l.name}
	asked := map[uuid.UUID]bool{}
	var in []string
	for _, evt := range events {
		var said struct {
			Replaces uuid.UUID `json:"replaces"`
		}
		if json.Unmarshal(evt.raw, &said) == nil && said.Replaces != uuid.Nil && !asked[said.Replaces] { // next says what is wrong with any other
			asked[said.Replaces] = true
			in = append(in, args.add(said.Replaces))
		}
	}
	if len(in) == 0 {
		return nil
	}
	lasts, err := r.c.queryEvents(ctx, q, `SELECT `+eventColumns+` FROM `+log+` WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id IN (`+strings.Join(in, ",")+`)
		AND version=(SELECT MAX(o.version) FROM loom_events o WHERE o.service=$1 AND o.namespace=$2 AND o.aggregate_type=$3 AND o.aggregate_id=loom_events.aggregate_id)`, args...)
	if err != nil {
		return err
	}
	for _, evt := range lasts {
		var said transferStep
		step := stepTypes(l.name)[evt.Type]
		if json.Unmarshal(evt.raw, &said) == nil && (step == TransferFailed || step == TransferReturned && said.Left == 0) {
			r.over[evt.AggregateID] = evt.GlobalSeq
		}
	}
	return nil
}

func (r *stepReader) readReturns(ctx context.Context, q querier, l ledgerOf, first *Event) error {
	if first.AggregateID != r.id || !r.sound || r.asked || len(r.returns) == 0 {
		return nil
	}
	id := `data->>'return_id'`
	if r.c.pool == nil {
		id = `CASE WHEN json_valid(data) THEN json_extract(data, '$.return_id') END`
	}
	r.asked, r.returns = true, nil
	return q.QueryRow(ctx, `SELECT COALESCE(MIN(version), 0) FROM (
			SELECT version, ROW_NUMBER() OVER (PARTITION BY return_id ORDER BY version) AS n FROM (
				SELECT version, `+id+` AS return_id FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND type=$5) AS e
			WHERE return_id IS NOT NULL) AS r
		WHERE n>1`, r.c.reg.Service, l.namespace, l.name, r.id, l.name+"Returned").Scan(&r.repeats)
}

func (r *stepReader) keep(step TransferState, said transferStep) {
	r.was.state = step
	if step == TransferReturned {
		if r.returns == nil {
			r.returns = map[uuid.UUID]bool{}
		}
		if !r.asked {
			r.returns[said.ReturnID] = true
		}
		if r.was.returned += said.Amount; r.was.left0() > 0 {
			r.was.state = TransferSettled
		}
	}
	r.was.steps = append(r.was.steps[:min(len(r.was.steps), 1)], said)
}

// left0 is what may still come back, whatever the state says.
func (was *transferSoFar) left0() int64 { return was.steps[0].Amount - was.returned }

// columns checks what the row of a step says besides its content. That it is of this service and ledger is how it was found.
func (r *stepReader) columns(evt *Event) error {
	switch {
	case evt.Namespace == "":
		return errNoNamespace
	case evt.AggregateID == uuid.Nil:
		return errNoTransferID
	case evt.Version < 1:
		return fmt.Errorf("version %d, and the first is 1", evt.Version)
	case evt.GlobalSeq < 1: // all that reads the log in its order begins after 0, as rebuildAccountTotal does
		return fmt.Errorf("a place in the log of %d, and the log begins at 1", evt.GlobalSeq)
	case evt.SchemaVersion != 1: // Ledger.Events
		return fmt.Errorf("schema version %d, and every step has 1", evt.SchemaVersion)
	}
	return nil
}

func (r *stepReader) step(evt *Event) (step TransferState, said transferStep, has map[string]any, err error) {
	step, ok := stepTypes(r.l.def.Name)[evt.Type]
	if !ok {
		return "", said, nil, fmt.Errorf("a %s, which is no step of ledger %s", evt.Type, r.l.def.Name)
	}
	if has, err = stepContent(evt.raw); err == nil {
		err = json.Unmarshal(evt.raw, &said)
	}
	if err != nil {
		return "", said, nil, fmt.Errorf("a %s that cannot be read: %w", evt.Type, err)
	}
	said.evt = evt
	return step, said, has, nil
}

// stepContent reads the content of a step with the digits of its numbers.
func stepContent(raw []byte) (map[string]any, error) {
	switch {
	case !json.Valid(raw):
		return nil, errors.New("it is no JSON")
	case !saysText(raw):
		return nil, errNotText
	}
	has, err := decodeExact(raw)
	if err != nil {
		return nil, err
	}
	// of two fields with one name a reader takes the last, and SQLite keeps both
	d, n := json.NewDecoder(bytes.NewReader(raw)), 0
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	for ; d.More(); n++ {
		var value json.RawMessage
		if _, err := d.Token(); err != nil {
			return nil, err
		}
		if err := d.Decode(&value); err != nil {
			return nil, err
		}
	}
	if n != len(has) {
		return nil, errors.New("it has a field twice")
	}
	return has, nil
}

// later reads a step after a sound one. All that it says follows from the steps before it, but for its date, its reason, its
// ReturnID and what came back. differs is what it says otherwise than the first one, though no step changes it.
func (r *stepReader) later(evt *Event) (step TransferState, said transferStep, differs []string, err error) {
	step, said, has, err := r.step(evt)
	if err != nil {
		return "", said, nil, err
	}
	from := TransferPending
	if step == TransferReturned {
		from = TransferSettled
	}
	first := &r.was.steps[0]
	switch {
	case step == TransferPending || r.was.state != from:
		return "", said, []string{"type"}, fmt.Errorf("a %s of a transfer that was %s", evt.Type, r.was.state)
	case step == TransferReturned && said.ReturnID == uuid.Nil:
		return "", said, nil, fmt.Errorf("a %s without a return_id", evt.Type)
	case step == TransferReturned && (r.returns[said.ReturnID] || r.asked && evt.Version == r.repeats):
		return "", said, nil, fmt.Errorf("a %s with the return_id of one before it", evt.Type)
	case step == TransferReturned && (said.Amount <= 0 || said.Amount > r.was.left0()):
		return "", said, nil, fmt.Errorf("a %s of %d, and %d may come back", evt.Type, said.Amount, r.was.left0())
	}
	again := said
	again.At = keptDate(said.At)
	if step != TransferReturned {
		again.Amount = first.Amount
	}
	raw, err := goOn(first.evt.raw, r.was.goesOn(step, &again))
	if err != nil {
		return "", said, nil, err
	}
	wrong, fields, err := unlike(has, raw)
	if err != nil || len(wrong) == 0 {
		return step, said, nil, err
	}
	for _, field := range fields {
		if !slices.Contains(ofStep, field) && (field != "amount" || step != TransferReturned) {
			differs = append(differs, field)
		}
	}
	return "", said, differs, fmt.Errorf("a %s that does not follow from the steps before it: %s", evt.Type, strings.Join(wrong, ", "))
}

// content reads a step by itself: the first one of a transfer, or one after a step that is not sound.
func (r *stepReader) content(evt *Event) (step TransferState, said transferStep, err error) {
	step, said, has, err := r.step(evt)
	if err != nil {
		return "", said, err
	}
	first := evt.Version == 1
	if posts := step == TransferPending || step == TransferSettled; first && !posts || !first && step == TransferPending {
		return "", said, fmt.Errorf("a %s as step %d, which it cannot be", evt.Type, evt.Version)
	}
	p, err := r.posted(&said)
	if err != nil {
		return "", said, fmt.Errorf("a %s that cannot be posted: %w", evt.Type, err)
	}
	again := said
	again.At = keptDate(said.At)
	more := map[string]any{"at": again.At, "counts_from": again.At}
	if !first {
		if step == TransferReturned && (said.ReturnID == uuid.Nil || said.Returned < said.Amount || said.Left < 0) {
			return "", said, fmt.Errorf("a %s of %d that says it is of a return %s, returned %d and left %d", evt.Type, said.Amount, said.ReturnID, said.Returned, said.Left)
		}
		// the steps before it, as this one has them
		was := transferSoFar{returned: said.Returned - said.Amount, steps: []transferStep{{Amount: said.Returned + said.Left, CountsFrom: keptDate(said.CountsFrom)}}}
		more = was.goesOn(step, &again)
	}
	content, err := r.declaredFields(step, &said, has)
	if err == nil {
		err = errors.Join(writeFields(content, p.own()), writeFields(content, more))
	}
	if err != nil {
		return "", said, fmt.Errorf("a %s that cannot be read: %w", evt.Type, err)
	}
	raw, err := json.Marshal(content)
	if err != nil {
		return "", said, err
	}
	wrong, _, err := unlike(has, raw)
	if err == nil && len(wrong) > 0 {
		err = fmt.Errorf("a %s that Loom does not write: %s", evt.Type, strings.Join(wrong, ", "))
	}
	return step, said, err
}

// keptDate is a date as Loom writes it into a step (exactly, givenDate).
func keptDate(at time.Time) time.Time { return at.UTC().Truncate(time.Microsecond) }

// posted is the transfer that a step says, by the rules for a new one and by what the store declares.
func (r *stepReader) posted(said *transferStep) (*posting, error) {
	l := &r.l.def
	p := &posting{ledger: l, transfer: &LedgerTransferDef{Name: said.Transfer, From: said.From, To: said.To}, amount: said.Amount, unit: said.Unit, replaces: said.Replaces,
		from: LedgerAccount{Ledger: l.Name, Name: said.From, ID: said.FromID}, to: LedgerAccount{Ledger: l.Name, Name: said.To, ID: said.ToID}}
	switch {
	case said.Transfer == "" || said.Transfer != strings.TrimSpace(said.Transfer):
		return nil, fmt.Errorf("%q is the name of no transfer", said.Transfer)
	case !l.UnitPerTransfer && said.Unit != l.Unit:
		return nil, fmt.Errorf("the unit %q, and the ledger counts in %s", said.Unit, l.Unit)
	case said.Replaces != uuid.Nil && said.Replaces == said.evt.AggregateID:
		return nil, errors.New("it replaces itself")
	}
	if len(l.Accounts) > 0 { // or else that was said already
		for _, a := range []LedgerAccount{p.from, p.to} {
			switch d := r.l.account(a.Name); {
			case d == nil:
				return nil, fmt.Errorf("the ledger has no account %q", a.Name)
			case !d.HasID && a.ID != uuid.Nil:
				return nil, fmt.Errorf("account %s has no id, and this one is %s", a.Name, a.ID)
			}
		}
	}
	return p, p.problem()
}

// declaredFields writes the declared fields of the step again, by a form in which its transfer was declared. Which one that was is
// not kept, so any does, if all of the step is as it says.
func (r *stepReader) declaredFields(step TransferState, said *transferStep, has map[string]any) (map[string]json.RawMessage, error) {
	err := fmt.Errorf("transfer %s, which the store does not declare", said.Transfer)
	version := said.evt.Version
	for _, f := range r.l.forms[said.Transfer] {
		// an instant transfer has settled with its first step, and any other one with its second
		instant := step == TransferSettled && version == 1 || step == TransferReturned && version == 2
		waits := step == TransferPending || (step == TransferSettled || step == TransferFailed) && version == 2 || step == TransferReturned && version > 2
		switch {
		case f.From != said.From || f.To != said.To:
			err = fmt.Errorf("a %s goes from %s to %s", said.Transfer, f.From, f.To)
			continue
		case f.Instant && !instant && (step != TransferReturned || version < 2):
			err = fmt.Errorf("a %s settles as it is posted, and this is step %d", said.Transfer, version)
			continue
		case !f.Instant && !waits:
			err = fmt.Errorf("a %s is pending first, and this is step %d", said.Transfer, version)
			continue
		}
		var content map[string]json.RawMessage
		if content, err = f.posts(has); err != nil {
			continue
		}
		again := map[string]any{}
		for name, value := range has {
			if !slices.Contains(stepFields, name) {
				again[name] = value
			}
		}
		raw, bad := json.Marshal(content)
		if bad != nil {
			return nil, bad
		}
		differs, _, bad := unlike(again, raw)
		if bad != nil {
			return nil, bad
		}
		if len(differs) == 0 {
			return content, nil
		}
		err = errors.New(strings.Join(differs, ", "))
	}
	return nil, err
}

// unlike compares the content of a step with what Loom writes for it, and says what is wrong with which fields.
func unlike(has map[string]any, again []byte) (wrong, fields []string, err error) {
	want, err := decodeExact(again)
	if err != nil {
		return nil, nil, err
	}
	all := map[string]bool{}
	for name := range has {
		all[name] = true
	}
	for name := range want {
		all[name] = true
	}
	for _, name := range sortedKeys(all, strings.Compare) {
		is, there := has[name]
		right, wanted := want[name]
		switch {
		case !there:
			wrong = append(wrong, name+" is missing")
		case !wanted:
			wrong = append(wrong, name+" is no field of it, or has a value that none has")
		case reflect.DeepEqual(is, right):
			continue
		case is == nil:
			wrong = append(wrong, name+" is null")
		default:
			wrong = append(wrong, name+" is not what it should be")
		}
		fields = append(fields, name)
	}
	return wrong, fields, nil
}
