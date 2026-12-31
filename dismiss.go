package loom

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/panics"
)

// A dismissed dead letter is one that an operator decided nobody will redrive.
// It moves from loom_dead_letters to loom_dismissed_letters, with who, when and
// why. So whatever reads the first (the list, the depth, the redrive ladder,
// OnDeadLetter) is done with it, also in an older release.
//
// A redrive claims its letter for as long as it runs (redriveClaim), and a
// dismissal refuses a claimed one. Both take the row, so one of the two happens.
// What a redrive writes after its claim has lapsed asks for the letter first
// (redriveClaim.has, Client.ownsLetter). A release from before this claims nothing.
//
// No attempt starts a reaction to a dismissed delivery, and one that is running
// makes no further call or dispatch and settles nothing (endDismissed, attempt.fence).

var (
	// ErrNoDeadLetter is an ID that names no dead letter: there never was one,
	// or it was redriven with success.
	ErrNoDeadLetter = errors.New("loom: no dead letter")
	// ErrDeadLetterRedriving refuses a dismissal or a second redrive of a dead
	// letter while a redrive of it runs.
	ErrDeadLetterRedriving = errors.New("loom: a redrive of the dead letter is running; wait for its outcome")
	// ErrDeadLetterDismissed refuses to redrive a dismissed dead letter.
	ErrDeadLetterDismissed = errors.New("loom: the dead letter was dismissed")
	// ErrDismissReason and ErrDismissActor are a dismissal that does not say why,
	// or in whose name (Metadata.Actor, see WithMeta).
	ErrDismissReason = errors.New("loom: a dead letter is dismissed with a reason: say why")
	ErrDismissActor  = errors.New("loom: a dead letter is dismissed by somebody: name the actor")
)

// DismissedDeadLetter is the record of a dismissal. It is kept until Reset
// empties the store: nothing else deletes it, and it does not expire.
//
// The letter is as it was, but for the values of @pii fields: they are sealed
// in the envelope, so that Shred still makes them unreadable, and those that Loom
// recognises in the error are replaced there. The error can still hold one in a form that
// it does not look for. If they could no longer be read the error is withheld. So it is if code of the service
// panicked while Loom read the letter, and then a value that rested unsealed is left out.
type DismissedDeadLetter struct {
	DeadLetter
	DismissedBy string    `json:"dismissed_by"`
	DismissedAt time.Time `json:"dismissed_at"`
	Reason      string    `json:"reason"`
	// Handled says that the delivery came from another service, and was marked
	// as handled: if the bus delivers it again, the process does not run. It does if the
	// letter is one of v0.223.0 that does not say all of its event, or of a retry that could not be read (DismissDeadLetter).
	Handled bool `json:"handled"`
}

// Dismissal is what DismissDeadLetter answers.
type Dismissal struct {
	DismissedDeadLetter
	// AlreadyDismissed says that the letter had been dismissed before. The
	// record is the first one, and nothing was changed.
	AlreadyDismissed bool `json:"already_dismissed"`
	// EffectsInDoubt are the effects of the delivery whose outcome is unknown. So
	// is one that an attempt which is running already just makes: that attempt then
	// gets ErrDeliveryLost, and does not finish the delivery.
	// The dismissal did not settle them: they stay as they were until
	// ResolveEffect, and Note says so.
	EffectsInDoubt []EffectInDoubt `json:"effects_in_doubt"`
	Note           string          `json:"note,omitempty"`
}

// EffectInDoubt names an unsettled effect, as ResolveEffect takes it.
type EffectInDoubt struct {
	Scope string `json:"scope"`
	Key   string `json:"key"`
}

const effectsLeftInDoubt = "The dismissal did not settle the effects in doubt: whether their calls were made is still unknown. Resolve each of them."

// delivery is one event as it was handed to one process.
type delivery struct {
	process, service string
	seq              int64
	replay           bool
	parkedAt         int // the version that its letter says, or 0

	// itself is for an event from the bus whose envelope names this service as its source,
	// though the log does not have it. The log can have an event with the same number,
	// so it has no row: loom_delivery_versions has one name for both. Its receipt, which the
	// log does not ask for, says that it is over, as in v0.223.0.
	itself bool
	// event is which event it is, for one from the bus: see receivedSQL. Empty if that is not known.
	event string
	// parked is for the event of a dead letter or a retry: see receivedSQL.
	parked bool
	// unsure: another event can have the same delivery.event, since this one does not say all that tells them apart
	unsure bool
}

// foreign says whether the bus brought the event of a delivery, and not the service's log.
func (c *Client) foreign(d delivery) bool { return d.itself || d.service != c.reg.Service }

// retryDelivery is the delivery that the key of a retry names, or nil. v0.223.0 takes a timer for a retry by its command type, whatever its
// key is. So only a key as Loom writes it names one. In a statement Client.retryNamed says the same.
func retryDelivery(key string) *delivery {
	process, service, seq, _ := parseEffectScope(strings.TrimPrefix(key, retryTimerType+":"))
	if d := (delivery{process: process, service: service, seq: seq}); key == retryTimerType+":"+d.scope() {
		return &d
	}
	return nil
}

// storedRetryDelivery is retryDelivery for a timer whose record is known too: the key names a delivery only if the retry can be decoded as it is when it
// fires (decodeRetry), so no member comes twice, and it says the process, the service and the number of the key. The one other shape that Loom has written is
// that of v0.223.0 for an event that is no JSON: its type and nothing else. Any other record names none, whatever keeps it from saying the same, and what is
// done with its letter or its timer then ends no delivery.
func storedRetryDelivery(key string, record []byte) *delivery {
	d := retryDelivery(key)
	rec, _, err := decodeRetry(record)
	if d == nil || err != nil {
		return nil
	}
	var says struct { // nil is what is not there, or null
		Process *string `json:"process"`
		Event   struct {
			Service   *string `json:"service"`
			GlobalSeq *int64  `json:"global_seq"`
		} `json:"event"`
	}
	if json.Unmarshal(record, &says) != nil || says.Process == nil || *says.Process != d.process {
		return nil
	}
	if names, _ := memberNames(rec.Event); len(names) == 1 && storedMember(rec.Event, "type") != nil { // as v0.223.0 writes it, letter for letter
		return d
	}
	if service, seq := says.Event.Service, says.Event.GlobalSeq; service == nil || *service != d.service || seq == nil || *seq != d.seq {
		return nil
	}
	return d
}

// letterDelivery finds which delivery a letter parked, and is the one place that says so. In a statement letterKey and letterRetryKey
// say the same. It is nil for a timer's
// command, a projection's event, and an event that an older release parked as "retry",
// without the key. It does not know delivery.itself: see openLetterDelivery.
func (c *Client) letterDelivery(runner, retryKey string, envelope []byte) *delivery {
	if runner == "retry" {
		return retryDelivery(retryKey)
	}
	process, ok := strings.CutPrefix(runner, "process:")
	if !ok {
		return nil
	}
	key, _ := storedLetterKey(envelope).(string)
	version, _ := storedMember(envelope, "delivery_version").(string)
	process, replay := strings.CutSuffix(process, " (replay)")
	d := &delivery{process: process, replay: replay, parkedAt: versionSaidIn(version)}
	if key == "" || d.readKey(key) != nil {
		return nil
	}
	return d
}

// openLetterDelivery is letterDelivery for a letter or a retry that is acted on. It is nil too if its event cannot be
// decoded as a redrive does it, since a letter without a type counts as that of the log's event (askLog).
func (c *Client) openLetterDelivery(ctx context.Context, q querier, runner, retryKey string, envelope []byte) (*delivery, error) {
	d := c.letterDelivery(runner, retryKey, envelope)
	if d == nil || d.replay {
		return d, nil
	}
	evt, err := decodeHead(envelope)
	if err != nil {
		return nil, nil
	}
	return d, c.askLog(ctx, q, d, evt.letter())
}

// eventMembers are all members of an envelope that say which event it has, besides its service and number, which the event shares with
// the one that it is compared with. What else an envelope has (TestEveryMemberTellsTwoEventsApart) can differ between two envelopes of one event, or says nothing of which it is.
type eventMembers struct {
	Type          string `json:"type"`
	Namespace     string `json:"namespace"`
	AggregateType string `json:"aggregate_type"`
	AggregateID   string `json:"aggregate_id"`
	Version       int    `json:"version"`
	At            string `json:"at"`
}

// letterEvent is what tells the event of a letter from another one with the same number.
type letterEvent struct {
	eventMembers
	Unkept string
	Is     string // the id of the event as it came, if the members do not say it (envelopeID, sealedEnvelope)
}

// whole says whether the members are all that they were as the event came. If not, what is left of them can be all that another event says.
func (e letterEvent) whole() bool {
	id, _ := letterEvent{eventMembers: e.eventMembers}.id()
	return e.Is == "" || e.Is == id
}

// askLog sets delivery.itself of a letter or a retry whose envelope names this service. Whether the
// event is one of the log is for the log to say, and not for what this build declares of its type,
// since another build may declare it otherwise. If the event with that number is not the letter's, or
// there is none, the bus brought it. A letter that names no type cannot be compared, and has the number alone.
func (c *Client) askLog(ctx context.Context, q querier, d *delivery, evt letterEvent) error {
	d.event, d.unsure = evt.id()
	if d.parked = true; d.service != c.reg.Service {
		return nil
	}
	var logged eventMembers
	var id uuid.UUID
	var at time.Time
	err := q.QueryRow(ctx, `SELECT type, namespace, aggregate_type, aggregate_id, version, at FROM loom_events WHERE service=$1 AND global_seq=$2`, c.reg.Service, d.seq).
		Scan(&logged.Type, &logged.Namespace, &logged.AggregateType, &id, &logged.Version, &at)
	if errors.Is(err, ErrNoRows) {
		d.itself = true
		return nil
	}
	if err != nil {
		return err
	}
	logged.AggregateID, logged.At = id.String(), at.Format(time.RFC3339Nano)
	d.itself = evt.Type != "" && !(evt.whole() && evt.is(logged, time.Microsecond))
	return nil
}

// is says whether two events with the same service and number are one. Their times are compared to the unit: two envelopes of
// an event from the bus say the same nanosecond, and the log keeps microseconds.
func (m eventMembers) is(o eventMembers, unit time.Duration) bool { return m.to(unit) == o.to(unit) }

// to is how the members are compared: each event has one form, with its time to the unit. An ID of zeros is none, and so is a time that cannot be
// read, or the year 1: a letter has that if its event's time could not be written as JSON (sealedEnvelope).
func (m eventMembers) to(unit time.Duration) eventMembers {
	if m.AggregateID = strings.ToLower(m.AggregateID); m.AggregateID == uuid.Nil.String() {
		m.AggregateID = ""
	}
	if at, err := time.Parse(time.RFC3339Nano, m.At); err != nil || at.IsZero() {
		m.At = ""
	} else {
		m.At = at.UTC().Truncate(unit).Format(time.RFC3339Nano)
	}
	return m
}

// id is what a receipt says of the event: its members. If it has no type, aggregate ID or time, as one that v0.223.0 could not decode or one of a publisher that
// leaves them out, then the others do not tell it from another one for certain, and it is unsure. Its envelope can (envelopeID), and a letter or a retry of this release has that id.
func (e letterEvent) id() (id string, unsure bool) {
	m := e.to(time.Nanosecond) // it is only asked for an event from the bus
	unsure = m.Type == "" || m.AggregateID == "" || m.At == ""
	if e.Is != "" || unsure {
		return e.Is, unsure
	}
	return hashOf(m), false
}

func eventID(evt *Event) (id string, unsure bool) {
	return parkedEvent{Event: *evt, Is: evt.is}.letter().id()
}

// letter is what the envelope says of which event it has.
func (e parkedEvent) letter() letterEvent {
	return letterEvent{eventMembers: eventMembers{Type: e.Type, Namespace: e.Namespace, AggregateType: e.AggregateType, AggregateID: e.AggregateID.String(),
		Version: e.Version, At: e.At.Format(time.RFC3339Nano)}, Unkept: e.Unkept, Is: e.Is}
}

// envelopeID is the id of an event from the bus whose envelope has no aggregate ID or no time that an Event can hold. It says all that the envelope does, as it came, but for the trace.
func envelopeID(env *Envelope) string {
	return hashOf(env.Type, env.Namespace, env.AggregateType, env.AggregateID, env.Version, env.At, env.SchemaVersion, env.Meta, []byte(env.Data))
}

func hashOf(said ...any) string {
	raw, _ := json.Marshal(said) // which are texts and numbers
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:12])
}

// DismissDeadLetter takes a dead letter that nobody will redrive off the list
// for good, and keeps the record (DismissedDeadLetters). It needs a reason, and
// an actor: ctx's Metadata.Actor (WithMeta). The letter leaves DeadLetters, the
// loom.dead_letters.depth gauge, the redrive ladder and OnDeadLetter.
//
// It is refused with ErrDeadLetterRedriving while a redrive of the letter runs,
// and with ErrNoDeadLetter if there is none. Dismissing a letter again answers
// the first record, unchanged.
//
// A delivery from another service is marked as handled, so that a redelivery
// does not run it, but not if the letter is one of v0.223.0 that says no time or no aggregate ID, or one of
// a retry that could not be read: then the bus's next delivery of the event runs, as in v0.223.0 (ADR 0022, known limits). A letter of this release knows such an event by its
// whole envelope, so it is passed by if the bus brings the same envelope. If it cannot be decoded, it can be parked again. One of the service's own that its process has not passed yet
// is marked until it has, so that no later build runs it either. Nothing starts the
// reaction again, but for another letter or a retry of an event from the bus if that, or
// this letter, says no time or no aggregate ID, as a letter of v0.223.0 can (ADR 0022, known limits). An attempt that is running already gets ErrDeliveryLost from its
// next call or dispatch, but not one from the bus if the letter is such a one. An effect in doubt is not settled: the answer names it,
// but not if the letter is of a retry that could not be read, which ends no delivery. Like
// RedriveDeadLetter it is for operators and authorizes nobody. The reason is
// kept as it is given, so name nobody in it.
func (c *Client) DismissDeadLetter(ctx context.Context, id int64, reason string) (*Dismissal, error) {
	ctx, leave, err := c.enter(ctx, "dismiss dead letter")
	if err != nil {
		return nil, err
	}
	defer leave()
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return nil, ErrDismissReason
	}
	actor := strings.TrimSpace(MetaFrom(ctx).Actor)
	if actor == "" {
		return nil, ErrDismissActor
	}
	for {
		letter, _, err := c.letter(ctx, c.db, id, "")
		if err != nil && !errors.Is(err, ErrNoRows) {
			return nil, err
		}
		var kept DeadLetter
		if err == nil {
			// Before the transaction, since it may ask a KMS for the key.
			if kept, err = c.protectLetter(ctx, letter.DeadLetter, c.letterSealed(id, letter.Envelope)); err != nil {
				return nil, errorf("loom: dead letter %d is not dismissed, since its @pii fields cannot be protected: %w", id, err)
			}
		}
		out, again, err := c.dismiss(ctx, id, letter.DeadLetter, kept, actor, reason)
		if err != nil || !again {
			return out, err
		}
	}
}

// openLetter is a letter with what only the store needs to know of it.
type openLetter struct {
	DeadLetter
	retryKey string
}

func (c *Client) letter(ctx context.Context, q querier, id int64, lock string) (l openLetter, redriving bool, err error) {
	var failure []byte
	err = q.QueryRow(ctx, `
		SELECT id, runner, envelope, error, attempts, redrives, parked_at, workflow_failure,
		       COALESCE(`+c.letterRetryKey()+`, ''), COALESCE(redriving_until > now(), false)
		FROM loom_dead_letters WHERE service=$1 AND id=$2 `+lock, c.reg.Service, id).
		Scan(&l.ID, &l.Runner, stored(&l.Envelope), &l.Error, &l.Attempts, &l.Redrives, &l.ParkedAt, &failure, &l.retryKey, &redriving)
	if err == nil && len(failure) > 0 {
		err = json.Unmarshal(failure, &l.Failure)
	}
	return l, redriving, err
}

// dismiss moves the letter in one transaction. seen is the letter that kept was
// made from: if a redrive has failed since, its error is another one, and the
// caller starts again.
func (c *Client) dismiss(ctx context.Context, id int64, seen, kept DeadLetter, actor, reason string) (out *Dismissal, again bool, err error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)
	// This does not wait for a dispatch of a redrive that runs, but is refused. If that redrive
	// has lost its claim, the DELETE waits, and what the delivery is by then is read after it.
	now, redriving, err := c.letter(ctx, tx, id, "FOR NO KEY UPDATE")
	out = &Dismissal{EffectsInDoubt: []EffectInDoubt{}}
	switch {
	case errors.Is(err, ErrNoRows):
		// It read the row under a lock, so a dismissal that was faster has
		// committed by now.
		out.AlreadyDismissed = true
	case err != nil:
		return nil, false, err
	case redriving:
		return nil, false, fmt.Errorf("%w (dead letter %d)", ErrDeadLetterRedriving, id)
	case now.Error != seen.Error || now.Redrives != seen.Redrives:
		return nil, true, nil
	default:
		failure, err := workflowFailureJSON(kept.Failure)
		if err != nil {
			return nil, false, err
		}
		from, err := c.openLetterDelivery(ctx, tx, now.Runner, now.retryKey, now.Envelope)
		if err != nil {
			return nil, false, err
		}
		foreign := from != nil && !from.replay && c.foreign(*from)
		if _, err := tx.Exec(ctx, `
			INSERT INTO loom_dismissed_letters (service, id, runner, envelope, error, attempts, redrives, parked_at, workflow_failure, retry_key, handled, actor, reason)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
			c.reg.Service, id, kept.Runner, []byte(kept.Envelope), kept.Error, kept.Attempts, kept.Redrives, kept.ParkedAt, failure,
			now.retryKey, foreign, actor, reason); err != nil {
			return nil, false, err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM loom_dead_letters WHERE service=$1 AND id=$2`, c.reg.Service, id); err != nil {
			return nil, false, err
		}
		if from != nil && !from.replay {
			if err := c.endDismissed(ctx, tx, *from); err != nil {
				return nil, false, err
			}
		}
		if out.EffectsInDoubt, err = c.effectsInDoubt(ctx, tx, from); err != nil {
			return nil, false, err
		}
	}
	rows, err := c.dismissedRows(ctx, tx, `id = $2`, id)
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, fmt.Errorf("%w %d", ErrNoDeadLetter, id)
	}
	out.DismissedDeadLetter = rows[0].DismissedDeadLetter
	if out.AlreadyDismissed {
		from, err := c.openLetterDelivery(ctx, tx, out.Runner, rows[0].retryKey, out.Envelope)
		if err != nil {
			return nil, false, err
		}
		if out.EffectsInDoubt, err = c.effectsInDoubt(ctx, tx, from); err != nil {
			return nil, false, err
		}
	}
	if len(out.EffectsInDoubt) > 0 {
		out.Note = effectsLeftInDoubt
	}
	if err := c.looksAgain(ctx, tx); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}
	if !out.AlreadyDismissed {
		c.log.InfoContext(ctx, "dead letter dismissed", "id", id, "runner", out.Runner, "actor", actor, "effects_in_doubt", len(out.EffectsInDoubt))
	}
	return out, false, nil
}

// effectsInDoubt lists the unsettled effects of one delivery.
func (c *Client) effectsInDoubt(ctx context.Context, q querier, d *delivery) ([]EffectInDoubt, error) {
	out := []EffectInDoubt{}
	if d == nil {
		return out, nil
	}
	scope, match := "process:"+d.process+"/"+d.key(), `scope = $2`
	if d.replay { // under an ID that the letter does not have
		scope = "/" + scope
		match = `scope LIKE 'replay:%' AND substr(scope, length(scope) - length($2::text) + 1) = $2`
	}
	rows, err := q.Query(ctx, `
		SELECT scope, key FROM loom_effects WHERE service=$1 AND status='running' AND `+match+` ORDER BY scope, key`,
		c.reg.Service, scope)
	if err != nil {
		return nil, err
	}
	found, err := collectRows(rows, func(r ScanRow) (e EffectInDoubt, err error) { return e, r.Scan(&e.Scope, &e.Key) })
	return append(out, found...), err
}

// whyNoLetter is the error for an ID that names no letter to redrive.
func (c *Client) whyNoLetter(ctx context.Context, id int64) error {
	var open, dismissed bool
	if err := c.db.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM loom_dead_letters WHERE service=$1 AND id=$2),
		       EXISTS(SELECT 1 FROM loom_dismissed_letters WHERE service=$1 AND id=$2)`,
		c.reg.Service, id).Scan(&open, &dismissed); err != nil {
		return err
	}
	switch {
	case dismissed:
		return fmt.Errorf("%w (dead letter %d)", ErrDeadLetterDismissed, id)
	case open:
		return fmt.Errorf("%w (dead letter %d)", ErrDeadLetterRedriving, id)
	}
	return fmt.Errorf("%w %d", ErrNoDeadLetter, id)
}

// protectLetter is the letter as its record keeps it, for good and so also
// after a Shred: every value of a @pii field is sealed in the envelope, and
// its texts go through storedTexts, which replaces what it recognises. The fields are the ones this build declares and those
// that are sealed already, here or in the log. sealed is when those of the envelope were.
//
// To read it runs code of the service. Whatever panics there, the letter is kept all the same: its texts are withheld, and values that rest
// unsealed are left out. An error is answered.
func (c *Client) protectLetter(ctx context.Context, d DeadLetter, sealed sealedWhen) (kept DeadLetter, err error) {
	given := d
	var top map[string]json.RawMessage
	var head struct {
		Type        string    `json:"type"`
		Aggregate   string    `json:"aggregate_type"`
		CommandType string    `json:"command_type"`
		Namespace   string    `json:"namespace"`
		AggregateID uuid.UUID `json:"aggregate_id"`
		Service     string    `json:"service"`
		GlobalSeq   int64     `json:"global_seq"`
		At          time.Time `json:"at"`
	}
	withheld := func() DeadLetter {
		d.Error, d.Failure = storedTexts(d.Error, d.Failure, false)
		return d
	}
	if json.Unmarshal(d.Envelope, &top) != nil || json.Unmarshal(d.Envelope, &head) != nil {
		if c.reg.hasPII() {
			return withheld(), nil // what it is about cannot be told
		}
		return d, nil // no event and no command
	}
	if d.Runner == "timer" && c.reg.storedForLedger(head.CommandType, top["command"]) || head.Service == c.reg.Service && c.reg.loggedByLedger(head.Type, head.Aggregate) {
		return d, nil // a text in it that begins like a sealed one is no sealed one
	}
	body := "data"
	var declared, fields []string // by this build, and with those that are sealed already
	var shape reflect.Type
	var known []*knownValues
	var unknown error               // the shape
	readable, unread := true, false // unread: which fields the log has sealed is not known
	defer func() {
		r := recover()
		if r == nil && !errors.Is(asked(err), errShielded) { // which has caught it where it was
			return
		}
		if r != nil {
			c.log.ErrorContext(ctx, "reading a dead letter panicked", "id", given.ID, "panic", panics.Text(r), "stack", string(debug.Stack()))
		}
		kept = given
		kept.Error, kept.Failure = storedTexts(given.Error, given.Failure, false)
		kept.Envelope, err = withoutValues(given.Envelope, body, fields, unread)
	}()
	if d.Runner == "timer" {
		body, declared = "command", c.reg.piiForCommand(head.CommandType)
		fields = declared
		shape, unknown = c.commandType(head.CommandType)
		_ = json.Unmarshal(top[body], &head) // the target is in the command
	} else {
		if def := c.reg.eventDef(head.Type); def != nil {
			declared, fields = def.PII, def.PII
			shape, unknown = payloadType(def)
		}
		if head.Service == c.reg.Service && head.GlobalSeq > 0 {
			unread = true
			logged, all, found, err := c.loggedValues(ctx, c.db, head.GlobalSeq, head.Type, head.AggregateID)
			if found {
				fields = all
			}
			unread = err != nil && !found
			switch {
			case err != nil:
				return d, err
			case found:
				readable, known = logged != nil, append(known, logged)
			}
		}
	}
	fields = withSealed(fields, top[body])
	if len(fields) == 0 {
		return d, nil
	}
	var doc map[string]json.RawMessage
	_ = json.Unmarshal(top[body], &doc)
	if doc == nil { // it could not be decoded, and the error may quote it
		return withheld(), nil
	}
	plain := false
	for _, name := range fields {
		raw, ok := doc[name]
		plain = plain || ok && !isSealed(raw) && string(raw) != "null"
	}
	letter, err := c.openValues(ctx, c.db, head.Namespace, head.AggregateID, top[body], fields, shape, sealed)
	unopened := (*unopenedError)(nil)
	switch shut := errors.As(asked(err), &unopened); {
	case shut && !slices.Contains(declared, unopened.field):
		// It can be a text of the service that begins like a sealed one. It stays as it is, and what else it says is not known.
		letter, err = nil, nil
	case shut && (d.Runner == "timer" || d.Runner == "retry") && top["sealed_at"] == nil:
		// An older release parked it, without saying since when the command had
		// rested. If the stream's key was replaced this takes nothing from it:
		// the record keeps the ciphertext.
		replaced, asked := c.keyReplaced(ctx, c.db, head.Namespace, head.AggregateID)
		if asked != nil {
			return d, asked
		}
		if replaced {
			return withheld(), nil
		}
	}
	if err != nil {
		return d, err
	}
	d.Error, d.Failure = storedTexts(d.Error, d.Failure, readable && unknown == nil && letter != nil, append(known, letter)...)
	if !plain {
		return d, nil
	}
	// It was parked unsealed, as when its key could not be had. Without a key
	// now the stream may have been shredded: a new one would undo that.
	key, err := c.dek(ctx, c.db, head.Namespace, head.AggregateID, false)
	if err != nil {
		return d, err
	}
	if key != nil {
		// Nor is it sealed under a key that was made after a shred: it is one of
		// the values that were erased. So it is if its event is older than the key, however
		// late it was parked.
		older, err := c.sealedBefore(ctx, c.db, head.AggregateID, key, sealed)
		if err == nil && !older && d.Runner != "timer" && head.Service == c.reg.Service && head.GlobalSeq > 0 {
			older, err = c.sealedBefore(ctx, c.db, head.AggregateID, key, sealedWhen{seq: head.GlobalSeq, at: head.At})
		}
		if err != nil {
			return d, err
		}
		if older {
			key = nil
		}
	}
	if key == nil {
		for _, name := range fields {
			delete(doc, name)
		}
		top[body], err = json.Marshal(doc)
	} else {
		// With that key, also if it is shredded by now: then nothing opens it.
		top[body], err = key.sealFields(top[body], unsealed(top[body], fields))
	}
	if err != nil {
		return d, err
	}
	d.Envelope, err = json.Marshal(top)
	return d, err
}

// withoutValues is an envelope without the fields of its body that rest unsealed, or without any that does if all is set.
func withoutValues(envelope []byte, body string, fields []string, all bool) ([]byte, error) {
	var top, doc map[string]json.RawMessage
	if err := json.Unmarshal(envelope, &top); err != nil {
		return nil, err
	}
	_ = json.Unmarshal(top[body], &doc)
	was := len(doc)
	maps.DeleteFunc(doc, func(name string, raw json.RawMessage) bool {
		return !isSealed(raw) && string(raw) != "null" && (all || slices.Contains(fields, name))
	})
	if len(doc) == was {
		return envelope, nil
	}
	var err error
	if top[body], err = json.Marshal(doc); err != nil {
		return nil, err
	}
	return json.Marshal(top)
}

// DismissedFilter pages DismissedDeadLetters.
type DismissedFilter struct {
	Limit int    // 100 if zero, at most 1000
	After string // DismissedPage.Next of the page before
}

// DismissedPage is a page of dismissed letters. Next is empty on the last one.
type DismissedPage struct {
	Items []DismissedDeadLetter `json:"items"`
	Next  string                `json:"next,omitempty"`
}

// DismissedDeadLetters lists the dead letters that were dismissed, the last one
// first. Like DeadLetters it is for operators and authorizes nobody.
func (c *Client) DismissedDeadLetters(ctx context.Context, f DismissedFilter) (DismissedPage, error) {
	page := DismissedPage{Items: []DismissedDeadLetter{}}
	if f.Limit < 0 || f.Limit > maxRetryLimit {
		return page, retryRequestError("loom: the limit must be from 1 to " + strconv.Itoa(maxRetryLimit))
	}
	if f.Limit == 0 {
		f.Limit = defaultRetryLimit
	}
	where, args := `true`, []any{}
	if f.After != "" {
		after, err := strconv.ParseInt(f.After, 10, 64)
		if err != nil {
			return page, retryRequestError("loom: not a cursor of this list")
		}
		where, args = `seq < $2`, append(args, after)
	}
	rows, err := c.dismissedRows(ctx, c.db, where+` ORDER BY seq DESC LIMIT `+strconv.Itoa(f.Limit+1), args...)
	if err != nil {
		return page, err
	}
	for i, row := range rows {
		if i == f.Limit {
			page.Next = strconv.FormatInt(rows[i-1].seq, 10)
			break
		}
		page.Items = append(page.Items, row.DismissedDeadLetter)
	}
	return page, nil
}

type dismissedRow struct {
	DismissedDeadLetter
	seq      int64
	retryKey string
}

func (c *Client) dismissedRows(ctx context.Context, q querier, where string, args ...any) ([]dismissedRow, error) {
	rows, err := q.Query(ctx, `
		SELECT seq, id, runner, envelope, error, attempts, redrives, parked_at, workflow_failure, retry_key, handled, actor, reason, dismissed_at
		FROM loom_dismissed_letters WHERE service=$1 AND `+where, append([]any{c.reg.Service}, args...)...)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(r ScanRow) (d dismissedRow, err error) {
		var failure []byte
		err = r.Scan(&d.seq, &d.ID, &d.Runner, stored(&d.Envelope), &d.Error, &d.Attempts, &d.Redrives, &d.ParkedAt, &failure,
			&d.retryKey, &d.Handled, &d.DismissedBy, &d.Reason, &d.DismissedAt)
		if err == nil && len(failure) > 0 {
			err = json.Unmarshal(failure, &d.Failure)
		}
		return d, err
	})
}

// apiDismiss is POST /dead_letters/{id}/dismiss. The actor is the one that the
// middleware around the handler put in the context's Metadata, or else X-Actor.
func (c *Client) apiDismiss(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	var body struct {
		Reason string `json:"reason"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	meta := MetaFrom(r.Context())
	if strings.TrimSpace(meta.Actor) == "" {
		meta.Actor = r.Header.Get("X-Actor")
	}
	out, err := c.DismissDeadLetter(WithMeta(r.Context(), meta), id, body.Reason)
	switch {
	case err == nil:
		out.Envelope = c.reg.outsideEnvelope(out.Envelope)
		writeJSON(w, http.StatusOK, out)
	case errors.Is(err, ErrDismissActor):
		// the console asks for a name, and tries again
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error(), "missing": "actor"})
	case errors.Is(err, ErrDismissReason):
		apiError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrNoDeadLetter):
		apiError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrDeadLetterRedriving):
		apiError(w, http.StatusConflict, err.Error())
	default:
		apiError(w, http.StatusInternalServerError, err.Error())
	}
}

// apiDismissedDeadLetters is GET /dead_letters/dismissed.
func (c *Client) apiDismissedDeadLetters(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	f := DismissedFilter{After: q.Get("after")}
	if text := q.Get("limit"); text != "" {
		var err error
		if f.Limit, err = strconv.Atoi(text); err != nil || f.Limit == 0 {
			f.Limit = -1
		}
	}
	page, err := c.DismissedDeadLetters(r.Context(), f)
	if _, refused := err.(retryRequestError); refused {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for i := range page.Items {
		page.Items[i].Envelope = c.reg.outsideEnvelope(page.Items[i].Envelope)
	}
	writeJSON(w, http.StatusOK, page)
}
