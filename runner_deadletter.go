package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
)

// park writes a dead letter. Parked events are queryable (and re-drivable)
// via the console; parking is loud, dropping is impossible. @pii payload
// fields are re-sealed — dead letters are at rest too.
func (c *Client) park(ctx context.Context, runner string, evt *Event, cause error) error {
	return c.parkOn(ctx, c.db, runner, evt, cause, processRetries, 0)
}

// parkNow is parkOn by itself, for an attempt at a delivery.
func (c *Client) parkNow(ctx context.Context, runner string, evt *Event, cause error, attempts, version int) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.parkOn(ctx, tx, runner, evt, cause, attempts, version); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// attemptAt is the attempt that ctx has. If it has none, it is one at version, and
// for version 0 nil.
func (c *Client) attemptAt(ctx context.Context, runner string, evt *Event, version int) *attempt {
	a := attemptOf(ctx)
	if a == nil && version > 0 {
		a = &attempt{delivery: c.eventDelivery(runner, evt), c: c, version: version}
	}
	return a
}

// parkOn is park on a given connection or transaction, with the attempts
// the runner actually made, and the version of the delivery, 0 for none. An attempt
// that lost its delivery meanwhile parks nothing, and gets ErrDeliveryLost.
func (c *Client) parkOn(ctx context.Context, q dbStore, runner string, evt *Event, cause error, attempts, version int) error {
	raw := markDelivery(c.sealedEnvelope(ctx, q, evt), version)
	kept := c.hideEvent(evt, cause)
	failureData, err := workflowFailureJSON(keptFailure(kept))
	if err != nil {
		return err
	}
	a := c.attemptAt(ctx, runner, evt, version)
	if err := a.holds(ctx, q); err != nil {
		return err
	}
	cond, args := a.fence(c.reg.Service, runner, raw, keptText(kept), attempts, c.firstRedrive(runner, cause), failureData)
	for {
		tag, err := q.Exec(ctx, `
			INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, redrive_at, workflow_failure)
			SELECT $1::text,$2::text,$3::jsonb,$4::text,$5::int,$6::timestamptz,$7::jsonb WHERE `+cond, args...)
		if err != nil {
			return err
		}
		if a == nil || tag.RowsAffected() > 0 {
			break
		}
		// Not only once more: an error would give the event back to the bus, which goes by the number and would not bring it again.
		if err := a.lost(ctx, q); !errors.Is(err, errRowTaken) {
			return err
		}
	}
	if a != nil {
		if err := a.ended(ctx, q); err != nil {
			return err
		}
	}
	c.log.ErrorContext(ctx, "parking event to dead letters", "runner", runner, "type", evt.Type, "error", cause)
	c.tel.count(ctx, c.tel.parked, 1, attribute.String("loom.runner", runner))
	return nil
}

// sealedEnvelope is an event as it rests outside the log — a dead letter
// or a durable retry — with its @pii payload fields re-sealed. openEnvelope
// reads it back.
func (c *Client) sealedEnvelope(ctx context.Context, q querier, evt *Event) []byte {
	def := c.reg.eventDef(evt.Type)
	if _, raw := evt.Data.(json.RawMessage); !raw && evt.Data != nil && def != nil {
		// Decoded data has the shape of this build, so it is not upcast again when it is read back.
		current := *evt
		current.SchemaVersion = def.SchemaVersion
		evt = &current
	}
	written := func(evt *Event, data any, unkept string) ([]byte, error) {
		is := evt.is
		if is == "" && unkept != "" {
			is, _ = eventID(evt)
		}
		return json.Marshal(struct {
			*Event
			Data   any    `json:"data,omitempty"`
			Unkept string `json:"unkept,omitempty"`
			Is     string `json:"unkept_event,omitempty"`
		}{evt, data, unkept, is})
	}
	parked := evt
	if def != nil && len(def.PII) > 0 && evt.Data != nil {
		if dataRaw, err := json.Marshal(evt.Data); err == nil {
			if evt.key != nil {
				// With the key it was opened with, also if that is shredded by now:
				// under a new one an erased value would come back.
				if dataRaw, err = evt.key.sealFields(dataRaw, def.PII); err == nil {
					copied := *evt
					copied.Data = json.RawMessage(dataRaw)
					if raw, err := written(&copied, copied.Data, evt.unkept); err == nil {
						return markSealed(raw, sealedWhen{seq: evt.GlobalSeq, at: evt.At})
					}
				}
			} else if dataRaw, err = c.encryptFields(ctx, q, evt.Namespace, evt.AggregateID, dataRaw, def.PII); err == nil {
				copied := *evt
				copied.Data = json.RawMessage(dataRaw)
				parked = &copied
			}
		}
	}
	// Data that is missing stays so: a null would be read back as an empty event.
	data := parked.Data
	if raw, ok := data.(json.RawMessage); ok && len(raw) == 0 {
		data = nil
	}
	raw, err := written(parked, data, evt.unkept)
	if err != nil {
		// It cannot be redriven, but a dismissal has to know which delivery it was (letterDelivery).
		rest := *parked
		rest.is, _ = eventID(parked)
		if _, err := rest.At.MarshalJSON(); err != nil {
			rest.At = time.Time{}
		}
		raw, _ = written(&rest, nil, also(evt.unkept, "its data or its time: "+err.Error()))
	}
	return raw
}

func also(unkept, more string) string {
	if unkept == "" {
		return more
	}
	return unkept + ", and " + more
}

// parkUndecoded parks an event from the bus that cannot be decoded, with all that its envelope says but for the
// trace, so that a redrive decodes it as it came. What else the letter cannot hold is left out and named there, and then no redrive
// takes it (openEnvelope). That it cannot hold something must not keep the bus delivering it.
func (c *Client) parkUndecoded(ctx context.Context, runner string, env *Envelope, cause error, version int) error {
	evt := bareEvent(env)
	if len(env.Data) > 0 {
		evt.Data = env.Data
	}
	if _, err := uuid.Parse(env.AggregateID); err != nil && env.AggregateID != "" {
		evt.unkept = fmt.Sprintf("its aggregate_id %q, which is no UUID", env.AggregateID)
	}
	if _, err := time.Parse(time.RFC3339Nano, env.At); err != nil && env.At != "" {
		evt.unkept = also(evt.unkept, fmt.Sprintf("its at %q, which is no time", env.At))
	}
	evt.is, _ = eventID(evt) // before anything is left out
	const data, texts = 1, 2 // what is left out
	var refused error
	for without := 0; ; without++ {
		try := *evt
		if without&data != 0 {
			try.Data, try.unkept = nil, also(try.unkept, "its data")
		}
		if without&texts != 0 {
			try.Namespace, try.AggregateType, try.Meta = "", "", Metadata{}
			try.unkept = also(try.unkept, "its namespace, aggregate_type and meta")
		}
		if without != 0 {
			try.unkept += ": " + refused.Error()
		}
		err := c.parkNow(ctx, runner, &try, cause, processRetries, version)
		if !refusedValue(err) || without == data|texts {
			return err
		}
		refused = err
	}
}

// refusedValue says whether PostgreSQL has no way to hold a value, as a zero byte in a jsonb, which SQLite takes.
func refusedValue(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "54"))
}

// envelopeSeal is what an envelope says of when its @pii fields were sealed. It
// is absent from one that was sealed as its row was written, and from every one
// of v0.223.0 or older.
type envelopeSeal struct {
	At  *time.Time `json:"sealed_at,omitempty"`
	Seq int64      `json:"sealed_seq,omitempty"` // of the event, if it is as the log has it
}

// markSealed notes in an envelope when its fields were sealed, if it does not
// say yet: they rested elsewhere before it was parked.
func markSealed(raw []byte, when sealedWhen) []byte {
	var doc map[string]json.RawMessage
	if when.at.IsZero() || json.Unmarshal(raw, &doc) != nil || doc == nil || doc["sealed_at"] != nil {
		return raw
	}
	doc["sealed_at"], _ = json.Marshal(when.at.UTC())
	if when.seq > 0 {
		doc["sealed_seq"], _ = json.Marshal(when.seq)
	}
	marked, err := json.Marshal(doc)
	if err != nil {
		return raw
	}
	return marked
}

// envelopeSealed is when an envelope's fields were sealed. row is when it was
// written, for one that does not say.
func envelopeSealed(raw []byte, row sealedWhen) sealedWhen {
	var seal envelopeSeal
	if json.Unmarshal(raw, &seal) != nil || seal.At == nil {
		return row
	}
	return sealedWhen{seq: seal.Seq, at: *seal.At}
}

// letterSealed is envelopeSealed of a dead letter.
func (c *Client) letterSealed(id int64, raw []byte) sealedWhen {
	return envelopeSealed(raw, sealedWhen{find: func(ctx context.Context, q querier) (when sealedWhen, err error) {
		err = q.QueryRow(ctx, `SELECT parked_at FROM loom_dead_letters WHERE service=$1 AND id=$2`, c.reg.Service, id).Scan(&when.at)
		if errors.Is(err, ErrNoRows) {
			err = nil
		}
		return when, err
	}})
}

// parkedEvent is a sealedEnvelope as it is stored in a dead letter or a retry. Its data is left as it is, for the service to read.
type parkedEvent struct {
	Event
	Data   json.RawMessage `json:"data"`
	Unkept string          `json:"unkept"`
	Is     string          `json:"unkept_event"` // the id of the event as it came, if the members do not say it (envelopeID, sealedEnvelope)
}

// decodeEnvelope is the one way to read a sealedEnvelope as an event. Whoever runs it (openEnvelope) and whoever says which delivery it is of
// (storedRetryDelivery, openLetterDelivery) use this, so that none of them takes what another one refuses.
func decodeEnvelope(raw []byte) (evt parkedEvent, err error) {
	return evt, json.Unmarshal(raw, &evt)
}

// decodeHead is decodeEnvelope for who asks only which event an envelope has, and not for its data. An event whose data has as many levels as Go
// reads is one deeper in its envelope, and is stored so. That can be redriven by nobody, and names its delivery all the same. So does a
// text in SQLite that is broken inside a list or an object, which Loom does not write. No list and no object is read then, also not meta, and each is an
// empty one: where it should be a text or a number that is an error, as in any other envelope, and not a member that is not there.
func decodeHead(raw []byte) (parkedEvent, error) {
	evt, err := decodeEnvelope(raw)
	if unreadable := (*json.SyntaxError)(nil); !errors.As(err, &unreadable) {
		return evt, err
	}
	shallow := map[string]json.RawMessage{}
	eachMember(raw, func(name string, value []byte) {
		switch value[0] {
		case '{':
			value = []byte(`{}`)
		case '[':
			value = []byte(`[]`)
		}
		shallow[name] = value
	})
	if len(shallow) == 0 {
		return evt, err
	}
	if raw, err = json.Marshal(shallow); err != nil {
		return evt, err
	}
	return decodeEnvelope(raw)
}

// openEnvelope decodes a sealedEnvelope back into a typed event.
func (c *Client) openEnvelope(ctx context.Context, q querier, raw []byte, when sealedWhen) (*Event, error) {
	parked, err := decodeEnvelope(raw)
	if err != nil {
		return nil, err
	}
	if parked.Unkept != "" {
		return nil, fmt.Errorf("loom: this event cannot be redriven, since its dead letter could not hold %s", parked.Unkept)
	}
	evt := parked.Event
	evt.is = parked.Is
	ctx, _ = c.trackKeys(ctx)
	data, err := c.decryptEventData(ctx, q, evt.Namespace, evt.AggregateID, evt.Type, parked.Data, when)
	if err != nil {
		return nil, err
	}
	evt.key = keyUseOf(ctx).key(evt.Namespace, evt.AggregateID)
	evt.raw = data // for hideEvent
	if evt.Data, err = c.decode(evt.Type, evt.SchemaVersion, data); err != nil {
		evt.Data = nil
		return nil, c.hideEvent(&evt, err)
	}
	return &evt, nil
}

// DeadLetter is one parked delivery, as listed by DeadLetters and the
// /dead_letters endpoint.
type DeadLetter struct {
	ID       int64            `json:"id"`
	Runner   string           `json:"runner"`
	Envelope json.RawMessage  `json:"envelope"`
	Error    string           `json:"error"`
	Attempts int              `json:"attempts"`
	Failure  *WorkflowFailure `json:"failure,omitempty"`
	// Redrives is how many times Config.RedriveLadder has redriven it.
	Redrives int       `json:"redrives"`
	ParkedAt time.Time `json:"parked_at"`
}

// DeadLetters lists parked deliveries, oldest first. One that was redriven
// with success or dismissed (DismissDeadLetter) is not among them.
func (c *Client) DeadLetters(ctx context.Context, limit int) ([]DeadLetter, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := c.db.Query(ctx, `
		SELECT id, runner, envelope, error, attempts, redrives, parked_at, workflow_failure
		FROM loom_dead_letters
		WHERE service=$1
		ORDER BY id ASC
		LIMIT $2`,
		c.reg.Service, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeadLetter
	for rows.Next() {
		var d DeadLetter
		var failure []byte
		if err := rows.Scan(&d.ID, &d.Runner, stored(&d.Envelope), &d.Error, &d.Attempts, &d.Redrives, &d.ParkedAt, &failure); err != nil {
			return nil, err
		}
		if len(failure) > 0 {
			if err := json.Unmarshal(failure, &d.Failure); err != nil {
				return nil, err
			}
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// redriveLease is how long a redrive holds its letter without renewing the
// claim. It renews it for as long as it runs, so this is only what a process
// that died leaves behind: until then its letter can be neither redriven nor
// dismissed.
const redriveLease = 2 * time.Minute

// errRedriveLost ends a redrive that could not renew its claim in time: from
// then on the letter may be redriven or dismissed by another.
var errRedriveLost = errors.New("loom: the redrive could not keep its claim on the dead letter")

// RedriveDeadLetter re-runs one parked delivery: the process reacts to the
// parked event again (journaled effects replay, resolved-as-failed ones
// re-run), or a parked timer command re-dispatches. The row is deleted on
// success and kept on failure.
//
// While it runs it has the letter to itself: another redrive or a dismissal is
// refused with ErrDeadLetterRedriving. If it stalls for so long that one of them
// takes the letter, it makes no further call or dispatch, changes neither the
// delivery nor the letter, and answers an error.
//
// Close waits for it. After Close it returns ErrClosed and leaves the letter.
//
// The delivery keeps the version it began with. RedriveDeadLetterAs moves it to
// another one. If that happens while this runs, with another letter of the same
// delivery, this one makes no further call or dispatch, stays, and answers
// ErrDeliveryLost. If the delivery is settled, by another attempt at it, nothing
// is left to run: the letter goes, and the answer is nil. For an event from the bus
// only a receipt that names this very event says so. One that names no event, as each of
// v0.223.0, proves nothing, and no receipt does if the letter lacks the event's
// time or aggregate ID: then the reaction runs, as in v0.223.0.
func (c *Client) RedriveDeadLetter(ctx context.Context, id int64) error {
	return c.redriveLetter(ctx, id, nil, nil)
}

// redriveLetter is RedriveDeadLetter. before runs first, under the claim on the
// letter, and its error ends the redrive. due is for the ladder: when its turn was as it read the
// letter. If that has changed since, as for one that was put on hold, the letter is not claimed.
func (c *Client) redriveLetter(ctx context.Context, id int64, due *time.Time, before func(ctx context.Context, claim redriveClaim, runner string, raw []byte) error) (err error) {
	ctx, leave, err := c.enter(ctx, "redrive")
	if err != nil {
		return err
	}
	defer leave()
	claim := redriveClaim{c: c, id: id, token: uuid.NewString(), until: time.Now().Add(c.redriveLease)}
	var runner string
	var raw []byte
	err = c.db.QueryRow(ctx, `
		UPDATE loom_dead_letters SET redrive_claim=$3, redriving_until=now() + make_interval(secs => $4)
		WHERE service=$1 AND id=$2 AND (redriving_until IS NULL OR redriving_until <= now()) AND ($5::timestamptz IS NULL OR redrive_at=$5)
		RETURNING runner, envelope`,
		c.reg.Service, id, claim.token, c.redriveLease.Seconds(), due).Scan(&runner, &raw)
	if errors.Is(err, ErrNoRows) {
		return c.whyNoLetter(ctx, id)
	}
	if err != nil {
		return err
	}
	running, end := claim.hold(ctx)
	defer func() {
		// It can fail without a look at the letter. Whoever asked is told that it was no
		// longer the redrive's, or is not known to be: the ladder takes no step of it then (redriveDue).
		if held := end(); !held && err != nil && !errors.Is(err, errRedriveLost) {
			err = fmt.Errorf("%w: %w", errRedriveLost, err)
		}
	}()
	running = context.WithValue(running, redriveKey{}, &claim)
	if before != nil {
		if err := before(running, claim, runner, raw); err != nil {
			return err
		}
	}

	var handled *attempt
	switch {
	case strings.HasPrefix(runner, "process:"):
		handled, err = c.redriveProcess(running, claim, strings.TrimPrefix(runner, "process:"), raw)
	case runner == "timer":
		var parked struct {
			Key         string          `json:"timer_key"`
			CommandType string          `json:"command_type"`
			Version     int             `json:"command_version"` // absent (parked before it was kept): 1
			Command     json.RawMessage `json:"command"`
		}
		if err = json.Unmarshal(raw, &parked); err == nil {
			err = c.fireTimer(running, parked.Key, parked.CommandType, parked.Version, parked.Command, nil, c.letterSealed(id, raw))
		}
	default:
		err = fmt.Errorf("loom: dead letter %d belongs to %s, which has no redrive", id, runner)
	}
	if lost := settledDelivery(err); lost != nil && !lost.dismissed {
		handled, err = &attempt{delivery: lost.delivery, c: c, settled: true}, nil
	}
	if err != nil {
		if context.Cause(running) == errRedriveLost && !errors.Is(err, errRedriveLost) {
			return fmt.Errorf("%w: %w", errRedriveLost, err)
		}
		return err
	}
	err = claim.settle(ctx, handled)
	if handled != nil {
		handled.done = true
		handled.leave(ctx)
	}
	return err
}

// redriveClaim is a running redrive's hold on its letter.
type redriveClaim struct {
	c     *Client
	id    int64
	token string
	until time.Time // when it lapses, at the earliest
}

type redriveKey struct{}

// ownsLetter ends a dispatch of a redrive that lost its claim, before it has written
// anything: the commands of a reaction, which settle its delivery, or that of a timer. It
// locks the letter first, so that a dismissal comes before tx or after it. ctx may be no redrive's.
func (c *Client) ownsLetter(ctx context.Context, tx Tx) error {
	r, _ := ctx.Value(redriveKey{}).(*redriveClaim)
	if r == nil || r.c != c {
		return nil
	}
	cond, args := r.has(2)
	var owns bool
	if err := tx.QueryRow(ctx, `SELECT `+cond, append([]any{c.reg.Service}, args...)...).Scan(&owns); err != nil || owns {
		return err
	}
	if a := attemptOf(ctx); a != nil {
		return a.lost(ctx, tx) // which may know more
	}
	return errRedriveLost
}

// hold keeps the claim until end, which gives it back and answers false if there was
// none any more, or the store cannot say. The context it answers
// is canceled if the claim could lapse, so that the redrive stops before a
// dismissal can take the letter. It is renewed also once ctx is canceled: what
// runs may take a while to notice.
func (r redriveClaim) hold(ctx context.Context) (running context.Context, end func() (held bool)) {
	running, cancel := context.WithCancelCause(ctx)
	renewing, stop := context.WithCancel(context.WithoutCancel(ctx))
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		pause := r.c.redriveLease / 4
		timer := time.NewTimer(pause)
		defer timer.Stop()
		for {
			select {
			case <-renewing.Done():
				return
			case <-timer.C:
			}
			asked := time.Now()
			ctx, done := context.WithDeadline(renewing, r.until)
			tag, err := r.c.db.Exec(ctx, `
				UPDATE loom_dead_letters SET redriving_until=now() + make_interval(secs => $4)
				WHERE service=$1 AND id=$2 AND redrive_claim=$3`,
				r.c.reg.Service, r.id, r.token, r.c.redriveLease.Seconds())
			done()
			switch {
			case renewing.Err() != nil:
				return
			case err == nil && tag.RowsAffected() == 1:
				r.until = asked.Add(r.c.redriveLease)
			case err == nil || !time.Now().Before(r.until):
				cancel(errRedriveLost)
				return
			}
			timer.Reset(min(pause, time.Until(r.until)))
		}
	}()
	return running, func() bool {
		stop()
		<-stopped
		cancel(nil)
		ctx, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer done()
		// a settled letter is gone, and this finds nothing
		tag, err := r.c.db.Exec(ctx, `
			UPDATE loom_dead_letters SET redrive_claim=NULL, redriving_until=NULL
			WHERE service=$1 AND id=$2 AND redrive_claim=$3`, r.c.reg.Service, r.id, r.token)
		if err != nil {
			r.c.log.WarnContext(ctx, "redrive claim not released; it will lapse", "id", r.id, "error", err)
		}
		return err == nil && tag.RowsAffected() > 0
	}
}

// settle removes the letter of a redrive that succeeded, and settles its delivery.
// One from another service parked instead of being marked processed: it is marked
// now, so a later redelivery no-ops. The redrive has happened, so this is recorded
// even if ctx has been canceled. If the claim was lost nothing is.
func (r redriveClaim) settle(ctx context.Context, handled *attempt) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	tx, err := r.c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `DELETE FROM loom_dead_letters WHERE service=$1 AND id=$2 AND redrive_claim=$3`,
		r.c.reg.Service, r.id, r.token)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		_ = tx.Rollback(ctx) // whyNoLetter may need the connection
		return fmt.Errorf("%w; it ran to its end all the same: %w", errRedriveLost, r.c.whyNoLetter(ctx, r.id))
	}
	if handled != nil {
		if err := handled.closeDelivery(ctx, tx); err != nil {
			lost := settledDelivery(err)
			if lost == nil {
				return err
			}
			// settled by another attempt: only the row may be left to drop
			if err := (&attempt{delivery: lost.delivery, c: r.c, settled: true}).closeDelivery(ctx, tx); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil || handled == nil {
		return err
	}
	handled.over()
	return nil
}

// redriveProcess reacts to a parked event again, at the version of its delivery,
// and answers the attempt, or nil for a letter that names no delivery.
func (c *Client) redriveProcess(ctx context.Context, claim redriveClaim, process string, raw []byte) (a *attempt, err error) {
	p := c.process(process)
	of, err := c.openLetterDelivery(ctx, c.db, "process:"+process, "", raw)
	if err != nil {
		return nil, err
	}
	// Before the store is asked about the delivery, as in fireRetry.
	evt, undecodable := c.openEnvelope(ctx, c.db, raw, c.letterSealed(claim.id, raw))
	if of != nil && !of.replay {
		var at *ReactorDef
		at, a, err = c.resumeDelivery(ctx, p, *of, envelopeType(raw), of.parkedAt, claim.claimed)
		if lost := settledDelivery(err); lost != nil && lost.dismissed {
			return nil, fmt.Errorf("%w: it was another one of the same delivery", ErrDeadLetterDismissed)
		}
		if err != nil {
			return nil, err
		}
		if at == nil && a.version > 0 {
			return nil, c.holdLetter(ctx, claim, *of, a.version, raw)
		}
		a.redrive = &claim
		p, ctx = at, withAttempt(ctx, a)
	}
	if p == nil {
		return nil, fmt.Errorf("loom: dead letter belongs to unknown process %s", process)
	}
	if undecodable != nil {
		return nil, undecodable
	}
	if !contains(p.Events, evt.Type) { // a letter that names no delivery: the others were asked above
		return nil, fmt.Errorf("loom: process %s does not react to %s in this build", process, evt.Type)
	}
	err = func() error {
		if a != nil {
			defer a.rest()
		}
		return c.hideEvent(evt, c.react(ctx, p, evt))
	}()
	if err != nil {
		a.leave(ctx)
	}
	return a, err
}

// process finds a registered process by name; nil when none.
func (c *Client) process(name string) *ReactorDef {
	for _, p := range c.reg.Processes {
		if p.Name == name {
			return p
		}
	}
	return nil
}
