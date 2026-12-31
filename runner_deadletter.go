package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// park writes a dead letter. Parked events are queryable (and re-drivable)
// via the console; parking is loud, dropping is impossible. @pii payload
// fields are re-sealed — dead letters are at rest too.
func (c *Client) park(ctx context.Context, runner string, evt *Event, cause error) error {
	return c.parkOn(ctx, c.db, runner, evt, cause, processRetries)
}

// parkOn is park on a given connection or transaction, with the attempts
// the runner actually made. The letter keeps ctx's span for OnDeadLetter.
func (c *Client) parkOn(ctx context.Context, q dbConn, runner string, evt *Event, cause error, attempts int) error {
	return c.parkEnvelope(ctx, q, runner, evt.Type, c.sealedEnvelope(ctx, q, evt), cause, attempts)
}

// parkEnvelope is parkOn for an event that is sealed already.
func (c *Client) parkEnvelope(ctx context.Context, q dbConn, runner, eventType string, raw []byte, cause error, attempts int) error {
	c.log.ErrorContext(ctx, "parking event to dead letters", "runner", runner, "type", eventType, "error", cause)
	c.tel.count(ctx, c.tel.parked, 1, attribute.String("loom.runner", runner))
	failureData, err := workflowFailureJSON(reactionWorkflowFailure(cause))
	if err != nil {
		return err
	}
	_, err = q.Exec(ctx, `
		INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, redrive_at, workflow_failure, trace)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		c.reg.Service, runner, raw, cause.Error(), attempts, c.firstRedrive(runner, cause), failureData, storedTrace(ctx))
	return err
}

// sealedEnvelope is an event as it rests outside the log — a dead letter
// or a durable retry — with its @pii payload fields re-sealed. openEnvelope
// reads it back.
func (c *Client) sealedEnvelope(ctx context.Context, q querier, evt *Event) []byte {
	parked := evt
	if def := c.reg.eventDef(evt.Type); def != nil && len(def.PII) > 0 && evt.Data != nil {
		if dataRaw, err := json.Marshal(evt.Data); err == nil {
			if dataRaw, err = c.encryptFields(ctx, q, evt.Namespace, evt.AggregateID, dataRaw, def.PII); err == nil {
				copied := *evt
				copied.Data = json.RawMessage(dataRaw)
				parked = &copied
			}
		}
	}
	raw, err := json.Marshal(parked)
	if err != nil {
		raw = []byte(fmt.Sprintf(`{"type":%q}`, evt.Type))
	}
	return raw
}

// undecodedEnvelope is a sealedEnvelope whose payload this build could not
// decode: Undecoded has its bytes in place of Data.
type undecodedEnvelope struct {
	*Event
	Undecoded json.RawMessage `json:"undecoded"`
}

// parkUndecoded parks an event with the payload that this build could not
// decode, for a build that can to redrive. The build does not know which of its
// fields are @pii either, so with Config.Keys all of it is sealed. A failure to
// seal fails the parking: without its payload the event would be lost.
func (c *Client) parkUndecoded(ctx context.Context, tx Tx, runner string, evt *Event, data []byte, cause error) error {
	payload, err := json.Marshal(data) // base64: the bytes need not be JSON
	if err != nil {
		return err
	}
	if c.keys != nil {
		doc, err := json.Marshal(map[string]json.RawMessage{"undecoded": payload})
		if err != nil {
			return err
		}
		if doc, err = c.encryptFields(ctx, tx, evt.Namespace, evt.AggregateID, doc, []string{"undecoded"}); err != nil {
			return err
		}
		var sealed undecodedEnvelope
		if err := json.Unmarshal(doc, &sealed); err != nil {
			return err
		}
		payload = sealed.Undecoded
	}
	raw, err := json.Marshal(undecodedEnvelope{Event: evt, Undecoded: payload})
	if err != nil {
		return err
	}
	return c.parkEnvelope(ctx, tx, runner, evt.Type, raw, cause, processRetries)
}

// openUndecoded answers the payload that parkUndecoded kept.
func (c *Client) openUndecoded(ctx context.Context, q querier, evt *Event, payload json.RawMessage) ([]byte, error) {
	doc, err := json.Marshal(map[string]json.RawMessage{"undecoded": payload})
	if err != nil {
		return nil, err
	}
	if doc, err = c.decryptFields(ctx, q, evt.Namespace, evt.AggregateID, doc, []string{"undecoded"}); err != nil {
		return nil, err
	}
	var opened struct {
		Undecoded []byte `json:"undecoded"`
	}
	if err := json.Unmarshal(doc, &opened); err != nil {
		return nil, err
	}
	if opened.Undecoded == nil {
		return nil, fmt.Errorf("loom: the payload of %s was shredded", evt.Type)
	}
	return opened.Undecoded, nil
}

// openEnvelope decodes a sealedEnvelope, or an undecodedEnvelope, back into a
// typed event.
func (c *Client) openEnvelope(ctx context.Context, q querier, raw []byte) (*Event, error) {
	var parked struct {
		Event
		Data      json.RawMessage `json:"data"`
		Undecoded json.RawMessage `json:"undecoded"`
	}
	if err := json.Unmarshal(raw, &parked); err != nil {
		return nil, err
	}
	evt := parked.Event
	var data []byte
	var err error
	if parked.Undecoded != nil {
		data, err = c.openUndecoded(ctx, q, &evt, parked.Undecoded)
	} else {
		data, err = c.decryptEventData(ctx, q, evt.Namespace, evt.AggregateID, evt.Type, parked.Data)
	}
	if err != nil {
		return nil, err
	}
	if evt.Data, err = c.decode(evt.Type, evt.SchemaVersion, data); err != nil {
		return nil, err
	}
	return &evt, nil
}

// DeadLetter is one parked delivery, as listed by DeadLetters,
// QueryDeadLetters and the /dead_letters endpoint.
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

// DeadLetterQuery says which dead letters to list.
type DeadLetterQuery struct {
	// Runner keeps one runner's, by the name in DeadLetter.Runner:
	// "process:{name}", "projection:{name}" or "timer". Empty keeps all.
	Runner string
	// AfterID keeps the letters with a greater ID: that of the last letter
	// of the previous page of this same query. Zero reads the first page.
	AfterID int64
	// Limit is the most letters to return: 100 when it is not 1 to 1000.
	Limit int
}

// DeadLetters lists parked deliveries, oldest first: the first page of
// every runner's. QueryDeadLetters filters them and reads further.
func (c *Client) DeadLetters(ctx context.Context, limit int) ([]DeadLetter, error) {
	return c.QueryDeadLetters(ctx, DeadLetterQuery{Limit: limit})
}

// QueryDeadLetters lists the parked deliveries a query keeps, by ascending
// ID. To read them all, pass each page's last ID as the next AfterID until a
// page is empty. Redriving letters between pages moves no other letter. A
// letter whose parking commits during the scan may have an ID the scan is
// already past; the next scan from zero returns it.
func (c *Client) QueryDeadLetters(ctx context.Context, q DeadLetterQuery) ([]DeadLetter, error) {
	if q.Limit <= 0 || q.Limit > 1000 {
		q.Limit = 100
	}
	rows, err := c.db.Query(ctx, `
		SELECT id, runner, envelope, error, attempts, redrives, parked_at, workflow_failure
		FROM loom_dead_letters
		WHERE service=$1 AND ($2 = '' OR runner = $2) AND id > $3
		ORDER BY id ASC
		LIMIT $4`,
		c.reg.Service, q.Runner, q.AfterID, q.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeadLetter
	for rows.Next() {
		var d DeadLetter
		var failure []byte
		if err := rows.Scan(&d.ID, &d.Runner, &d.Envelope, &d.Error, &d.Attempts, &d.Redrives, &d.ParkedAt, &failure); err != nil {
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

// RedriveDeadLetter re-runs one parked delivery: the process reacts to the
// parked event again (journaled effects replay, resolved-as-failed ones
// re-run), or a parked timer command re-dispatches. The row is deleted on
// success and kept on failure, with the new failure in DeadLetter.Error and
// Failure. A failure that Config.RedriveLadder does not retry takes the letter
// off the ladder; any other leaves it on, or puts it back on, the step it had
// come to. Effects that failed and that a successful redrive does not call are
// marked superseded.
func (c *Client) RedriveDeadLetter(ctx context.Context, id int64) error {
	cause := c.redriveDeadLetter(ctx, id, true)
	if cause == nil || errors.Is(cause, errProcessBusy) ||
		errors.Is(ctx.Err(), context.Canceled) && errors.Is(cause, context.Canceled) {
		return cause // done, never begun, or given up by the caller
	}
	if err := c.recordRedriveFailure(ctx, id, cause); err != nil {
		return fmt.Errorf("%w (and dead letter %d still has its earlier failure: %w)", cause, id, err)
	}
	return cause
}

// recordRedriveFailure keeps in a letter why its manual redrive failed, as
// redriveDue does for the ladder's, but spends no step of the ladder. A letter
// that nothing here can redrive keeps the failure it was parked with. The
// caller's deadline may be what ended the redrive, so it does not end this.
func (c *Client) recordRedriveFailure(ctx context.Context, id int64, cause error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	failure, err := workflowFailureJSON(reactionWorkflowFailure(cause))
	if err != nil {
		return err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var runner string
	var redrives int
	var due *time.Time
	err = tx.QueryRow(ctx, `
		SELECT runner, redrives, redrive_at FROM loom_dead_letters
		WHERE service=$1 AND id=$2
		FOR UPDATE`, c.reg.Service, id).Scan(&runner, &redrives, &due)
	if errors.Is(err, ErrNoRows) {
		return nil // there was none, or another redrive healed it
	}
	if err != nil {
		return err
	}
	if process, ok := strings.CutPrefix(runner, "process:"); !redrivable(runner) || ok && c.process(process) == nil {
		return nil
	}
	next := c.nextRedrive(redrives, cause)
	if at, pending := submissionRetryAt(cause); pending && !IsPersistent(cause) && len(c.ladder) > 0 {
		next = &at
	} else if next != nil && due != nil {
		next = due // it keeps the turn it waits for
	}
	if _, err := tx.Exec(ctx, `
		UPDATE loom_dead_letters SET error=$3, redrive_at=$4, workflow_failure=$5
		WHERE service=$1 AND id=$2`,
		c.reg.Service, id, cause.Error(), next, failure); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// errProcessBusy is a redrive that got no slot: it was not to wait for one, or
// its caller stopped waiting.
var errProcessBusy = errors.New("loom: the process has all its Config.ProcessConcurrency under way")

func (c *Client) redriveDeadLetter(ctx context.Context, id int64, wait bool) error {
	var runner string
	var raw []byte
	err := c.db.QueryRow(ctx, `
		SELECT runner, envelope FROM loom_dead_letters WHERE service=$1 AND id=$2`,
		c.reg.Service, id).Scan(&runner, &raw)
	if errors.Is(err, ErrNoRows) {
		return fmt.Errorf("loom: no dead letter %d", id)
	}
	if err != nil {
		return err
	}

	switch {
	case strings.HasPrefix(runner, "process:"):
		if err := c.redriveProcess(ctx, strings.TrimPrefix(runner, "process:"), raw, wait); err != nil {
			return err
		}
	case runner == "timer":
		var parked struct {
			Key         string          `json:"timer_key"`
			CommandType string          `json:"command_type"`
			Version     int             `json:"command_version"` // absent (parked before it was kept): 1
			Command     json.RawMessage `json:"command"`
		}
		if err := json.Unmarshal(raw, &parked); err != nil {
			return err
		}
		if err := c.fireTimer(ctx, parked.Key, parked.CommandType, parked.Version, parked.Command, nil); err != nil {
			return err
		}
	default:
		return fmt.Errorf("loom: dead letter %d belongs to %s, which has no redrive", id, runner)
	}

	_, err = c.db.Exec(ctx, `DELETE FROM loom_dead_letters WHERE service=$1 AND id=$2`, c.reg.Service, id)
	return err
}

func (c *Client) redriveProcess(ctx context.Context, process string, raw []byte, wait bool) error {
	p := c.process(process)
	if p == nil {
		return fmt.Errorf("loom: dead letter belongs to unknown process %s", process)
	}
	evt, err := c.openEnvelope(ctx, c.db, raw)
	if err != nil {
		return err
	}
	if evt.Service != c.reg.Service && evt.GlobalSeq == 0 && len(p.Effects) > 0 {
		var parked undecodedEnvelope
		if err := json.Unmarshal(raw, &parked); err != nil {
			return err
		}
		if parked.Undecoded != nil {
			// the journal would answer it with another such event's effects
			return fmt.Errorf("loom: %s from %s has no sequence to journal the effects of process %s by", evt.Type, evt.Service, p.Name)
		}
	}
	slots := c.processSlots[p.Name]
	if !slots.try() {
		if !wait {
			return errProcessBusy
		}
		if err := slots.take(ctx); err != nil {
			return fmt.Errorf("%w: %w", errProcessBusy, err)
		}
	}
	defer slots.give()
	es, err := c.react(ctx, p, evt)
	if err != nil {
		return err
	}
	if err := c.retireEffects(ctx, c.db, es); err != nil {
		return err
	}
	// a foreign event is marked processed as it is parked (settleReceipt), but
	// one that an older build parked is not; mark now so a later redelivery
	// no-ops
	if evt.Service != c.reg.Service {
		return c.markProcessed(ctx, p.Name, fmt.Sprintf("%s:%d", evt.Service, evt.GlobalSeq))
	}
	return nil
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
