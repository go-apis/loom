package loom

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Attempts at one delivery (ADR 0022). The log runner, a redrive, a durable retry
// and the bus can each have one under way, on several instances and builds, and an
// operator can move the delivery to another version meanwhile. The row of the
// delivery in loom_delivery_versions decides between them:
//
//   - n > 0: it is open, at version n.
//   - -n: an attempt at version n settled it (attempt.settle).
//   - 0: its dead letter was dismissed.
//   - none: nothing began it, or it is over. For an event of another service the
//     receipt says that it is. For one of this service the row stays until the
//     checkpoint has passed the event and no dead letter or retry names it
//     (dropPassed), so that whoever comes later finds it.
//
// An attempt acts only while the row is at its version. Each claim of an effect
// asks for that in its own statement (fence), and each dispatch in its own
// transaction. Both lock the row, and so does what changes it: whichever is
// first, the other sees what it did. An attempt that finds another version has
// lost, and gets ErrDeliveryLost.
//
// The commands that a reaction answers settle its delivery in their own
// transaction, so nothing can come between the two.
//
// The other way round, nobody moves a delivery at which an attempt has acted that may
// go on. Of its calls each effect says how many belong to attempts that have ended
// (loom_effects.ended). An attempt that has dispatched, or that goes on for a while
// after a call, has a row in loom_delivery_attempts, which it renews. What a process
// that died leaves of both counts for attemptLease. Each attempt ends only its own.
//
// Nobody deletes a delivery's row because of what it has read before: the statement
// says what it relies on, and the row is locked. Whoever parks a dead letter or arms a
// retry changes the row (holds), so the log runner can tell that from its own row
// alone (finishLogged). All others ask for letters, retries and the receipt
// (dropDelivery, dropPassed).
//
// A process without versions writes no row for an event from the log or the bus,
// and its attempt (version 0) has none to lock. It asks in the statements that it
// sends anyway: the claim of an effect, the log lock of a dispatch, the receipt.
// Its retries and redrives have a row at version 1. For an event from the log it does not
// record a dispatch either, for as long as it is young. Whoever pays for that is the one
// that parks the event (unlisted) and the operator who moves it. An instance that has just
// taken over does so too if its process has versions: it cannot know who ran before it.
//
// Two leaders can be at one event, if one was only thought dead. The later one marks the
// checkpoint as it comes there (touchCheckpoint). The earlier one then cannot move the
// checkpoint as if it were alone, and records what it has settled (finishLogged).

// ErrDeliveryLost ends an attempt at a delivery that is no longer its own: the
// delivery was moved to another version (RedriveDeadLetterAs), another attempt
// settled it, its dead letter was dismissed, another leader has passed its
// event, or a redrive lost its claim on the dead letter. The error says which. Once,
// OnceReconciled and Dispatch answer it to a reaction before they do anything.
var ErrDeliveryLost = errors.New("loom: this attempt at a delivery is over")

type lostDelivery struct {
	delivery
	ran       int  // the version of the attempt, 0 without versions
	now       int  // the version that the delivery is, or was settled, at; 0 if unknown
	settled   bool // nothing is left to do for it
	dismissed bool // and settled
	gone      bool // and settled: nothing is left that says how
	passed    bool // another leader has passed its event, and it is not known to be settled
	unclaimed bool // the delivery is as it was, but the dead letter is no longer the redrive's
}

func (e *lostDelivery) Error() string {
	why := fmt.Sprintf("it was moved to version %d", e.now)
	switch {
	case e.dismissed:
		why = "its dead letter was dismissed"
	case e.passed && e.gone:
		why = "another leader has passed its event, and settled it or left it to a dead letter or a retry"
	case e.passed:
		why = "another leader has passed its event, and a redrive or a retry has begun it since"
	case e.gone:
		why = "nothing is left of it, since it was settled or its retry was canceled"
	case e.settled && e.now > 0:
		why = fmt.Sprintf("another attempt has settled it at version %d", e.now)
	case e.settled:
		why = "another attempt has settled it"
	case e.unclaimed:
		why = "the redrive that made it lost its claim on the dead letter"
	}
	at := ""
	if e.ran > 0 {
		at = fmt.Sprintf(", at version %d", e.ran)
	}
	return fmt.Sprintf("%v (event %s, process %s%s): %s", ErrDeliveryLost, e.key(), e.process, at, why)
}

func (e *lostDelivery) Unwrap() error { return ErrDeliveryLost }

// errRowTaken is for a statement of an attempt that has not lost. Its event is from the bus, and its row went just then, along with
// another event that has its number, and another attempt may have written it anew. The same statement again finds that.
var errRowTaken = errors.New("loom: another event with the number of this one was just settled: try again")

// settledDelivery is the loss of an attempt that has nothing left to do, since
// the delivery is settled. It is nil for any other error.
func settledDelivery(err error) *lostDelivery {
	var lost *lostDelivery
	if errors.As(err, &lost) && lost.settled {
		return lost
	}
	return nil
}

// attempt is one run of a delivery, by whoever runs it.
type attempt struct {
	delivery
	c       *Client
	version int           // of its row; 0 has none
	fresh   bool          // it wrote the row, and nobody can have begun before
	began   time.Time     // of that row, or without one when the attempt began
	tried   bool          // another one may have begun it before, on this instance or another
	logged  bool          // the log runner makes it, and not a retry, a redrive or the bus
	settled bool          // the row or the receipt says so already
	done    bool          // its reaction succeeded
	redrive *redriveClaim // what a redrive runs under, else nil: without it the attempt has lost

	mu      sync.Mutex
	claims  map[string]int // of its effects, by key, how often it has claimed them
	id      string         // of its row in loom_delivery_attempts
	listed  bool           // that row may be there
	other   *lostDelivery  // how it lost, once a statement has found that another one settled its delivery
	timer   *time.Timer    // renews it, from the first call or dispatch on
	rested  bool           // it acts no more
	reacted *effectScope   // of its last reaction, whose calls retireEffects keeps

	renewing sync.Mutex // while the row is written by the timer
}

// retireEffects is Client.retireEffects for a delivery that this attempt has
// done: the effects that failed before and that its last reaction did not call
// are superseded.
func (a *attempt) retireEffects(ctx context.Context, q dbConn) error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	es := a.reacted
	a.mu.Unlock()
	if es == nil {
		return nil
	}
	return a.c.retireEffects(ctx, q, es)
}

// attemptLease is how long after its last call, dispatch or renewal an attempt counts
// as under way, if nothing says that it has ended. It renews that for as long as its
// reaction runs, so this is only what a process that died leaves behind.
const attemptLease = time.Minute

// claimed notes a call that the attempt has just claimed.
func (a *attempt) claimed(key string) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.claims == nil {
		a.claims = map[string]int{}
	}
	a.claims[key]++
	a.act()
}

// act has the attempt renewed from now on. The caller has a.mu.
func (a *attempt) act() {
	if a.timer == nil && !a.rested && a.c.isolated == nil {
		a.timer = time.AfterFunc(a.c.attemptLease/4, a.renew)
	}
}

// row is the key of the attempt's own row, and says that it may be there.
func (a *attempt) row() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.id == "" {
		a.id = uuid.NewString()
	}
	a.listed = true
	return a.id
}

// renew says in the store that the attempt is under way. It has a connection of its own, and
// a row apart from that of a dispatch (note), whose transaction may be open for long.
func (a *attempt) renew() {
	a.renewing.Lock()
	defer a.renewing.Unlock()
	a.mu.Lock()
	rested := a.rested
	a.mu.Unlock()
	if rested {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := a.c.writeAttempt(ctx, a.c.db, "true", a.alive(a.row())); err != nil {
		a.c.log.WarnContext(ctx, "an attempt at a delivery was not renewed; it is tried again", "process", a.process, "event", a.key(), "error", err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.listed = true // also if a settlement deleted it meanwhile
	if !a.rested {
		a.timer.Reset(a.c.attemptLease / 4)
	}
}

// writeAttempt writes or renews a row of loom_delivery_attempts if cond holds, and answers
// whether it did. Nothing else writes one, so each that is written has swept those that lapsed,
// in the same transaction, if that is due. The time is that of the statement: a
// transaction can be open for longer than attemptLease.
func (c *Client) writeAttempt(ctx context.Context, q dbStore, cond string, args []any) (bool, error) {
	if err := c.sweepAttemptsDue(ctx, q); err != nil {
		return false, err
	}
	tag, err := q.Exec(ctx, `
		INSERT INTO loom_delivery_attempts (service, process, event_key, attempt, alive_until)
		SELECT $1::text,$2::text,$3::text,$4::text, clock_timestamp() + $5::bigint * interval '1 microsecond' WHERE `+cond+`
		ON CONFLICT (service, process, event_key, attempt) DO UPDATE SET alive_until=EXCLUDED.alive_until`, args...)
	return err == nil && tag.RowsAffected() > 0, err
}

// alive are the arguments of writeAttempt for the attempt's row, or for that of its dispatch.
func (a *attempt) alive(row string) []any {
	return []any{a.c.reg.Service, a.process, a.key(), row, a.c.attemptLease.Microseconds()}
}

// dispatchRow is the key of the row that a dispatch of the attempt writes in its transaction.
func dispatchRow(id string) string { return id + "/dispatch" }

// rest ends the renewal, once the reaction has returned: the attempt acts no more.
func (a *attempt) rest() {
	a.mu.Lock()
	a.rested = true
	if a.timer != nil {
		a.timer.Stop()
	}
	a.mu.Unlock()
	a.renewing.Lock() // one that is under way
	defer a.renewing.Unlock()
}

// unlist deletes the attempt's own rows, if it may have any, and never those of another.
func (a *attempt) unlist(ctx context.Context, q executor) error {
	a.mu.Lock()
	id, listed := a.id, a.listed
	a.mu.Unlock()
	if !listed {
		return nil
	}
	_, err := q.Exec(ctx, `DELETE FROM loom_delivery_attempts WHERE service=$1 AND process=$2 AND event_key=$3 AND attempt IN ($4, $5)`,
		a.c.reg.Service, a.process, a.key(), id, dispatchRow(id))
	return err
}

// over says that the attempt's settlement was committed, its row with it.
func (a *attempt) over() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.claims, a.listed = nil, false
}

// ended notes that this attempt has ended without settling the delivery. It counts
// only its own calls, and only once: if the caller's transaction fails, they lapse.
func (a *attempt) ended(ctx context.Context, q executor) error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	claims := a.claims
	a.claims = nil
	a.mu.Unlock()
	for _, key := range slices.Sorted(maps.Keys(claims)) {
		if _, err := q.Exec(ctx, `
			UPDATE loom_effects SET ended=CASE WHEN ended + $4::int < attempts THEN ended + $4::int ELSE attempts END
			WHERE service=$1 AND scope=$2 AND key=$3`, a.c.reg.Service, a.scope(), key, claims[key]); err != nil {
			return err
		}
	}
	return a.unlist(ctx, q)
}

// leave is the last thing that an attempt does, however it ended: it notes what is
// not noted yet. What cannot be written lapses, and is swept. The sweep is here, and not
// before the reaction: whoever settles the delivery between the last look at it and the
// reaction is not seen by that look, so nothing else may come between the two.
func (a *attempt) leave(ctx context.Context) {
	if a == nil {
		return
	}
	swept := ctx
	a.rest()
	a.mu.Lock()
	if a.done {
		a.claims = nil // the delivery is over, or this event is tried again
	}
	left := len(a.claims) > 0 || a.listed
	a.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if left {
		if err := a.ended(ctx, a.c.db); err != nil {
			a.c.log.WarnContext(ctx, "the end of an attempt at a delivery is not noted: it counts as under way for a while", "process", a.process,
				"event", a.key(), "for", a.c.attemptLease.String(), "error", err)
			return
		}
		a.over()
	}
	if swept.Err() != nil {
		return // the next attempt sweeps
	}
	if err := a.c.sweepAttemptsDue(swept, a.c.db); err != nil {
		a.c.log.WarnContext(swept, "what attempts that died left is not swept; the next sweep does", "error", err)
	}
}

// sweepPage is how many rows of each table one sweep takes away.
const sweepPage = 100

// sweepAttemptsDue is sweepAttempts and sweepDeliveries, a page of each, at most once per attemptLease. Whatever writes a row calls
// it (writeAttempt), so a service whose attempts die each time sweeps too, whoever makes them: the
// log, the bus, a retry or a redrive. Each attempt calls it at its end as well (leave), for what is left where no more are written.
//
// If a page was full the next attempt goes on, and does not wait: an attempt leaves one row or two, so
// they go faster than they come.
func (c *Client) sweepAttemptsDue(ctx context.Context, q dbStore) error {
	if c.isolated != nil {
		return nil
	}
	last, now := c.attemptsSwept.Load(), c.workflowNow().UnixNano()
	if last != 0 && now >= last && now-last <= int64(c.attemptLease) || !c.attemptsSwept.CompareAndSwap(last, now) {
		return nil
	}
	more, err := c.sweepAttempts(ctx, q, sweepPage)
	if err == nil {
		var full bool
		full, err = c.sweepDeliveries(ctx, q, sweepPage)
		more = more || full
	}
	if err != nil || more {
		c.attemptsSwept.CompareAndSwap(now, last)
	}
	return err
}

// sweepAttempts deletes up to most rows of attempts that have lapsed, as a process that died
// leaves them, and waits for nobody. Nobody counts them any more, and one that only stalled writes its row again.
// It answers whether there may be more. The page is read apart (WITH), or PostgreSQL may read it again for each row
// that it compares, and take more than most.
func (c *Client) sweepAttempts(ctx context.Context, q executor, most int) (more bool, err error) {
	tag, err := q.Exec(ctx, `
		WITH page AS (SELECT process, event_key, attempt FROM loom_delivery_attempts WHERE service=$1 AND alive_until <= now()
			LIMIT $2 FOR UPDATE SKIP LOCKED)
		DELETE FROM loom_delivery_attempts WHERE service=$1 AND alive_until <= now() AND (process, event_key, attempt) IN (
			SELECT process, event_key, attempt FROM page)`, c.reg.Service, most)
	return err == nil && tag.RowsAffected() >= int64(most), err
}

// sweepDeliveries deletes up to most rows of deliveries that have no owner: the checkpoint has
// passed the event, or there is a receipt, and no dead letter, retry or attempt under way names
// it. Whoever ends a delivery takes its row along if it can. But a retry can be canceled just
// before the checkpoint passes its event, and then neither of the two does. So nothing relies on the order.
//
// v0.223.0 leaves no receipt as it cancels the retry of another service's event, only the row at version 1.
// If the process declares no version, that row goes too once nothing names it: an attempt from the bus has none there, and
// one that comes later is at version 1 all the same. With versions a bus attempt may rely on its row, which stays.
//
// The first statement only finds them. Each row is then locked and asked about again
// (dropUnneeded), since a letter or a dispatch may have come. One that somebody has is left to the next sweep:
// this may run in a dispatch, which others wait for. The lists of what names a delivery are
// each read once, however many rows there are.
//
// It answers whether there may be more, if it has got anywhere: a page that others hold is not
// looked for again at once.
func (c *Client) sweepDeliveries(ctx context.Context, q dbStore, most int) (more bool, err error) {
	const process, key = `loom_delivery_versions.process`, `loom_delivery_versions.event_key`
	// As receiptBit has them, of an event of another service.
	const named = `rtrim(` + key + `, '0123456789')`
	const seq = `CAST('0' || substr(` + key + `, length(` + named + `) + 1) AS bigint)`
	args, unversioned := []any{c.reg.Service, most}, `''`
	for _, p := range c.reg.Processes {
		if p.Version == 0 && c.newest() {
			args = append(args, p.Name)
			unversioned += fmt.Sprintf(`, $%d`, len(args))
		}
	}
	rows, err := q.Query(ctx, `
		SELECT process, event_key FROM loom_delivery_versions WHERE service=$1::text
			AND CASE WHEN rtrim(event_key, '0123456789')=$1::text || ':' THEN `+deliverySeqSQL+` <=
					coalesce((SELECT global_seq FROM loom_checkpoints c WHERE c.service=$1::text AND c.runner='process:' || `+process+`), 0)
				ELSE version=1 AND process IN (`+unversioned+`)
					OR EXISTS (SELECT 1 FROM loom_dedup d WHERE d.service=$1::text AND d.process=`+process+` AND d.event_key=`+key+`)
					OR EXISTS (SELECT 1 FROM loom_dedup_blocks b WHERE b.service=$1::text AND b.process=`+process+`
						AND b.source=substr(`+key+`, 1, length(`+named+`) - 1) AND `+seq+` > 0 AND b.block=(`+seq+` - 1) / 63
						AND (b.mask & (1::bigint << ((`+seq+` - 1) % 63)::int)) <> 0) END
			AND NOT EXISTS (SELECT 1 FROM loom_timers t WHERE t.service=$1::text AND t.key='`+retryTimerType+`:process:' || `+process+` || '/' || `+key+` AND t.`+isRetry+`)
			AND NOT EXISTS (SELECT 1 FROM loom_delivery_attempts a WHERE a.service=$1::text AND a.process=`+process+` AND a.event_key=`+key+` AND a.alive_until > now())
			AND 'process:' || process || '/' || event_key NOT IN (
				SELECT runner || '/' || coalesce(`+c.letterKey()+`, '') FROM loom_dead_letters
				WHERE service=$1::text AND runner LIKE 'process:%')
			AND '`+retryTimerType+`:process:' || process || '/' || event_key NOT IN (
				SELECT coalesce(`+c.letterRetryKey()+`, '') FROM loom_dead_letters WHERE service=$1::text AND runner='retry')
		LIMIT $2`, args...)
	if err != nil {
		return false, err
	}
	unowned, err := collectRows(rows, scanDelivery)
	if err != nil || len(unowned) == 0 {
		return false, err
	}
	tx, err := q.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	dropped := false
	for _, d := range unowned {
		var version int
		err := tx.QueryRow(ctx, `SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 FOR UPDATE SKIP LOCKED`,
			c.reg.Service, d.process, d.key()).Scan(&version)
		if errors.Is(err, ErrNoRows) {
			continue
		}
		if err == nil {
			var gone bool
			p := c.process(d.process)
			gone, err = c.dropUnneeded(ctx, tx, d, version == 1 && p != nil && p.Version == 0 && c.newest(), true)
			dropped = dropped || gone
		}
		if err != nil {
			return false, err
		}
	}
	return dropped && len(unowned) >= most, tx.Commit(ctx)
}

type attemptKey struct{}

func withAttempt(ctx context.Context, a *attempt) context.Context {
	return context.WithValue(ctx, attemptKey{}, a)
}

func attemptOf(ctx context.Context) *attempt {
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	return a
}

// deliveryState is what the store says of a delivery.
type deliveryState struct {
	version int
	kept    bool // there is a row
	done    bool // there is a receipt
	stands  bool // only from deliveryStateFor
}

func (s deliveryState) over() bool { return s.done || s.kept && s.version <= 0 }

func (c *Client) deliveryState(ctx context.Context, q querier, d delivery) (deliveryState, error) {
	return c.deliveryStateFor(ctx, q, d, nil)
}

// deliveryStateFor also says whether that is the state of a delivery that is still a's, in one statement and without a lock.
func (c *Client) deliveryStateFor(ctx context.Context, q querier, d delivery, a *attempt) (s deliveryState, err error) {
	source, block, mask := receiptBit(d.key())
	var version *int
	args := []any{c.reg.Service, d.process, d.key(), source, block, mask, d.event}
	into, stands := []any{&version, &s.done}, ""
	if a != nil {
		var cond string
		cond, args = a.fenceDelivery(args)
		// What has just gone or changed is seen as it was, or as it is: a lock would see that it was there, and find nothing.
		stands, into = `, `+strings.ReplaceAll(cond, " FOR SHARE", ""), append(into, &s.stands)
	}
	err = q.QueryRow(ctx, `
		SELECT (SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3),
			`+receivedSQL(d, 2, 3, 7, 4, 5, 6)+stands, args...).Scan(into...)
	if version != nil && !d.itself { // else it is that of the log's event of that number
		s.version, s.kept = *version, true
	}
	s.done = s.done && c.foreign(d) // else it is that of an event from the bus of that number
	return s, err
}

// triedDelivery is deliveryState for an event that the log runner may have tried
// before, and whether a dead letter names it, and whether the checkpoint has passed it.
//
// It is one statement: a redrive that settles the delivery deletes the letter and leaves the
// row settled in one transaction, and between two statements neither would be seen.
func (c *Client) triedDelivery(ctx context.Context, d delivery) (s deliveryState, parked, passed bool, err error) {
	var version *int
	err = c.db.QueryRow(ctx, `SELECT (SELECT version FROM loom_delivery_versions WHERE service=$1::text AND process=$2::text AND event_key=$3::text),
		`+c.letterNamesSQL()+`, coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1::text AND runner='process:' || $2::text), 0) >= $4::bigint`,
		c.reg.Service, d.process, d.key(), d.seq).Scan(&version, &parked, &passed)
	if version != nil {
		s.version, s.kept = *version, true
	}
	return s, parked, passed, err
}

// loggedLook is what the store says of a delivery that this leader comes to and that nobody
// is known to have tried.
type loggedLook struct {
	armed   bool // a retry has it
	version *int // of its row, if there is one
	touched bool // another leader has come to its event, or further (touchCheckpoint)
	passed  bool // the checkpoint has passed it
}

// lookLogged is retryArmed for a process without versions, and in the same statement asks
// whether a leader that was only thought dead has come to the event since the takeover.
func (c *Client) lookLogged(ctx context.Context, d delivery) (l loggedLook, err error) {
	var passed, touched int64
	err = c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_timers WHERE service=$1 AND key=$4 AND `+isRetry+`),
		(SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3),
		coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$5), 0),
		coalesce((SELECT failing_seq FROM loom_checkpoints WHERE service=$1 AND runner=$5), 0)`,
		c.reg.Service, d.process, d.key(), retryTimerType+":"+d.scope(), "process:"+d.process).Scan(&l.armed, &l.version, &passed, &touched)
	l.passed, l.touched = passed >= d.seq, touched >= d.seq
	return l, err
}

// lost says why an attempt's statement found that the delivery is no longer its own.
func (a *attempt) lost(ctx context.Context, q querier) error {
	s, err := a.c.deliveryStateFor(ctx, q, a.delivery, a)
	if err != nil {
		return err
	}
	if a.c.foreign(a.delivery) && s.stands {
		// Its row went just then, and maybe there is another one already.
		owns := true
		if a.redrive != nil {
			cond, args := a.redrive.has(2)
			if err := q.QueryRow(ctx, `SELECT $1::text IS NOT NULL AND `+cond, append([]any{a.c.reg.Service}, args...)...).Scan(&owns); err != nil {
				return err
			}
		}
		if owns {
			return errRowTaken
		}
	}
	lost := a.lostTo(s)
	if a.version == 0 && !a.c.foreign(a.delivery) && (!s.kept || s.version == 1) {
		// Its fence asks for the checkpoint too, and nothing else says that this was it.
		passed, err := checkpoint(ctx, q, a.c.reg.Service, "process:"+a.process)
		if err != nil {
			return err
		}
		lost.passed = passed >= a.seq
	}
	if a.c.foreign(a.delivery) && a.redrive != nil && !s.done {
		// That it has no row says nothing: it never had one, or an attempt at another event with its number took that along.
		lost.settled, lost.gone = false, false
	}
	lost.unclaimed = a.redrive != nil && !lost.settled && (lost.now == a.version || !s.kept)
	if lost.settled {
		a.mu.Lock()
		a.other = lost
		a.mu.Unlock()
	}
	return lost
}

// settledByAnother is the loss that lost has found, however the reaction put it, or nil. So the
// error of the reaction is not asked: a caller can get it, and it can answer only once.
func (a *attempt) settledByAnother() *lostDelivery {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.other
}

// stands is nil unless the attempt has lost. In a transaction it holds: until that
// ends nobody can move the delivery.
func (a *attempt) stands(ctx context.Context, q querier) error {
	if a == nil {
		return nil
	}
	cond, args := a.fence(a.c.reg.Service)
	for {
		var stands bool
		if err := q.QueryRow(ctx, `SELECT `+cond, args...).Scan(&stands); err != nil || stands {
			return err
		}
		if err := a.lost(ctx, q); !errors.Is(err, errRowTaken) {
			return err
		}
	}
}

// standsWithoutRow says whether an attempt at an event from the bus goes on though its row is gone: another event with its
// number was settled or dismissed, and that took the row along. Its own receipt is what counts then, as for an attempt that never had a row.
func (a *attempt) standsWithoutRow(ctx context.Context, q querier) (stands bool, err error) {
	if !a.c.foreign(a.delivery) {
		return false, nil
	}
	cond, args := a.fenceDelivery([]any{a.c.reg.Service})
	for {
		if err := q.QueryRow(ctx, `SELECT `+cond, args...).Scan(&stands); err != nil || stands {
			return stands, err
		}
		// It may have waited for a row that went, and not have seen the one that came after it.
		if s, err := a.c.deliveryStateFor(ctx, q, a.delivery, a); err != nil || !s.stands {
			return false, err
		}
	}
}

func (a *attempt) lostTo(s deliveryState) *lostDelivery {
	now := s.version
	if now < 0 {
		now = -now
	}
	return &lostDelivery{delivery: a.delivery, ran: a.version, now: now, settled: s.over() || !s.kept, dismissed: s.kept && s.version == 0,
		gone: !s.kept && !s.done}
}

// fence is the condition of a statement that only an attempt that has not lost may
// complete, and the statement's arguments with those of the condition. $1 is the
// service. It is always true for a call that belongs to no delivery, as in a
// ReplayProcess. A redrive has to have its letter too, and locks that first, as a
// dismissal does.
func (a *attempt) fence(args ...any) (cond string, all []any) {
	if a == nil {
		return "true", args
	}
	if a.redrive != nil {
		has, held := a.redrive.has(len(args) + 1)
		cond, all = a.fenceDelivery(append(args, held...))
		return has + " AND " + cond, all
	}
	return a.fenceDelivery(args)
}

func (a *attempt) fenceDelivery(args []any) (cond string, all []any) {
	n := len(args)
	args = append(args, a.process, a.key())
	if a.itself {
		return a.unreceived("true", "", args, n)
	}
	row := fmt.Sprintf(`FROM loom_delivery_versions WHERE service=$1 AND process=$%d AND event_key=$%d`, n+1, n+2)
	if a.version > 0 {
		// It waits for a move or a settlement under way, and sees what that wrote. An
		// attempt without a row settles with the receipt alone, and leaves this row.
		cond, args = fmt.Sprintf(`EXISTS (SELECT 1 %s AND version=$%d FOR SHARE)`, row, n+3), append(args, a.version)
		if a.service == a.c.reg.Service {
			return cond, args
		}
		return a.unreceived(cond, row, args, n)
	}
	// No row, or one of an attempt at version 1, and if that is just being settled
	// then nothing is left of it to lock: NULL, and the attempt has lost. What was settled
	// before has no row either.
	cond = `(NOT EXISTS (SELECT 1 ` + row + `) OR coalesce((SELECT version ` + row + ` FOR SHARE)=1, false))`
	if a.service == a.c.reg.Service {
		return cond + fmt.Sprintf(` AND coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner='process:' || $%d), 0) < $%d`, n+1, n+3),
			append(args, a.seq)
	}
	return a.unreceived(cond, "", args, n)
}

// unreceived adds to a fence that no attempt has left the receipt of an event of another
// service. $n+1 is the process and $n+2 the event's key. row is that of the attempt, if cond asks for it: it may
// also be gone, if another event with the number has a receipt (standsWithoutRow).
func (a *attempt) unreceived(cond, row string, args []any, n int) (string, []any) {
	source, block, mask := receiptBit(a.key())
	m := len(args)
	if row != "" {
		cond = `(` + cond + ` OR NOT EXISTS (SELECT 1 ` + row + `) AND ` + numberReceivedSQL(n+1, n+2, m+1, m+2, m+3) + `)`
	}
	return cond + ` AND NOT ` + receivedSQL(a.delivery, n+1, n+2, m+4, m+1, m+2, m+3), append(args, source, block, mask, a.event)
}

// attemptDispatch is a dispatch that a reaction makes with its own context. An
// attempt that has a row notes it there. For one without, lockLog asks the store what
// became of the delivery, and a dispatch that appends nothing asks by itself.
type attemptDispatch struct {
	a     *attempt
	asked bool      // in the transaction under way
	began time.Time // that transaction
}

type attemptDispatchKey struct{}

func attemptDispatchOf(ctx context.Context) *attemptDispatch {
	d, _ := ctx.Value(attemptDispatchKey{}).(*attemptDispatch)
	return d
}

// ask sends the statement that locked begins, which answers a text, with the fence of
// an attempt without a row.
func (d *attemptDispatch) ask(ctx context.Context, q dbStore, locked string) error {
	cond, args := d.a.fence(d.a.c.reg.Service)
	row := fmt.Sprintf(`EXISTS (SELECT 1 FROM loom_delivery_versions WHERE service=$1 AND process=$%d AND event_key=$%d)`, len(args)+1, len(args)+2)
	var ignored any
	var holds, kept bool
	if err := q.QueryRow(ctx, `SELECT `+locked+`, `+cond+`, `+row, append(args, d.a.process, d.a.key())...).Scan(&ignored, &holds, &kept); err != nil {
		return err
	}
	d.asked = true
	if !holds {
		return d.a.lost(ctx, q)
	}
	if !kept && !d.a.c.foreign(d.a.delivery) && d.a.c.workflowNow().Sub(d.a.began) < d.a.c.attemptLease/4 {
		// Nobody else has the event but a leader that took this one for dead, and it has
		// left nothing yet. That costs no statement: the attempt is listed if it goes on for
		// a while from now, and until then what that leader leaves speaks for it (unlisted).
		return nil
	}
	return d.note(ctx, q)
}

// note records, in the transaction of the dispatch, that there is one, unless the
// attempt has lost: see attempt.ended. The bus can deliver an event twice at a time, and
// nothing but this says that one of the two has dispatched.
func (d *attemptDispatch) note(ctx context.Context, q dbStore) error {
	a := d.a
	cond, args := a.fence(a.alive(dispatchRow(a.row()))...)
	wrote, err := a.c.writeAttempt(ctx, q, cond, args)
	if err != nil {
		return err
	}
	if !wrote {
		return a.lost(ctx, q)
	}
	d.asked = true
	return nil
}

// commits notes the dispatch again if its transaction has been open for long: what it noted
// first may lapse as it commits, or is not there. The renewal does not do on SQLite, where
// nothing else can write until then.
func (d *attemptDispatch) commits(ctx context.Context, q dbStore) error {
	if d.a.c.workflowNow().Sub(d.began) < d.a.c.attemptLease/4 {
		return nil
	}
	return d.note(ctx, q)
}

// fenceDispatch prepares a dispatch that a reaction makes with its own context. The attempt
// is renewed from here on, and not only once the dispatch has committed.
func (c *Client) fenceDispatch(ctx context.Context) (context.Context, error) {
	a := attemptOf(ctx)
	if a == nil {
		return ctx, nil
	}
	a.mu.Lock()
	a.act()
	a.mu.Unlock()
	d := &attemptDispatch{a: a}
	if a.c == c {
		return context.WithValue(ctx, attemptDispatchKey{}, d), nil
	}
	// into another service's store, so not in its transaction
	ctx = context.WithValue(ctx, attemptDispatchKey{}, (*attemptDispatch)(nil))
	if a.version == 0 {
		return ctx, d.ask(ctx, a.c.db, `''`)
	}
	return ctx, d.note(ctx, a.c.db)
}

// answer dispatches the commands that a reaction answered. They settle its delivery:
// from then on no other attempt runs it, and it cannot be moved. But one of this
// service's own events that has no row is settled by the checkpoint, which the log
// runner writes next.
func (c *Client) answer(ctx context.Context, cmds []Command) error {
	es, _ := ctx.Value(effectScopeKey{}).(*effectScope)
	if es == nil || es.a == nil || len(cmds) == 0 || es.a.version == 0 && !c.foreign(es.a.delivery) {
		return c.Dispatch(ctx, cmds...)
	}
	err := c.dispatch(ctx, es.a.settle, nil, cmds...)
	// Not if the commands' idempotency key says that they ran before: the try that found that
	// settled nothing, and what one before it settled was rolled back.
	key, _ := ctx.Value(idempotencyKey{}).(*idempotency)
	if err == nil && (key == nil || !key.replayed) {
		es.a.settled = true
		es.a.over()
	}
	return err
}

// settle records in tx that the attempt finished its delivery, unless it has lost.
func (a *attempt) settle(ctx context.Context, tx Tx) error {
	if a.settled {
		return nil
	}
	service := a.c.reg.Service
	if a.version == 0 {
		if err := a.receive(ctx, tx); err != nil {
			return err
		}
		return a.unlist(ctx, tx)
	}
	sql := `UPDATE loom_delivery_versions SET version=-version WHERE service=$1 AND process=$2 AND event_key=$3 AND version=$4`
	if a.service != service {
		sql = `DELETE FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 AND version=$4`
	}
	tag, err := tx.Exec(ctx, sql, service, a.process, a.key(), a.version)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		if stands, err := a.standsWithoutRow(ctx, tx); err != nil {
			return err
		} else if !stands {
			return a.lost(ctx, tx)
		}
	}
	if err := a.unlist(ctx, tx); err != nil {
		return err
	}
	if a.service != service {
		// The row is this attempt's now. One without a row that has settled the delivery has
		// left only the receipt, maybe just now: whoever writes that second has lost.
		source, block, mask := receiptBit(a.key())
		wrote, err := writeReceipt(ctx, tx, a.delivery, `NOT `+receivedSQL(a.delivery, 2, 3, 7, 4, 5, 6), service, a.process, a.key(), source, block, mask, a.event)
		if err == nil && !wrote {
			err = a.lost(ctx, tx)
		}
		return err
	}
	return nil
}

// receive writes the receipt of an attempt without a row, for an event of another
// service, unless one is there. One of this service has its checkpoint.
func (a *attempt) receive(ctx context.Context, q dbConn) error {
	service := a.c.reg.Service
	if !a.c.foreign(a.delivery) {
		return nil
	}
	// Not whether a redrive has its letter: it has just deleted that in this transaction
	// (redriveClaim.settle), or has asked as this began (ownsLetter).
	cond, args := a.fenceDelivery([]any{service, a.process, a.key()})
	for range 2 {
		if wrote, err := writeReceipt(ctx, q, a.delivery, cond, args...); err != nil || wrote {
			return err
		}
		if stands, err := a.standsWithoutRow(ctx, q); err != nil {
			return err
		} else if !stands {
			break
		}
	}
	return a.lost(ctx, q)
}

// closeDelivery ends in tx what a redrive or a retry of a delivery leaves, once
// its letter or timer is deleted there: it settles the delivery if the attempt has
// not, and drops the row if nobody needs it any more. It takes the checkpoint's row
// first, as the process does when it passes the event.
func (a *attempt) closeDelivery(ctx context.Context, tx Tx) error {
	if a.c.foreign(a.delivery) {
		if a.settled { // it has its receipt, but one that parked just then may have left a row
			return a.c.dropDelivery(ctx, tx, a.delivery, false)
		}
		return a.settle(ctx, tx)
	}
	passed, err := a.c.lockCheckpoint(ctx, tx, a.process)
	if err != nil {
		return err
	}
	if err := a.settle(ctx, tx); err != nil {
		return err
	}
	if err := a.dropUnlisted(ctx, tx); err != nil {
		return err
	}
	return a.c.dropPassed(ctx, tx, a.process, passed)
}

func (c *Client) lockCheckpoint(ctx context.Context, tx Tx, process string) (passed int64, err error) {
	err = tx.QueryRow(ctx, `SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$2 FOR UPDATE`,
		c.reg.Service, "process:"+process).Scan(&passed)
	if errors.Is(err, ErrNoRows) {
		err = nil
	}
	return passed, err
}

// deliverySeqSQL is the position in the log of a delivery's event, which is one of the service $1.
const deliverySeqSQL = `CAST(substr(loom_delivery_versions.event_key, length($1::text)+2) AS bigint)`

// dropPassed removes the rows of a process's settled and dismissed deliveries that
// its checkpoint has passed, but for those that a dead letter or a retry still
// names: it would run the delivery again. Whoever settles one of the service's own
// events sweeps so, and thus what a build without versions passed goes too.
func (c *Client) dropPassed(ctx context.Context, q executor, process string, passed int64) error {
	const key, seq = `loom_delivery_versions.event_key`, deliverySeqSQL
	_, err := q.Exec(ctx, `
		DELETE FROM loom_delivery_versions WHERE service=$1::text AND process=$2::text AND version <= 0
			AND CASE WHEN rtrim(event_key, '0123456789')=$1::text || ':' THEN `+seq+` <= $3::bigint ELSE false END
			AND event_key NOT IN (SELECT coalesce(`+c.letterKey()+`, '') FROM loom_dead_letters WHERE service=$1::text AND runner='process:' || $2::text)
			AND NOT EXISTS (SELECT 1 FROM loom_dead_letters l WHERE l.service=$1::text AND l.runner='retry'
				AND `+c.letterRetryKey()+`='`+retryTimerType+`:process:' || $2::text || '/' || `+key+`)
			AND NOT EXISTS (SELECT 1 FROM loom_timers t WHERE t.service=$1::text AND t.key='`+retryTimerType+`:process:' || $2::text || '/' || `+key+` AND t.`+isRetry+`)`,
		c.reg.Service, process, passed)
	return err
}

// holds changes the row of the attempt's delivery in tx, for a dead letter or a retry
// that the attempt leaves there: whoever wrote the row no longer has it alone
// (finishLogged). The log runner also marks the checkpoint, which it moves
// first. It answers ErrDeliveryLost if the attempt has lost.
func (a *attempt) holds(ctx context.Context, tx dbStore) error {
	if a == nil {
		return nil
	}
	if a.version == 0 && a.c.foreign(a.delivery) {
		return nil
	}
	if (a.logged || a.version == 0) && a.service == a.c.reg.Service { // before the row, as whoever settles it
		if err := a.c.touchCheckpoint(ctx, tx, a.delivery); err != nil {
			return err
		}
	}
	if a.version == 0 {
		return a.unlisted(ctx, tx)
	}
	for {
		tag, err := tx.Exec(ctx, `UPDATE loom_delivery_versions SET began_at=began_at + interval '1 microsecond'
			WHERE service=$1 AND process=$2 AND event_key=$3 AND version=$4`, a.c.reg.Service, a.process, a.key(), a.version)
		if err != nil {
			return err
		}
		if tag.RowsAffected() > 0 {
			break
		}
		if stands, err := a.standsWithoutRow(ctx, tx); err != nil || stands {
			return err
		}
		if err := a.lost(ctx, tx); !errors.Is(err, errRowTaken) {
			return err // else what it leaves would not be written, and the bus goes by the number
		}
	}
	if a.logged && a.service == a.c.reg.Service && a.c.tookOverLately() {
		return a.unlisted(ctx, tx) // the leader before may have run without versions
	}
	return nil
}

// touchCheckpoint marks that a leader has come to the event of a delivery, or left a dead
// letter or a retry of it, while the checkpoint is before that. Another one that still
// reacts to it, and was thought dead, finds the mark as it moves the checkpoint
// (passUntouched). The mark stays until the checkpoint has passed the event that is furthest
// on (keepsTouch). A new leader reads it with its checkpoint, or as it asks for a
// retry, and so learns of an event that was logged since it took over (lookLogged). A
// projection has its failing event there.
func (c *Client) touchCheckpoint(ctx context.Context, q querier, d delivery) error {
	var seq int64
	err := q.QueryRow(ctx, `
		INSERT INTO loom_checkpoints AS c (service, runner, global_seq, failing_seq) VALUES ($1,$2,0,$3)
		ON CONFLICT (service, runner) DO UPDATE SET failing_seq=CASE WHEN c.failing_seq > EXCLUDED.failing_seq THEN c.failing_seq ELSE EXCLUDED.failing_seq END WHERE c.global_seq < EXCLUDED.failing_seq
		RETURNING global_seq`, c.reg.Service, "process:"+d.process, d.seq).Scan(&seq)
	if errors.Is(err, ErrNoRows) {
		return nil
	}
	return err
}

// unlistedAttempt is in loom_delivery_attempts for all attempts without versions that may
// be under way at an event and have dispatched without a record.
const unlistedAttempt = "unlisted"

// unlisted says, with the dead letter or the retry that an attempt leaves which has no
// versions, or whose instance has just taken over (tookOverLately), that others may be under way which nothing speaks for: a leader whose connection broke,
// and which this one has replaced. It can have dispatched without a record only while it was
// younger than a quarter of attemptLease (attemptDispatch.ask), and is listed after another
// quarter. So a move that waits for this row, which nobody renews, finds that it is listed
// or has ended. One that stalled before its attempt began, and begins it later, can be missed: ADR 0022
// has that among the known limits.
//
// Each one takes a few away that have lapsed, more than it adds. So however many events a
// leader parks, there are never more than those of the last minute, and what was there before.
func (a *attempt) unlisted(ctx context.Context, q dbStore) error {
	if _, err := a.c.writeAttempt(ctx, q, "true", a.alive(unlistedAttempt)); err != nil {
		return err
	}
	_, err := a.c.sweepAttempts(ctx, q, 4)
	return err
}

// dropUnlisted deletes that row with the settlement: a settled delivery is not moved.
func (a *attempt) dropUnlisted(ctx context.Context, q executor) error {
	_, err := q.Exec(ctx, `DELETE FROM loom_delivery_attempts WHERE service=$1 AND process=$2 AND event_key=$3 AND attempt=$4`,
		a.c.reg.Service, a.process, a.key(), unlistedAttempt)
	return err
}

// dropDelivery deletes the row of a delivery that nobody needs any more, and is the only
// one that does so for a row that the caller has not just settled itself. It locks the
// row first. What parks a letter or arms a retry changes that row, so the second
// statement sees all of them, and nobody adds one before tx ends. Then the row goes if
//
//   - the delivery is of another service's event and has its receipt, or
//   - its process has passed the event, or the event is gone from the log, and
//     neither a dead letter nor a retry names it.
//
// canceled is for a delivery whose retry an operator canceled, in tx or before (sweepDeliveries): one of another
// service's event goes without a receipt then, if no letter has it. Nothing is left that
// would run it, nor take its row away. If the bus brings the event again it begins anew,
// at the version of its effects if it has any.
func (c *Client) dropDelivery(ctx context.Context, tx Tx, d delivery, canceled bool) error {
	_, err := c.dropUnneeded(ctx, tx, d, canceled, false)
	return err
}

// dropUnneeded is dropDelivery, and answers whether the row went. For the sweep (swept) it
// stays also while an attempt is on record as under way: a dispatch notes that under a lock on the row.
func (c *Client) dropUnneeded(ctx context.Context, tx Tx, d delivery, canceled, swept bool) (gone bool, err error) {
	var version int
	err = tx.QueryRow(ctx, `SELECT version FROM loom_delivery_versions WHERE service=$1 AND process=$2 AND event_key=$3 FOR UPDATE`,
		c.reg.Service, d.process, d.key()).Scan(&version)
	if errors.Is(err, ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	args := []any{c.reg.Service, d.process, d.key()}
	unnamed := `NOT ` + c.letterNamesSQL() + ` AND NOT EXISTS (SELECT 1 FROM loom_timers WHERE service=$1::text AND key='` + retryTimerType + `:process:' || $2::text || '/' || $3::text AND ` + isRetry + `)`
	var over string
	if d.service == c.reg.Service {
		args = append(args, d.seq)
		over = `(coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1::text AND runner='process:' || $2::text), 0) >= $4::bigint
			OR NOT EXISTS (SELECT 1 FROM loom_events WHERE service=$1::text AND global_seq=$4::bigint)) AND ` + unnamed
	} else {
		_, block, mask := receiptBit(d.key())
		args = append(args, d.service, block, mask, canceled)
		over = `(EXISTS (SELECT 1 FROM loom_dedup WHERE service=$1::text AND process=$2::text AND event_key=$3::text)
			OR EXISTS (SELECT 1 FROM loom_dedup_blocks WHERE service=$1::text AND process=$2::text AND source=$4::text AND block=$5::bigint AND (mask & $6::bigint)<>0)
			OR $7::bool AND version > 0 AND ` + unnamed + `)`
	}
	if swept {
		over += ` AND NOT EXISTS (SELECT 1 FROM loom_delivery_attempts WHERE service=$1::text AND process=$2::text AND event_key=$3::text AND alive_until > now())`
	}
	tag, err := tx.Exec(ctx, `DELETE FROM loom_delivery_versions WHERE service=$1::text AND process=$2::text AND event_key=$3::text AND `+over, args...)
	return err == nil && tag.RowsAffected() > 0, err
}

// dropDeliveryNow is dropDelivery by itself.
func (c *Client) dropDeliveryNow(ctx context.Context, d delivery) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.dropDelivery(ctx, tx, d, false); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// letterNamesSQL says whether a dead letter names a delivery to $2 in the service $1:
// $3 is its key.
func (c *Client) letterNamesSQL() string {
	return `EXISTS (SELECT 1 FROM loom_dead_letters WHERE service=$1::text AND (runner='process:' || $2::text AND ` + c.letterIs(3) + `
			OR runner='retry' AND ` + c.letterRetryKey() + `='` + retryTimerType + `:process:' || $2::text || '/' || $3::text))`
}

// waitForUnversioned waits until every statement and dispatch has ended that could
// have asked for a delivery's row before there was one, and holds up new ones until
// tx ends. Whoever moves a delivery calls it once that has a row, and before it reads
// anything that it decides by: an attempt without versions locks no row, only the table,
// and does that before it looks. That there is a row says nothing of when it came. Nothing
// else in loom takes this lock, and a move is rare.
func (c *Client) waitForUnversioned(ctx context.Context, tx Tx) error {
	lctx, cancel := context.WithTimeout(ctx, c.logLockWait)
	defer cancel()
	if _, err := tx.Exec(lctx, `LOCK TABLE loom_delivery_versions IN EXCLUSIVE MODE`); err != nil {
		return fmt.Errorf("waiting for the dispatches under way: %w", err)
	}
	return nil
}

// beginDelivery answers the reaction that a delivery runs with, and the attempt to
// run it. If the process declares versions, or begins names one, it records the
// version first: that of the row if there is one, else that of the effects that the
// delivery left, else begins, and 0 for that is a new delivery. at is nil if no
// reaction fits the version and the event, which is the type. A delivery that is settled or dismissed answers ErrDeliveryLost.
//
// may is what a new row takes: see mayBegin.
func (c *Client) beginDelivery(ctx context.Context, p *ReactorDef, d delivery, event string, begins int, may mayBegin) (at *ReactorDef, a *attempt, err error) {
	if d.itself {
		return c.beginItself(ctx, p, d, event, max(begins, p.Version))
	}
	if p.Version == 0 && begins == 0 && contains(p.Events, event) {
		return p, &attempt{delivery: d, c: c, began: c.workflowNow()}, nil
	}
	if begins == 0 {
		begins = max(p.Version, 1)
	}
	if a, err = c.pinDelivery(ctx, d, begins, may); err != nil {
		return nil, nil, err
	}
	return p.reactionTo(a.version, event), a, nil
}

// beginItself is beginDelivery for one that has no row (delivery.itself). It runs with the version
// of the effects that it left, else said. The attempt has no version, but if no reaction fits it says which.
func (c *Client) beginItself(ctx context.Context, p *ReactorDef, d delivery, event string, said int) (at *ReactorDef, a *attempt, err error) {
	a = &attempt{delivery: d, c: c, began: c.workflowNow()}
	if p != nil && said == 0 && contains(p.Events, event) {
		return p, a, nil
	}
	version, err := c.startedAt(ctx, d, said)
	if err != nil {
		return nil, nil, err
	}
	// Last, since the delivery can be settled or dismissed until then.
	if s, err := c.deliveryState(ctx, c.db, d); err != nil {
		return nil, nil, err
	} else if s.over() {
		return nil, nil, a.lostTo(s)
	}
	if p != nil {
		version = max(version, 1)
		at = p.reactionTo(version, event)
	}
	if at == nil {
		a.version = version
	}
	return at, a, nil
}

// mayBegin is the condition under which an attempt may write the row of its delivery,
// with arguments that are numbered from next. An attempt can stall for as long as it
// takes another one to settle the delivery, and what says so to go: a leader until its
// checkpoint has passed the event, a retry or a redrive until its claim has lapsed.
// Without the condition it would begin the delivery anew. The condition locks what it
// reads, so it also sees what is just being written. nil is for the bus, where the
// receipt says it (pinDelivery).
type mayBegin func(next int) (cond string, args []any)

// notPassed is for the log runner: the checkpoint has not passed the event.
func (d delivery) notPassed(next int) (string, []any) {
	return fmt.Sprintf(`coalesce((SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$%d FOR SHARE), 0) < $%d`, next, next+1),
		[]any{"process:" + d.process, d.seq}
}

// claimed is for a retry: its timer is as the claim left it.
func (d dueTimer) claimed(next int) (string, []any) {
	return fmt.Sprintf(`EXISTS (SELECT 1 FROM loom_timers WHERE service=$1 AND key=$%d AND fire_at=$%d AND command=$%d FOR SHARE)`, next, next+1, next+2),
		[]any{d.key, d.leasedAt, d.cmd}
}

// claimed is for a redrive: its letter is there, and it has the claim.
func (r redriveClaim) claimed(next int) (string, []any) { return r.locked(next, "FOR SHARE") }

// has is claimed for what the reaction of the redrive does. A dispatch can be open for long,
// so the lock keeps the letter from being dismissed, and not the redrive from renewing its claim.
func (r redriveClaim) has(next int) (string, []any) { return r.locked(next, "FOR KEY SHARE") }

func (r redriveClaim) locked(next int, lock string) (string, []any) {
	return fmt.Sprintf(`EXISTS (SELECT 1 FROM loom_dead_letters WHERE service=$1 AND id=$%d AND redrive_claim=$%d %s)`, next, next+1, lock),
		[]any{r.id, r.token}
}

// pinDelivery is beginDelivery for a delivery that has a row, or is to have one.
func (c *Client) pinDelivery(ctx context.Context, d delivery, begins int, may mayBegin) (a *attempt, err error) {
	if d.service != c.reg.Service && c.deliveries.mayBeForeign(d.process) != 0 {
		// A consumer may just be reading that the process has no row, and would not see this one.
		defer c.deliveries.expectForeign(d.process)
	}
	a = &attempt{delivery: d, c: c}
	if err := c.keepVersionFloor(ctx); err != nil {
		return nil, err
	}
	a.began = c.workflowNow().Truncate(time.Microsecond)
	args := []any{c.reg.Service, d.process, d.key(), begins, a.began, d.scope()}
	cond := "true"
	if may != nil {
		var more []any
		cond, more = may(len(args) + 1)
		args = append(args, more...)
	}
	for try := range 3 {
		err = c.db.QueryRow(ctx, `
			INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at)
			SELECT $1::text, $2::text, $3::text,
				coalesce((SELECT max(coalesce(definition_version, 1)) FROM loom_effects WHERE service=$1 AND scope=$6), $4::int), $5::timestamptz
			WHERE `+cond+`
			ON CONFLICT DO NOTHING RETURNING version`, args...).Scan(&a.version)
		if err != nil && !errors.Is(err, ErrNoRows) {
			return nil, fmt.Errorf("loom: recording the version of a delivery to %s: %w", d.process, err)
		}
		a.fresh = err == nil
		if a.fresh && d.service == c.reg.Service {
			return a, nil
		}
		// Somebody began it. Or, for an event of another service, an attempt that
		// settled it a moment ago has left its receipt and no row.
		s, err := c.deliveryState(ctx, c.db, d)
		if err != nil {
			return nil, err
		}
		if a.fresh && s.done {
			if err := c.dropDeliveryNow(ctx, d); err != nil {
				return nil, err
			}
		}
		if s.over() || may != nil && !s.kept && !c.foreign(d) {
			return nil, a.lostTo(s)
		}
		if may != nil && !s.kept && try == 2 {
			// The letter or the retry is gone. Or it is there, and each time an attempt at another event with that number took the row: that settles nothing.
			cond, more := may(2)
			var there bool
			if err := c.db.QueryRow(ctx, `SELECT $1::text IS NOT NULL AND `+cond, append([]any{c.reg.Service}, more...)...).Scan(&there); err != nil {
				return nil, err
			} else if !there {
				return nil, a.lostTo(s)
			}
			return nil, fmt.Errorf("%w (event %s, process %s): others take its row all the time: try again", ErrDeliveryLost, d.key(), d.process)
		}
		if s.kept {
			a.version = s.version
			return a, nil
		}
	}
	return nil, fmt.Errorf("loom: the version of delivery %s to %s changes all the time", d.key(), d.process)
}

// resumeDelivery is beginDelivery for a redrive or a retry, which goes on with what
// began before: said is the version that its letter or record names, and 1 stands
// for none, also on a build without versions. p is nil if the build has no such
// process, and then at is nil and the version 0 if none is known.
func (c *Client) resumeDelivery(ctx context.Context, p *ReactorDef, d delivery, event string, said int, may mayBegin) (at *ReactorDef, a *attempt, err error) {
	s, err := c.deliveryState(ctx, c.db, d)
	if err != nil {
		return nil, nil, err
	}
	a = &attempt{delivery: d, c: c, version: s.version}
	switch {
	case s.over():
		return nil, nil, a.lostTo(s)
	case d.itself:
		if p != nil && p.Version > 0 {
			said = max(said, 1)
		}
		return c.beginItself(ctx, p, d, event, said)
	case !s.kept && p != nil:
		return c.beginDelivery(ctx, p, d, event, max(said, 1), may)
	case !s.kept:
		if a.version, err = c.startedAt(ctx, d, said); err == nil && a.version > 0 {
			a, err = c.pinDelivery(ctx, d, a.version, may)
		}
		return nil, a, err
	}
	return p.reactionTo(a.version, event), a, nil
}

// eventDelivery is the delivery of an event to the process of a runner that has just been handed
// it. So if its type is another service's, the bus brought it (delivery.itself).
func (c *Client) eventDelivery(runner string, evt *Event) delivery {
	def := c.reg.eventDef(evt.Type)
	id, unsure := eventID(evt)
	return delivery{process: strings.TrimPrefix(runner, "process:"), service: evt.Service, seq: evt.GlobalSeq, event: id, unsure: unsure,
		itself: evt.Service == c.reg.Service && def != nil && def.Service != ""}
}

func (d delivery) key() string { return d.service + ":" + strconv.FormatInt(d.seq, 10) }

// scope is that of the delivery's effects.
func (d delivery) scope() string { return "process:" + d.process + "/" + d.key() }
