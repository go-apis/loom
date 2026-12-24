package loom

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
)

// The durable state of held resources (spec §6.1). Every function that takes
// a Tx belongs to its caller's transaction. None calls a driver. Within one
// transaction lock the binding first, then the loop instance, the named
// resource and its attempts.

const (
	resourceHold    = "hold"
	resourceRelease = "release"

	resourceRequested   = "requested"
	resourceStarting    = "starting"
	resourceUnknown     = "unknown"
	resourceStartFailed = "start_failed"
	resourceStopping    = "stopping"
	resourceReleased    = "released"

	resourceCleanup = "cleanup"
	resourceAdopt   = "adopt"
)

var (
	errResourceBarred = errors.New("loom: resource holds are barred, or the barrier changed since it was read")
	errResourceEnding = errors.New("loom: the loop is ending and opens no resource")
)

// resourceAttempt is one loom_resources row. ref is the handle's private
// backend identity: the rest of the handle is the attempt's own key.
type resourceAttempt struct {
	installation, incarnation uuid.UUID
	instance                  loopInstance
	name                      string
	attempt                   int
	seq                       int64
	driver, outside           string
	ownerDigest, specDigest   string
	spec                      json.RawMessage
	desired, status           string
	ref                       json.RawMessage
	last                      *ResourceStatus
	err                       string
	startTries, stopTries     int
	retryAt                   *time.Time
	firstStartAt, firstStopAt *time.Time
	observedAt                *time.Time
	observationRev            int64
	uncertainStart            bool
	claimID                   *uuid.UUID
	claimEpoch                int64
	claimedBy                 *string
	leaseUntil                *time.Time
	openedAt                  time.Time
	startedAt, endedAt        *time.Time
	notes                     []ResourceNote
}

const resourceAttemptColumns = `installation, incarnation, aggregate_type, namespace, aggregate_id, name, attempt, seq,
	driver, outside, owner_digest, spec_digest, spec, desired, status, handle, last, error, start_tries, stop_tries,
	retry_at, first_start_at, first_stop_at, observed_at, observation_rev, uncertain_start,
	claim_id, claim_epoch, claimed_by, lease_until, opened_at, started_at, ended_at, notes`

func scanResourceAttempt(row ScanRow) (resourceAttempt, error) {
	var a resourceAttempt
	var spec, ref, last, notes []byte
	if err := row.Scan(&a.installation, &a.incarnation, &a.instance.aggregate, &a.instance.namespace, &a.instance.id, &a.name, &a.attempt, &a.seq,
		&a.driver, &a.outside, &a.ownerDigest, &a.specDigest, &spec, &a.desired, &a.status, &ref, &last, &a.err, &a.startTries, &a.stopTries,
		&a.retryAt, &a.firstStartAt, &a.firstStopAt, &a.observedAt, &a.observationRev, &a.uncertainStart,
		&a.claimID, &a.claimEpoch, &a.claimedBy, &a.leaseUntil, &a.openedAt, &a.startedAt, &a.endedAt, &notes); err != nil {
		return a, err
	}
	a.spec, a.ref = spec, ref
	if len(last) > 0 {
		if err := json.Unmarshal(last, &a.last); err != nil {
			return a, err
		}
	}
	return a, json.Unmarshal(notes, &a.notes)
}

func (c *Client) queryResourceAttempts(ctx context.Context, q querier, where string, args ...any) ([]resourceAttempt, error) {
	rows, err := q.Query(ctx, `SELECT `+resourceAttemptColumns+` FROM loom_resources WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []resourceAttempt
	for rows.Next() {
		a, err := scanResourceAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

const resourceInstanceIs = `installation=$1 AND service=$2 AND aggregate_type=$3 AND namespace=$4 AND aggregate_id=$5`

func (c *Client) resourceInstanceArgs(in loopInstance, more ...any) []any {
	return append([]any{c.resourceInstallationID, c.reg.Service, in.aggregate, in.namespace, in.id}, more...)
}

// resourceAttempts reads an instance's attempts in the order they opened.
func (c *Client) resourceAttempts(ctx context.Context, q querier, in loopInstance) ([]resourceAttempt, error) {
	return c.queryResourceAttempts(ctx, q, resourceInstanceIs+` ORDER BY seq`, c.resourceInstanceArgs(in)...)
}

const resourceAttemptIs = resourceInstanceIs + ` AND incarnation=$6 AND name=$7 AND attempt=$8`

func (c *Client) resourceAttemptArgs(a resourceAttempt, more ...any) []any {
	return append(c.resourceInstanceArgs(a.instance, a.incarnation, a.name, a.attempt), more...)
}

func (a resourceAttempt) key(service string) ResourceKey {
	return ResourceKey{
		Scope: ResourceScope{InstallationID: a.installation.String(), Service: service, Driver: a.driver},
		Name:  a.outside, OwnerDigest: a.ownerDigest, SpecDigest: a.specDigest,
	}
}

func (c *Client) insertResourceAttempt(ctx context.Context, tx Tx, a resourceAttempt) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_resources (installation, service, aggregate_type, namespace, aggregate_id, incarnation, name, attempt,
			seq, driver, outside, owner_digest, spec_digest, spec, desired, status, handle, opened_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,clock_timestamp())`,
		c.resourceAttemptArgs(a, a.seq, a.driver, a.outside, a.ownerDigest, a.specDigest, string(a.spec), a.desired, a.status, jsonText(a.ref))...)
	return err
}

// jsonText binds JSON as text on both stores, and none as NULL.
func jsonText(raw []byte) *string {
	if len(raw) == 0 {
		return nil
	}
	text := string(raw)
	return &text
}

// lockResourceInstance takes the instance's counter row, creating it first.
// It serializes openings and endings of one loop instance.
func (c *Client) lockResourceInstance(ctx context.Context, tx Tx, in loopInstance) (seq, ending int64, err error) {
	if _, err = tx.Exec(ctx, `
		INSERT INTO loom_resource_instances (installation, service, aggregate_type, namespace, aggregate_id)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, c.resourceInstanceArgs(in)...); err != nil {
		return 0, 0, err
	}
	err = tx.QueryRow(ctx, `SELECT last_seq, ending_generation FROM loom_resource_instances WHERE `+resourceInstanceIs+` FOR UPDATE`,
		c.resourceInstanceArgs(in)...).Scan(&seq, &ending)
	return seq, ending, err
}

func (c *Client) nextResourceSeq(ctx context.Context, tx Tx, in loopInstance) (int64, error) {
	seq, _, err := c.lockResourceInstance(ctx, tx, in)
	if err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, `UPDATE loom_resource_instances SET last_seq=$6 WHERE `+resourceInstanceIs, c.resourceInstanceArgs(in, seq+1)...)
	return seq + 1, err
}

// resourceMark is what outlives a named resource's attempts: the number of
// the last one, and the administrative barrier on new holds.
type resourceMark struct {
	lastAttempt int
	barred      bool
	generation  int64 // of the barrier: it counts every set and clear
}

func (c *Client) readResourceMark(ctx context.Context, q querier, in loopInstance, name string) (resourceMark, error) {
	return c.scanResourceMark(ctx, q, in, name, "")
}

func (c *Client) scanResourceMark(ctx context.Context, q querier, in loopInstance, name, lock string) (m resourceMark, err error) {
	err = q.QueryRow(ctx, `SELECT last_attempt, barred, barrier_generation FROM loom_resource_owners
		WHERE `+resourceInstanceIs+` AND name=$6`+lock, c.resourceInstanceArgs(in, name)...).Scan(&m.lastAttempt, &m.barred, &m.generation)
	if errors.Is(err, ErrNoRows) {
		err = nil
	}
	return m, err
}

func (c *Client) lockResourceMark(ctx context.Context, tx Tx, in loopInstance, name string) (resourceMark, error) {
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_resource_owners (installation, service, aggregate_type, namespace, aggregate_id, name)
		VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, c.resourceInstanceArgs(in, name)...); err != nil {
		return resourceMark{}, err
	}
	return c.scanResourceMark(ctx, tx, in, name, " FOR UPDATE")
}

// raiseResourceAttempt moves the high-water mark up to attempt, never down.
func (c *Client) raiseResourceAttempt(ctx context.Context, tx Tx, in loopInstance, name string, attempt int) error {
	if _, err := c.lockResourceMark(ctx, tx, in, name); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE loom_resource_owners SET last_attempt=$7 WHERE `+resourceInstanceIs+` AND name=$6 AND last_attempt<$7`,
		c.resourceInstanceArgs(in, name, attempt)...)
	return err
}

// openResourceAttempt records the next attempt as requested, in the turn's
// transaction. spec comes from prepareResourceSpec. barrier is the barrier
// generation the caller decided on: a hold from before a set or a clear is
// refused. The caller decides whether the name may have another attempt.
func (c *Client) openResourceAttempt(ctx context.Context, tx Tx, in loopInstance, name, driver string, spec json.RawMessage, barrier int64) (resourceAttempt, error) {
	var none resourceAttempt
	binding, err := c.trustedResourceBinding(ctx, tx)
	if err != nil {
		return none, err
	}
	_, ending, err := c.lockResourceInstance(ctx, tx, in)
	if err != nil {
		return none, err
	}
	if e, err := c.resourceEnding(ctx, tx, in, ending); err != nil {
		return none, err
	} else if e.open() {
		return none, errResourceEnding
	}
	mark, err := c.lockResourceMark(ctx, tx, in, name)
	if err != nil {
		return none, err
	}
	if mark.barred || mark.generation != barrier {
		return none, errResourceBarred
	}
	a := resourceAttempt{
		installation: binding.InstallationID, incarnation: binding.Incarnation, instance: in,
		name: name, attempt: mark.lastAttempt + 1, driver: driver, spec: spec,
		desired: resourceHold, status: resourceRequested,
	}
	key, err := newResourceKey(c.resourceScope(driver), a.incarnation, in.aggregate, in.namespace, in.id, name, a.attempt, spec)
	if err != nil {
		return none, err
	}
	a.outside, a.ownerDigest, a.specDigest = key.Name, key.OwnerDigest, key.SpecDigest
	if a.seq, err = c.nextResourceSeq(ctx, tx, in); err != nil {
		return none, err
	}
	if err := c.raiseResourceAttempt(ctx, tx, in, name, a.attempt); err != nil {
		return none, err
	}
	if err := c.insertResourceAttempt(ctx, tx, a); err != nil {
		return none, err
	}
	return c.resourceAttempt(ctx, tx, a)
}

func (c *Client) resourceAttempt(ctx context.Context, q querier, a resourceAttempt) (resourceAttempt, error) {
	return scanResourceAttempt(q.QueryRow(ctx, `SELECT `+resourceAttemptColumns+` FROM loom_resources WHERE `+resourceAttemptIs, c.resourceAttemptArgs(a)...))
}

// claimResourceAttempt takes the right to launch, observe or stop an attempt
// as the caller last read it. It is a transaction of its own, over before
// any driver call. ok is false when the row moved on or another claim lives,
// and for a request queued behind an attempt that is not yet released.
func (c *Client) claimResourceAttempt(ctx context.Context, a resourceAttempt, worker string, lease time.Duration) (claimed resourceAttempt, ok bool, err error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return a, false, err
	}
	defer tx.Rollback(ctx)
	if _, err := c.trustedResourceBinding(ctx, tx); err != nil {
		return a, false, err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE loom_resources SET claim_id=$9, claim_epoch=claim_epoch+1, claimed_by=$10,
			lease_until=clock_timestamp() + $11 * interval '1 microsecond'
		WHERE `+resourceAttemptIs+` AND claim_epoch=$12 AND observation_rev=$13 AND status=$14 AND desired=$15
		AND (lease_until IS NULL OR lease_until <= clock_timestamp()) AND (retry_at IS NULL OR retry_at <= clock_timestamp())
		AND (status<>'requested' OR NOT EXISTS (SELECT 1 FROM loom_resources earlier
			WHERE earlier.installation=$1 AND earlier.service=$2 AND earlier.aggregate_type=$3 AND earlier.namespace=$4
			AND earlier.aggregate_id=$5 AND earlier.name=$7 AND earlier.attempt <= $8
			AND earlier.outside<>loom_resources.outside AND earlier.status<>'released'))`,
		c.resourceAttemptArgs(a, uuid.New(), worker, lease.Microseconds(), a.claimEpoch, a.observationRev, a.status, a.desired)...)
	if err != nil || tag.RowsAffected() == 0 {
		return a, false, err
	}
	if claimed, err = c.resourceAttempt(ctx, tx, a); err != nil {
		return a, false, err
	}
	return claimed, true, tx.Commit(ctx)
}

// saveResourceAttempt writes what a claimant learned, advancing the
// observation revision. It writes nothing (ok false) unless the token, epoch,
// revision and intent are those of the claim and its lease still lives.
// Notes are written by addResourceNote. settle gives the claim up.
func (c *Client) saveResourceAttempt(ctx context.Context, tx Tx, a resourceAttempt, settle bool) (ok bool, err error) {
	var last []byte
	if a.last != nil {
		if last, err = json.Marshal(a.last); err != nil {
			return false, err
		}
	}
	tag, err := tx.Exec(ctx, `
		UPDATE loom_resources SET status=$13, handle=$14, last=$15, error=$16, start_tries=$17, stop_tries=$18,
			retry_at=$19, first_start_at=$20, first_stop_at=$21, observed_at=$22, uncertain_start=$23, started_at=$24, ended_at=$25,
			observation_rev=observation_rev+1,
			claim_id=CASE WHEN $26 THEN NULL ELSE claim_id END,
			claimed_by=CASE WHEN $26 THEN NULL ELSE claimed_by END,
			lease_until=CASE WHEN $26 THEN NULL ELSE lease_until END
		WHERE `+resourceAttemptIs+` AND claim_id=$9 AND claim_epoch=$10 AND observation_rev=$11 AND desired=$12
		AND lease_until > clock_timestamp()`,
		c.resourceAttemptArgs(a, a.claimID, a.claimEpoch, a.observationRev, a.desired,
			a.status, jsonText(a.ref), jsonText(last), safeResourceError(a.err), a.startTries, a.stopTries,
			a.retryAt, a.firstStartAt, a.firstStopAt, a.observedAt, a.uncertainStart, a.startedAt, a.endedAt, settle)...)
	return err == nil && tag.RowsAffected() == 1, err
}

// addResourceNote queues a note for the loop's next successful look, under an
// ID of its own so that look acknowledges only what it was given.
func (c *Client) addResourceNote(ctx context.Context, tx Tx, a resourceAttempt, note ResourceNote) (ResourceNote, error) {
	at, err := c.agentClock(ctx, tx)
	if err != nil {
		return note, err
	}
	note.ID, note.Name, note.Attempt, note.At = uuid.NewString(), a.name, a.attempt, at
	note = note.public()
	return note, c.changeResourceNotes(ctx, tx, a, func(notes []ResourceNote) []ResourceNote { return append(notes, note) })
}

// ackResourceNotes drops the notes with these IDs and keeps any others.
func (c *Client) ackResourceNotes(ctx context.Context, tx Tx, a resourceAttempt, ids []string) error {
	return c.changeResourceNotes(ctx, tx, a, func(notes []ResourceNote) []ResourceNote {
		return slices.DeleteFunc(notes, func(n ResourceNote) bool { return slices.Contains(ids, n.ID) })
	})
}

func (c *Client) changeResourceNotes(ctx context.Context, tx Tx, a resourceAttempt, change func([]ResourceNote) []ResourceNote) error {
	var raw []byte
	if err := tx.QueryRow(ctx, `SELECT notes FROM loom_resources WHERE `+resourceAttemptIs+` FOR UPDATE`, c.resourceAttemptArgs(a)...).Scan(&raw); err != nil {
		return err
	}
	notes := []ResourceNote{}
	if err := json.Unmarshal(raw, &notes); err != nil {
		return err
	}
	raw, err := json.Marshal(change(notes))
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE loom_resources SET notes=$9 WHERE `+resourceAttemptIs, c.resourceAttemptArgs(a, string(raw))...)
	return err
}

// barResource sets the administrative barrier against new holds and answers
// its new generation. It needs no trusted store: a barrier only withholds.
func (c *Client) barResource(ctx context.Context, tx Tx, in loopInstance, name string) (int64, error) {
	mark, err := c.lockResourceMark(ctx, tx, in, name)
	if err != nil {
		return 0, err
	}
	return mark.generation + 1, c.writeResourceBarrier(ctx, tx, in, name, true, mark.generation+1)
}

// clearResourceBarrier lifts the barrier of exactly this generation. The
// clear has a generation too, so a hold decided before it stays refused.
func (c *Client) clearResourceBarrier(ctx context.Context, tx Tx, in loopInstance, name string, generation int64) (int64, error) {
	mark, err := c.lockResourceMark(ctx, tx, in, name)
	if err != nil {
		return 0, err
	}
	if !mark.barred || mark.generation != generation {
		return mark.generation, errResourceBarred
	}
	return generation + 1, c.writeResourceBarrier(ctx, tx, in, name, false, generation+1)
}

func (c *Client) writeResourceBarrier(ctx context.Context, tx Tx, in loopInstance, name string, barred bool, generation int64) error {
	_, err := tx.Exec(ctx, `UPDATE loom_resource_owners SET barred=$7, barrier_generation=$8 WHERE `+resourceInstanceIs+` AND name=$6`,
		c.resourceInstanceArgs(in, name, barred, generation)...)
	return err
}

// resourceEnding is one escalation window of a loop that said LookDone.
type resourceEnding struct {
	generation               int64
	startedAt, deadline      time.Time
	escalatedAt, completedAt *time.Time
}

func (e resourceEnding) open() bool {
	return e.generation > 0 && e.escalatedAt == nil && e.completedAt == nil
}

func (c *Client) resourceEnding(ctx context.Context, q querier, in loopInstance, generation int64) (resourceEnding, error) {
	e := resourceEnding{generation: generation}
	if generation == 0 {
		return e, nil
	}
	err := q.QueryRow(ctx, `SELECT started_at, deadline, escalated_at, completed_at FROM loom_resource_endings
		WHERE `+resourceInstanceIs+` AND generation=$6`, c.resourceInstanceArgs(in, generation)...).Scan(&e.startedAt, &e.deadline, &e.escalatedAt, &e.completedAt)
	return e, err
}

// beginResourceEnding answers the ending under way, its deadline unmoved, or
// opens the next generation with a window of its own.
func (c *Client) beginResourceEnding(ctx context.Context, tx Tx, in loopInstance, window time.Duration) (resourceEnding, error) {
	_, generation, err := c.lockResourceInstance(ctx, tx, in)
	if err != nil {
		return resourceEnding{}, err
	}
	if e, err := c.resourceEnding(ctx, tx, in, generation); err != nil || e.open() {
		return e, err
	}
	now, err := c.agentClock(ctx, tx)
	if err != nil {
		return resourceEnding{}, err
	}
	generation++
	if _, err := tx.Exec(ctx, `INSERT INTO loom_resource_endings
		(installation, service, aggregate_type, namespace, aggregate_id, generation, started_at, deadline)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, c.resourceInstanceArgs(in, generation, now, now.Add(window))...); err != nil {
		return resourceEnding{}, err
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_resource_instances SET ending_generation=$6 WHERE `+resourceInstanceIs,
		c.resourceInstanceArgs(in, generation)...); err != nil {
		return resourceEnding{}, err
	}
	return c.resourceEnding(ctx, tx, in, generation)
}

// escalateResourceEnding leaves an ending whose stop failed or whose deadline
// passed. It answers true once per generation: that caller tells the loop.
func (c *Client) escalateResourceEnding(ctx context.Context, tx Tx, in loopInstance, generation int64, stopFailed bool) (bool, error) {
	if _, _, err := c.lockResourceInstance(ctx, tx, in); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE loom_resource_endings SET escalated_at=clock_timestamp()
		WHERE `+resourceInstanceIs+` AND generation=$6 AND escalated_at IS NULL AND completed_at IS NULL
		AND ($7 OR deadline <= clock_timestamp())`, c.resourceInstanceArgs(in, generation, stopFailed)...)
	return err == nil && tag.RowsAffected() == 1, err
}

// completeResourceEnding closes an open ending once every attempt is
// released. It answers true once: that caller finishes the loop.
func (c *Client) completeResourceEnding(ctx context.Context, tx Tx, in loopInstance, generation int64) (bool, error) {
	if _, _, err := c.lockResourceInstance(ctx, tx, in); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE loom_resource_endings SET completed_at=clock_timestamp()
		WHERE `+resourceInstanceIs+` AND generation=$6 AND escalated_at IS NULL AND completed_at IS NULL
		AND NOT EXISTS (SELECT 1 FROM loom_resources WHERE `+resourceInstanceIs+` AND status<>'released')`,
		c.resourceInstanceArgs(in, generation)...)
	return err == nil && tag.RowsAffected() == 1, err
}

// resourceInstanceClaim is exclusive use of one backend instance, which need
// not have an attempt row. Adoption and cleanup take the same claim.
type resourceInstanceClaim struct {
	handle  ResourceHandle
	backend string // digest of the immutable backend identity
	id      uuid.UUID
	epoch   int64
}

func (c *Client) takeResourceInstance(ctx context.Context, tx Tx, h ResourceHandle, purpose, worker string, lease time.Duration) (claim resourceInstanceClaim, ok bool, err error) {
	ref, err := canonicalResourceRef(h.Ref)
	if err != nil {
		return claim, false, err
	}
	if h.Key.Scope != c.resourceScope(h.Key.Scope.Driver) || h.Key.Name == "" {
		return claim, false, errResourceIdentity
	}
	claim = resourceInstanceClaim{handle: h, backend: resourceIdentityDigest("backend", string(ref)), id: uuid.New()}
	tag, err := tx.Exec(ctx, `
		INSERT INTO loom_resource_cleanups (installation, service, driver, outside, backend_id, purpose, claim_id, claim_epoch, claimed_by, lease_until, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,1,$8,clock_timestamp() + $9 * interval '1 microsecond',clock_timestamp())
		ON CONFLICT (installation, service, driver, outside, backend_id) DO UPDATE
		SET purpose=EXCLUDED.purpose, claim_id=EXCLUDED.claim_id, claim_epoch=loom_resource_cleanups.claim_epoch+1,
			claimed_by=EXCLUDED.claimed_by, lease_until=EXCLUDED.lease_until, outcome='', updated_at=EXCLUDED.updated_at
		WHERE loom_resource_cleanups.lease_until IS NULL OR loom_resource_cleanups.lease_until <= clock_timestamp()`,
		c.resourceClaimArgs(claim, purpose, claim.id, worker, lease.Microseconds())...)
	if err != nil || tag.RowsAffected() == 0 {
		return claim, false, err
	}
	err = tx.QueryRow(ctx, `SELECT claim_epoch FROM loom_resource_cleanups WHERE `+resourceClaimIs, c.resourceClaimArgs(claim)...).Scan(&claim.epoch)
	return claim, err == nil, err
}

const resourceClaimIs = `installation=$1 AND service=$2 AND driver=$3 AND outside=$4 AND backend_id=$5`

func (c *Client) resourceClaimArgs(claim resourceInstanceClaim, more ...any) []any {
	return append([]any{c.resourceInstallationID, c.reg.Service, claim.handle.Key.Scope.Driver, claim.handle.Key.Name, claim.backend}, more...)
}

// claimResourceCleanup takes an instance no unreleased attempt accounts for,
// in a transaction over before the caller stops it.
func (c *Client) claimResourceCleanup(ctx context.Context, h ResourceHandle, worker string, lease time.Duration) (resourceInstanceClaim, bool, error) {
	var none resourceInstanceClaim
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return none, false, err
	}
	defer tx.Rollback(ctx)
	if _, err := c.trustedResourceBinding(ctx, tx); err != nil {
		return none, false, err
	}
	claim, ok, err := c.takeResourceInstance(ctx, tx, h, resourceCleanup, worker, lease)
	if err != nil || !ok {
		return none, false, err
	}
	// Read ownership after taking the exclusion key, so an adoption that held
	// it first is visible.
	var owned bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resources
		WHERE installation=$1 AND service=$2 AND driver=$3 AND outside=$4 AND status<>'released')`,
		c.resourceClaimArgs(claim)[:4]...).Scan(&owned); err != nil || owned {
		return none, false, err
	}
	return claim, true, tx.Commit(ctx)
}

// settleResourceInstance records an outcome code and gives the claim up. It
// writes nothing (false) when the claim expired or was taken over.
func (c *Client) settleResourceInstance(ctx context.Context, tx Tx, claim resourceInstanceClaim, outcome string) (bool, error) {
	tag, err := tx.Exec(ctx, `UPDATE loom_resource_cleanups SET claim_id=NULL, lease_until=NULL, outcome=$8, updated_at=clock_timestamp()
		WHERE `+resourceClaimIs+` AND claim_id=$6 AND claim_epoch=$7 AND lease_until > clock_timestamp()`,
		c.resourceClaimArgs(claim, claim.id, claim.epoch, outcome)...)
	return err == nil && tag.RowsAffected() == 1, err
}

// resourceAudit is one administrative decision. The target fields are zero
// for an action on the whole binding.
type resourceAudit struct {
	incarnation                              uuid.UUID
	action, outcome, actor, reason, evidence string
	target                                   loopInstance
	name                                     string
	attempt                                  int
	claimEpoch, barrierGeneration            int64
}

// auditResource appends a record. Nothing updates or deletes one.
func (c *Client) auditResource(ctx context.Context, tx Tx, r resourceAudit) error {
	orNull := func(id uuid.UUID) *uuid.UUID {
		if id == uuid.Nil {
			return nil
		}
		return &id
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_resource_audit (installation, service, aggregate_type, namespace, aggregate_id, incarnation, action, outcome,
			actor, reason, evidence, name, attempt, claim_epoch, barrier_generation, at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,clock_timestamp())`,
		c.resourceInstallationID, c.reg.Service, r.target.aggregate, r.target.namespace, orNull(r.target.id), orNull(r.incarnation), r.action, r.outcome,
		r.actor, r.reason, r.evidence, r.name, r.attempt, r.claimEpoch, r.barrierGeneration)
	return err
}
