package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// What an operator can decide about held resources beside their binding
// (spec §8 and §9): revoke one, allow it again, settle a start whose outcome no
// driver can tell, and settle a grant that a restored store has forgotten. Each decision names exactly what it is about,
// as the operator last read it, and is refused if that has changed. None of
// them starts or stops anything: they write intent, and the runner acts on
// it, whether or not the loop is parked. Applied and refused decisions are
// both audited, in the transaction that decides.
//
// On SQLite each is refused while another process holds the controller lock
// in Config.ResourceStateDir, and holds that lock until it is done
// (ResourceControllerElsewhere). That refusal writes nothing, no audit either.
//
// Nothing here authorizes anybody. Expose it only to trusted operators and
// supervisors.

var (
	errResourceTarget     = errors.New("loom: the attempt is not the resource's current one, or changed since it was read")
	errResourceHeld       = errors.New("loom: an attempt is not released yet")
	errResourceGrant      = errors.New("loom: a reauthorization needs evidence of a grant that no earlier one used")
	errResourceProof      = errors.New("loom: a resolution needs evidence, and confirmation that the instance ended and no launch is pending")
	errResourceLive       = errors.New("loom: the attempt has an instance: release it, and Loom stops it")
	errResourceSettled    = errors.New("loom: the outcome of the attempt's start is not uncertain")
	errResourcePending    = errors.New("loom: a driver call for the attempt may still be under way")
	errResourceUnverified = errors.New("loom: the driver could not confirm that the attempt has no instance")
)

// ResourceOwner names one declared resource of one loop instance, across all
// its attempts.
type ResourceOwner struct {
	Aggregate, Namespace string
	InstanceID           uuid.UUID
	Resource             string
}

// ResourceTarget names one attempt exactly. Incarnation is the attempt's own,
// as ResourceInspection has it, not the binding's current one.
type ResourceTarget struct {
	ResourceOwner
	Incarnation uuid.UUID
	Attempt     int
}

// ResourceResolution is an operator's statement about an attempt whose start
// got no usable answer. ClaimEpoch is the one ResourceInspection reported:
// every lookup of the instance raises it, so read the attempt again if the
// resolution is refused as stale.
type ResourceResolution struct {
	ResourceTarget
	ClaimEpoch uint64
	// Terminated confirms that whatever the start created has ended.
	Terminated bool
	// NoPendingLaunch confirms that the start can no longer take effect.
	NoPendingLaunch bool
}

// ResourceBarrier is the administrative barrier on a resource's new holds.
type ResourceBarrier struct {
	Barred bool
	// Generation counts every set and clear. ReauthorizeResource needs it.
	Generation uint64
	// LastAttempt is the number of the last attempt ever opened.
	LastAttempt int
}

// ResourceBarrier reads a resource's barrier. It outlives the attempts.
func (c *Client) ResourceBarrier(ctx context.Context, owner ResourceOwner) (ResourceBarrier, error) {
	if kept, err := resourcesKept(ctx, c.db); err != nil || !kept {
		return ResourceBarrier{}, err
	}
	m, err := c.readResourceMark(ctx, c.db, owner.instance(), owner.Resource)
	return ResourceBarrier{Barred: m.barred, Generation: uint64(m.generation), LastAttempt: m.lastAttempt}, err
}

// ReleaseResource revokes a resource. In one transaction it bars every new
// hold, withdraws the hold on each attempt, invalidates their claims and
// cancels a queued successor. The runner then stops what runs, also while the
// loop is parked. target must be an attempt that is not released, or the
// last one: an older one is refused as stale.
//
// Unlike a look's Release, it keeps the loop from holding the resource again
// until ReauthorizeResource clears the barrier, whose generation it answers.
// Neither RestartChild, a restart of the controller, retention nor deletion
// clears it. It works on a quarantined store too, where the stop waits for
// TrustResources. There target may also be an attempt that the store does not
// know, unless it knows that one or a later one of the resource: a restored
// store has forgotten what was opened since the backup, and the barrier has to
// be set again all the same. It does not revoke credentials the instance
// already has.
func (c *Client) ReleaseResource(ctx context.Context, target ResourceTarget, actor, reason string) (generation uint64, err error) {
	ctx, leave, err := c.enter(ctx, "release resource")
	if err != nil {
		return 0, err
	}
	defer leave()
	auth := ResourceAuthority{Actor: actor, Reason: reason}
	auth, err = c.checkResourceOperation(auth, target.ResourceOwner)
	if err != nil {
		return 0, err
	}
	unlock, err := c.lockResourceOperation(ctx)
	if err != nil {
		return 0, err
	}
	defer unlock()
	record := target.audit("release", auth)
	record.incarnation, record.attempt = target.Incarnation, target.Attempt
	in := target.instance()
	_, err = c.decideResources(ctx, &record, func(tx Tx, b *ResourceBinding) error {
		if err := c.matchResourceBinding(b); err != nil {
			return err
		}
		attempts, err := c.lockCurrentResources(ctx, tx, target.ResourceOwner)
		if err != nil {
			return err
		}
		if _, ok := target.in(attempts); !ok && (c.trustsOwner(b, target.ResourceOwner) || !c.forgottenResource(target, attempts)) {
			return errResourceTarget
		}
		if record.barrierGeneration, err = c.barResource(ctx, tx, in, target.Resource); err != nil {
			return err
		}
		canceled := false
		for _, a := range attempts {
			if a.status == ResourceReleased {
				continue
			}
			released, err := c.releaseResourceAttempt(ctx, tx, a)
			if err != nil {
				return err
			}
			canceled = canceled || released
		}
		if canceled { // its released note is waiting
			return c.noteLoopAnswer(ctx, tx, in.aggregate, in.namespace, in.id)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	c.nudgeResources()
	return uint64(record.barrierGeneration), nil
}

// ReauthorizeResource clears the barrier ReleaseResource set, once every
// attempt is released. generation must be the barrier's current one, and
// grant confirms the binding as TrustResources does. Its Evidence names a
// new grant: one that cleared a barrier before is refused.
//
// It starts nothing. The loop may hold the resource again from its next look;
// a hold decided before the clear stays refused.
func (c *Client) ReauthorizeResource(ctx context.Context, owner ResourceOwner, generation uint64, grant ResourceAuthority) (cleared uint64, err error) {
	ctx, leave, err := c.enter(ctx, "reauthorize resource")
	if err != nil {
		return 0, err
	}
	defer leave()
	grant, err = c.checkResourceOperation(grant, owner)
	if err != nil {
		return 0, err
	}
	unlock, err := c.lockResourceOperation(ctx)
	if err != nil {
		return 0, err
	}
	defer unlock()
	record := owner.audit("reauthorize", grant)
	record.barrierGeneration = int64(generation)
	_, err = c.decideResources(ctx, &record, func(tx Tx, b *ResourceBinding) error {
		if err := c.confirmResourceBinding(grant, b); err != nil {
			return err
		}
		if !c.trustsOwner(b, owner) {
			return errResourceQuarantined
		}
		if grant.Evidence == "" {
			return errResourceGrant
		}
		attempts, err := c.lockCurrentResources(ctx, tx, owner)
		if err != nil {
			return err
		}
		next, err := c.clearResourceBarrier(ctx, tx, owner.instance(), owner.Resource, int64(generation))
		if err != nil {
			return err
		}
		for _, a := range attempts {
			if a.status != ResourceReleased {
				return errResourceHeld
			}
		}
		if used, err := c.resourceGrantUsed(ctx, tx, grant.Evidence); err != nil {
			return err
		} else if used {
			return errResourceGrant
		}
		record.barrierGeneration = next
		return nil
	})
	if err != nil {
		return 0, err
	}
	return uint64(record.barrierGeneration), nil
}

// SettleResourceGrant puts on record that a grant, named by its Evidence, was
// used for owner, so that ReauthorizeResource refuses it from now on. Call it
// on a restored store, before TrustResources, for each grant used since the
// backup. It needs no trusted store and may be repeated: it only withholds. It
// neither clears nor sets a barrier.
func (c *Client) SettleResourceGrant(ctx context.Context, owner ResourceOwner, grant ResourceAuthority) error {
	ctx, leave, err := c.enter(ctx, "settle resource grant")
	if err != nil {
		return err
	}
	defer leave()
	grant, err = c.checkResourceOperation(grant, owner)
	if err != nil {
		return err
	}
	if grant.Evidence == "" {
		return resourceRequestError("loom: settling a grant requires the evidence that names it")
	}
	unlock, err := c.lockResourceOperation(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	record := owner.audit("settle_grant", grant)
	_, err = c.decideResources(ctx, &record, func(_ Tx, b *ResourceBinding) error {
		return c.confirmResourceBinding(grant, b) // the audit record is all of it
	})
	return err
}

// resourceGrantUsed reports that the audit has a grant as used. The caller
// has the binding locked, so no other decision can use it meanwhile. Evidence
// was once stored with the white space around it.
func (c *Client) resourceGrantUsed(ctx context.Context, tx Tx, evidence string) (bool, error) {
	rows, err := tx.Query(ctx, `SELECT evidence FROM loom_resource_audit WHERE service=$1 AND outcome='applied'
		AND action IN ('reauthorize', 'settle_grant') AND replace(evidence, $2, '')<>evidence`, c.reg.Service, evidence)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	used := false
	for rows.Next() { // each contains it
		var stored string
		if err := rows.Scan(&stored); err != nil {
			return false, err
		}
		used = used || strings.TrimSpace(stored) == evidence
	}
	return used, rows.Err()
}

// ResolveResource settles a start that stays unknown because its driver
// cannot tell whether it took or will take effect, on the operator's proof
// that it did not or that its instance has ended. An attempt to release is
// then released, which can end its loop. One still held becomes gone, and
// its loop decides what follows: nothing is started in its place. Should its
// instance appear after all, InspectResourceInventory reports it as
// conflicting, and releasing or restarting the attempt stops it first.
//
// It is refused before the start's deadline or during a driver call, for an
// attempt with an instance on record, and unless the driver answers now that
// it finds none. If the backend is lost for good, register a driver that can
// say so. A stopped instance is confirmed by its driver, never by this.
func (c *Client) ResolveResource(ctx context.Context, r ResourceResolution, auth ResourceAuthority) error {
	ctx, leave, err := c.enter(ctx, "resolve resource")
	if err != nil {
		return err
	}
	defer leave()
	auth, err = c.checkResourceOperation(auth, r.ResourceOwner)
	if err != nil {
		return err
	}
	unlock, err := c.lockResourceOperation(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	seen, looked, found, findErr := c.findUnresolved(ctx, r)
	if err := ctx.Err(); err != nil {
		return err
	}
	var driver, what string
	decide := func() error {
		record := r.audit("resolve", auth)
		record.incarnation, record.attempt, record.claimEpoch = r.Incarnation, r.Attempt, int64(r.ClaimEpoch)
		_, err := c.decideResources(ctx, &record, func(tx Tx, b *ResourceBinding) error {
			if err := c.confirmResourceBinding(auth, b); err != nil {
				return err
			}
			if !b.trustsAny() {
				return errResourceQuarantined
			}
			if auth.Evidence == "" || !r.Terminated || !r.NoPendingLaunch {
				return errResourceProof
			}
			attempts, err := c.lockCurrentResources(ctx, tx, r.ResourceOwner)
			if err != nil {
				return err
			}
			a, ok := r.in(attempts)
			if !ok || a.claimEpoch != int64(r.ClaimEpoch) {
				return errResourceTarget
			}
			if !b.Trusts(a.driver) {
				return errResourceQuarantined
			}
			now, err := c.agentClock(ctx, tx)
			if err != nil {
				return err
			}
			switch err := c.checkUnresolved(a, now); {
			case err != nil:
				return err
			case found:
				return errResourceLive
			case findErr != nil:
				return errResourceUnverified
			case !looked || a.observationRev != seen.observationRev:
				return errResourceTarget // it is not what the driver was asked about
			}
			driver = a.driver
			what, err = c.resolveAttempt(ctx, tx, a)
			return err
		})
		return err
	}
	err = decide()
	// The loop's end is told to its parent, whose row may be busy.
	for began := time.Now(); asHandoffBusy(err) != nil && time.Since(began) < resourceClaimMargin; err = decide() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err == nil {
		c.countResourceTransition(ctx, driver, what)
	}
	if errors.Is(err, errResourceLive) && found {
		c.hintResource(seen.driver, seen.outside) // to be adopted now
	}
	return err
}

// findUnresolved asks the driver for the instance of an attempt that could be
// resolved. looked is false if it cannot be as it stands, which the decision
// then finds out for itself.
func (c *Client) findUnresolved(ctx context.Context, r ResourceResolution) (a resourceAttempt, looked, found bool, err error) {
	a, err = c.resourceAttempt(ctx, c.db, resourceAttempt{instance: r.instance(), incarnation: r.Incarnation, name: r.Resource, attempt: r.Attempt})
	if err != nil {
		return a, false, false, err
	}
	now, err := c.agentClock(ctx, c.db)
	if err != nil || a.claimEpoch != int64(r.ClaimEpoch) || c.checkUnresolved(a, now) != nil {
		return a, false, false, err
	}
	driver := c.resourceDrivers[a.driver]
	if driver == nil {
		return a, false, false, fmt.Errorf("loom: resource driver %q is not registered", a.driver)
	}
	if a.desired == resourceRelease {
		if late, ok := c.resourceLate.of(a); ok && late.handle != nil {
			return a, true, true, nil
		}
	}
	release, ok := c.takeResourceProbe(ctx, resourceCallTimeout)
	if !ok {
		return a, false, false, errResourceUnverified
	}
	defer release()
	_, found, err = c.findResource(ctx, driver, a.key(c.reg.Service))
	return a, true, err == nil && found, err
}

// checkUnresolved says why an attempt is not an operator's to resolve. After
// the deadline no Start of this runtime can still be running: every try
// shares the time that ends then, even one whose claim was withdrawn.
func (c *Client) checkUnresolved(a resourceAttempt, now time.Time) error {
	switch {
	case len(a.ref) > 0 && (a.status == ResourceRunning || a.status == ResourceUnknown || a.status == ResourceStopping):
		return errResourceLive
	case a.status == ResourceReleased || !a.uncertainStart:
		return errResourceSettled
	case a.leaseUntil != nil && now.Before(*a.leaseUntil):
		return errResourcePending
	}
	if deadline := c.resourceDeadline(a); deadline != nil && now.Before(*deadline) {
		return errResourcePending
	}
	return nil
}

// resolveAttempt records the end of an attempt the caller has locked, under
// a claim of its own, so that it takes the same path as a driver's answer.
// It answers what the loop was told.
func (c *Client) resolveAttempt(ctx context.Context, tx Tx, a resourceAttempt) (what string, err error) {
	if _, err := tx.Exec(ctx, `UPDATE loom_resources SET claim_id=$9, claim_epoch=claim_epoch+1, claimed_by='operator',
			lease_until=clock_timestamp() + $10 * interval '1 microsecond' WHERE `+resourceAttemptIs,
		c.resourceAttemptArgs(a, uuid.New(), resourceLease.Microseconds())...); err != nil {
		return "", err
	}
	claim, err := c.resourceAttempt(ctx, tx, a)
	if err != nil {
		return "", err
	}
	answer := resourceAnswer{status: ResourceGone}
	if claim.desired == resourceRelease {
		answer.status = ResourceReleased
	}
	accepted, what, err := c.recordResourceAnswer(ctx, tx, claim, answer)
	if err == nil && !accepted {
		err = errResourceTarget
	}
	return what, err
}

func (o ResourceOwner) instance() loopInstance {
	return loopInstance{o.Aggregate, o.Namespace, o.InstanceID}
}

func (o ResourceOwner) audit(action string, auth ResourceAuthority) resourceAudit {
	return resourceAudit{action: action, actor: auth.Actor, reason: auth.Reason, evidence: auth.Evidence, target: o.instance(), name: o.Resource}
}

// in finds the exact attempt among those of its resource.
func (t ResourceTarget) in(attempts []resourceAttempt) (resourceAttempt, bool) {
	for _, a := range attempts {
		if a.incarnation == t.Incarnation && a.attempt == t.Attempt {
			return a, true
		}
	}
	return resourceAttempt{}, false
}

// forgottenResource reports that a restored store can have lost this attempt:
// the schema has the resource, and the store knows neither an attempt of that
// number nor a later one.
func (c *Client) forgottenResource(t ResourceTarget, current []resourceAttempt) bool {
	def := c.reg.aggregateDef(t.Aggregate)
	return t.Attempt > 0 && def != nil &&
		slices.ContainsFunc(def.Resources, func(r ResourceDef) bool { return r.Name == t.Resource }) &&
		!slices.ContainsFunc(current, func(a resourceAttempt) bool { return a.attempt >= t.Attempt })
}

// lockCurrentResources locks a resource against looks and workers, and
// answers its attempts not yet released and its last one, oldest first.
func (c *Client) lockCurrentResources(ctx context.Context, tx Tx, o ResourceOwner) ([]resourceAttempt, error) {
	in := o.instance()
	if _, _, err := c.lockResourceInstance(ctx, tx, in); err != nil {
		return nil, err
	}
	if _, err := c.lockResourceMark(ctx, tx, in, o.Resource); err != nil {
		return nil, err
	}
	return c.queryResourceAttempts(ctx, tx, resourceInstanceIs+` AND name=$6 AND (status<>'released' OR NOT EXISTS (
		SELECT 1 FROM loom_resources later WHERE later.installation=$1 AND later.service=$2 AND later.aggregate_type=$3
		AND later.namespace=$4 AND later.aggregate_id=$5 AND later.name=$6 AND later.seq>loom_resources.seq))
		ORDER BY seq FOR UPDATE`, c.resourceInstanceArgs(in, o.Resource)...)
}

// trustsOwner reports that b trusts the driver that the schema gives a resource
// now. One that is not declared may have been of any driver.
func (c *Client) trustsOwner(b *ResourceBinding, o ResourceOwner) bool {
	if def := c.reg.aggregateDef(o.Aggregate); def != nil {
		for _, r := range def.Resources {
			if r.Name == o.Resource {
				return b.Trusts(r.Driver)
			}
		}
	}
	return b.Trusted
}

// checkResourceOperation is checkResourceAuthority for a decision about one
// resource.
func (c *Client) checkResourceOperation(auth ResourceAuthority, o ResourceOwner) (ResourceAuthority, error) {
	auth, err := c.checkResourceAuthority(auth, false)
	if err != nil {
		return auth, err
	}
	if o.Aggregate == "" || o.Resource == "" || o.InstanceID == uuid.Nil {
		return auth, resourceRequestError("loom: a resource operation requires an aggregate, an instance and a resource name")
	}
	for _, text := range []string{o.Aggregate, o.Namespace, o.Resource} {
		if len(text) > maxResourceReason || checkResourceString(text) != nil {
			return auth, resourceRequestError("loom: a resource operation's target is too long or contains a marker or NUL")
		}
	}
	return auth, nil
}
