package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// A store cannot tell from its own contents that it is empty by mistake, was
// restored from a backup or belongs to another installation. So it says
// nothing about trust: an operator binds it, resets it after a restore, and
// has it trusted once the backend's inventory is accounted for. Until then
// Loom opens, launches, stops and removes no resource on it.

var (
	errResourceQuarantined  = errors.New("loom: the resource store is quarantined until TrustResources accounts for its inventory")
	errResourceConfirmation = errors.New("loom: the confirmed installation or host differs from this client's configuration")
	errResourceStale        = errors.New("loom: the resource binding changed since it was read")
	errResourceInventory    = errors.New("loom: the resource inventory is incomplete")
	errResourceTrusted      = errors.New("loom: the resource store is trusted already, so nothing was checked. After a restore reset its trust first (ResetResourceTrust, reconcile --reset-trust)")
	errResourceUnaccounted  = errors.New("loom: the resource inventory holds work this store does not account for")
	errResourceEvidence     = errors.New("loom: resource evidence is invalid or matches no instance in the inventory")
)

const (
	resourceInventoryTimeout = 30 * time.Second
	// a trust decision takes and settles its claims in one transaction
	resourceAdoptLease = time.Minute
	maxResourceReason  = 1 << 10
)

// ResourceBinding is the installation a service's resource store belongs to.
type ResourceBinding struct {
	InstallationID uuid.UUID
	// HostID is empty unless Config.ResourceHostID was set when it was bound.
	HostID string
	// Incarnation is part of the identity of every attempt opened under it.
	// Each trust reset mints another; existing attempts keep their own.
	Incarnation uuid.UUID
	// Trusted is false while the store is quarantined.
	Trusted   bool
	BoundAt   time.Time
	TrustedAt *time.Time

	revision int64
}

// ResourceAuthority is an operator's explicit confirmation of what a binding
// operation acts on. Take the installation and host from a record kept apart
// from the store and the service's own configuration.
//
// Every operator method trims white space around Actor, Reason and Evidence
// before it compares or stores them.
type ResourceAuthority struct {
	InstallationID uuid.UUID
	HostID         string
	// Incarnation is the one ResourceBinding reported. BindResources, which
	// mints the first, ignores it.
	Incarnation uuid.UUID
	Actor       string
	Reason      string
	// Evidence refers to the independent record. Optional for a reset.
	Evidence string
}

// ResourceOwnership is independent evidence of an attempt that a restored
// store has no row for. It is believed only if the full ownership and spec
// digests derived from it are those of an instance in the inventory.
type ResourceOwnership struct {
	Driver, Aggregate, Namespace string
	InstanceID                   uuid.UUID
	Resource                     string
	Attempt                      int
	Incarnation                  uuid.UUID // the attempt's own, not the current one
	Spec                         json.RawMessage
}

// ResourceReconciliation lists outside names by what TrustResources found.
type ResourceReconciliation struct {
	// Adopted instances matched an unreleased attempt or valid evidence.
	Adopted []string
	// Missing attempts are unreleased, with no instance in the inventory.
	// They stay unresolved: absence from a list is not proof of an end.
	Missing []string
	// Superseded attempts are unreleased and not in the inventory either, but a
	// later attempt of the same resource was adopted. Loom starts one only after
	// every earlier one was released, so these were. Their hold is withdrawn:
	// the loop is not asked about them, and the driver still has to confirm
	// their release.
	Superseded []string
	// Unaccounted instances keep the store quarantined. Nothing is adopted
	// while there are any. One whose name Loom did not write is given as
	// ResourceUnrecognized: such a name can be any text of the backend's.
	// Two attempts of one resource that are both listed contradict each other,
	// so both are given, and so is evidence of an attempt that the store has a
	// later one of.
	Unaccounted []string
}

const resourceBindingColumns = `installation, host_id, incarnation, trusted, bound_at, trusted_at, revision`

// readResourceBinding answers nil for a store nobody has bound.
func (c *Client) readResourceBinding(ctx context.Context, q querier, lock string) (*ResourceBinding, error) {
	var b ResourceBinding
	err := q.QueryRow(ctx, `SELECT `+resourceBindingColumns+` FROM loom_resource_bindings WHERE service=$1`+lock, c.reg.Service).
		Scan(&b.InstallationID, &b.HostID, &b.Incarnation, &b.Trusted, &b.BoundAt, &b.TrustedAt, &b.revision)
	if errors.Is(err, ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("loom: reading the resource binding: %w", err)
	}
	return &b, nil
}

func (c *Client) matchResourceBinding(b *ResourceBinding) error {
	if b == nil {
		return c.checkResourceBinding(uuid.Nil, "")
	}
	return c.checkResourceBinding(b.InstallationID, b.HostID)
}

// checkStoredResourceBinding is Client.Start's check. A quarantined store
// starts, so its loops and an operator can see it, but holds nothing.
func (c *Client) checkStoredResourceBinding(ctx context.Context) error {
	if len(c.resourceDrivers) == 0 || !c.usesResources() {
		return nil // nor does the store need the resource tables
	}
	b, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil {
		return err
	}
	if err := c.matchResourceBinding(b); err != nil {
		return err
	}
	if !b.Trusted {
		c.log.WarnContext(ctx, "resource store is quarantined: no resource starts or stops until an operator trusts its inventory", "service", c.reg.Service)
	}
	return nil
}

// trustedResourceBinding is the gate before any launch or deletion. Call it
// in the transaction that opens or claims the work: it holds the binding
// against a concurrent reset until that commits.
func (c *Client) trustedResourceBinding(ctx context.Context, tx Tx) (*ResourceBinding, error) {
	b, err := c.readResourceBinding(ctx, tx, " FOR SHARE")
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, errResourceUnbound
	}
	if err := c.matchResourceBinding(b); err != nil {
		return nil, err
	}
	if !b.Trusted {
		return nil, errResourceQuarantined
	}
	return b, nil
}

// ResourceBinding reads the stored binding. ok is false if there is none, also
// on a store that Migrate has not given the resource tables yet.
func (c *Client) ResourceBinding(ctx context.Context) (binding ResourceBinding, ok bool, err error) {
	if kept, err := resourcesKept(ctx, c.db); err != nil || !kept {
		return ResourceBinding{}, false, err
	}
	b, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil || b == nil {
		return ResourceBinding{}, false, err
	}
	return *b, true, nil
}

// BindResources provisions the store for this client's installation and
// host, once, after Migrate and before Start. The store starts quarantined:
// follow with TrustResources. If it stands in for a store that was bound before,
// restored from an older backup or begun anew, first repeat what that one knew,
// as after ResetResourceTrust. Binding again as before changes nothing, and
// binding to another installation or host is refused.
//
// This and the other binding operations authorize nobody. Expose them only
// to trusted operators.
func (c *Client) BindResources(ctx context.Context, auth ResourceAuthority) (ResourceBinding, error) {
	ctx, leave, err := c.enter(ctx, "bind resources")
	if err != nil {
		return ResourceBinding{}, err
	}
	defer leave()
	auth, err = c.checkResourceAuthority(auth, true)
	if err != nil {
		return ResourceBinding{}, err
	}
	if c.localResources() && c.pool != nil && strings.TrimSpace(c.resourceHostID) == "" {
		// The host cannot be added to the binding later.
		return ResourceBinding{}, resourceRequestError("loom: local resource drivers on PostgreSQL require Config.ResourceHostID")
	}
	unlock, err := c.lockResourceOperation(ctx)
	if err != nil {
		return ResourceBinding{}, err
	}
	defer unlock()
	return c.administerResources(ctx, "bind", auth, func(tx Tx, b *ResourceBinding) error {
		if err := c.confirmResourceAuthority(auth); err != nil {
			return err
		}
		if b != nil {
			return c.matchResourceBinding(b)
		}
		tag, err := tx.Exec(ctx, `INSERT INTO loom_resource_bindings (service, installation, host_id, incarnation, bound_at)
			VALUES ($1,$2,$3,$4,clock_timestamp()) ON CONFLICT DO NOTHING`, c.reg.Service, auth.InstallationID, auth.HostID, uuid.New())
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 { // another operator bound it meanwhile
			if b, err = c.readResourceBinding(ctx, tx, ""); err != nil {
				return err
			}
			return c.matchResourceBinding(b)
		}
		return c.distrustResourceAttempts(ctx, tx)
	})
}

// ResetResourceTrust quarantines the store. Run it on every restored store
// before starting a controller on it. It mints a new incarnation, so attempts
// opened later cannot repeat an identity the backup has forgotten, and
// invalidates every outstanding claim. Existing attempts keep their identity.
//
// A backup has also forgotten every revocation and every used grant since it
// was made, and nothing in the store shows that. Before TrustResources repeat
// them from a record kept elsewhere: ReleaseResource and SettleResourceGrant.
func (c *Client) ResetResourceTrust(ctx context.Context, auth ResourceAuthority) (ResourceBinding, error) {
	ctx, leave, err := c.enter(ctx, "reset resource trust")
	if err != nil {
		return ResourceBinding{}, err
	}
	defer leave()
	auth, err = c.checkResourceAuthority(auth, false)
	if err != nil {
		return ResourceBinding{}, err
	}
	unlock, err := c.lockResourceOperation(ctx)
	if err != nil {
		return ResourceBinding{}, err
	}
	defer unlock()
	return c.administerResources(ctx, "reset_trust", auth, func(tx Tx, b *ResourceBinding) error {
		if err := c.confirmResourceBinding(auth, b); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE loom_resource_bindings SET incarnation=$2, trusted=false, trusted_at=NULL, revision=revision+1
			WHERE service=$1`, c.reg.Service, uuid.New()); err != nil {
			return err
		}
		return c.distrustResourceAttempts(ctx, tx)
	})
}

// TrustResources ends the quarantine if the store accounts for everything
// its drivers list. It reads each driver's complete inventory, adopts the
// instances that match an attempt under their original identity, and records
// attempts missing from a restored store when evidence proves them. Any
// instance left over keeps the store quarantined and is reported.
//
// An adopted attempt proves that every earlier one of its resource was
// released. Those that a restored store still shows as held are withdrawn, so
// that their end is not taken for that of the resource
// (ResourceReconciliation.Superseded).
//
// A store that is trusted already is refused, and no driver is asked: call
// ResetResourceTrust first to have its inventory checked again.
func (c *Client) TrustResources(ctx context.Context, auth ResourceAuthority, evidence ...ResourceOwnership) (ResourceReconciliation, error) {
	ctx, leave, err := c.enter(ctx, "trust resources")
	if err != nil {
		return ResourceReconciliation{}, err
	}
	defer leave()
	var report ResourceReconciliation
	auth, err = c.checkResourceAuthority(auth, true)
	if err != nil {
		return report, err
	}
	unlock, err := c.lockResourceOperation(ctx)
	if err != nil {
		return report, err
	}
	defer unlock()
	read, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil {
		return report, err
	}
	// The drivers answer before the transaction opens. Nothing launches in
	// between: the store is quarantined, and the revision shows any change.
	var inventory []ResourceHandle
	var incomplete error
	if c.confirmResourceBinding(auth, read) == nil && !read.Trusted {
		if inventory, incomplete = c.resourceInventory(ctx); ctx.Err() != nil {
			return report, ctx.Err()
		}
	}
	_, err = c.administerResources(ctx, "trust", auth, func(tx Tx, b *ResourceBinding) error {
		switch err := c.confirmResourceBinding(auth, b); {
		case err != nil:
			return err
		case read == nil || b.revision != read.revision:
			return errResourceStale
		case b.Trusted:
			return errResourceTrusted
		case incomplete != nil:
			return incomplete
		}
		var err error
		if report, err = c.reconcileResources(ctx, tx, inventory, evidence); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE loom_resource_bindings SET trusted=true, trusted_at=clock_timestamp(), revision=revision+1 WHERE service=$1`, c.reg.Service)
		return err
	})
	return report, err
}

// checkResourceAuthority refuses what cannot be put on record. Go on with the
// authority it answers: this is the one place where the text of an operator
// call is normalized, so that what is compared is what was stored.
func (c *Client) checkResourceAuthority(auth ResourceAuthority, evidence bool) (ResourceAuthority, error) {
	if len(c.resourceDrivers) == 0 {
		return auth, errNoResources
	}
	for _, text := range []*string{&auth.Actor, &auth.Reason, &auth.Evidence} {
		*text = strings.TrimSpace(*text)
	}
	if auth.Actor == "" || auth.Reason == "" || evidence && auth.Evidence == "" {
		return auth, resourceRequestError("loom: a resource binding operation requires an actor, a reason and an evidence reference")
	}
	for _, text := range []string{auth.Actor, auth.Reason, auth.Evidence} {
		if len(text) > maxResourceReason {
			return auth, resourceRequestError("loom: a resource actor, reason or evidence reference exceeds 1 KiB")
		}
		if err := checkResourceString(text); err != nil {
			return auth, resourceRequestError("loom: a resource actor, reason or evidence reference contains a marker or NUL")
		}
	}
	return auth, nil
}

func (c *Client) confirmResourceAuthority(auth ResourceAuthority) error {
	if auth.InstallationID != c.resourceInstallationID || auth.HostID != c.resourceHostID {
		return errResourceConfirmation
	}
	return nil
}

func (c *Client) confirmResourceBinding(auth ResourceAuthority, b *ResourceBinding) error {
	if err := c.confirmResourceAuthority(auth); err != nil {
		return err
	}
	if err := c.matchResourceBinding(b); err != nil {
		return err
	}
	if auth.Incarnation != b.Incarnation {
		return errResourceStale
	}
	return nil
}

// administerResources runs one decision on the locked binding and audits it
// in the same transaction. A refusal undoes the decision's writes and keeps
// its audit record. Any other error leaves no trace of either.
func (c *Client) administerResources(ctx context.Context, action string, auth ResourceAuthority, decide func(Tx, *ResourceBinding) error) (ResourceBinding, error) {
	return c.decideResources(ctx, &resourceAudit{action: action, actor: auth.Actor, reason: auth.Reason, evidence: auth.Evidence}, decide)
}

// decideResources is administerResources for any audit record. decide may
// add to it what only the transaction shows.
func (c *Client) decideResources(ctx context.Context, record *resourceAudit, decide func(Tx, *ResourceBinding) error) (ResourceBinding, error) {
	var none ResourceBinding
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return none, err
	}
	defer tx.Rollback(ctx)
	b, err := c.readResourceBinding(ctx, tx, " FOR UPDATE")
	if err != nil {
		return none, err
	}
	step, err := tx.Begin(ctx)
	if err != nil {
		return none, err
	}
	refusal := decide(step, b)
	outcome := "applied"
	if refusal == nil {
		err = step.Commit(ctx)
	} else if outcome = resourceRefusal(refusal); outcome != "" {
		err = step.Rollback(ctx)
	} else {
		return none, refusal
	}
	if err != nil {
		return none, err
	}
	if b, err = c.readResourceBinding(ctx, tx, ""); err != nil {
		return none, err
	}
	record.outcome = outcome
	if b != nil && record.incarnation == uuid.Nil {
		record.incarnation = b.Incarnation
	}
	if err := c.auditResource(ctx, tx, *record); err != nil {
		return none, err
	}
	if err := tx.Commit(ctx); err != nil {
		return none, err
	}
	if refusal != nil {
		return none, refusal
	}
	return *b, nil
}

// resourceRequestError refuses a request that cannot even be put on record.
// Its text is fixed.
type resourceRequestError string

func (e resourceRequestError) Error() string { return string(e) }

const errNoResources = resourceRequestError("loom: this service declares no resources")

// ResourceRefusal is the code under which a decision about resources was
// refused, as the audit has it. "refused_request" and, on SQLite beside a
// running controller, "refused_controller_running" are not put on record. The text of such an error is safe to show. It is empty for any
// other error: that one can hold a store's text, and leaves open whether the
// decision was applied.
func ResourceRefusal(err error) string {
	if _, ok := errors.AsType[resourceRequestError](err); ok {
		return "refused_request"
	}
	return resourceRefusal(err)
}

// resourceRefusal is the audit code of a decision against the operator, or
// empty for a failure to decide.
func resourceRefusal(err error) string {
	for _, refusal := range []struct {
		err  error
		code string
	}{
		{errResourceUnbound, "refused_unbound"},
		{errResourceInstallationMismatch, "refused_installation_mismatch"},
		{errResourceHostMismatch, "refused_host_mismatch"},
		{errResourceConfirmation, "refused_confirmation"},
		{errResourceStale, "refused_stale"},
		{errResourceInventory, "refused_inventory"},
		{errResourceUnaccounted, "refused_unaccounted"},
		{errResourceEvidence, "refused_evidence"},
		{errResourceQuarantined, "refused_quarantined"},
		{errResourceTrusted, "refused_trusted"},
		{errResourceTarget, "refused_stale_target"},
		{errResourceBarred, "refused_barrier"},
		{errResourceHeld, "refused_held"},
		{errResourceGrant, "refused_grant"},
		{errResourceProof, "refused_proof"},
		{errResourceLive, "refused_live"},
		{errResourceSettled, "refused_settled"},
		{errResourcePending, "refused_pending"},
		{errResourceUnverified, "refused_unverified"},
		{errResourceControllerElsewhere, "refused_controller_running"}, // never audited
	} {
		if errors.Is(err, refusal.err) {
			return refusal.code
		}
	}
	return ""
}

// distrustResourceAttempts invalidates claims, so a late answer changes
// nothing. An attempt with no recorded instance may have been launched after
// the backup was taken: it has to be looked for before it is started. Not
// so one that failed to start, or that an operator resolved.
func (c *Client) distrustResourceAttempts(ctx context.Context, tx Tx) error {
	_, err := tx.Exec(ctx, `
		UPDATE loom_resources SET claim_id=NULL, claimed_by=NULL, lease_until=NULL, claim_epoch=claim_epoch+1,
			uncertain_start=(uncertain_start OR (handle IS NULL AND status NOT IN ('start_failed', 'gone')))
		WHERE installation=$1 AND service=$2 AND status<>'released'`, c.resourceInstallation(), c.reg.Service)
	return err
}

// resourceInventory lists every registered driver. Its errors name the driver
// and carry a safe code, and the objects that a ResourceInventoryRefused
// names, not the backend's text.
func (c *Client) resourceInventory(ctx context.Context) ([]ResourceHandle, error) {
	ctx, cancel := c.clock.WithTimeout(ctx, resourceInventoryTimeout)
	defer cancel()
	var all []ResourceHandle
	for name, driver := range c.resourceDrivers {
		scope := c.resourceScope(name)
		handles, err := c.listResources(ctx, driver, scope)
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return nil, fmt.Errorf("%w: driver %q: %s%s", errResourceInventory, name, resourceErrorCode(err), refusedResourceObjects(err))
		}
		for _, h := range handles {
			if h.Key.Scope != scope {
				return nil, fmt.Errorf("%w: driver %q listed another scope", errResourceInventory, name)
			}
		}
		all = append(all, handles...)
	}
	return all, nil
}

// listResources is List, where a panic is one more failed inventory.
func (c *Client) listResources(ctx context.Context, d ResourceDriver, scope ResourceScope) (handles []ResourceHandle, err error) {
	defer func() {
		if r := recover(); r != nil { // the value may hold backend text
			c.log.ErrorContext(ctx, "resource driver panicked", "driver", scope.Driver, "type", fmt.Sprintf("%T", r))
			handles, err = nil, errors.New("loom: resource inventory panicked")
		}
	}()
	ctx, call := c.beginResourceCall(ctx, scope.Driver, resourceOpList, "")
	defer call.end(resourceCallPanicked)
	handles, err = d.List(ctx, scope)
	call.end(resourceCallOutcome(err))
	return handles, err
}

func (c *Client) reconcileResources(ctx context.Context, tx Tx, inventory []ResourceHandle, evidence []ResourceOwnership) (ResourceReconciliation, error) {
	var none, report ResourceReconciliation
	claimed := make(map[ResourceKey]ResourceOwnership, len(evidence))
	for _, e := range evidence {
		spec, err := c.prepareResourceSpec(e.Driver, e.Spec)
		if err != nil {
			return none, errResourceEvidence
		}
		e.Spec = spec
		key, err := newResourceKey(c.resourceScope(e.Driver), e.Incarnation, e.Aggregate, e.Namespace, e.InstanceID, e.Resource, e.Attempt, spec)
		if err != nil {
			return none, errResourceEvidence
		}
		claimed[key] = e
	}
	found := make(map[ResourceKey]bool, len(inventory))
	var adopted []adoptedResource
	for _, h := range inventory {
		a, ok, err := c.adoptResource(ctx, tx, h, claimed)
		if err != nil {
			return none, err
		}
		if ok {
			found[h.Key] = true
			adopted = append(adopted, a)
			report.Adopted = append(report.Adopted, h.Key.Name)
		} else {
			report.Unaccounted = append(report.Unaccounted, publicResourceName(h.Key))
		}
	}
	if len(report.Unaccounted) > 0 {
		return ResourceReconciliation{Unaccounted: report.Unaccounted}, errResourceUnaccounted
	}
	if len(claimed) > 0 {
		return none, errResourceEvidence
	}
	superseded, contradictory, err := c.supersedeResources(ctx, tx, adopted, found)
	if err != nil {
		return none, err
	}
	if len(contradictory) > 0 {
		return ResourceReconciliation{Unaccounted: contradictory}, errResourceUnaccounted
	}
	report.Superseded = superseded
	held, err := c.queryResourceAttempts(ctx, tx, `installation=$1 AND service=$2 AND status<>'released' ORDER BY opened_at, seq`, c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return none, err
	}
	byDriver := heldByDriver{}
	for _, a := range held {
		byDriver[a.driver]++
	}
	if missing := c.unregistered(byDriver); len(missing) > 0 {
		return none, missing.err(errResourceInventory)
	}
	for _, a := range held {
		if !found[a.key(c.reg.Service)] && !slices.Contains(superseded, a.outside) {
			report.Missing = append(report.Missing, a.outside)
		}
		// Later attempts follow every one known to have existed.
		if err := c.raiseResourceAttempt(ctx, tx, a.instance, a.name, a.attempt); err != nil {
			return none, err
		}
	}
	return report, nil
}

// supersedeResources withdraws every earlier unreleased attempt of a resource
// whose attempt N was adopted. Loom starts N only after each earlier one was
// released, so the instance of N, verified, proves that they were, whatever a
// restored store says. If the loop were still asked about them, it would find
// them gone and end or restart the resource, which stops N as well.
//
// They are released like any other: by the driver's word, and an uncertain
// start only once an operator resolves it. Until then a look is told of N
// alone (prepareLookResources).
//
// That proof fails if an earlier attempt is listed too, and for evidence of an
// attempt that the store has a later one of, or another of that number. Those
// are answered as contradictory, and the caller undoes everything.
func (c *Client) supersedeResources(ctx context.Context, tx Tx, adopted []adoptedResource, found map[ResourceKey]bool) (superseded, contradictory []string, err error) {
	for _, a := range adopted {
		if _, _, err := c.lockResourceInstance(ctx, tx, a.instance); err != nil {
			return nil, nil, err
		}
		if _, err := c.lockResourceMark(ctx, tx, a.instance, a.name); err != nil {
			return nil, nil, err
		}
		others, err := c.queryResourceAttempts(ctx, tx, resourceInstanceIs+` AND name=$6 AND outside<>$7 AND (status<>'released' OR attempt>=$8)
			ORDER BY attempt, seq FOR UPDATE`, c.resourceInstanceArgs(a.instance, a.name, a.outside, a.attempt)...)
		if err != nil {
			return nil, nil, err
		}
		for _, o := range others {
			switch {
			case found[o.key(c.reg.Service)]: // which holds the other way round too
				contradictory = append(contradictory, a.outside, o.outside)
			case o.attempt < a.attempt:
				if err := c.withdrawSuperseded(ctx, tx, o); err != nil {
					return nil, nil, err
				}
				superseded = append(superseded, o.outside)
			case a.byEvidence:
				contradictory = append(contradictory, a.outside)
			}
		}
	}
	slices.Sort(contradictory)
	return superseded, slices.Compact(contradictory), nil
}

// withdrawSuperseded also drops the notes that no look has heard. The loop
// decided on them before it opened the successor, and would now decide on
// them again.
func (c *Client) withdrawSuperseded(ctx context.Context, tx Tx, a resourceAttempt) error {
	if err := c.changeResourceNotes(ctx, tx, a, func([]ResourceNote) []ResourceNote { return []ResourceNote{} }); err != nil {
		return err
	}
	_, err := c.releaseResourceAttempt(ctx, tx, a)
	return err
}

// adoptedResource is an attempt whose instance was listed. byEvidence tells
// that the store had no row of it.
type adoptedResource struct {
	resourceAttempt
	byEvidence bool
}

// adoptResource accounts for one listed instance under its original key. It
// removes the evidence it uses from claimed. ok is false if nothing accounts
// for the instance.
func (c *Client) adoptResource(ctx context.Context, tx Tx, h ResourceHandle, claimed map[ResourceKey]ResourceOwnership) (a adoptedResource, ok bool, err error) {
	rows, err := c.queryResourceAttempts(ctx, tx, `installation=$1 AND service=$2 AND driver=$3 AND outside=$4 FOR UPDATE`,
		c.resourceInstallation(), c.reg.Service, h.Key.Scope.Driver, h.Key.Name)
	if err != nil {
		return a, false, err
	}
	if len(rows) == 1 {
		a.resourceAttempt = rows[0]
	} else {
		e, ok := claimed[h.Key]
		if !ok {
			return a, false, nil
		}
		in := loopInstance{e.Aggregate, e.Namespace, e.InstanceID}
		mark, err := c.lockResourceMark(ctx, tx, in, e.Resource)
		if err != nil || mark.barred { // its authority was revoked
			return a, false, err
		}
		if archived, err := c.resourceArchived(ctx, tx, h.Key); err != nil || archived {
			return a, false, err
		}
		a.byEvidence = true
		a.resourceAttempt = resourceAttempt{
			installation: c.resourceInstallation(), incarnation: e.Incarnation, instance: in, name: e.Resource, attempt: e.Attempt,
			driver: e.Driver, outside: h.Key.Name, ownerDigest: h.Key.OwnerDigest, specDigest: h.Key.SpecDigest, spec: e.Spec,
			desired: resourceHold, status: ResourceUnknown, barrier: mark.generation,
		}
		if a.seq, err = c.nextResourceSeq(ctx, tx, in); err != nil {
			return a, false, err
		}
		if err := c.insertResourceAttempt(ctx, tx, a.resourceAttempt); err != nil {
			return a, false, err
		}
	}
	delete(claimed, h.Key)
	// Derive the key again: a row edited or half restored proves nothing.
	key, err := newResourceKey(c.resourceScope(a.driver), a.incarnation, a.instance.aggregate, a.instance.namespace, a.instance.id, a.name, a.attempt, a.spec)
	if err != nil || key != a.key(c.reg.Service) || a.status == ResourceReleased {
		return a, false, nil
	}
	if len(a.ref) == 0 {
		err = verifyResourceHandle(key, h)
	} else {
		err = verifyResourceInstance(ResourceHandle{Key: key, Ref: a.ref}, h)
	}
	if err != nil {
		return a, false, nil
	}
	claim, ok, err := c.takeResourceInstance(ctx, tx, h, resourceAdopt, "trust", resourceAdoptLease)
	if err != nil || !ok {
		return a, false, err // !ok: a cleanup still has it
	}
	if len(a.ref) == 0 {
		// Only a probe says it runs; the driver says it exists.
		if _, err := tx.Exec(ctx, `UPDATE loom_resources SET handle=$9, status=$10, uncertain_start=false, observation_rev=observation_rev+1
			WHERE `+resourceAttemptIs, c.resourceAttemptArgs(a.resourceAttempt, string(h.Ref), ResourceUnknown)...); err != nil {
			return a, false, err
		}
	}
	ok, err = c.settleResourceInstance(ctx, tx, claim, "adopted")
	return a, ok, err
}
