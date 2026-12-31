package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// A store cannot tell from its own contents that it is empty by mistake, was
// restored from a backup or belongs to another installation. So it says
// nothing about trust: an operator binds it, resets it after a restore, and
// has it trusted once the backend's inventory is accounted for. Until then
// Loom opens, launches, stops and removes no resource on it.
//
// Each driver is trusted by itself, on its own inventory. One that cannot list
// what it has, or lists what the store does not account for, stays quarantined
// alone.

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
	// Trusted holds if every driver that the client which read it registers is
	// trusted. Trusts tells for one.
	Trusted   bool
	BoundAt   time.Time
	TrustedAt *time.Time // when a driver was last trusted

	revision int64
	drivers  string // a resourceTrust of this incarnation, or empty
}

// resourceTrust is the column trusted_drivers. A driver joins it once its own
// inventory was accounted for, and only a reset, which mints another
// incarnation, takes one out. So trust in one driver is the same trust for as
// long as the incarnation is, whatever becomes of its peers.
//
// A build from before it writes the column trusted alone. That does not say
// which drivers were accounted for, and such a build also works for one that
// was registered later. So it is no trust in any. Its reset ends this one by
// the incarnation.
type resourceTrust struct {
	Incarnation uuid.UUID `json:"incarnation"`
	Drivers     []string  `json:"drivers"`
}

// Trusts reports that a driver's inventory was accounted for under this
// binding. Nothing of any other driver is opened, launched, stopped or removed.
func (b ResourceBinding) Trusts(driver string) bool { return slices.Contains(b.trusts(), driver) }

// trusts answers the trusted drivers. Some may be none of this client's.
func (b ResourceBinding) trusts() []string {
	if b.drivers == "" {
		return nil
	}
	var t resourceTrust
	if json.Unmarshal([]byte(b.drivers), &t) != nil { // readResourceBinding has read it
		return nil
	}
	return t.Drivers
}

// trustsAny is false for a store that is quarantined as a whole.
func (b ResourceBinding) trustsAny() bool { return len(b.trusts()) > 0 }

// trustedDrivers are this client's drivers that b trusts, by name.
func (c *Client) trustedDrivers(b ResourceBinding) []string {
	return slices.DeleteFunc(c.driverNames(), func(name string) bool { return !b.Trusts(name) })
}

// quarantinedDrivers are this client's others.
func (c *Client) quarantinedDrivers(b ResourceBinding) []string {
	return slices.DeleteFunc(c.driverNames(), b.Trusts)
}

func (c *Client) driverNames() []string { return slices.Sorted(maps.Keys(c.resourceDrivers)) }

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
	// Trusted drivers left the quarantine. With an error beside them, the ones
	// it names did not.
	Trusted []string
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
	// Unaccounted instances keep their driver quarantined. Nothing of it is
	// adopted while there are any. One whose name Loom did not write is given as
	// ResourceUnrecognized: such a name can be any text of the backend's.
	// Two attempts of one resource that are both listed contradict each other,
	// so both are given, and so is evidence of an attempt that the store has a
	// later one of.
	Unaccounted []string
}

const resourceBindingColumns = `installation, host_id, incarnation, trusted, bound_at, trusted_at, revision, trusted_drivers`

// readResourceBinding answers nil for a store nobody has bound.
func (c *Client) readResourceBinding(ctx context.Context, q querier, lock string) (*ResourceBinding, error) {
	var b ResourceBinding
	var trusted bool
	var drivers string
	err := q.QueryRow(ctx, `SELECT `+resourceBindingColumns+` FROM loom_resource_bindings WHERE service=$1`+lock, c.reg.Service).
		Scan(&b.InstallationID, &b.HostID, &b.Incarnation, &trusted, &b.BoundAt, &b.TrustedAt, &b.revision, &drivers)
	if errors.Is(err, ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("loom: reading the resource binding: %w", err)
	}
	if drivers != "" {
		var t resourceTrust
		if err := json.Unmarshal([]byte(drivers), &t); err != nil {
			return nil, fmt.Errorf("loom: reading the trusted resource drivers: %w", err)
		}
		if t.Incarnation == b.Incarnation {
			b.drivers = drivers
		}
	}
	b.Trusted = trusted && b.trustsAny()
	if len(c.resourceDrivers) > 0 {
		b.Trusted = len(c.quarantinedDrivers(b)) == 0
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
	switch quarantined := c.quarantinedDrivers(*b); {
	case !b.trustsAny():
		c.log.WarnContext(ctx, "resource store is quarantined: no resource starts or stops until an operator trusts its inventory", "service", c.reg.Service)
	case len(quarantined) > 0:
		c.log.WarnContext(ctx, "resource drivers are quarantined: no resource of theirs starts or stops until an operator trusts their inventory", "service", c.reg.Service, "drivers", quarantined)
	}
	return nil
}

// trustedResourceBinding is the gate before any launch or deletion by a driver.
// Call it in the transaction that opens or claims the work: it holds the
// binding against a concurrent reset until that commits.
func (c *Client) trustedResourceBinding(ctx context.Context, tx Tx, driver string) (*ResourceBinding, error) {
	b, err := c.lockTrustedBinding(ctx, tx)
	if err == nil && !b.Trusts(driver) {
		return nil, fmt.Errorf("%w: driver %q", errResourceQuarantined, driver)
	}
	return b, err
}

// lockTrustedBinding is trustedResourceBinding before a driver is chosen: the
// store trusts at least one.
func (c *Client) lockTrustedBinding(ctx context.Context, tx Tx) (*ResourceBinding, error) {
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
	if !b.trustsAny() {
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
		if _, err := tx.Exec(ctx, `UPDATE loom_resource_bindings SET incarnation=$2, trusted=false, trusted_drivers='', trusted_at=NULL, revision=revision+1
			WHERE service=$1`, c.reg.Service, uuid.New()); err != nil {
			return err
		}
		return c.distrustResourceAttempts(ctx, tx)
	})
}

// TrustResources ends the quarantine of each driver whose inventory the store
// accounts for in full. It reads each driver's complete inventory, adopts the
// instances that match an attempt under their original identity, and records
// attempts missing from a restored store when evidence proves them.
//
// A driver stays quarantined if it cannot list everything, if any instance of
// its own is left over, or if it holds attempts and this client does not
// register it. The others are trusted all the same. The error then names each
// that was refused and why, ResourceReconciliation.Trusted the others, and the
// audit has both. Correct what it says and call again: that is about the
// refused ones alone. Evidence that matches no instance refuses the call.
//
// An adopted attempt proves that every earlier one of its resource was
// released. Those that a restored store still shows as held are withdrawn, so
// that their end is not taken for that of the resource
// (ResourceReconciliation.Superseded). That needs the inventory of the driver
// of each: without it the adopting driver stays quarantined too.
//
// If every driver is trusted already the call is refused, and no driver is
// asked: call ResetResourceTrust first to have the inventory checked again. A
// driver registered later is not trusted yet, and neither is any driver of a
// store that only a build from before trust went by driver has trusted.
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
	// The drivers answer before the transaction opens. Nothing of a quarantined
	// one launches in between, and the revision shows any change.
	var inventories map[string]driverInventory
	if c.confirmResourceBinding(auth, read) == nil && !read.Trusted {
		if inventories = c.resourceInventories(ctx, c.driverNames()); ctx.Err() != nil {
			return report, ctx.Err()
		}
	}
	var refused driverRefusals
	_, err = c.administerResources(ctx, "trust", auth, func(tx Tx, b *ResourceBinding) error {
		switch err := c.confirmResourceBinding(auth, b); {
		case err != nil:
			return err
		case read == nil || b.revision != read.revision:
			return errResourceStale
		case b.Trusted:
			return errResourceTrusted
		}
		var err error
		if report, refused, err = c.trustDrivers(ctx, tx, *b, inventories, evidence); err != nil {
			return err
		}
		if len(report.Trusted) == 0 {
			return refused.err()
		}
		names := append(b.trusts(), report.Trusted...)
		slices.Sort(names)
		trust, err := json.Marshal(resourceTrust{Incarnation: b.Incarnation, Drivers: names})
		if err != nil {
			return err
		}
		// A build from before trusted_drivers goes by trusted alone.
		if _, err := tx.Exec(ctx, `UPDATE loom_resource_bindings SET trusted=$2, trusted_drivers=$3, trusted_at=clock_timestamp(), revision=revision+1 WHERE service=$1`,
			c.reg.Service, len(refused) == 0, string(trust)); err != nil {
			return err
		}
		for _, driver := range slices.Sorted(maps.Keys(refused)) {
			if err := c.auditResource(ctx, tx, resourceAudit{action: "trust", outcome: resourceRefusal(refused[driver]), incarnation: b.Incarnation,
				actor: auth.Actor, reason: auth.Reason + " driver=" + driver, evidence: auth.Evidence}); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		err = refused.err()
	}
	return report, err
}

// driverRefusals is why something was refused to each of some drivers.
type driverRefusals map[string]error

// err names them all, or is nil if there are none.
func (r driverRefusals) err() error {
	var all refusedDrivers
	for _, driver := range slices.Sorted(maps.Keys(r)) {
		all = append(all, r[driver])
	}
	switch len(all) {
	case 0:
		return nil
	case 1:
		return all[0]
	}
	return all
}

type refusedDrivers []error

func (e refusedDrivers) Unwrap() []error { return e }

func (e refusedDrivers) Error() string {
	said := make([]string, len(e))
	for i, err := range e {
		said[i] = err.Error()
	}
	return strings.Join(said, "; ")
}

// checkResourceAuthority refuses what cannot be put on record. Go on with the
// authority it answers: this is the one place where the text of an operator
// call is normalized, so that what is compared is what was stored.
func (c *Client) checkResourceAuthority(auth ResourceAuthority, evidence bool) (ResourceAuthority, error) {
	if len(c.resourceDrivers) == 0 {
		return auth, c.noResources()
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

// noResources says why this client has no driver.
func (c *Client) noResources() error {
	if c.resourcesDisabled {
		return ErrResourcesDisabled
	}
	return errNoResources
}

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

// driverInventory is all that a driver has, or why that is not known. With an
// error it holds no instance: nothing may be concluded from a part.
type driverInventory struct {
	handles []ResourceHandle
	err     error
}

// resourceInventories lists each of the named drivers. They are asked at once,
// each with its own time, so one that hangs or fails takes nothing from the
// others.
func (c *Client) resourceInventories(ctx context.Context, drivers []string) map[string]driverInventory {
	all := make(map[string]driverInventory, len(drivers))
	if len(drivers) == 1 {
		all[drivers[0]] = c.resourceInventory(ctx, drivers[0])
		return all
	}
	answers := make([]driverInventory, len(drivers))
	var left atomic.Int64
	left.Store(int64(len(drivers)))
	done := make(chan struct{})
	resume := c.clock.Park(ctx)
	for i, name := range drivers {
		c.asOwned(ctx, func(owned context.Context) {
			c.clock.Go(owned, func(owned context.Context) {
				c.unowned(owned, ctx, func(ctx context.Context) { answers[i] = c.resourceInventory(ctx, name) })
				if left.Add(-1) == 0 {
					resume() // before this goroutine ends, so that time stands still between
					close(done)
				}
			})
		})
	}
	if len(drivers) > 0 {
		<-done
	}
	for i, name := range drivers {
		all[name] = answers[i]
	}
	return all
}

// resourceInventory lists one driver. The error names the driver and carries a
// safe code, and the objects that a ResourceInventoryRefused names, not the
// backend's text.
func (c *Client) resourceInventory(ctx context.Context, name string) driverInventory {
	ctx, cancel := c.clock.WithTimeout(ctx, resourceInventoryTimeout)
	defer cancel()
	scope := c.resourceScope(name)
	handles, err := c.listResources(ctx, c.resourceDrivers[name], scope)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return driverInventory{err: fmt.Errorf("%w: driver %q: %s%s", errResourceInventory, name, resourceErrorCode(err), refusedResourceObjects(err))}
	}
	for _, h := range handles {
		if h.Key.Scope != scope {
			return driverInventory{err: fmt.Errorf("%w: driver %q listed another scope", errResourceInventory, name)}
		}
	}
	return driverInventory{handles: handles}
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

// trustDrivers reconciles the store with the drivers that b does not trust yet,
// and answers in report.Trusted those that it accounts for. What it found out
// about the others is undone. If there is none, report only has the instances
// that are unaccounted for.
func (c *Client) trustDrivers(ctx context.Context, tx Tx, b ResourceBinding, inventories map[string]driverInventory, evidence []ResourceOwnership) (report ResourceReconciliation, refused driverRefusals, err error) {
	refused = driverRefusals{}
	held, err := c.resourcesHeldByDriver(ctx, tx)
	if err != nil {
		return report, nil, err
	}
	for driver, n := range c.unregistered(held) {
		if !b.Trusts(driver) {
			refused[driver] = heldByDriver{driver: n}.err(errResourceInventory)
		}
	}
	drivers := c.quarantinedDrivers(b)
	for _, driver := range drivers {
		if err := inventories[driver].err; err != nil {
			refused[driver] = err
		}
	}
	unaccounted := map[string][]string{}
	for {
		drivers = slices.DeleteFunc(drivers, func(driver string) bool { return refused[driver] != nil })
		report = ResourceReconciliation{}
		if len(drivers) > 0 {
			step, err := tx.Begin(ctx)
			if err != nil {
				return report, nil, err
			}
			defer step.Rollback(ctx)
			r := driverReconciliation{c: c, drivers: drivers, inventories: inventories, before: refused, refused: driverRefusals{}, unaccounted: unaccounted}
			if report, err = r.run(ctx, step, evidence); err != nil {
				return ResourceReconciliation{}, nil, err
			}
			if len(r.refused) > 0 {
				// The others may have relied on it: they are looked at anew.
				if err := step.Rollback(ctx); err != nil {
					return ResourceReconciliation{}, nil, err
				}
				maps.Copy(refused, r.refused)
				continue
			}
			if err := step.Commit(ctx); err != nil {
				return ResourceReconciliation{}, nil, err
			}
			report.Trusted = drivers
		}
		for _, driver := range slices.Sorted(maps.Keys(unaccounted)) {
			report.Unaccounted = append(report.Unaccounted, unaccounted[driver]...)
		}
		return report, refused, nil
	}
}

// driverReconciliation is one attempt to account for the inventories of
// drivers. It finds out which of them have to be refused.
type driverReconciliation struct {
	c           *Client
	drivers     []string
	inventories map[string]driverInventory // of every registered driver
	before      driverRefusals             // refused by an earlier attempt, or before the first
	refused     driverRefusals
	unaccounted map[string][]string
}

// leaves refuses a driver for instances of its own.
func (r *driverReconciliation) leaves(driver string, outside ...string) {
	for _, name := range outside {
		// The other of two that contradict each other may be of another driver.
		if name == ResourceUnrecognized || !slices.Contains(r.unaccounted[driver], name) {
			r.unaccounted[driver] = append(r.unaccounted[driver], name)
		}
	}
	r.refused[driver] = fmt.Errorf("%w: driver %q", errResourceUnaccounted, driver)
}

func (r *driverReconciliation) run(ctx context.Context, tx Tx, evidence []ResourceOwnership) (ResourceReconciliation, error) {
	c := r.c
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
	found := map[ResourceKey]bool{}
	for driver, inventory := range r.inventories {
		if !slices.Contains(r.drivers, driver) { // trusted already, or refused: it adopts nothing
			for _, h := range inventory.handles {
				found[h.Key] = true
			}
		}
	}
	var adopted []adoptedResource
	for _, driver := range r.drivers {
		for _, h := range r.inventories[driver].handles {
			a, ok, err := c.adoptResource(ctx, tx, h, claimed)
			if err != nil {
				return none, err
			}
			if ok {
				found[h.Key] = true
				adopted = append(adopted, a)
				report.Adopted = append(report.Adopted, h.Key.Name)
			} else {
				r.leaves(driver, publicResourceName(h.Key))
			}
		}
	}
	if len(r.refused) > 0 {
		return none, nil
	}
	for key := range claimed {
		// A refused driver's evidence was not looked at.
		if r.before[key.Scope.Driver] == nil {
			return none, errResourceEvidence
		}
	}
	superseded, err := r.supersede(ctx, tx, adopted, found)
	if err != nil || len(r.refused) > 0 {
		return none, err
	}
	report.Superseded = superseded
	held, err := c.queryResourceAttempts(ctx, tx, `installation=$1 AND service=$2 AND status<>'released' ORDER BY opened_at, seq`, c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return none, err
	}
	for _, a := range held {
		if slices.Contains(r.drivers, a.driver) && !found[a.key(c.reg.Service)] && !slices.Contains(superseded, a.outside) {
			report.Missing = append(report.Missing, a.outside)
		}
		// Later attempts follow every one known to have existed.
		if err := c.raiseResourceAttempt(ctx, tx, a.instance, a.name, a.attempt); err != nil {
			return none, err
		}
	}
	return report, nil
}

// supersede withdraws every earlier unreleased attempt of a resource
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
// attempt that the store has a later one of, or another of that number. It is
// not looked for where the earlier attempt's driver has no whole inventory.
// Each refuses the driver that would adopt, and the caller undoes everything.
func (r *driverReconciliation) supersede(ctx context.Context, tx Tx, adopted []adoptedResource, found map[ResourceKey]bool) (superseded []string, err error) {
	c := r.c
	contradictory := map[string][]string{}
	for _, a := range adopted {
		if _, _, err := c.lockResourceInstance(ctx, tx, a.instance); err != nil {
			return nil, err
		}
		if _, err := c.lockResourceMark(ctx, tx, a.instance, a.name); err != nil {
			return nil, err
		}
		others, err := c.queryResourceAttempts(ctx, tx, resourceInstanceIs+` AND name=$6 AND outside<>$7 AND (status<>'released' OR attempt>=$8)
			ORDER BY attempt, seq FOR UPDATE`, c.resourceInstanceArgs(a.instance, a.name, a.outside, a.attempt)...)
		if err != nil {
			return nil, err
		}
		for _, o := range others {
			inventory, listed := r.inventories[o.driver]
			switch {
			case found[o.key(c.reg.Service)]: // which holds the other way round too
				contradictory[a.driver] = append(contradictory[a.driver], a.outside, o.outside)
			case o.attempt < a.attempt && (!listed || inventory.err != nil):
				r.refused[a.driver] = fmt.Errorf("%w: driver %q has a later attempt of a resource that driver %q holds, and that one has no complete inventory", errResourceInventory, a.driver, o.driver)
			case o.attempt < a.attempt:
				if err := c.withdrawSuperseded(ctx, tx, o); err != nil {
					return nil, err
				}
				superseded = append(superseded, o.outside)
			case a.byEvidence:
				contradictory[a.driver] = append(contradictory[a.driver], a.outside)
			}
		}
	}
	for driver, outside := range contradictory {
		slices.Sort(outside)
		r.leaves(driver, slices.Compact(outside)...)
	}
	return superseded, nil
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
