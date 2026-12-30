package loom

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// What the console and the resources command show (spec §9). It is read
// only and redacted: no spec, no backend identity, no text of a driver's, and
// not the installation, which an operator confirms from a record kept elsewhere.

const (
	defaultResourceListLimit = 500
	maxResourceListLimit     = 10_000
)

// ResourceUnrecognized stands for the name of an instance whose metadata is
// not an identity Loom wrote.
const ResourceUnrecognized = "unrecognized"

// ResourceFilter selects attempts not yet released. Empty fields match all.
type ResourceFilter struct {
	Driver, Status, Namespace string
	Limit                     int // 500 if zero, at most 10000
}

// ResourceList is a page of attempts, those that need a person first.
type ResourceList struct {
	Service string               `json:"service"`
	Items   []ResourceInspection `json:"items"`
	Total   int                  `json:"total"` // how many match, shown or not
}

// ListResources reads the service's attempts not yet released, also those that
// this build neither declares nor has a driver for. Like Resources it
// authorizes nobody.
func (c *Client) ListResources(ctx context.Context, f ResourceFilter) (ResourceList, error) {
	list := ResourceList{Service: c.reg.Service, Items: []ResourceInspection{}}
	if f.Status != "" && !slices.Contains(resourceStatuses[:], f.Status) {
		return list, resourceRequestError("loom: the status must be one of " + strings.Join(resourceStatuses[:], ", "))
	}
	if f.Limit < 0 || f.Limit > maxResourceListLimit {
		return list, resourceRequestError("loom: the limit must be from 1 to " + strconv.Itoa(maxResourceListLimit))
	}
	held, err := c.HeldResources(ctx, f.Driver)
	if err != nil {
		return list, err
	}
	held = slices.DeleteFunc(held, func(r ResourceInspection) bool {
		return f.Status != "" && r.Status != f.Status || f.Namespace != "" && r.Namespace != f.Namespace
	})
	slices.SortStableFunc(held, func(a, b ResourceInspection) int { return cmp.Compare(a.urgency(), b.urgency()) })
	list.Total = len(held)
	list.Items = append(list.Items, held[:min(len(held), cmp.Or(f.Limit, defaultResourceListLimit))]...)
	return list, nil
}

func (r ResourceInspection) urgency() int {
	switch {
	case r.NextAction == ResourceActionResolve, r.NextAction == ResourceActionDriver, r.NextAction == ResourceActionOperatorRelease:
		return 0
	case r.Error == ResourceStopFailed:
		return 1
	case r.Status == ResourceUnknown:
		return 2
	case r.NextAction == ResourceActionDecide:
		return 3
	}
	return 4
}

// apiResources is GET /resources, for the console and the resources command.
func (c *Client) apiResources(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	f := ResourceFilter{Driver: q.Get("driver"), Status: q.Get("status"), Namespace: q.Get("namespace")}
	if text := q.Get("limit"); text != "" {
		var err error
		if f.Limit, err = strconv.Atoi(text); err != nil || f.Limit == 0 {
			f.Limit = -1
		}
	}
	list, err := c.ListResources(r.Context(), f)
	switch _, refused := errors.AsType[resourceRequestError](err); {
	case refused:
		apiError(w, http.StatusBadRequest, err.Error())
	case err != nil:
		c.log.ErrorContext(r.Context(), "resources not read", "error", err)
		apiError(w, http.StatusInternalServerError, "the resources could not be read")
	default:
		writeJSON(w, http.StatusOK, list)
	}
}

// ResourceDifference is one attempt or instance the store and the drivers
// disagree about. The owner is empty if the store has none.
type ResourceDifference struct {
	Driver     string `json:"driver"`
	Outside    string `json:"outside"` // or ResourceUnrecognized
	Aggregate  string `json:"aggregate,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
	Resource   string `json:"resource,omitempty"`
	Attempt    int    `json:"attempt,omitempty"`
	Status     string `json:"status,omitempty"`
}

// ResourceInventory compares the drivers' inventories with the store.
type ResourceInventory struct {
	Bound   bool `json:"bound"`
	Trusted bool `json:"trusted"` // every driver
	// Quarantined drivers are not trusted, although others are.
	Quarantined []string `json:"quarantined,omitempty"`
	// Refused drivers have no complete inventory, or hold attempts and are not
	// registered. Compared has the others then, and the rest of the report is
	// about those alone. Both are empty if every driver was compared.
	Refused  []string `json:"refused,omitempty"`
	Compared []string `json:"compared,omitempty"`
	// Incarnation is the binding's current one, which its operations need. The
	// installation and the host are left out here, and the installation of
	// ResourceInspection's JSON too: an operator confirms both from a record
	// kept elsewhere.
	Incarnation string `json:"incarnation,omitempty"`
	Listed      int    `json:"listed"`
	Matched     int    `json:"matched"`
	// Missing attempts should have an instance, and none is listed. That
	// proves no end.
	Missing []ResourceDifference `json:"missing"`
	// Orphaned instances have no attempt, or one that is released.
	Orphaned []ResourceDifference `json:"orphaned"`
	// Conflicting instances name no complete owner, or another owner, spec or
	// instance than their attempt has on record. So is one whose attempt an
	// operator resolved as gone: its difference has the status "gone", and it
	// alone does not keep the sweep from stopping orphans.
	Conflicting []ResourceDifference `json:"conflicting"`
}

// InspectResourceInventory lists what every driver has and reports how it
// differs from the store. It changes neither, decides nothing and needs no
// trusted binding. Work in progress can show up as a difference. Any
// incomplete inventory is an error, which names its driver. With that one
// (refused_inventory) the report has the binding all the same, and compares the
// other drivers (Refused, Compared).
func (c *Client) InspectResourceInventory(ctx context.Context) (ResourceInventory, error) {
	report := ResourceInventory{Missing: []ResourceDifference{}, Orphaned: []ResourceDifference{}, Conflicting: []ResourceDifference{}}
	if len(c.resourceDrivers) == 0 {
		return report, c.noResources()
	}
	b, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil {
		return report, err
	}
	if b != nil {
		if err := c.matchResourceBinding(b); err != nil {
			return report, err
		}
		report.Bound, report.Trusted, report.Incarnation = true, b.Trusted, b.Incarnation.String()
		if b.trustsAny() {
			report.Quarantined = c.quarantinedDrivers(*b)
		}
	}
	inventories := c.resourceInventories(ctx, c.driverNames())
	if err := ctx.Err(); err != nil {
		return report, err
	}
	// After the drivers, as the sweep does: what they list was committed first.
	owners, held, err := c.resourceOwnerRows(ctx, c.db)
	if err != nil {
		return report, err
	}
	refused := driverRefusals{}
	for driver, n := range c.unregistered(held) {
		refused[driver] = heldByDriver{driver: n}.err(errResourceInventory)
	}
	var inventory []ResourceHandle
	var compared []string
	for _, driver := range c.driverNames() {
		if err := inventories[driver].err; err != nil {
			refused[driver] = err
			continue
		}
		compared = append(compared, driver)
		inventory = append(inventory, inventories[driver].handles...)
	}
	if len(refused) > 0 {
		report.Refused, report.Compared = slices.Sorted(maps.Keys(refused)), compared
	}
	report.Listed = len(inventory)
	listed, backends := map[[2]string]bool{}, map[[2]string]bool{}
	for _, h := range inventory {
		name := [2]string{h.Key.Scope.Driver, h.Key.Name}
		owner := owners[name]
		difference := ResourceDifference{Driver: name[0], Outside: publicResourceName(h.Key)}
		if owner != nil {
			difference = owner.difference()
		}
		ref, err := canonicalResourceRef(h.Ref)
		backend := [2]string{name[0], resourceBackendID(ref)}
		conflict := err != nil || !completeResourceKey(h.Key) || listed[name] || backends[backend] || owner != nil && owner.key != h.Key
		released := owner == nil || owner.status == ResourceReleased && !owner.uncertain
		if !conflict && !released && len(owner.ref) > 0 {
			conflict = verifyResourceInstance(ResourceHandle{Key: owner.key, Ref: owner.ref}, h) != nil
		}
		conflict = conflict || owner != nil && owner.resolvedGone()
		listed[name], backends[backend] = true, true
		switch {
		case conflict:
			report.Conflicting = append(report.Conflicting, difference)
		case released:
			report.Orphaned = append(report.Orphaned, difference)
		default:
			report.Matched++
		}
	}
	for _, name := range slices.SortedFunc(maps.Keys(owners), func(a, b [2]string) int { return slices.Compare(a[:], b[:]) }) {
		if o := owners[name]; !listed[name] && refused[name[0]] == nil && o.expected() {
			report.Missing = append(report.Missing, o.difference())
		}
	}
	return report, refused.err()
}

func (o *resourceOwnerRow) difference() ResourceDifference {
	return ResourceDifference{
		Driver: o.key.Scope.Driver, Outside: o.key.Name, Aggregate: o.instance.aggregate, Namespace: o.instance.namespace,
		InstanceID: o.instance.id.String(), Resource: o.name, Attempt: o.attempt, Status: o.status,
	}
}

// publicResourceName is the outside name of a listed instance, if Loom wrote
// it.
func publicResourceName(key ResourceKey) string {
	if completeResourceKey(key) {
		return key.Name
	}
	return ResourceUnrecognized
}
