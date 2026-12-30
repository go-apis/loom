package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/resourceid"
)

// ResourceDriver manages a loop's external resources. Driver I/O must be
// bounded by ctx. ValidateSpec is pure and must enforce a closed, typed schema.
type ResourceDriver interface {
	ValidateSpec(spec json.RawMessage) error
	// ReplaySafe reports atomic create-or-adopt and durable deduplication for
	// the entire key's attempt, including after the instance exits or is removed.
	ReplaySafe() bool
	Start(ctx context.Context, key ResourceKey, spec json.RawMessage) (ResourceHandle, error)
	// Find returns an exact owned match, authoritative absence, or an error.
	// Mismatched ownership or spec metadata is an error.
	Find(ctx context.Context, key ResourceKey) (ResourceHandle, bool, error)
	Alive(ctx context.Context, h ResourceHandle) (ResourceStatus, error)
	// Stop is repeatable and succeeds only on confirmed removal or verified
	// absence of this immutable instance.
	Stop(ctx context.Context, h ResourceHandle) error
	// List must report an error if any part of the scope's inventory is missing.
	// If one object is the reason, a *ResourceInventoryRefused can name it.
	List(ctx context.Context, scope ResourceScope) ([]ResourceHandle, error)
	// Local reports that management is tied to a single host.
	Local() bool
}

type ResourceScope struct {
	InstallationID string `json:"installation_id"`
	Service        string `json:"service"`
	Driver         string `json:"driver"`
}

type ResourceKey struct {
	Scope                         ResourceScope
	Name, OwnerDigest, SpecDigest string
}

type ResourceHandle struct {
	Key ResourceKey
	Ref json.RawMessage // immutable backend instance identity, told to no one but the look (ResourceRecord.Ref)
}

// ResourceWatcher optionally supplies hints to refresh an observation.
type ResourceWatcher interface {
	Watch(ctx context.Context, scope ResourceScope) (<-chan ResourceHandle, error)
}

// The statuses of an attempt, in ResourceRecord.Status and so also in
// Client.Resources. A driver's ResourceStatus.State is only ever running, exited
// or gone.
//
// A ResourceNote.What says what happened, not how the attempt stands. Some of
// its values are spelled like a status (unknown, exited, gone, start_failed and
// released). "started", "recovered" and ResourceStopFailed are never a status:
// an attempt whose stop fails is not settled and goes on being stopped, with
// ResourceStopFailed as its Error.
const (
	// ResourceRequested: committed and not started, or proved not to have
	// started and to be tried again.
	ResourceRequested = "requested"
	// ResourceStarting: a start may be under way.
	ResourceStarting = "starting"
	// ResourceRunning: confirmed by a start or probe. It does not mean ready.
	ResourceRunning = "running"
	// ResourceUnknown: a probe failed, or a start got no usable answer. It is
	// not an end: the instance may well run.
	ResourceUnknown = "unknown"
	// ResourceExited: confirmed to have ended. ResourceRecord.Last has the exit
	// code, if there is one.
	ResourceExited = "exited"
	// ResourceGone: confirmed not to exist any more. How it ended is not known.
	ResourceGone = "gone"
	// ResourceStartFailed: proved not to have started within start_timeout.
	// ResourceStartRefused is the Error of one try, not a status.
	ResourceStartFailed = "start_failed"
	// ResourceStopping: to be released, and not confirmed gone yet.
	ResourceStopping = "stopping"
	// ResourceReleased: confirmed gone, or never started. The attempt is over.
	ResourceReleased = "released"
)

// The codes of ResourceRecord.Error and ResourceNote.Error. None is a status.
const (
	ResourceDriverError  = "driver_error"
	ResourceStartRefused = "not_started" // proof that a start created nothing
	// ResourceStartUnresolved: a start got no usable answer and no instance is
	// found. It may still take effect, or have run and gone, so Loom starts
	// nothing in its place.
	ResourceStartUnresolved = "start_unresolved"
	// ResourceStopFailed: an instance is not confirmed to be gone although it
	// has been stopped for three stop_timeouts. Loom goes on stopping it. It
	// is also the ResourceNote.What that tells the loop, and not a status.
	ResourceStopFailed = "stop_failed"
	// ResourceDriverMissing: no client that runs registers the attempt's driver,
	// so nobody can tell how it stands.
	ResourceDriverMissing = "driver_missing"
)

// Driver-supplied reasons must use one of these codes.
const (
	ResourceReasonCompleted = "completed"
	ResourceReasonFailed    = "failed"
	ResourceReasonKilled    = "killed"
	ResourceReasonMissing   = "missing"
)

type ResourceStatus struct {
	State    string `json:"state"` // ResourceRunning, ResourceExited or ResourceGone
	ExitCode *int   `json:"exit_code,omitempty"`
	Reason   string `json:"reason,omitempty"` // allowlisted code, never backend text
}

// ResourceNotStarted proves that this start created nothing and no request is
// still pending. Timeout and transport errors alone cannot provide that proof.
//
// Detail optionally says why, in words the driver means for the loop and for
// whoever reads ResourceRecord.ErrorDetail. It must hold no secret and no raw
// backend text. That goes into the error around this one, by errors.Join or
// fmt.Errorf with %w, of which Loom shows and stores nothing. Loom keeps the
// first 512 bytes, on one line.
type ResourceNotStarted struct{ Detail string }

func (*ResourceNotStarted) Error() string { return ResourceStartRefused }

// ResourceObject is a backend object as an operator can look it up there.
type ResourceObject struct {
	// Kind is the driver's own word for its kind, such as "container".
	Kind string
	// ID is the immutable identity the backend gave it. It is never a name, a
	// label or any other text that somebody chose.
	ID string
}

// ResourceInventoryRefused, in the error of a List, names the objects because
// of which a driver refuses its whole inventory, usually one. They are shown
// to operators in the sweep's warning and the refusal of a reconciliation,
// where the rest of a driver's error never is. A driver must have checked the
// form of each ID. One that names nothing returns any other error.
type ResourceInventoryRefused struct{ Objects []ResourceObject }

func (e *ResourceInventoryRefused) Error() string {
	return "the inventory is refused" + refusedResourceObjects(e)
}

// What refusedResourceObjects shows, whatever a driver passes on.
var (
	resourceObjectKind = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
	resourceObjectID   = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z:_-]{0,127}$`)
)

const maxRefusedObjects = 4

// refusedResourceObjects is ": kind ID, kind ID" of the objects an error
// names, or empty. What cannot be a kind or an ID is left out.
func refusedResourceObjects(err error) string {
	refused, ok := errors.AsType[*ResourceInventoryRefused](err)
	if !ok || refused == nil {
		return ""
	}
	var named []string
	for _, o := range refused.Objects {
		if len(named) < maxRefusedObjects && resourceObjectKind.MatchString(o.Kind) && resourceObjectID.MatchString(o.ID) {
			named = append(named, o.Kind+" "+o.ID)
		}
	}
	if len(named) == 0 {
		return ""
	}
	return ": " + strings.Join(named, ", ")
}

func resourceErrorCode(err error) string {
	if err == nil {
		return ""
	}
	if _, ok := errors.AsType[*ResourceNotStarted](err); ok {
		return ResourceStartRefused
	}
	return ResourceDriverError
}

// resourceErrorDetail is what a driver chose to say about a refused start.
func resourceErrorDetail(err error) string {
	if refused, ok := errors.AsType[*ResourceNotStarted](err); ok && refused != nil {
		return safeResourceDetail(ResourceStartRefused, refused.Detail)
	}
	return ""
}

// ResourceRecord is the public view of one attempt. Specs belong to private
// controller state, and backend identities to it and to the look.
type ResourceRecord struct {
	Name    string `json:"name"`
	Attempt int    `json:"attempt"`
	Outside string `json:"outside"`
	// Ref is the ResourceHandle.Ref the driver gave for this attempt's
	// instance, and nil until one is on record. It never changes for the
	// attempt. Compare it as JSON: a store may space and order it differently.
	// Only a look is told it. Operator reads leave it nil, and JSON omits it.
	Ref     json.RawMessage `json:"-"`
	Queued  bool            `json:"queued"`
	Blocked bool            `json:"blocked"`
	Status  string          `json:"status"`
	Last    *ResourceStatus `json:"last,omitempty"`
	Error   string          `json:"error,omitempty"`
	// ErrorDetail is the driver's ResourceNotStarted.Detail for the last try,
	// with the Error ResourceStartRefused only. The next try clears it.
	ErrorDetail string     `json:"error_detail,omitempty"`
	OpenedAt    time.Time  `json:"opened_at"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	EndedAt     *time.Time `json:"ended_at,omitempty"`
}

type ResourceNote struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Attempt  int       `json:"attempt"`
	What     string    `json:"what"`
	ExitCode *int      `json:"exit_code,omitempty"`
	Error    string    `json:"error,omitempty"`
	At       time.Time `json:"at"`
}

// public sanitizes diagnostics when projecting an attempt into a look or read.
func (r ResourceRecord) public() ResourceRecord {
	r.Error = safeResourceError(r.Error)
	r.ErrorDetail = safeResourceDetail(r.Error, r.ErrorDetail)
	switch r.Status {
	case ResourceRequested, ResourceStarting, ResourceRunning, ResourceUnknown, ResourceExited, ResourceGone, ResourceStartFailed, ResourceStopping, ResourceReleased:
	default:
		r.Status = ResourceUnknown
	}
	if r.Last != nil {
		status := *r.Last
		switch status.State {
		case ResourceRunning, ResourceExited, ResourceGone:
			switch status.Reason {
			case ResourceReasonCompleted, ResourceReasonFailed, ResourceReasonKilled, ResourceReasonMissing:
			default:
				status.Reason = ""
			}
			if status.ExitCode != nil {
				code := *status.ExitCode
				status.ExitCode = &code
			}
			r.Last = &status
		default:
			r.Last = nil
		}
	}
	return r
}

func (n ResourceNote) public() ResourceNote {
	n.Error = safeResourceError(n.Error)
	switch n.What {
	case "started", "start_failed", "unknown", "recovered", ResourceExited, ResourceGone, "released", ResourceStopFailed:
	default:
		n.What = "unknown"
	}
	return n
}

// The fixed code set keeps backend text out of public diagnostics.
func safeResourceError(code string) string {
	switch code {
	case "", ResourceStartRefused, ResourceStartUnresolved, ResourceStopFailed, ResourceDriverError, ResourceDriverMissing:
		return code
	default:
		return ResourceDriverError
	}
}

const maxResourceDetail = 512 // bytes

// safeResourceDetail bounds the detail that goes with an error code, and
// leaves out what no store or terminal should be given.
func safeResourceDetail(code, detail string) string {
	if code != ResourceStartRefused {
		return ""
	}
	detail = strings.ToValidUTF8(detail[:min(len(detail), maxResourceDetail)], "")
	return strings.TrimSpace(strings.Map(func(r rune) rune {
		if !unicode.IsGraphic(r) {
			return ' '
		}
		return r
	}, detail))
}

// registeredResourceDrivers checks that every declared driver is registered,
// and answers those and the others that are: the store may hold attempts of a
// resource that the schema no longer declares. Those others can do nothing
// without an installation: a runner that has any is refused, and another
// client goes on without them. A client with Config.ResourcesDisabled has none.
func registeredResourceDrivers(cfg Config) (map[string]ResourceDriver, error) {
	if cfg.ResourcesDisabled && cfg.ResourceRunner {
		return nil, errors.New("loom: Config.ResourceRunner cannot be combined with Config.ResourcesDisabled")
	}
	var used map[string]ResourceDriver
	for _, aggregate := range cfg.Registry.Aggregates {
		for _, resource := range aggregate.Resources {
			// The schema refuses these too, but a registry can be written by
			// hand. Loom would not recognize the instances it starts.
			if len(resource.Name) > resourceid.MaxResourceName {
				return nil, fmt.Errorf("loom: %s resource name %q is longer than %d characters", aggregate.Name, resource.Name, resourceid.MaxResourceName)
			}
			if !resourceid.ValidResourceName(resource.Name) {
				return nil, fmt.Errorf("loom: %s resource name %q must be ASCII letters, digits and underscores", aggregate.Name, resource.Name)
			}
			if !resourceid.ValidLabel(resource.Driver) && resource.Driver != "" {
				return nil, fmt.Errorf("loom: %s resource %s: driver %q must be UTF-8 text without NUL", aggregate.Name, resource.Name, resource.Driver)
			}
			if cfg.ResourcesDisabled {
				continue
			}
			driver := cfg.ResourceDrivers[resource.Driver]
			if resource.Driver == "" || nilResourceDriver(driver) {
				return nil, fmt.Errorf("loom: %s resource %s requires a registered driver %q", aggregate.Name, resource.Name, resource.Driver)
			}
			if used == nil {
				used = make(map[string]ResourceDriver)
			}
			used[resource.Driver] = driver
		}
	}
	if cfg.ResourcesDisabled {
		return nil, nil
	}
	if len(used) != 0 && !resourceid.ValidLabel(cfg.Registry.Service) {
		return nil, fmt.Errorf("loom: resources require a service name of UTF-8 text without NUL, not %q", cfg.Registry.Service)
	}
	if len(used) != 0 && cfg.ResourceInstallationID == uuid.Nil {
		return nil, errors.New("loom: resources require a nonzero Config.ResourceInstallationID")
	}
	if cfg.ResourceRunner && cfg.ResourceInstallationID == uuid.Nil {
		for _, driver := range cfg.ResourceDrivers {
			if !nilResourceDriver(driver) {
				return nil, errors.New("loom: Config.ResourceRunner with Config.ResourceDrivers requires a nonzero Config.ResourceInstallationID")
			}
		}
	}
	if cfg.ResourceInstallationID != uuid.Nil && resourceid.ValidLabel(cfg.Registry.Service) {
		for name, driver := range cfg.ResourceDrivers {
			if name == "" || !resourceid.ValidLabel(name) || nilResourceDriver(driver) {
				continue
			}
			if used == nil {
				used = make(map[string]ResourceDriver)
			}
			used[name] = driver
		}
	}
	return used, nil
}

// declaresResourceDriver reports that a resource in the schema names it.
func (c *Client) declaresResourceDriver(name string) bool {
	for _, aggregate := range c.reg.Aggregates {
		if slices.ContainsFunc(aggregate.Resources, func(d ResourceDef) bool { return d.Driver == name }) {
			return true
		}
	}
	return false
}

func nilResourceDriver(driver ResourceDriver) bool {
	if driver == nil {
		return true
	}
	v := reflect.ValueOf(driver)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}

func (c *Client) warnUnusedResourceDrivers(registrations map[string]ResourceDriver) {
	var unused []string
	for name := range registrations {
		if !c.declaresResourceDriver(name) {
			unused = append(unused, name)
		}
	}
	slices.Sort(unused)
	for _, name := range unused {
		c.log.Warn("unused resource driver: no resource in the schema names it, and it only serves attempts still held from an earlier schema", "driver", name)
	}
}
