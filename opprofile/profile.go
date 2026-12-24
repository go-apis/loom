// Package opprofile applies server-selected restrictions to authenticated jobs.
package opprofile

import (
	"context"
	"errors"
	"strings"
	"time"
)

// Job identifies a job and its lease. A trusted authenticator must verify the
// job, its tenant, and the lease's association with both before calling Bind.
type Job struct {
	Product, Kind, ID, LeaseID, Tenant string
	ExpiresAt                          time.Time
}

// Binding maps an exact product and kind to a server-configured list of
// operations. Each operation has the form query:NAME or mutation:NAME.
type Binding struct {
	Product, Kind string
	Operations    []string
}

// Denial contains job identifiers, operation labels, and a stable reason code.
// Reasons are invalid_job, already_restricted, canceled, expired,
// inactive_lease, and outside_profile. Bind denials have empty transport and
// operation labels.
type Denial struct {
	Product, Kind, JobID, Tenant, Transport, Operation, Reason string
}

// Config supplies server-side bindings and callbacks. Callbacks must be safe
// for concurrent use.
type Config struct {
	Bindings []Binding

	// LeaseActive is required and runs synchronously for a matched job at
	// bind time and on every check of a successfully bound job, including
	// probes. It must consult current lease state and return false when
	// activity cannot be confirmed.
	LeaseActive func(context.Context, Job) bool

	// OnDeny optionally receives failed bind and non-probe check decisions
	// synchronously, with the context supplied to the call.
	OnDeny func(context.Context, Denial)
}

// Profiles holds an immutable snapshot of the server's bindings and callbacks.
// It is safe to use concurrently.
type Profiles struct {
	bindings    map[bindingKey]map[string]struct{}
	leaseActive func(context.Context, Job) bool
	onDeny      func(context.Context, Denial)
}

type bindingKey struct {
	product, kind string
}

type profileKey struct{}

type restriction struct {
	job         Job
	operations  map[string]struct{}
	leaseActive func(context.Context, Job) bool
	onDeny      func(context.Context, Denial)
	bindFailure string
}

var (
	errInvalidConfig = errors.New("invalid operation profile configuration")
	errDenied        = errors.New("operation profile denied")
)

// New validates and snapshots the server configuration. A product and kind
// pair may appear once and each operation may appear once within a binding.
func New(cfg Config) (*Profiles, error) {
	if cfg.LeaseActive == nil {
		return nil, errInvalidConfig
	}
	bindings := make(map[bindingKey]map[string]struct{}, len(cfg.Bindings))
	for _, binding := range cfg.Bindings {
		if blank(binding.Product) || blank(binding.Kind) {
			return nil, errInvalidConfig
		}
		key := bindingKey{binding.Product, binding.Kind}
		if _, exists := bindings[key]; exists {
			return nil, errInvalidConfig
		}
		operations := make(map[string]struct{}, len(binding.Operations))
		for _, operation := range binding.Operations {
			if !validOperation(operation) {
				return nil, errInvalidConfig
			}
			if _, exists := operations[operation]; exists {
				return nil, errInvalidConfig
			}
			operations[operation] = struct{}{}
		}
		bindings[key] = operations
	}
	return &Profiles{bindings: bindings, leaseActive: cfg.LeaseActive, onDeny: cfg.OnDeny}, nil
}

// Bind applies the server-selected profile for a job supplied by a trusted
// authenticator. Callers must use the returned context. On failure, including
// a bind on an already restricted context, it carries a deny-all restriction.
func (p *Profiles) Bind(ctx context.Context, job Job) (context.Context, error) {
	r := restriction{job: job, leaseActive: p.leaseActive, onDeny: p.onDeny}
	operations, matched := p.bindings[bindingKey{job.Product, job.Kind}]
	switch {
	case Restricted(ctx):
		r.bindFailure = "already_restricted"
	case blank(job.Product) || blank(job.Kind) || blank(job.ID) || blank(job.LeaseID) || blank(job.Tenant):
		r.bindFailure = "invalid_job"
	case !matched:
		r.bindFailure = "outside_profile"
	default:
		r.bindFailure = r.leaseFailure(ctx)
	}
	if r.bindFailure != "" {
		return context.WithValue(ctx, profileKey{}, &r), r.deny(ctx, "", "", r.bindFailure)
	}
	r.operations = operations
	return context.WithValue(ctx, profileKey{}, &r), nil
}

// Restricted reports whether ctx carries a job restriction, including deny-all.
func Restricted(ctx context.Context) bool {
	_, ok := ctx.Value(profileKey{}).(*restriction)
	return ok
}

// Check applies the restriction in ctx, if any. A nil result means the caller
// may proceed with its own authentication and authorization checks. Operation
// must be a canonical server-mapped query:NAME or mutation:NAME identifier,
// and transport is a trusted audit label. Pass labels free of secrets and
// payloads. Probes enforce the same restrictions and suppress OnDeny.
func Check(ctx context.Context, transport, operation string, probe bool) error {
	r, ok := ctx.Value(profileKey{}).(*restriction)
	if !ok {
		return nil
	}

	reason := r.bindFailure
	if reason == "" {
		reason = r.leaseFailure(ctx)
		if reason == "" {
			if _, allowed := r.operations[operation]; allowed {
				return nil
			}
			reason = "outside_profile"
		}
	}
	if probe {
		return errDenied
	}
	return r.deny(ctx, transport, operation, reason)
}

func (r *restriction) leaseFailure(ctx context.Context) string {
	active := r.leaseActive(ctx, r.job)
	switch {
	case ctx.Err() != nil:
		return "canceled"
	case !r.job.ExpiresAt.After(time.Now()):
		return "expired"
	case !active:
		return "inactive_lease"
	default:
		return ""
	}
}

func (r *restriction) deny(ctx context.Context, transport, operation, reason string) error {
	if r.onDeny != nil {
		if strings.IndexFunc(transport, func(c rune) bool {
			return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-')
		}) >= 0 {
			transport = ""
		}
		if !validOperation(operation) {
			operation = ""
		}
		r.onDeny(ctx, Denial{
			Product: r.job.Product, Kind: r.job.Kind, JobID: r.job.ID, Tenant: r.job.Tenant,
			Transport: transport, Operation: operation, Reason: reason,
		})
	}
	return errDenied
}

func blank(value string) bool {
	return strings.TrimSpace(value) == ""
}

func validOperation(operation string) bool {
	kind, name, _ := strings.Cut(operation, ":")
	if (kind != "query" && kind != "mutation") || name == "" || strings.HasPrefix(name, "__") {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !(c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || i > 0 && c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
