package graphql

import (
	"github.com/go-apis/loom"

	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// The gateway's authorization model. Authentication stays the
// deployment's job — parse your JWT, API key, or session however you
// like — but the gateway needs to know what the caller may touch, and
// that answer is an Access:
//
//	gateway, _ := graphql.New(graphql.Config{
//	    Services: ...,
//	    Auth: func(r *http.Request) (graphql.Access, error) {
//	        claims, err := verify(r.Header.Get("Authorization"))
//	        if err != nil {
//	            return graphql.Access{}, err // 401
//	        }
//	        if claims.Admin {
//	            return graphql.Access{All: true, Mutate: true}, nil
//	        }
//	        return graphql.Access{Namespaces: claims.Orgs, Mutate: true}, nil
//	    },
//	})
//
// With no Auth hook the gateway is open (every namespace, all
// mutations) — the pre-auth behavior, for internal mounts behind
// trusted middleware. Wrap Files and Streams with Protect(auth, h) to
// enforce the same Access on downloads and raw watches.

// Access is what one caller may do. The zero value may do nothing.
type Access struct {
	// Namespaces this caller may read — and write, when Mutate is set.
	Namespaces []string
	// All is god mode: every namespace, and list queries/subscriptions
	// may omit `namespace` to search across all of them.
	All bool
	// Mutate allows mutations (commands and upload sessions).
	Mutate bool
	// Mutations optionally narrows Mutate to specific mutation field
	// names as they appear in the schema (e.g. "placeOrder",
	// "createW9Upload"). Empty means every mutation.
	Mutations []string
	// Roles is the caller's role per namespace; the "*" key applies to
	// every namespace. Commands declared with @role in the schema demand
	// one of the declared roles in the mutation's target namespace.
	// A nil map opts out of the role model: @role-gated mutations then
	// pass only for All (god) access — a scoped caller with no roles is
	// refused, so adding @role to a schema fails closed until the Auth
	// hook grants roles.
	Roles map[string]string
	// Actor names the caller for the record — "user:<id>", "session:<job>",
	// whatever the deployment's ids are. The gateway stamps it on every
	// command the caller's request dispatches (loom.Metadata.Actor), so
	// the events a command emits say who caused them, and so do the
	// events of whatever reacts to those. Empty leaves the metadata as
	// the deployment's own middleware set it, if it did.
	Actor string
	// Attrs is what the caller is, as the deployment names it — kind:
	// session, job_kind: build, project: <id> — for the schema's @allow
	// rules to compare. A nil map opts out of the attribute model:
	// @allow-gated operations then pass only for All (god) access, so
	// adding @allow to a schema fails closed until the Auth hook grants
	// attributes.
	Attrs map[string]string
	// Lists is the caller's lists of values, by namespace and then by name —
	// the regions it covers, the teams it is in — for the schema's row rules
	// and a Policy's Narrow to compare. Each row is compared with the list of
	// its own namespace: what a caller holds in one says nothing of another,
	// and there is no key for every namespace. A caller with no such list
	// there fails the rule. Like Attrs, a non-nil map holds All access to the
	// rules.
	Lists map[string]map[string][]string
	// Claims is an opaque slot for whatever the Auth hook parsed — its
	// JWT claims, API-key record, session — carried untouched to the
	// Policy hook's Decision. The built-in checks never read it.
	Claims any
	// ExpiresAt is when this grant runs out — a token's exp. From then on
	// the gateway refuses it, under any Policy, and ends the subscriptions
	// and raw watches opened under it, without `complete`: the client
	// authenticates again and resumes. Zero never expires.
	ExpiresAt time.Time
}

func (a Access) expired() bool {
	return !a.ExpiresAt.IsZero() && !time.Now().Before(a.ExpiresAt)
}

var errAccessExpired = &codedError{AccessExpired, "access expired"}

// untilExpiry is ctx for as long as its Access holds.
func untilExpiry(ctx context.Context) (context.Context, context.CancelFunc) {
	if a, ok := AccessFrom(ctx); ok && !a.ExpiresAt.IsZero() {
		return context.WithDeadlineCause(ctx, a.ExpiresAt, errAccessExpired)
	}
	return context.WithCancel(ctx)
}

// accessExpired is the error of a ctx whose Access has run out, or nil.
func accessExpired(ctx context.Context) error {
	if a, _ := AccessFrom(ctx); a.expired() || context.Cause(ctx) == error(errAccessExpired) {
		return errAccessExpired
	}
	return nil
}

// Auth resolves a request to its Access. Returning an error means
// unauthenticated: the request is rejected with 401 before execution.
type Auth func(r *http.Request) (Access, error)

type accessKey struct{}

// WithAccess attaches an Access to the context — for deployments that
// authenticate in their own middleware instead of the Auth hook. A
// context Access takes precedence over Config.Auth.
func WithAccess(ctx context.Context, a Access) context.Context {
	return context.WithValue(ctx, accessKey{}, a)
}

// AccessFrom returns the context's Access. ok is false when none is set
// (an open mount).
func AccessFrom(ctx context.Context) (Access, bool) {
	a, ok := ctx.Value(accessKey{}).(Access)
	return a, ok
}

func (a Access) allows(ns string) bool {
	if a.All {
		return true
	}
	for _, n := range a.Namespaces {
		if n == ns {
			return true
		}
	}
	return false
}

// roleFor is the caller's role in one namespace: the exact grant, or
// the "*" wildcard grant.
func (a Access) roleFor(ns string) string {
	if r, ok := a.Roles[ns]; ok {
		return r
	}
	return a.Roles["*"]
}

// Decision is one operation the gateway wants authorized — the input
// document a Policy rules over. Args is the operation's arguments
// verbatim (mutation input included): policy code is trusted like
// handler code, so @secret fields are not redacted here.
type Decision struct {
	// Kind is query, mutation, subscription, file, or stream.
	Kind string
	// Field is the GraphQL field name ("" on file/stream mounts).
	Field string
	// Namespace is the operation's target; "*" is the cross-namespace
	// list form.
	Namespace string
	// Args carries the mutation input or query arguments.
	Args map[string]any
	// Fields lists the operation's requested selection paths, dotted
	// through nested selections and joins ("id", "secretHash",
	// "orders.status") — the whole tree the query can reach, fragments
	// resolved. Empty on file/stream mounts, and when the instance behind
	// an approval is decided (Config.ApprovalVisible). A policy that forbids a
	// field denies the operation outright: the caller re-shapes the
	// query, partial results never happen.
	Fields []string
	// Roles is the operation's @role contract — a command's @role, a
	// read model's block-level @role, or a custom Field's Roles. Nil for
	// ungated operations. Advisory input: the policy decides what it
	// means.
	Roles []string
	// Rules is the operation's @allow contract, nil for an operation
	// with none. DefaultPolicy enforces it; a custom Policy that does
	// not delegate decides what it means.
	Rules []loom.Rule
	// List marks a read of many rows: its rules hold on what they ask of
	// the caller, and what they ask of the row narrows the rows returned.
	List bool
	// Target reads the one thing the operation touches, as its rules
	// compare it: the stored state, and for a command its payload where the
	// thing does not exist yet. A field a rule owns by (loom.Rule.Own) is
	// the payload's too while the state has none, and is left out when the
	// two disagree. It reads the database, once, so it is called only when a
	// rule needs it. Nil for a list, and for an operation on no such thing.
	Target func() (map[string]any, error)
	// Stage is where a @plan command is: StagePlan when its mutation
	// is asked for a plan, StageRun when runPlan is asked to run one.
	// Empty for every other operation. Both stages carry the command's
	// own Field, Roles and Rules, so a Policy that tells them apart can
	// let one caller plan what only another may run. At StageRun, Args
	// is the held command by its snake-case field names.
	//
	// StageAnswer is for a command, @plan or not, whose rules say who may answer
	// an approval (loom.Approval.Command): the caller is answering, and the
	// command does not run. Args are answerApproval's, and Target the
	// instance that asks. Allowing it does not excuse the caller from the
	// command's Roles and Rules, by their Access.Roles, Attrs and Lists.
	Stage string
	// Probe marks a question, not an operation: could this caller ever
	// run Field in Namespace? It carries no Args and no Target, and
	// nothing runs on a yes. The catalogue a caller is shown
	// (Executor.Allowed, behind the MCP tools' search and describe) is
	// built from probes; the real operation is decided again, in full,
	// when it is called. A Policy that cannot tell without arguments
	// should allow a probe: it only decides what is listed.
	Probe bool
	// Access is what the Auth hook resolved; HasAccess false means an
	// open mount (no Auth hook and no WithAccess middleware).
	Access    Access
	HasAccess bool

	// stored is Target with nothing taken from a command's payload once the
	// thing exists; nil when that is Target itself.
	stored func() (map[string]any, error)
	// rows is what Narrow narrows (row_rules.go).
	rows *rowDecision
}

// The stages of a command (Decision.Stage).
const (
	StagePlan   = "plan"
	StageRun    = "run"
	StageAnswer = "answer"
)

// Policy replaces the built-in authorization when set on Config: every
// operation — reads, lists, subscriptions, mutations, uploads, file
// downloads, raw watches — resolves to one Decision and the policy
// answers it. Return nil to allow; the error message becomes the
// GraphQL error (or the mount's 403), and what an Extensions()
// map[string]any method of it, or of an error it wraps, returns becomes
// the GraphQL error's extensions. DefaultPolicy is the built-in rule set,
// exported so a policy handles its special cases and delegates the rest:
//
//	Policy: func(ctx context.Context, d loomgraphql.Decision) error {
//	    if c, ok := d.Access.Claims.(*Claims); ok && c.Staff != "" {
//	        return nil                      // platform staff: everything
//	    }
//	    return loomgraphql.DefaultPolicy(d) // everyone else: stock rules
//	}
//
// The ctx is the request context, so a policy may load aggregates or
// entities through a loom client to answer relationship rules ("is
// this client tagged to the caller's org?") — the OPA shape, with Go
// as the rule language. For a list that would be a read per row, and too
// late for its pages: Decision.Narrow puts such a rule in the list's own
// statement, and holds a read of one thing to it as well.
type Policy func(ctx context.Context, d Decision) error

// DefaultPolicy is the gateway's built-in rule set over a Decision:
// open mounts allow everything; namespace "*" needs All; Namespaces
// scope reads and writes; Mutate (narrowed by Mutations) gates
// mutations; @role contracts demand a matching Roles grant in the
// target namespace (All with no Roles map keeps god-mode semantics);
// @allow rules demand that one of them holds for the caller's Attrs and
// Lists, and for the row (checkRules). Custom policies call it to inherit these rules.
func DefaultPolicy(d Decision) error {
	if err := baseline(d); err != nil {
		return err
	}
	return checkRules(d)
}

// baseline is the rule set before @allow: namespaces, mutate, @role.
func baseline(d Decision) error {
	if !d.HasAccess {
		return nil
	}
	a := d.Access
	if d.Kind != "mutation" {
		if d.Namespace == AllNamespaces {
			if !a.All {
				return fmt.Errorf(`access denied: namespace "*" needs all-namespace access`)
			}
			return nil
		}
		if !a.allows(d.Namespace) {
			return fmt.Errorf("access denied: namespace %q", d.Namespace)
		}
		// @role on a read model (or a custom field's Roles) gates reads
		// exactly like command @role gates mutations: the caller must
		// hold one of the roles in the target namespace. God access with
		// no role model keeps its pre-@role meaning.
		if len(d.Roles) > 0 {
			if a.All && len(a.Roles) == 0 {
				return nil
			}
			have := a.roleFor(d.Namespace)
			for _, want := range d.Roles {
				if have == want {
					return nil
				}
			}
			return fmt.Errorf("access denied: %s %q needs role %s in namespace %q", d.Kind, d.Field, strings.Join(d.Roles, " or "), d.Namespace)
		}
		return nil
	}
	if !a.Mutate {
		return fmt.Errorf("access denied: read-only access")
	}
	if !a.allows(d.Namespace) {
		return fmt.Errorf("access denied: namespace %q", d.Namespace)
	}
	if len(a.Mutations) > 0 {
		allowed := false
		for _, m := range a.Mutations {
			if m == d.Field {
				allowed = true
				break
			}
		}
		if !allowed {
			return fmt.Errorf("access denied: mutation %q", d.Field)
		}
	}
	if len(d.Roles) > 0 {
		// god access with no role model keeps its pre-@role meaning:
		// every mutation. Any Roles map switches to strict role checks.
		if a.All && len(a.Roles) == 0 {
			return nil
		}
		have := a.roleFor(d.Namespace)
		for _, want := range d.Roles {
			if have == want {
				return nil
			}
		}
		return fmt.Errorf("access denied: mutation %q needs role %s in namespace %q", d.Field, strings.Join(d.Roles, " or "), d.Namespace)
	}
	return nil
}

type policyKey struct{}

func withPolicy(ctx context.Context, p Policy) context.Context {
	return context.WithValue(ctx, policyKey{}, p)
}

func policyFrom(ctx context.Context) Policy {
	p, _ := ctx.Value(policyKey{}).(Policy)
	return p
}

// decide completes a Decision with the context's Access and asks the
// context's Policy — or DefaultPolicy when none is mounted. What they
// refuse with is a deniedError.
func decide(ctx context.Context, d Decision) error {
	_, err := decideRows(ctx, d, gate{})
	return err
}

// decideRows is decide for an operation on the rows of g, and what its rows
// are held to from here on.
func decideRows(ctx context.Context, d Decision, g gate) (*rowDecision, error) {
	if err := accessExpired(ctx); err != nil {
		return nil, err
	}
	d.Access, d.HasAccess = AccessFrom(ctx)
	if d.Target != nil { // the rules, a policy and the answer share one read
		d.Target = sync.OnceValues(d.Target)
	}
	if d.stored != nil {
		d.stored = sync.OnceValues(d.stored)
	}
	rows := &rowDecision{ctx: ctx, src: g}
	d.rows, rows.d = rows, d
	policy := policyFrom(ctx)
	if policy == nil {
		policy = func(_ context.Context, d Decision) error { return DefaultPolicy(d) }
	}
	err := policy(ctx, d)
	if err == nil {
		err = rows.err
	}
	return rows, denied(err)
}

// Protect wraps a handler (Files, Streams) with the same Auth the
// gateway uses: unauthenticated requests get 401, everything else runs
// with the Access on its context, which Files and Streams enforce.
func Protect(auth Auth, h http.Handler) http.Handler {
	return ProtectWith(auth, nil, h)
}

// ProtectWith is Protect carrying the gateway's Policy too, so file
// downloads and raw watches answer to the same rules as the schema.
func ProtectWith(auth Auth, policy Policy, h http.Handler) http.Handler {
	if auth == nil && policy == nil {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if auth != nil {
			access, err := auth(r)
			if err != nil {
				http.Error(w, `{"error":"unauthenticated"}`, http.StatusUnauthorized)
				return
			}
			if access.expired() {
				http.Error(w, `{"error":"access expired"}`, http.StatusUnauthorized)
				return
			}
			ctx = WithAccess(ctx, access)
		}
		if policy != nil {
			ctx = withPolicy(ctx, policy)
		}
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

// namespaceOfKey pulls the namespace out of a blob key
// (service/namespace/stream/upload/file) for Files enforcement.
func namespaceOfKey(key string) string {
	parts := strings.SplitN(key, "/", 3)
	if len(parts) < 2 {
		return ""
	}
	return parts[1]
}
