package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/jsondoc"
)

// Who may answer an approval, and over what. Approval.Role is a role the
// answerer holds. Approval.Command refers to a command's @role and @allow
// instead, or as well. Approval.Transports and NoGateway say how the answer
// may come. All of it is checked here, whatever surface took the answer, so
// a gateway that lets a caller through cannot widen it.

// What an answer comes over (Approval.Transports, ApprovalAnswer.Transport).
const (
	// TransportClient is code that calls Client.AnswerApproval itself and
	// names no other transport.
	TransportClient = "client"
	// TransportGraphQL is the gateway's GraphQL endpoint and Executor, and
	// its REST handler (graphql.REST), which runs the same operations.
	TransportGraphQL = "graphql"
	// TransportMCP is the gateway's MCP tools.
	TransportMCP = "mcp"
)

// ErrApprovalTransport is an answer over a transport, or through a gateway,
// that the approval does not take answers from.
var ErrApprovalTransport = errors.New("loom: this approval cannot be answered this way")

type transportKey struct{}

// WithTransport says on ctx what a request came over, for
// Client.AnswerApproval under it: a service's own HTTP API can name itself
// "rest". The gateway names itself on every request, its hand-written
// Fields' included, and that name cannot be replaced.
func WithTransport(ctx context.Context, transport string) context.Context {
	if gatewayTransport(transportFrom(ctx)) {
		return ctx
	}
	return context.WithValue(ctx, transportKey{}, transport)
}

func transportFrom(ctx context.Context) string {
	t, _ := ctx.Value(transportKey{}).(string)
	return t
}

func gatewayTransport(t string) bool { return t == TransportGraphQL || t == TransportMCP }

func (a Approval) checkTransports() error {
	for _, t := range a.Transports {
		if t == "" || strings.ContainsAny(t, ", \t\r\n") {
			return fmt.Errorf("loom: approval %q: %q is not the name of a transport", a.Name, t)
		}
		if a.NoGateway && gatewayTransport(t) {
			return fmt.Errorf("loom: approval %q takes answers over %s and through no gateway: choose one", a.Name, t)
		}
	}
	return nil
}

// command is the command whose rules say who may answer, of the aggregate
// that asks; nil when the approval names none. One that is not there, or
// that anyone may call, restricts nothing: it is an error.
func (a Approval) command(agg *AggregateDef) (*CommandDef, error) {
	if a.Command == "" {
		return nil, nil
	}
	if agg == nil {
		return nil, fmt.Errorf("loom: approval %q: the aggregate that declares command %s is not known here", a.Name, a.Command)
	}
	for _, def := range agg.Commands {
		if def.Name != a.Command {
			continue
		}
		if len(def.Roles) == 0 && len(def.Allow) == 0 {
			return nil, fmt.Errorf("loom: approval %q: command %s declares no @role or @allow to answer by", a.Name, a.Command)
		}
		return def, nil
	}
	return nil, fmt.Errorf("loom: approval %q: %s has no command %s", a.Name, agg.Name, a.Command)
}

// Answer is the approval once actor answers it at at. An approval
// already settled (ErrApprovalSettled), or past its deadline
// (ErrApprovalExpired), is refused: the deadline's action stands. So is an answerer who does not hold its role
// (ErrNotYourApproval), and a transport it does not take
// (ErrApprovalTransport). One that names a Command is answered with
// AnswerOn, and refused here.
func (r ApprovalRecord) Answer(actor string, answer ApprovalAnswer, at time.Time) (ApprovalRecord, error) {
	return r.AnswerOn(nil, nil, actor, answer, at)
}

// AnswerOn is Answer for an approval that may name a Command: agg is the
// aggregate that asks, and state the asking instance's, nil when it has none.
func (r ApprovalRecord) AnswerOn(agg *AggregateDef, state AggregateState, actor string, answer ApprovalAnswer, at time.Time) (ApprovalRecord, error) {
	if err := r.unsettled(at); err != nil {
		return r, err
	}
	if !answer.AskedAt.IsZero() && !answer.AskedAt.Equal(r.AskedAt) {
		return r, fmt.Errorf("loom: approval %q has been asked afresh since: answer what it asks now", r.Name)
	}
	if err := r.takes(answer.Transport); err != nil {
		return r, err
	}
	if r.Role != "" && !contains(answer.Roles, r.Role) {
		return r, fmt.Errorf("%w: it asks for role %s, which you do not hold", ErrNotYourApproval, r.Role)
	}
	def, err := r.command(agg)
	if err != nil {
		return r, err
	}
	if def != nil {
		if err := def.grants(r, state, answer); err != nil {
			return r, err
		}
	}
	r.Status = ApprovalRejected
	if answer.Approve {
		r.Status = ApprovalApproved
	}
	r.AnsweredBy, r.Reason, r.AnsweredAt = actor, strings.TrimSpace(answer.Reason), &at
	r.Evidence = strings.TrimSpace(answer.Evidence)
	return r, nil
}

// takes refuses an answer that came over a transport the approval does not
// take.
func (a Approval) takes(transport string) error {
	if transport == "" {
		transport = TransportClient
	}
	if a.NoGateway && gatewayTransport(transport) {
		return fmt.Errorf("%w: approval %q takes no answer through a gateway", ErrApprovalTransport, a.Name)
	}
	if len(a.Transports) > 0 && !contains(a.Transports, transport) {
		return fmt.Errorf("%w: approval %q takes no answer over %s", ErrApprovalTransport, a.Name, transport)
	}
	return nil
}

// grants refuses an answerer who does not meet the command's @role and
// @allow, for the instance that asks. Unlike the gateway's own check of a
// command, no caller is excused from either.
func (def *CommandDef) grants(r ApprovalRecord, state AggregateState, answer ApprovalAnswer) error {
	if len(def.Roles) > 0 && !slices.ContainsFunc(answer.Roles, func(have string) bool { return have != "" && contains(def.Roles, have) }) {
		return fmt.Errorf("%w: command %s needs role %s", ErrNotYourApproval, def.Name, strings.Join(def.Roles, " or "))
	}
	if len(def.Allow) == 0 {
		return nil
	}
	var target map[string]any
	if state != nil {
		raw, err := json.Marshal(state)
		if err != nil {
			return err
		}
		if target, err = jsondoc.DecodeExact(raw); err != nil {
			return err
		}
		target["namespace"], target["id"] = r.Namespace, r.ID.String()
	}
	held := Grants{Attrs: answer.Attrs, Lists: answer.Lists}
	var ways Where
	for _, rule := range def.Allow {
		if rule.asks() && rule.Holds(held) {
			ways = append(ways, rule.Conditions(held))
		}
	}
	if ways.Always() {
		return nil
	}
	match := answer.match
	if match == nil {
		match = func(doc map[string]any, w Where) (bool, error) { return w.Match(doc) }
	}
	if ok, err := match(target, ways); ok || err != nil {
		return err
	}
	return fmt.Errorf("%w: no @allow rule of command %s holds for you", ErrNotYourApproval, def.Name)
}

// asks reports whether the rule says anything. One that asks for nothing
// grants nothing.
func (r Rule) asks() bool { return len(r.Caller)+len(r.CallerIn) > 0 || r.RowRules() }
