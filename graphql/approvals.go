package graphql

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// Approvals through the gateway. A service with a @loop aggregate can
// ask for approvals (loom/approval.go); here they are listed — what is
// waiting on whom — and answered, with no code of the service's own.
// `answerApproval` is a mutation like any other to the gateway's rules,
// and one more besides: the caller must hold the approval's role in the
// namespace (Access.Roles), or have every namespace with no role model
// at all. An approval that names a command (loom.Approval.Command) asks
// more: the caller must be allowed that command (StageAnswer), and must hold
// what its @role and @allow ask for, whatever namespaces they have. One
// that does not take answers over this transport is refused by the runtime.
// The caller's actor is recorded as who answered.
//
// `approval` and `approvals` show a caller the approvals of the instances it
// may read (approvalReads), or those Config.ApprovalVisible says.

var approvalObject = gql.NewObject(gql.ObjectConfig{
	Name:        "Approval",
	Description: "A yes or no someone is waited on for: what is asked, the role that may answer, the deadline, and what happens at the deadline if nobody has.",
	Fields: gql.Fields{
		"service":    {Type: gql.NewNonNull(gql.String)},
		"aggregate":  {Type: gql.NewNonNull(gql.String), Description: "The aggregate whose instance asks."},
		"namespace":  {Type: gql.NewNonNull(scalarNamespace)},
		"id":         {Type: gql.NewNonNull(scalarUUID), Description: "The instance that asks."},
		"name":       {Type: gql.NewNonNull(gql.String)},
		"what":       {Type: gql.NewNonNull(gql.String), Description: "What is being approved."},
		"role":       {Type: gql.NewNonNull(gql.String), Description: "The role that may answer; empty when only the command's rules say who may."},
		"command":    {Type: gql.String, Description: "The command whose authorization rules an answerer must satisfy."},
		"transports": {Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(gql.String))), Description: "What an answer may come over, such as graphql or mcp. Empty is anything."},
		"noGateway":  {Type: gql.NewNonNull(gql.Boolean), Description: "It cannot be answered through a gateway: not by answerApproval, nor over MCP."},
		"deadline":   {Type: gql.NewNonNull(scalarTime)},
		"atDeadline": {Type: gql.NewNonNull(gql.String), Description: "What it becomes if nobody answers in time: approve, reject or expire."},
		"status":     {Type: gql.NewNonNull(gql.String), Description: "open, approved, rejected, expired or withdrawn."},
		"answeredBy": {Type: gql.String, Description: "Who answered or withdrew it, \"deadline\" or \"look\"."},
		"reason":     {Type: gql.String},
		"evidence":   {Type: gql.String, Description: "What the answer rests on, as a reference: a URL, or the id of a report or a file."},
		"askedAt":    {Type: gql.NewNonNull(scalarTime)},
		"answeredAt": {Type: scalarTime},
	},
})

func approvalDoc(service string, r loom.ApprovalRecord) map[string]any {
	doc := map[string]any{
		"service": service, "aggregate": r.Aggregate, "namespace": r.Namespace, "id": r.ID.String(), "name": r.Name,
		"what": r.What, "role": r.Role, "deadline": r.Deadline.UTC().Format(time.RFC3339Nano), "atDeadline": r.AtDeadline,
		"status": r.Status, "askedAt": r.AskedAt.UTC().Format(time.RFC3339Nano),
		"transports": orEmpty(r.Transports), "noGateway": r.NoGateway,
	}
	if r.Command != "" {
		doc["command"] = r.Command
	}
	if r.Settled() {
		doc["answeredBy"] = r.AnsweredBy
		if r.Reason != "" {
			doc["reason"] = r.Reason
		}
		if r.Evidence != "" {
			doc["evidence"] = r.Evidence
		}
		if r.AnsweredAt != nil {
			doc["answeredAt"] = r.AnsweredAt.UTC().Format(time.RFC3339Nano)
		}
	}
	return doc
}

// approvalReads is which of a service's approvals one request is shown: what
// the explicit visibility (Config.ApprovalVisible) says, or else the decision
// the asking aggregate's own get would come to, on its @role and @allow and
// under the gateway's Policy. The aggregate is the service's own: another
// service's of the same name says nothing. Each instance is decided once.
func approvalReads(cli *loom.Client, explicit loom.ApprovalVisibility) loom.ApprovalVisibility {
	if explicit != nil {
		return explicit
	}
	aggs := map[string]*loom.AggregateDef{}
	for _, a := range cli.Registry().Aggregates {
		aggs[a.Name] = a
	}
	type instance struct {
		aggregate, namespace string
		id                   uuid.UUID
	}
	decided := map[instance]bool{}
	return func(ctx context.Context, r loom.ApprovalRecord) (bool, error) {
		key := instance{r.Aggregate, r.Namespace, r.ID}
		if ok, seen := decided[key]; seen {
			return ok, nil
		}
		agg, ok := aggs[r.Aggregate]
		if !ok {
			return false, nil // left the schema, and its read rules with it
		}
		var failed error // a target that could not be read is no refusal
		d := Decision{Kind: "query", Field: lowerFirst(r.Aggregate), Namespace: r.Namespace,
			Args: map[string]any{"namespace": r.Namespace, "id": r.ID.String()}, Roles: agg.ReadRoles, Rules: agg.ReadAllow}
		d.Target = func() (map[string]any, error) {
			var target map[string]any
			target, failed = aggregateState(cli, r.Aggregate)(ctx, r.Namespace, r.ID)
			return target, failed
		}
		_, err := decideRows(ctx, d, gate{cli: cli, typ: r.Aggregate})
		if failed != nil {
			return false, failed
		}
		if expired := accessExpired(ctx); expired != nil {
			return false, expired
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		decided[key] = err == nil
		return err == nil, nil
	}
}

// approvalFields adds the approval fields once any composed service has
// a @loop aggregate.
func (b *builder) approvalFields(explicit loom.ApprovalVisibility) error {
	looping := map[string]*loom.Client{} // aggregate → its service
	var with []*loom.Client
	for _, cli := range b.services {
		any := false
		for _, a := range cli.Registry().Aggregates {
			if a.Look != nil {
				looping[a.Name], any = cli, true
			}
		}
		if any {
			with = append(with, cli)
		}
	}
	if len(with) == 0 {
		return nil
	}
	b.gated("query", gate{}, true, "approval", "approvals")
	if err := b.addQuery("approval", &gql.Field{
		Description: "One approval, or null when there is none of that name or it is not yours to see.",
		Type:        approvalObject,
		Args: gql.FieldConfigArgument{
			"namespace": {Type: gql.NewNonNull(scalarNamespace)},
			"aggregate": {Type: gql.NewNonNull(gql.String), Description: "The aggregate whose instance asks."},
			"id":        {Type: gql.NewNonNull(scalarUUID), Description: "The instance that asks."},
			"name":      {Type: gql.NewNonNull(gql.String)},
		},
		Resolve: func(p gql.ResolveParams) (any, error) {
			ns, _ := p.Args["namespace"].(string)
			if err := decide(p.Context, Decision{Kind: "query", Field: "approval", Namespace: ns, Args: p.Args}); err != nil {
				return nil, err
			}
			aggregate, _ := p.Args["aggregate"].(string)
			name, _ := p.Args["name"].(string)
			id, err := uuid.Parse(fmt.Sprint(p.Args["id"]))
			if err != nil {
				return nil, fmt.Errorf("bad id %q", p.Args["id"])
			}
			// look where the list does: a service keeps the approvals of an
			// aggregate that has left its schema
			for _, cli := range with {
				rec, err := cli.VisibleApproval(p.Context, aggregate, ns, id, name, approvalReads(cli, explicit))
				if err != nil {
					return nil, err
				}
				if rec != nil {
					return approvalDoc(cli.Registry().Service, *rec), nil
				}
			}
			return nil, nil
		},
	}); err != nil {
		return err
	}
	if err := b.addQuery("approvals", &gql.Field{
		Description: "Approvals in a namespace, those whose deadline is nearest first: what is waiting on whom, of those you may see. Open ones unless a status is given.",
		Type:        gql.NewNonNull(gql.NewList(gql.NewNonNull(approvalObject))),
		Args: gql.FieldConfigArgument{
			"namespace": {Type: gql.NewNonNull(scalarNamespace)},
			"status":    {Type: gql.String, Description: "open (the default), approved, rejected, expired or withdrawn."},
			"role":      {Type: gql.String, Description: "Only those this role may answer."},
			"limit":     {Type: gql.Int},
		},
		Resolve: func(p gql.ResolveParams) (any, error) {
			ns, _ := p.Args["namespace"].(string)
			if err := decide(p.Context, Decision{Kind: "query", Field: "approvals", Namespace: ns, Args: p.Args}); err != nil {
				return nil, err
			}
			q := loom.ApprovalQuery{Namespace: ns}
			q.Status, _ = p.Args["status"].(string)
			q.Role, _ = p.Args["role"].(string)
			q.Limit, _ = p.Args["limit"].(int)
			out := []any{}
			for _, cli := range with {
				q.Visible = approvalReads(cli, explicit)
				recs, err := cli.Approvals(p.Context, q)
				if err != nil {
					return nil, err
				}
				for _, r := range recs {
					out = append(out, approvalDoc(cli.Registry().Service, r))
				}
			}
			return out, nil
		},
	}); err != nil {
		return err
	}

	const field = "answerApproval"
	b.gated("mutation", gate{}, true, field)
	b.muts[field] = &gql.Field{
		Description: "Answer an open approval, yes or no. You must hold the role it asks for in the namespace, and satisfy the rules of the command it names. The answer is recorded as yours, and the instance that asked is told at once.",
		Type:        gql.NewNonNull(approvalObject),
		Args: gql.FieldConfigArgument{
			"namespace": {Type: gql.NewNonNull(scalarNamespace)},
			"aggregate": {Type: gql.NewNonNull(gql.String), Description: "The aggregate whose instance asks."},
			"id":        {Type: gql.NewNonNull(scalarUUID), Description: "The instance that asks."},
			"name":      {Type: gql.NewNonNull(gql.String), Description: "The approval, as the instance named it."},
			"approve":   {Type: gql.NewNonNull(gql.Boolean), Description: "true approves it, false rejects it."},
			"reason":    {Type: gql.String, Description: "Why: worth giving for a no."},
			"evidence":  {Type: gql.String, Description: "What the answer rests on, as a reference: a URL, or the id of a report or a file."},
		},
		Resolve: func(p gql.ResolveParams) (any, error) {
			ns, _ := p.Args["namespace"].(string)
			if err := decide(p.Context, Decision{Kind: "mutation", Field: field, Namespace: ns, Args: p.Args}); err != nil {
				return nil, err
			}
			aggregate, _ := p.Args["aggregate"].(string)
			name, _ := p.Args["name"].(string)
			id, err := uuid.Parse(fmt.Sprint(p.Args["id"]))
			if err != nil {
				return nil, fmt.Errorf("bad id %q", p.Args["id"])
			}
			cli := looping[aggregate]
			if cli == nil {
				return nil, fmt.Errorf("no aggregate %q asks for approvals", aggregate)
			}
			answer := loom.ApprovalAnswer{}
			answer.Approve, _ = p.Args["approve"].(bool)
			answer.Reason, _ = p.Args["reason"].(string)
			answer.Evidence, _ = p.Args["evidence"].(string)
			asked, err := cli.Approval(p.Context, aggregate, ns, id, name)
			if err != nil {
				return nil, err
			}
			if asked != nil {
				answer.AskedAt = asked.AskedAt // what is decided here is this request
				if err := decideAnswer(p, cli, *asked); err != nil {
					return nil, err
				}
			}
			// a command's rules take the caller's one role in this namespace,
			// as they do when it is run, and a grant is always needed. A role
			// alone takes the wildcard role as well, and every-namespace
			// access with no role model answers as whatever is asked for.
			access, scoped := AccessFrom(p.Context)
			answer.Attrs, answer.Lists = access.Attrs, access.Lists
			switch {
			case asked != nil && asked.Command != "":
				answer.Roles = []string{access.roleFor(ns)}
			case asked != nil && (!scoped || access.All && len(access.Roles) == 0):
				answer.Roles = []string{asked.Role}
			default:
				answer.Roles = []string{access.Roles[ns], access.Roles["*"]}
			}
			rec, err := cli.AnswerApproval(p.Context, aggregate, ns, id, name, answer)
			if err != nil {
				return nil, err
			}
			return approvalDoc(cli.Registry().Service, *rec), nil
		},
	}
	return nil
}

// decideAnswer asks the Policy about the command an approval names, if it
// names one: whoever may not run it may not answer. The runtime then holds
// the caller to the command's rules itself.
func decideAnswer(p gql.ResolveParams, cli *loom.Client, r loom.ApprovalRecord) error {
	if r.Command == "" {
		return nil
	}
	for _, agg := range cli.Registry().Aggregates {
		if agg.Name != r.Aggregate {
			continue
		}
		for _, def := range agg.Commands {
			if def.Name != r.Command {
				continue
			}
			_, err := decideRows(p.Context, Decision{Kind: "mutation", Field: lowerFirst(def.Name), Namespace: r.Namespace, Args: p.Args,
				Roles: def.Roles, Rules: def.Allow, Stage: StageAnswer,
				Target: docTarget(p.Context, r.Namespace, r.ID, aggregateState(cli, agg.Name))}, gate{cli: cli, typ: agg.Name})
			return err
		}
	}
	return nil // the runtime refuses a command that has left the schema
}
