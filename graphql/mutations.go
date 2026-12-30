package graphql

import (
	"encoding/json"
	"fmt"
	"strings"

	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/jsondoc"
)

func (b *builder) mutation(cli *loom.Client, name string, newCmd func() loom.Command, g gate, required []string, stored stateLoader, plan bool) error {
	field := lowerFirst(name)
	if _, dup := b.muts[field]; dup {
		return fmt.Errorf("graphql: mutation %q defined by two services — rename one side", field)
	}
	input, conv, err := b.commandInput(name, newCmd(), required, g)
	if err != nil {
		return err
	}
	b.gated("mutation", g, true, field)
	result, description := dispatchResult, b.docs[name]
	if plan {
		if b.planned == nil {
			b.planned = map[string]plannedOp{}
		}
		b.planned[name] = plannedOp{cli: cli, field: field, gate: g, stored: stored}
		result = planObject
		description = strings.TrimSpace(description + "\n\nThis does not run: it answers a plan of what the command would do. Run it with runPlan and the plan's id.")
	}
	b.muts[field] = &gql.Field{
		Description: description,
		Type:        gql.NewNonNull(result),
		Args:        gql.FieldConfigArgument{"input": {Type: gql.NewNonNull(input)}},
		Resolve: func(p gql.ResolveParams) (any, error) {
			args, _ := p.Args["input"].(map[string]any)
			ns, _ := args["namespace"].(string)
			d := Decision{Kind: "mutation", Field: field, Namespace: ns, Args: args, Roles: g.roles, Rules: g.rules}
			if plan {
				d.Stage = StagePlan
			}
			// the payload by snake names, as the rules write them
			given := map[string]any{}
			if raw, err := json.Marshal(conv(withoutKey(g, args))); err == nil {
				given, _ = jsondoc.Decode(raw)
			}
			at := g.addressed(p.Context, ns, args, "aggregateId")
			d.Target, d.stored = at.commandTarget(given, stored)
			if _, err := decideRows(p.Context, d, g); err != nil {
				return nil, err
			}
			payload, err := at.payload(args)
			if err != nil {
				return nil, err
			}
			raw, err := json.Marshal(conv(payload))
			if err != nil {
				return nil, err
			}
			cmd := newCmd()
			if err := json.Unmarshal(raw, cmd); err != nil {
				return nil, err
			}
			if plan {
				held, err := cli.Plan(p.Context, cmd, 0)
				if err != nil {
					return nil, err
				}
				return planDoc(held, b.consumedBy(cli))
			}
			ctx, replayed := keyed(p.Context)
			if err := cli.Dispatch(ctx, cmd); err != nil {
				return nil, err
			}
			return dispatched(replayed), nil
		},
	}
	return nil
}
