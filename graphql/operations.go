package graphql

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/jsondoc"
)

// The gateway's read of an operation an aggregate runs from its @loop
// (loom.Client.OperationView): the plan's groups and checks with what became
// of each. An operation is its aggregate's, so whoever may read the
// aggregate may read it.

// timeField is mapField for a time the document always has, and the zero
// time when it is not known.
func timeField(key string) *gql.Field {
	read := mapField(key)
	return &gql.Field{Type: scalarTime, Resolve: func(p gql.ResolveParams) (any, error) {
		v, err := read(p)
		if v == "0001-01-01T00:00:00Z" {
			return nil, err
		}
		return v, err
	}}
}

var (
	operationFailure = gql.NewObject(gql.ObjectConfig{
		Name: "OperationFailure",
		Fields: gql.Fields{
			"class":   {Type: gql.NewNonNull(gql.String), Resolve: mapField("class")},
			"code":    {Type: gql.NewNonNull(gql.String), Resolve: mapField("code")},
			"remedy":  {Type: gql.NewNonNull(gql.String), Resolve: mapField("remedy")},
			"owner":   {Type: gql.String, Resolve: mapField("owner")},
			"retryAt": timeField("retry_at"),
		},
	})
	operationAttempt = gql.NewObject(gql.ObjectConfig{
		Name:        "OperationAttempt",
		Description: "One dispatch of a check, and what became of it.",
		Fields: gql.Fields{
			"number":    {Type: gql.NewNonNull(gql.Int), Resolve: mapField("number")},
			"status":    {Type: gql.NewNonNull(gql.String), Resolve: mapField("status")},
			"startedAt": timeField("started_at"),
			"endedAt":   timeField("ended_at"),
			"reason":    {Type: gql.String, Resolve: mapField("reason")},
			"failure":   {Type: operationFailure, Resolve: mapField("failure")},
			"evidence":  {Type: gql.NewList(gql.NewNonNull(gql.String)), Resolve: mapField("evidence"), Description: "The references its finish was reported with."},
		},
	})
	operationChild = gql.NewObject(gql.ObjectConfig{
		Name:        "OperationChild",
		Description: "One check of an operation's plan.",
		Fields: gql.Fields{
			"id":             {Type: gql.NewNonNull(gql.String), Resolve: mapField("id")},
			"heading":        {Type: gql.String, Resolve: mapField("heading")},
			"requirement":    {Type: gql.NewNonNull(gql.String), Resolve: mapField("requirement"), Description: "required or advisory."},
			"dependsOn":      {Type: gql.NewList(gql.NewNonNull(gql.String)), Resolve: mapField("depends_on")},
			"deadline":       timeField("deadline"),
			"startedAt":      timeField("started_at"),
			"endedAt":        timeField("ended_at"),
			"status":         {Type: gql.NewNonNull(gql.String), Resolve: mapField("status")},
			"control":        {Type: gql.String, Resolve: mapField("control"), Description: "A dispatch pause, or a stop that is still pending."},
			"attempt":        {Type: gql.NewNonNull(gql.Int), Resolve: mapField("attempt")},
			"blocking":       {Type: gql.NewNonNull(gql.Boolean), Resolve: mapField("blocking"), Description: "A required check that failed for good."},
			"reason":         {Type: gql.String, Resolve: mapField("reason")},
			"waitingOn":      {Type: gql.NewList(gql.NewNonNull(gql.String)), Resolve: mapField("waiting_on")},
			"lastProgressAt": timeField("last_progress_at"),
			"failure":        {Type: operationFailure, Resolve: mapField("failure")},
			"attempts":       {Type: gql.NewList(gql.NewNonNull(operationAttempt)), Resolve: mapField("attempts")},
		},
	})
	operationGroup = gql.NewObject(gql.ObjectConfig{
		Name:        "OperationGroup",
		Description: "One heading of an operation's plan and the checks under it.",
		Fields: gql.Fields{
			"id":        {Type: gql.NewNonNull(gql.String), Resolve: mapField("id")},
			"heading":   {Type: gql.String, Resolve: mapField("heading")},
			"verdict":   {Type: gql.NewNonNull(gql.String), Resolve: mapField("verdict")},
			"settled":   {Type: gql.NewNonNull(gql.Boolean), Resolve: mapField("settled")},
			"startedAt": timeField("started_at"),
			"endedAt":   timeField("ended_at"),
			"children":  {Type: gql.NewList(gql.NewNonNull(operationChild)), Resolve: mapField("children")},
		},
	})
	operationClose = gql.NewObject(gql.ObjectConfig{
		Name:        "OperationClose",
		Description: "A request to end an operation before its checks have.",
		Fields: gql.Fields{
			"mode":     {Type: gql.NewNonNull(gql.String), Resolve: mapField("mode")},
			"deadline": timeField("deadline"),
			"owner":    {Type: gql.String, Resolve: mapField("owner")},
		},
	})
	operationView = gql.NewObject(gql.ObjectConfig{
		Name:        "OperationView",
		Description: "The progress of an operation, by the groups of its plan.",
		Fields: gql.Fields{
			"id":              {Type: gql.NewNonNull(gql.String), Resolve: mapField("id")},
			"revision":        {Type: gql.NewNonNull(scalarLong), Resolve: mapField("revision")},
			"verdict":         {Type: gql.NewNonNull(gql.String), Resolve: mapField("verdict")},
			"joined":          {Type: gql.NewNonNull(gql.Boolean), Resolve: mapField("joined"), Description: "The aggregate has taken the outcome. Nothing changes after."},
			"historyComplete": {Type: gql.NewNonNull(gql.Boolean), Resolve: mapField("history_complete"), Description: "False when the history begins after the operation did."},
			"owner":           {Type: gql.String, Resolve: mapField("owner")},
			"startedAt":       timeField("started_at"),
			"endedAt":         timeField("ended_at"),
			"deadline":        timeField("deadline"),
			"close":           {Type: operationClose, Resolve: mapField("close")},
			"groups":          {Type: gql.NewList(gql.NewNonNull(operationGroup)), Resolve: mapField("groups")},
		},
	})
)

// operationFields adds {x}Operation and {x}OperationChanged for each
// aggregate that has a loop to run operations from.
func (b *builder) operationFields(services []*loom.Client) error {
	for _, cli := range services {
		for _, agg := range cli.Registry().Aggregates {
			if agg.Look == nil {
				continue
			}
			if err := b.operationField(cli, agg); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *builder) operationField(cli *loom.Client, agg *loom.AggregateDef) error {
	name, g := lowerFirst(agg.Name)+"Operation", gate{roles: agg.ReadRoles, rules: agg.ReadAllow, cli: cli, typ: agg.Name}
	args := nsIDArgs()
	args["operationId"] = &gql.ArgumentConfig{Type: gql.NewNonNull(gql.String)}
	state := aggregateState(cli, agg.Name)
	open := func(p gql.ResolveParams) (func(context.Context) (map[string]any, error), error) {
		held, ns, id, err := parseNsID(p, g, state)
		if err != nil {
			return nil, err
		}
		operation, _ := p.Args["operationId"].(string)
		if operation == "" {
			return nil, errors.New("operationId is empty")
		}
		return func(ctx context.Context) (map[string]any, error) {
			// a stream is held to the rules it was opened under, as the
			// aggregate's own is (docChanged)
			if len(held.where) > 0 {
				doc, err := state(ctx, ns, id)
				if err == nil {
					err = held.still(ctx, doc)
				}
				if err != nil {
					return nil, err
				}
			}
			return operationDoc(ctx, cli, agg.Name, ns, id, operation)
		}, nil
	}
	b.gated("query", g, true, name)
	if err := b.addQuery(name, &gql.Field{
		Description: "The progress of an operation this " + agg.Name + " runs, or null before it starts.",
		Type:        operationView,
		Args:        args,
		Resolve: func(p gql.ResolveParams) (any, error) {
			read, err := open(p)
			if err != nil {
				return nil, err
			}
			doc, err := read(p.Context)
			if doc == nil {
				return nil, err
			}
			return doc, err
		},
	}); err != nil {
		return err
	}
	return b.addSub(name+"Changed", g, &gql.Field{
		Description: "The progress of an operation this " + agg.Name + " runs, null before it starts, then again on every change. Completes once it has joined.",
		Type:        operationView,
		Args:        args,
		Resolve:     payloadSource,
		Subscribe: func(p gql.ResolveParams) (any, error) {
			read, err := open(p)
			if err != nil {
				return nil, err
			}
			ctx := p.Context
			return streamed(ctx, func(emit func(any) error) error {
				send := changes(emit)
				return watched(ctx, cli, func() (bool, error) {
					doc, err := read(ctx)
					if err != nil {
						return false, err
					}
					done, _ := doc["joined"].(bool)
					if !done {
						if done, err = b.isFinal(p, doc); err != nil {
							return false, err
						}
						if done { // it may have changed since it was read
							if doc, err = read(ctx); err != nil {
								return false, err
							}
						}
					}
					if doc == nil {
						return done, send(nil)
					}
					return done, send(doc)
				})
			}), nil
		},
	})
}

func operationDoc(ctx context.Context, cli *loom.Client, aggregate, ns string, id uuid.UUID, operation string) (map[string]any, error) {
	view, found, err := cli.OperationView(ctx, loom.ChildRef{Aggregate: aggregate, Namespace: ns, ID: id}, operation)
	if err != nil || !found {
		return nil, err
	}
	raw, err := json.Marshal(view)
	if err != nil {
		return nil, err
	}
	return jsondoc.DecodeExact(raw)
}
