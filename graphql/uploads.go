package graphql

import (
	"fmt"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// uploadMutation serves create{Name}Upload: open a resumable session on
// the owning service (which dispatches the upload's `on started` command)
// and hand the URL back for the browser to PUT chunks directly.
// uploadGates is the gates of the commands an upload dispatches, in the
// order it dispatches them and only those that declare one, and the
// state of the aggregate or record they address.
func uploadGates(cli *loom.Client, u *loom.UploadDef) ([]gate, stateLoader) {
	reg := cli.Registry()
	var gates []gate
	add := func(g gate) {
		if len(g.roles) > 0 || len(g.rules) > 0 {
			gates = append(gates, g)
		}
	}
	for _, agg := range reg.Aggregates {
		if agg.Name != u.Owner {
			continue
		}
		for _, name := range []string{u.OnStarted, u.OnUploaded} {
			for _, def := range agg.Commands {
				if def.Name == name {
					add(gate{roles: def.Roles, rules: def.Allow, cli: cli, typ: u.Owner})
				}
			}
		}
		return gates, aggregateState(cli, agg.Name)
	}
	for _, rec := range reg.Records {
		if rec.Name != u.Owner {
			continue
		}
		for _, name := range []string{u.OnStarted, u.OnUploaded} {
			for _, def := range rec.Commands {
				if def.Name == name {
					add(gate{roles: def.Roles, rules: def.Allow, cli: cli, typ: u.Owner})
				}
			}
		}
		return gates, recordState(cli, rec.Name)
	}
	return nil, nil
}

func (b *builder) uploadMutation(cli *loom.Client, u *loom.UploadDef) error {
	field := "create" + u.Name + "Upload"
	if _, dup := b.muts[field]; dup {
		return fmt.Errorf("graphql: mutation %q defined by two services — rename one side", field)
	}
	input := gql.NewInputObject(gql.InputObjectConfig{Name: "Create" + u.Name + "UploadInput", Fields: gql.InputObjectConfigFieldMap{
		"namespace":   {Type: gql.NewNonNull(scalarNamespace)},
		"id":          {Type: gql.NewNonNull(scalarUUID)},
		"name":        {Type: gql.String},
		"contentType": {Type: gql.String},
		"size":        {Type: gql.NewNonNull(scalarLong)},
	}})
	session, err := b.uploadSession()
	if err != nil {
		return err
	}
	upload := u.Name
	// opening an upload is asking for its commands to be run — the one
	// at the start now, the one at the end when the bytes land, by the
	// store's word and not the caller's. So the caller answers to each
	// command's gate here, where there is still a caller to ask
	gates, stored := uploadGates(cli, u)
	owner := gate{}
	if stored != nil {
		owner = gate{cli: cli, typ: u.Owner}
	}
	shown := gate{}
	if len(gates) > 0 {
		shown = gates[len(gates)-1]
	}
	b.gated("mutation", shown, true, field)
	if len(gates) > 1 {
		both := b.gates[field]
		both.also = gates[:len(gates)-1]
		b.gates[field] = both
	}
	b.muts[field] = &gql.Field{
		Description: "Open an upload of a " + u.Name + ": send the file's bytes to the url in the answer.",
		Type:        gql.NewNonNull(session),
		Args:        gql.FieldConfigArgument{"input": {Type: gql.NewNonNull(input)}},
		Resolve: func(p gql.ResolveParams) (any, error) {
			args, _ := p.Args["input"].(map[string]any)
			ns, _ := args["namespace"].(string)
			id, idErr := uuid.Parse(fmt.Sprint(args["id"]))
			asked := gates
			if len(asked) == 0 {
				asked = []gate{owner}
			}
			for _, g := range asked {
				d := Decision{Kind: "mutation", Field: field, Namespace: ns, Args: args, Roles: g.roles, Rules: g.rules}
				if stored != nil {
					// an upload's command carries a file and nothing
					// else, so only the stored state says whose it is
					d.Target, d.stored = commandTarget(p.Context, g.rules, ns, id, nil, stored)
				}
				if _, err := decideRows(p.Context, d, g); err != nil {
					return nil, err
				}
			}
			if idErr != nil {
				return nil, fmt.Errorf("bad id %q", args["id"])
			}
			req := loom.UploadRequest{
				Upload:    upload,
				Namespace: fmt.Sprint(args["namespace"]),
				StreamID:  id,
				Origin:    originFrom(p.Context),
			}
			req.Name, _ = args["name"].(string)
			req.ContentType, _ = args["contentType"].(string)
			req.Size = asInt64(args["size"])
			up, err := cli.CreateUpload(p.Context, req)
			if err != nil {
				return nil, err
			}
			return toDoc(up, "", "")
		},
	}
	return nil
}

// uploadSession lazily builds the shared UploadSession result type.
func (b *builder) uploadSession() (*gql.Object, error) {
	if e, ok := b.types["UploadSession"]; ok {
		return e.obj, nil
	}
	ref, err := b.fileRefObject()
	if err != nil {
		return nil, err
	}
	obj := gql.NewObject(gql.ObjectConfig{Name: "UploadSession", Fields: gql.Fields{
		"file":     {Type: gql.NewNonNull(ref), Resolve: mapField("file")},
		"url":      {Type: gql.NewNonNull(gql.String), Resolve: mapField("url")},
		"protocol": {Type: gql.NewNonNull(gql.String), Resolve: mapField("protocol")},
	}})
	b.types["UploadSession"] = &typeEntry{obj: obj, fields: []string{"file", "protocol", "url"}}
	return obj, nil
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	default:
		return 0
	}
}
