package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// ReadDef mirrors a schema `read`: a query beside the generated ones. It
// starts at rows of Of, and the service's own code makes an output of each,
// reading what else it needs with loom.GetRecord and the rest of a
// handler's reads. The gateway finds the rows, holds them to what the caller
// may see, and serves the read under its name and its aliases.
type ReadDef struct {
	Name string
	// Of is the entity, record or aggregate whose rows it starts at.
	Of string
	// Doc and ArgDocs — see AggregateDef.Doc.
	Doc     string
	ArgDocs map[string]string
	Aliases []string
	// Roles and Allow gate the read itself. A caller also passes what gates
	// a read of Of.
	Roles []string
	Allow []Rule
	// Page answers a page of rows; without it the read is about the one row
	// the caller names.
	Page bool
	// MaxLimit is the largest page a caller may ask for: a larger limit is
	// refused. Zero leaves it cut short at MaxPage, as other lists are.
	MaxLimit int
	// RetainField and Retain keep a page to the rows whose timestamp is no
	// older than Retain, oldest first. A cursor older than that is refused,
	// with a place to start again from.
	RetainField string
	Retain      time.Duration
	// MissingError answers a row that is not there with an error, not null.
	MissingError bool
	// Required names the arguments a caller must give (snake case).
	Required []string
	// NewArgs is an empty argument struct, and NewOutput an empty output.
	NewArgs   func() any
	NewOutput func() any
	// Run makes the outputs of rows, one for each in the same order: nil for
	// a row with none, which only a read of one row may answer. Call it
	// through Client.RunRead, which gives it the handler's reads.
	Run func(ctx context.Context, rows []Row, args any) ([]any, error)
}

// ReadRow is one row a read starts at. State has only what the caller may
// see: a field an @allow hides from this caller is unset and named in Hidden,
// and a @secret is never here. On a page neither is a @pii field, which a list
// does not decrypt.
type ReadRow[S any] struct {
	ID        uuid.UUID
	Namespace string
	// UpdatedAt is when the row last changed, set on a page's rows.
	UpdatedAt time.Time
	// Version is the stream version of an aggregate's state, zero on
	// everything else.
	Version int
	Hidden  []string
	State   *S
}

// RunRead makes a read's outputs of rows its caller has already been found
// allowed to see.
func (c *Client) RunRead(ctx context.Context, def *ReadDef, rows []Row, args any) ([]any, error) {
	if def.Run == nil {
		return nil, fmt.Errorf("loom: read %s has no implementation", def.Name)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	out, err := def.Run(withReader(ctx, c), rows, args)
	if err != nil {
		return nil, err
	}
	if len(out) != len(rows) {
		return nil, fmt.Errorf("loom: read %s answered %d outputs for %d rows: it answers one for each, in their order", def.Name, len(out), len(rows))
	}
	if def.Page {
		for i := range out {
			if out[i] == nil {
				return nil, fmt.Errorf("loom: read %s answered no output for %s %s: a page has one for each row", def.Name, def.Of, rows[i].ID)
			}
		}
	}
	return out, nil
}

// ReadOne is the Run of a read of one row. Generated code calls it.
func ReadOne[S, A, O any](f func(context.Context, ReadRow[S], *A) (*O, error)) func(context.Context, []Row, any) ([]any, error) {
	return func(ctx context.Context, rows []Row, args any) ([]any, error) {
		typed, err := readRows[S](rows)
		if err != nil {
			return nil, err
		}
		out := make([]any, len(typed))
		for i, row := range typed {
			o, err := f(ctx, row, args.(*A))
			if err != nil {
				return nil, err
			}
			if o != nil {
				out[i] = o
			}
		}
		return out, nil
	}
}

// ReadPage is the Run of a read of many rows. Generated code calls it.
func ReadPage[S, A, O any](f func(context.Context, []ReadRow[S], *A) ([]*O, error)) func(context.Context, []Row, any) ([]any, error) {
	return func(ctx context.Context, rows []Row, args any) ([]any, error) {
		typed, err := readRows[S](rows)
		if err != nil {
			return nil, err
		}
		made, err := f(ctx, typed, args.(*A))
		if err != nil {
			return nil, err
		}
		out := make([]any, len(made))
		for i, o := range made {
			if o != nil {
				out[i] = o
			}
		}
		return out, nil
	}
}

func readRows[S any](rows []Row) ([]ReadRow[S], error) {
	out := make([]ReadRow[S], len(rows))
	for i, r := range rows {
		id, err := uuid.Parse(r.ID)
		if err != nil {
			return nil, fmt.Errorf("loom: read: row id: %w", err)
		}
		state := new(S)
		if err := json.Unmarshal(r.Data, state); err != nil {
			return nil, fmt.Errorf("loom: read: row %s: %w", r.ID, err)
		}
		out[i] = ReadRow[S]{ID: id, Namespace: r.Namespace, UpdatedAt: r.UpdatedAt, Version: r.Version, Hidden: r.Hidden, State: state}
	}
	return out, nil
}
