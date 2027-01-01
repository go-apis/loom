//go:build v0223

package main

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
)

const build = "v0.223.0"

type (
	payment  struct{ Paid bool }
	approved struct {
		Org    uuid.UUID `json:"org"`
		Payee  uuid.UUID `json:"payee"`
		Amount int64     `json:"amount"`
	}
	paid struct {
		Paid bool `json:"paid"`
	}
	pays struct{ loom.CommandBase }
)

func (*approved) LoomEvent() string { return "PaymentApproved" }
func (*paid) LoomEvent() string     { return "PaymentPaid" }
func (*pays) LoomCommand() string   { return "MarkPaid" }

func (p *payment) Fold(_ string, data any) error {
	if _, ok := data.(*paid); ok {
		p.Paid = true
	}
	return nil
}

// registry is what the books service was before it had ledgers.
func registry() *loom.Registry {
	return &loom.Registry{
		Service: "books",
		Events: []*loom.EventDef{
			{Name: "PaymentApproved", SchemaVersion: 1, New: func() any { return &approved{} }},
			{Name: "PaymentPaid", SchemaVersion: 1, New: func() any { return &paid{} }},
		},
		Aggregates: []*loom.AggregateDef{{Name: "Payment", NewState: func() loom.AggregateState { return &payment{} }, Commands: []*loom.CommandDef{{
			Name: "MarkPaid", New: func() loom.Command { return &pays{} }, Emits: []string{"PaymentPaid"},
			Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
				return []any{&paid{Paid: true}}, nil
			},
		}}}},
	}
}

func markPaid(id uuid.UUID) loom.Command {
	return &pays{loom.CommandBase{Namespace: "eu", AggregateID: id}}
}

func ledger(context.Context, *loom.Client, uuid.UUID) error { return errors.New("it has no ledger") }
