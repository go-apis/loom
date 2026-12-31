//go:build !v0223

package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

const build = "this Loom"

func registry() *loom.Registry { return books.NewRegistry() }

func markPaid(id uuid.UUID) loom.Command {
	return &booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: id}}
}

// ledger posts a transfer, takes one a step on, or proves the ledgers.
func ledger(ctx context.Context, c *loom.Client, id uuid.UUID) error {
	switch *mode {
	case "pay":
		return c.Dispatch(ctx, &booksgen.PostPay{Namespace: "eu", TransferID: id, Org: booksgen.PayoutsOrg(uuid.New()), Payee: booksgen.PayoutsPayee(uuid.New()),
			Amount: 5, Unit: "USD", PaymentID: id})
	case "settle":
		return c.Dispatch(ctx, &booksgen.SettlePayouts{Namespace: "eu", TransferID: id},
			&booksgen.ReturnPayouts{Namespace: "eu", TransferID: id, ReturnID: uuid.New(), Amount: 2, Reason: "back"})
	case "verify":
		proof, err := c.VerifyLedgers(ctx, func(d loom.LedgerDifference) error { return errors.New(fmt.Sprint(d)) })
		fmt.Printf("     %+v\n", proof)
		return err
	}
	return errors.New("no such mode")
}
