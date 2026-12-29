package loom

import (
	"context"
	"errors"
	"fmt"
)

// OverdrawnAccount is an account that has less available than its minimum.
type OverdrawnAccount struct {
	Namespace string
	Account   LedgerAccount
	Unit      string
	// Available and Balance are what it has, and Min what it must keep, all in the
	// smallest part of the unit. No new transfer may take from it until Available is
	// above Min again.
	Available, Balance, Min int64
}

// OverdrawnAccounts lists the accounts that have less available than their minimum, of
// every ledger of the service. A new transfer never leaves an account so. A failure or a
// return may, since it is always recorded, and so may a minimum that is new or higher. An
// account is in the list for as long as that is so. The minimums are those that the store keeps
// (Migrate). An account that no transfer has named yet is not listed.
//
// It is in the order of namespace, ledger, account, id and unit. Start with an empty
// after, and go on with the last account of the page before, until a page is empty. Limit is
// from 1 to 1000. It reads the balance of every account that has a minimum.
func (c *Client) OverdrawnAccounts(ctx context.Context, after OverdrawnAccount, limit int) ([]OverdrawnAccount, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("loom: overdrawn accounts are read with a limit from 1 to 1000")
	}
	rows, err := c.db.Query(ctx, `
		SELECT b.namespace, b.ledger, b.account, b.account_id, b.unit, b.available, b.balance, a.minimum
		FROM loom_ledger_balances b
		JOIN loom_ledger_accounts a ON a.service=b.service AND a.ledger=b.ledger AND a.account=b.account
		WHERE b.service=$1 AND b.available<a.minimum
		  AND (b.namespace, b.ledger, b.account, b.account_id, b.unit) > ($2,$3,$4,$5,$6)
		ORDER BY b.namespace, b.ledger, b.account, b.account_id, b.unit LIMIT $7`,
		c.reg.Service, after.Namespace, after.Account.Ledger, after.Account.Name, after.Account.ID, after.Unit, limit)
	if err != nil {
		return nil, noLedgerError("overdrawn accounts", err)
	}
	defer rows.Close()
	var out []OverdrawnAccount
	for rows.Next() {
		var o OverdrawnAccount
		if err := rows.Scan(&o.Namespace, &o.Account.Ledger, &o.Account.Name, &o.Account.ID, &o.Unit, &o.Available, &o.Balance, &o.Min); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, noLedgerError("overdrawn accounts", rows.Err())
}

// noLedgerError says of a store that has no ledger what to do. That is no empty list: nothing
// was looked at.
func noLedgerError(what string, err error) error {
	if missingTable(err) {
		return fmt.Errorf("loom: %s: the store has no ledger yet: run Migrate", what)
	}
	return err
}
