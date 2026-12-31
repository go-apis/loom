package loom

import (
	"context"
	"errors"
	"fmt"
)

// OverdrawnAccount is an account that has less available than its minimum.
type OverdrawnAccount struct {
	Namespace string        `json:"namespace"`
	Account   LedgerAccount `json:"account"`
	Unit      string        `json:"unit"`
	// Scale — see AccountBalance.
	Scale string `json:"scale"`
	// Available and Balance are what it has, and Min what it must keep, all in the
	// smallest part of the unit. No new transfer may take from it until Available is
	// above Min again.
	Available int64 `json:"available,string"`
	Balance   int64 `json:"balance,string"`
	Min       int64 `json:"min,string"`
}

// UnknownScale is the Scale of amounts for which the store has none.
const UnknownScale = "smallest parts"

// keptScale is the column of a Scale, and keptScaleOf what it joins for the ledger of a row. The store says it, and
// not the build, which may not declare the ledger.
const (
	keptScale   = `COALESCE(CAST(kept.scale AS text), '` + UnknownScale + `')`
	keptScaleOf = `LEFT JOIN loom_ledgers kept ON kept.service=%[1]s.service AND kept.name=%[1]s.ledger`
)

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
		SELECT b.namespace, b.ledger, b.account, b.account_id, b.unit, `+keptScale+`, b.available, b.balance, a.minimum
		FROM loom_ledger_balances b
		`+fmt.Sprintf(keptScaleOf, "b")+`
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
		if err := rows.Scan(&o.Namespace, &o.Account.Ledger, &o.Account.Name, &o.Account.ID, &o.Unit, &o.Scale, &o.Available, &o.Balance, &o.Min); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	rows.Close()
	return out, c.listed(ctx, "overdrawn accounts", len(out), rows.Err())
}

// AccountBalance is what an account has in one unit.
type AccountBalance struct {
	Namespace string        `json:"namespace"`
	Account   LedgerAccount `json:"account"`
	Unit      string        `json:"unit"`
	// Scale is how many decimals the amounts have, as the store keeps it: with "2", 1234 is 12.34. It is
	// UnknownScale if the store does not have the ledger any more.
	Scale string `json:"scale"`
	LedgerBalance
}

// AccountBalances lists what every account of every ledger of the service has, a line for each
// unit. An account that no transfer has named yet is not listed.
//
// It is in the order of namespace, ledger, account, id and unit. Start with an empty after, and
// go on with the last line of the page before, until a page is empty. Limit is from 1 to 1000.
func (c *Client) AccountBalances(ctx context.Context, after AccountBalance, limit int) ([]AccountBalance, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("loom: balances are read with a limit from 1 to 1000")
	}
	rows, err := c.db.Query(ctx, `
		SELECT b.namespace, b.ledger, b.account, b.account_id, b.unit, `+keptScale+`, b.available, b.balance, b.pending_in, b.pending_out
		FROM loom_ledger_balances b
		`+fmt.Sprintf(keptScaleOf, "b")+`
		WHERE b.service=$1 AND (b.namespace, b.ledger, b.account, b.account_id, b.unit) > ($2,$3,$4,$5,$6)
		ORDER BY b.namespace, b.ledger, b.account, b.account_id, b.unit LIMIT $7`,
		c.reg.Service, after.Namespace, after.Account.Ledger, after.Account.Name, after.Account.ID, after.Unit, limit)
	if err != nil {
		return nil, noLedgerError("balances", err)
	}
	defer rows.Close()
	var out []AccountBalance
	for rows.Next() {
		var b AccountBalance
		if err := rows.Scan(&b.Namespace, &b.Account.Ledger, &b.Account.Name, &b.Account.ID, &b.Unit, &b.Scale,
			&b.Available, &b.Balance, &b.PendingIn, &b.PendingOut); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	rows.Close()
	return out, c.listed(ctx, "balances", len(out), rows.Err())
}

// listed is the error of a list that was read. A client that knows no ledger, as that of the loom
// binary, would take a service whose name is not right for one in which nothing is found.
func (c *Client) listed(ctx context.Context, what string, found int, err error) error {
	if err != nil || found > 0 || len(c.reg.Ledgers) > 0 {
		return noLedgerError(what, err)
	}
	var declared bool
	if err := c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_ledger_accounts WHERE service=$1)`, c.reg.Service).Scan(&declared); err != nil {
		return noLedgerError(what, err)
	}
	if !declared {
		return fmt.Errorf("loom: %s: the store has no ledger of service %s", what, c.reg.Service)
	}
	return nil
}

// noLedgerError says of a store that has no ledger what to do. That is no empty list: nothing
// was looked at.
func noLedgerError(what string, err error) error {
	if missingTable(err) {
		return fmt.Errorf("loom: %s: the store has no ledger yet: run Migrate", what)
	}
	return err
}
