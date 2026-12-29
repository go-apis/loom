package compat

import (
	"strconv"

	"github.com/go-apis/loom/schema"
)

// compareLedger compares what its commands and events, which are declarations
// of their own here, do not show: amounts without a unit, and accounts.
func compareLedger(x, y *schema.Ledger, emit finding) {
	if x.Unit.Name != y.Unit.Name {
		emit("unit", Breaking, "unit_changed", x.Unit.Name, y.Unit.Name)
	}
	if x.Unit.Scale != y.Unit.Scale {
		emit("scale", Breaking, "scale_changed", strconv.Itoa(x.Unit.Scale), strconv.Itoa(y.Unit.Scale))
	}
	for _, a := range x.Accounts {
		b := y.Account(a.Name)
		if b == nil {
			emit(a.Name, Breaking, "account_removed", "", "")
			continue
		}
		if a.ID != b.ID {
			emit(a.Name, Breaking, "account_id_changed", a.ID, b.ID)
		}
		switch {
		case b.Min != nil && (a.Min == nil || *a.Min < *b.Min):
			emit(a.Name, Breaking, "minimum_raised", minimum(a), minimum(b))
		case a.Min != nil && (b.Min == nil || *a.Min > *b.Min):
			emit(a.Name, Additive, "minimum_lowered", minimum(a), minimum(b))
		}
	}
	for _, b := range y.Accounts {
		if x.Account(b.Name) == nil {
			emit(b.Name, Additive, "account_added", "", "")
		}
	}
	for _, t := range x.Transfers {
		for _, u := range y.Transfers {
			if t.Name == u.Name && (t.From != u.From || t.To != u.To) {
				emit(t.Name, Breaking, "transfer_accounts_changed", t.From+" to "+t.To, u.From+" to "+u.To)
			}
		}
	}
}

func minimum(a *schema.LedgerAccount) string {
	if a.Min == nil {
		return ""
	}
	return strconv.FormatInt(*a.Min, 10)
}
