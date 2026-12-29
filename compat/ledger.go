package compat

import (
	"slices"
	"strconv"
	"strings"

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
	for _, t := range x.Totals {
		i := slices.IndexFunc(y.Totals, func(u *schema.LedgerTotal) bool { return u.Name == t.Name })
		if i < 0 {
			emit(t.Name, Breaking, "total_removed", "", "")
		} else if was, is := totalRule(t), totalRule(y.Totals[i]); was != is {
			emit(t.Name, Breaking, "total_changed", was, is)
		}
	}
	for _, u := range y.Totals {
		if !slices.ContainsFunc(x.Totals, func(t *schema.LedgerTotal) bool { return u.Name == t.Name }) {
			emit(u.Name, Additive, "total_added", "", "")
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

// totalRule is all of a total that Migrate and Start hold a build to.
func totalRule(t *schema.LedgerTotal) string {
	return "on " + t.On + " by year(" + t.Zone + "), " + t.Step + " " + strings.Join(t.Transfers, ", ")
}

func minimum(a *schema.LedgerAccount) string {
	if a.Min == nil {
		return ""
	}
	return strconv.FormatInt(*a.Min, 10)
}
