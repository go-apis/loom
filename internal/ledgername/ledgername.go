// Package ledgername says what the gateway calls the reads and commands of a ledger. The schema,
// which refuses names that clash, the runtime, which asks who may use them, and the
// generator, which prints them, all have them from here.
package ledgername

import "strings"

// Balance, Statement and Total are the queries of an account, Transfer that of a ledger.
func Balance(ledger, account string) string   { return first(ledger) + camel(account) + "Balance" }
func Statement(ledger, account string) string { return first(ledger) + camel(account) + "Statement" }
func Total(ledger, account, total string) string {
	return first(ledger) + camel(account) + camel(total) + "Total"
}
func Transfer(ledger string) string { return first(ledger) + "Transfer" }

// Command is the mutation of a command.
func Command(name string) string { return first(name) }

// Field is a field of a command by its name in the schema.
func Field(snake string) string { return first(camel(snake)) }

// Types are the types that the gateway answers in, the same ones for every ledger.
var Types = []string{"LedgerAccount", "LedgerAmount", "LedgerBalance", "LedgerInteger", "LedgerStatementEntry", "LedgerTotal", "LedgerTransfer", "LedgerTransferStep"}

func first(s string) string {
	if s == "" {
		return s
	}
	return strings.ToLower(s[:1]) + s[1:]
}

func camel(snake string) string {
	var b strings.Builder
	for _, part := range strings.Split(snake, "_") {
		if part != "" {
			b.WriteString(strings.ToUpper(part[:1]) + part[1:])
		}
	}
	return b.String()
}
