package gen

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/go-apis/loom/internal/ledgername"
	"github.com/go-apis/loom/schema"
)

// What the gateway and the HTTP API have of a ledger (graphql/ledgers.go, api_ledger.go).

const gqlLedgerTypes = `"""an amount in the smallest part of its unit, as a string of digits: a JSON number may be rounded on its way"""
scalar LedgerAmount

"""a whole number of 64 bits; one past 9007199254740991 is sent as a string of digits"""
scalar LedgerInteger

type LedgerAccount {
  ledger: String!
  name: String!
  id: UUID
}

type LedgerBalance {
  account: LedgerAccount!
  unit: String!
  available: LedgerAmount!
  balance: LedgerAmount!
  pendingIn: LedgerAmount!
  pendingOut: LedgerAmount!
}

type LedgerStatementEntry {
  globalSeq: Long!
  transferId: UUID!
  version: Int!
  step: String!
  unit: String!
  available: LedgerAmount!
  balance: LedgerAmount!
  pendingIn: LedgerAmount!
  pendingOut: LedgerAmount!
  at: Time!
  countsFrom: Time!
  recordedAt: Time!
}

type LedgerTotal {
  account: LedgerAccount!
  unit: String!
  counted: LedgerAmount!
  takenOff: LedgerAmount!
  net: LedgerAmount!
}

type LedgerTransferStep {
  globalSeq: Long!
  step: String!
  amount: LedgerAmount!
  reason: String
  returnId: UUID
  at: Time!
  countsFrom: Time!
  recordedAt: Time!
}

type LedgerTransfer {
  id: UUID!
  ledger: String!
  namespace: Namespace!
  name: String!
  from: LedgerAccount!
  to: LedgerAccount!
  amount: LedgerAmount!
  unit: String!
  state: String!
  returned: LedgerAmount!
  left: LedgerAmount!
  replaces: UUID
  fields: Map!
  steps: [LedgerTransferStep!]!
}

`

// gqlLedgers writes the types of the ledgers, and answers their queries and the mutations that
// the schema opens.
func gqlLedgers(b *strings.Builder, s *schema.Schema, enums map[string]bool) (queries, mutations []string) {
	if len(s.Ledgers) == 0 {
		return nil, nil
	}
	b.WriteString(gqlLedgerTypes)
	for _, l := range s.Ledgers {
		unit := "String"
		if l.Unit.PerTransfer() {
			unit = "String!"
		}
		for _, a := range l.Accounts {
			id, gate := "", rolesDirective(a.ReadRoles)
			if a.ID != "" {
				id = ", id: UUID!"
			}
			queries = append(queries,
				fmt.Sprintf("  %s(namespace: Namespace!%s, unit: %s): LedgerBalance!%s", ledgername.Balance(l.Name, a.Name), id, unit, gate),
				fmt.Sprintf("  %s(namespace: Namespace!%s, unit: String, after: Long, limit: Int): [LedgerStatementEntry!]!%s", ledgername.Statement(l.Name, a.Name), id, gate))
			for _, t := range l.Totals {
				if t.On == a.Name {
					queries = append(queries, fmt.Sprintf("  %s(namespace: Namespace!%s, unit: %s, year: Int!): LedgerTotal!%s", ledgername.Total(l.Name, a.Name, t.Name), id, unit, gate))
				}
			}
		}
		queries = append(queries, fmt.Sprintf("  %s(namespace: Namespace!, id: UUID!): LedgerTransfer", ledgername.Transfer(l.Name)))
		for _, c := range l.OpenCommands() {
			fmt.Fprintf(b, "input %sInput {\n  namespace: Namespace!\n", c.Name)
			for _, field := range sortedFieldNames(c.Payload) {
				t := gqlFieldType(c.Payload.Properties[field], c.Payload, field, "Input", enums)
				if field == "amount" {
					t = strings.Replace(t, "Long", "LedgerAmount", 1)
				}
				if core := c.Payload.Properties[field]; core.Ref != "" && enums[core.Ref] {
					t = strings.TrimSuffix(t, "!") // Validate asks for it, as in any other command
				}
				fmt.Fprintf(b, "  %s: %s\n", gqlFieldName(field), strings.Replace(t, "Long", "LedgerInteger", 1))
			}
			b.WriteString("}\n\n")
			mutations = append(mutations, fmt.Sprintf("  %s(input: %sInput!): DispatchResult!%s", lowerFirst(c.Name), c.Name, roleDirective(c)))
		}
	}
	return queries, mutations
}

func oaAmount(pattern string) map[string]any {
	return map[string]any{"type": "string", "pattern": pattern, "description": "in the smallest part of the unit, as a string of digits: a JSON number may be rounded on its way"}
}

// oaLedgers adds the ledgers to the components and paths of the document.
func oaLedgers(s *schema.Schema, components, paths map[string]any) {
	if len(s.Ledgers) == 0 {
		return
	}
	text := map[string]any{"type": "string"}
	id := map[string]any{"type": "string", "format": "uuid"}
	at := map[string]any{"type": "string", "format": "date-time"}
	seq := map[string]any{"type": "integer", "format": "int64"}
	signed := oaAmount("^-?[0-9]+$")
	scale := map[string]any{"type": "string", "description": "how many decimals the amounts have, or \"smallest parts\" if the store does not say"}
	object := func(props map[string]any, optional ...string) map[string]any {
		required := slices.DeleteFunc(slices.Sorted(maps.Keys(props)), func(name string) bool { return slices.Contains(optional, name) })
		return map[string]any{"type": "object", "properties": props, "required": required}
	}
	list := func(of string) map[string]any {
		return object(map[string]any{"items": map[string]any{"type": "array", "items": ref(of)}})
	}
	counters := map[string]any{"available": signed, "balance": signed, "pending_in": signed, "pending_out": signed}
	dates := map[string]any{"at": at, "counts_from": at, "recorded_at": at}
	with := func(parts ...map[string]any) map[string]any {
		out := map[string]any{}
		for _, part := range parts {
			maps.Copy(out, part)
		}
		return out
	}
	components["LedgerAccount"] = object(map[string]any{"ledger": text, "name": text, "id": id}, "id")
	components["LedgerBalance"] = object(with(counters, map[string]any{"namespace": text, "account": ref("LedgerAccount"), "unit": text, "scale": scale}))
	components["LedgerStatementEntry"] = object(with(dates, map[string]any{
		"global_seq": seq, "transfer_id": id, "version": map[string]any{"type": "integer"}, "step": text, "unit": text, "change": object(counters),
	}))
	components["LedgerTotal"] = object(map[string]any{"account": ref("LedgerAccount"), "unit": text, "counted": signed, "taken_off": signed, "net": signed})
	components["LedgerTransferStep"] = object(with(dates, map[string]any{
		"global_seq": seq, "step": text, "amount": signed, "reason": text, "return_id": id,
	}), "reason", "return_id")
	components["LedgerTransfer"] = object(map[string]any{
		"ledger": text, "namespace": text, "id": id, "name": text, "from": ref("LedgerAccount"), "to": ref("LedgerAccount"), "amount": signed, "unit": text,
		"state": text, "returned": signed, "left": signed, "replaces": id, "fields": map[string]any{"type": "object"},
		"steps": map[string]any{"type": "array", "items": ref("LedgerTransferStep")},
	}, "replaces", "fields")
	components["LedgerPendingTransfer"] = object(map[string]any{
		"global_seq": seq, "ledger": text, "namespace": text, "id": id, "name": text, "from": ref("LedgerAccount"), "to": ref("LedgerAccount"),
		"amount": signed, "unit": text, "scale": scale, "at": at, "recorded_at": at,
	})
	components["LedgerOverdrawnAccount"] = object(map[string]any{
		"namespace": text, "account": ref("LedgerAccount"), "unit": text, "scale": scale, "available": signed, "balance": signed, "min": signed,
	})
	components["LedgerRefusal"] = object(map[string]any{
		"error": text, "details": map[string]any{"type": "object", "additionalProperties": text},
		"code": map[string]any{"type": "string", "enum": []string{
			"ACCOUNT_HELD", "INSUFFICIENT", "LEDGER_RANGE", "TOTAL_NOT_FILLED", "TRANSFER_MISMATCH", "TRANSFER_NOT_FOUND", "TRANSFER_REFUSED", "TRANSFER_REPLACED", "TRANSFER_STATE",
		}},
	})
	query := func(name string, required bool, of map[string]any) any {
		return map[string]any{"name": name, "in": "query", "required": required, "schema": of}
	}
	get := func(op string, params []any, answer map[string]any, more map[string]any) map[string]any {
		responses := map[string]any{
			"200": responseOf("the answer", answer), "400": responseOf("bad request", ref("Error")),
			"403": responseOf("not for this caller", ref("Error")),
		}
		maps.Copy(responses, more)
		return map[string]any{"get": map[string]any{"operationId": op, "parameters": params, "responses": responses}}
	}
	whole := map[string]any{"type": "integer"}
	afterAccount := []any{
		query("limit", false, whole), query("after_namespace", false, text), query("after_ledger", false, text),
		query("after_account", false, text), query("after_id", false, id), query("after_unit", false, text),
	}
	paths["/ledgers/balances"] = get("listLedgerBalances", afterAccount, list("LedgerBalance"), nil)
	paths["/ledgers/overdrawn"] = get("listLedgerOverdrawn", afterAccount, list("LedgerOverdrawnAccount"), nil)
	paths["/ledgers/pending"] = get("listLedgerPending", []any{query("older_than", false, text), query("after", false, seq), query("limit", false, whole)}, list("LedgerPendingTransfer"), nil)
	for _, l := range s.Ledgers {
		for _, a := range l.Accounts {
			base := []any{query("namespace", true, text)}
			if a.ID != "" {
				base = append(base, query("id", true, id))
			}
			with := func(more ...any) []any { return append(slices.Clone(base), more...) }
			at := "/ledgers/" + l.Name + "/accounts/" + a.Name + "/"
			unit := query("unit", l.Unit.PerTransfer(), text)
			paths[at+"balance"] = get(ledgername.Balance(l.Name, a.Name), with(unit), ref("LedgerBalance"), nil)
			paths[at+"statement"] = get(ledgername.Statement(l.Name, a.Name), with(query("unit", false, text), query("after", false, seq), query("limit", false, whole)), list("LedgerStatementEntry"), nil)
			for _, t := range l.Totals {
				if t.On == a.Name {
					paths[at+"totals/"+t.Name] = get(ledgername.Total(l.Name, a.Name, t.Name), with(unit, query("year", true, whole)), ref("LedgerTotal"),
						map[string]any{"409": responseOf("not filled yet", ref("LedgerRefusal"))})
				}
			}
		}
		paths["/ledgers/"+l.Name+"/transfers/{id}"] = get(ledgername.Transfer(l.Name), idParams(), ref("LedgerTransfer"),
			map[string]any{"404": responseOf("there is none that this caller may read", ref("Error"))})
		for _, c := range l.OpenCommands() {
			props := map[string]any{"namespace": text}
			for name, p := range c.Payload.Properties {
				props[name] = oaSchema(p)
			}
			if props["amount"] != nil {
				props["amount"] = oaAmount("^[1-9][0-9]*$")
			}
			required := append([]string{"namespace"}, c.Payload.Required...)
			slices.Sort(required)
			components[c.Name+"Command"] = map[string]any{"type": "object", "properties": props, "required": required, "additionalProperties": false}
			paths["/commands/"+c.Name] = map[string]any{"post": map[string]any{
				"operationId": "dispatch" + c.Name,
				"requestBody": map[string]any{"required": true, "content": jsonContent(ref(c.Name + "Command"))},
				"responses": map[string]any{
					"202": responseOf("accepted", ref("DispatchResult")),
					"400": responseOf("bad request", ref("Error")),
					"403": responseOf("not for this caller", ref("Error")),
					"404": responseOf("no such transfer that this caller may read", ref("LedgerRefusal")),
					"409": responseOf("the transfer is not in a state for it, or is another one", ref("LedgerRefusal")),
					"422": responseOf("refused by the ledger", ref("LedgerRefusal")),
				},
			}}
		}
	}
}
