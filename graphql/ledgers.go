package graphql

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/ledgername"
)

// A ledger is served by loom.LedgerGateway, which asks this gateway's Auth and Policy who may
// (decideLedger). What is here is its shape in GraphQL, and so in MCP, which runs the same
// operations.
//
// The types are the same for every ledger. The queries are not: each account has its own, so that a
// Policy and the MCP catalogue tell them apart as they do entities.

var amountDigits = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)

var (
	// scalarAmount takes nothing but a string. A JSON number may have lost digits on its way
	// here, and nobody could tell.
	scalarAmount = gql.NewScalar(gql.ScalarConfig{
		Name:        "LedgerAmount",
		Description: `An amount of a ledger in the smallest part of its unit, as a string of digits ("1050"): a JSON number may be rounded on its way. A balance may have a minus before it.`,
		Serialize: func(v any) any {
			if n, ok := v.(int64); ok {
				return strconv.FormatInt(n, 10)
			}
			return nil
		},
		ParseValue: func(v any) any {
			if s, ok := v.(string); ok && amountDigits.MatchString(s) {
				return s
			}
			return nil
		},
		ParseLiteral: func(v ast.Value) any {
			if s, ok := v.(*ast.StringValue); ok && amountDigits.MatchString(s.Value) {
				return s.Value
			}
			return nil
		},
	})
	// scalarInteger is an int field of a transfer. Long would take 10.9 for 10.
	scalarInteger = gql.NewScalar(gql.ScalarConfig{
		Name:        "LedgerInteger",
		Description: "A whole number of 64 bits. One past 9007199254740991 is sent as a string of digits, since a JSON number may be rounded on its way.",
		Serialize:   func(v any) any { return v },
		ParseValue: func(v any) any {
			switch n := v.(type) {
			case float64:
				if n == math.Trunc(n) && math.Abs(n) <= 1<<53-1 {
					return int64(n)
				}
			case int:
				return int64(n)
			case int64:
				return n
			case string:
				if i, err := strconv.ParseInt(n, 10, 64); err == nil {
					return i
				}
			}
			return nil
		},
		ParseLiteral: func(v ast.Value) any {
			text := ""
			switch v := v.(type) {
			case *ast.IntValue:
				text = v.Value
			case *ast.StringValue:
				text = v.Value
			}
			if i, err := strconv.ParseInt(text, 10, 64); err == nil {
				return i
			}
			return nil
		},
	})
)

func ledgerField[T any](t gql.Output, desc string, get func(T) any) *gql.Field {
	return &gql.Field{Type: t, Description: desc, Resolve: func(p gql.ResolveParams) (any, error) {
		src, ok := p.Source.(T)
		if !ok {
			return nil, fmt.Errorf("graphql: %s of a ledger is a %T", p.Info.FieldName, p.Source)
		}
		return get(src), nil
	}}
}

func idOrNull(id uuid.UUID) any {
	if id == uuid.Nil {
		return nil
	}
	return id.String()
}

var (
	amountOut = gql.NewNonNull(scalarAmount)
	stringOut = gql.NewNonNull(gql.String)
	uuidOut   = gql.NewNonNull(scalarUUID)
	timeOut   = gql.NewNonNull(scalarTime)
)

// ledgerTypes are the types that each ledger is answered in. A gateway makes its own: building a
// schema writes to its objects, so two gateways that shared them could not be built side by side.
type ledgerTypes struct{ account, balance, entry, total, step, transfer *gql.Object }

func newLedgerTypes() *ledgerTypes {
	t := &ledgerTypes{}
	t.account = gql.NewObject(gql.ObjectConfig{Name: "LedgerAccount", Description: "One account of a ledger.", Fields: gql.Fields{
		"ledger": ledgerField(stringOut, "", func(a loom.LedgerAccount) any { return a.Ledger }),
		"name":   ledgerField(stringOut, "", func(a loom.LedgerAccount) any { return a.Name }),
		"id":     ledgerField(scalarUUID, "Null for an account of which a namespace has one.", func(a loom.LedgerAccount) any { return idOrNull(a.ID) }),
	}})
	t.balance = gql.NewObject(gql.ObjectConfig{Name: "LedgerBalance", Description: "What an account has now in one unit. An account that no transfer has named yet has nothing.", Fields: gql.Fields{
		"account":    ledgerField(gql.NewNonNull(t.account), "", func(b *loom.AccountBalance) any { return b.Account }),
		"unit":       ledgerField(stringOut, "", func(b *loom.AccountBalance) any { return b.Unit }),
		"available":  ledgerField(amountOut, "What may be spent. What is on its way out has left it.", func(b *loom.AccountBalance) any { return b.Available }),
		"balance":    ledgerField(amountOut, "Available, and what is on its way in.", func(b *loom.AccountBalance) any { return b.Balance }),
		"pendingIn":  ledgerField(amountOut, "What is on its way in.", func(b *loom.AccountBalance) any { return b.PendingIn }),
		"pendingOut": ledgerField(amountOut, "What is on its way out.", func(b *loom.AccountBalance) any { return b.PendingOut }),
	}})
	t.entry = gql.NewObject(gql.ObjectConfig{Name: "LedgerStatementEntry", Description: "A step of a transfer, and what it changed of the account.", Fields: gql.Fields{
		"globalSeq":  ledgerField(gql.NewNonNull(scalarLong), "Its position in the log: pass that of the last entry as `after` to read the next page.", func(e loom.StatementEntry) any { return e.GlobalSeq }),
		"transferId": ledgerField(uuidOut, "", func(e loom.StatementEntry) any { return e.TransferID.String() }),
		"version":    ledgerField(gql.NewNonNull(gql.Int), "Which step of the transfer it is, from 1.", func(e loom.StatementEntry) any { return e.Version }),
		"step":       ledgerField(stringOut, "What the transfer did: pending, settled, failed or returned.", func(e loom.StatementEntry) any { return string(e.Step) }),
		"unit":       ledgerField(stringOut, "", func(e loom.StatementEntry) any { return e.Unit }),
		"available":  ledgerField(amountOut, "What the step added to what may be spent.", func(e loom.StatementEntry) any { return e.Change.Available }),
		"balance":    ledgerField(amountOut, "What the step added to the balance.", func(e loom.StatementEntry) any { return e.Change.Balance }),
		"pendingIn":  ledgerField(amountOut, "What the step added to what is on its way in.", func(e loom.StatementEntry) any { return e.Change.PendingIn }),
		"pendingOut": ledgerField(amountOut, "What the step added to what is on its way out.", func(e loom.StatementEntry) any { return e.Change.PendingOut }),
		"at":         ledgerField(timeOut, "When it happened, as it was reported.", func(e loom.StatementEntry) any { return e.At }),
		"countsFrom": ledgerField(timeOut, "The date from which it counts.", func(e loom.StatementEntry) any { return e.CountsFrom }),
		"recordedAt": ledgerField(timeOut, "", func(e loom.StatementEntry) any { return e.RecordedAt }),
	}})
	t.total = gql.NewObject(gql.ObjectConfig{Name: "LedgerTotal", Description: "What came into an account in one calendar year.", Fields: gql.Fields{
		"account":  ledgerField(gql.NewNonNull(t.account), "", func(t *loom.AccountTotal) any { return t.Account }),
		"unit":     ledgerField(stringOut, "", func(t *loom.AccountTotal) any { return t.Unit }),
		"counted":  ledgerField(amountOut, "What came in in that year.", func(t *loom.AccountTotal) any { return t.Counted }),
		"takenOff": ledgerField(amountOut, "What of it failed or came back since, in whatever year that was.", func(t *loom.AccountTotal) any { return t.TakenOff }),
		"net":      ledgerField(amountOut, "The difference of the two.", func(t *loom.AccountTotal) any { return t.Net }),
	}})
	t.step = gql.NewObject(gql.ObjectConfig{Name: "LedgerTransferStep", Description: "A step of a transfer.", Fields: gql.Fields{
		"globalSeq":  ledgerField(gql.NewNonNull(scalarLong), "Its position in the log.", func(s loom.TransferStep) any { return s.GlobalSeq }),
		"step":       ledgerField(stringOut, "pending, settled, failed or returned.", func(s loom.TransferStep) any { return string(s.Step) }),
		"amount":     ledgerField(amountOut, "What this step moved.", func(s loom.TransferStep) any { return s.Amount }),
		"reason":     ledgerField(gql.String, "Why it failed or came back.", func(s loom.TransferStep) any { return s.Reason }),
		"returnId":   ledgerField(scalarUUID, "Which return it is.", func(s loom.TransferStep) any { return idOrNull(s.ReturnID) }),
		"at":         ledgerField(timeOut, "When it happened, as it was reported.", func(s loom.TransferStep) any { return s.At }),
		"countsFrom": ledgerField(timeOut, "The date from which it counts.", func(s loom.TransferStep) any { return s.CountsFrom }),
		"recordedAt": ledgerField(timeOut, "", func(s loom.TransferStep) any { return s.RecordedAt }),
	}})
	t.transfer = gql.NewObject(gql.ObjectConfig{Name: "LedgerTransfer", Description: "A transfer with all that has happened to it.", Fields: gql.Fields{
		"id":        ledgerField(uuidOut, "", func(t *loom.OutsideTransfer) any { return t.ID.String() }),
		"ledger":    ledgerField(stringOut, "", func(t *loom.OutsideTransfer) any { return t.Ledger }),
		"namespace": ledgerField(gql.NewNonNull(scalarNamespace), "", func(t *loom.OutsideTransfer) any { return t.Namespace }),
		"name":      ledgerField(stringOut, "The transfer as the schema calls it.", func(t *loom.OutsideTransfer) any { return t.Name }),
		"from":      ledgerField(gql.NewNonNull(t.account), "", func(t *loom.OutsideTransfer) any { return t.From }),
		"to":        ledgerField(gql.NewNonNull(t.account), "", func(t *loom.OutsideTransfer) any { return t.To }),
		"amount":    ledgerField(amountOut, "", func(t *loom.OutsideTransfer) any { return t.Amount }),
		"unit":      ledgerField(stringOut, "", func(t *loom.OutsideTransfer) any { return t.Unit }),
		"state":     ledgerField(stringOut, "How far it has come: pending, settled, failed or returned.", func(t *loom.OutsideTransfer) any { return string(t.State) }),
		"returned":  ledgerField(amountOut, "What came back so far.", func(t *loom.OutsideTransfer) any { return t.Returned }),
		"left":      ledgerField(amountOut, "What may still come back.", func(t *loom.OutsideTransfer) any { return t.Left }),
		"replaces":  ledgerField(scalarUUID, "The transfer that it was posted in place of, if the caller may read both accounts of that one too.", func(t *loom.OutsideTransfer) any { return idOrNull(t.Replaces) }),
		"fields":    ledgerField(gql.NewNonNull(scalarMap), "What else the schema declares of the transfer, by its names there. What was not set is left out.", func(t *loom.OutsideTransfer) any { return t.Fields }),
		"steps":     ledgerField(gql.NewNonNull(gql.NewList(gql.NewNonNull(t.step))), "In the order in which they were recorded.", func(t *loom.OutsideTransfer) any { return t.Steps }),
	}})
	return t
}

// ledgers adds the queries of each ledger, and the mutations of the commands that its schema opens.
func (b *builder) ledgers(cli *loom.Client) error {
	if len(cli.Registry().Ledgers) > 0 && b.ledgerOut == nil {
		b.ledgerOut = newLedgerTypes()
	}
	for _, l := range cli.Registry().Ledgers {
		if err := b.ledger(cli, l); err != nil {
			return err
		}
	}
	return nil
}

func (b *builder) ledger(cli *loom.Client, l *loom.LedgerDef) error {
	// a null for no transfer, without a pointer to nothing in it
	name := ledgername.Transfer(l.Name)
	b.gated("query", gate{}, true, name)
	if err := b.addQuery(name, &gql.Field{
		Type:        b.ledgerOut.transfer,
		Description: "One transfer of ledger " + l.Name + " by id, with its steps. Null if there is none whose two accounts the caller may read.",
		Args:        nsIDArgs(),
		Resolve: func(p gql.ResolveParams) (any, error) {
			id, err := uuid.Parse(fmt.Sprint(p.Args["id"]))
			if err != nil {
				return nil, fmt.Errorf("bad id %q", p.Args["id"])
			}
			t, err := cli.LedgerGateway(selectedFields(p)...).Transfer(p.Context, l.Name, fmt.Sprint(p.Args["namespace"]), id)
			if err != nil || t == nil {
				return nil, err
			}
			return t, nil
		},
	}); err != nil {
		return err
	}
	for i := range l.Accounts {
		a := &l.Accounts[i]
		read := func(name string, out gql.Output, desc string, unit gql.Input, more gql.FieldConfigArgument, resolve func(p gql.ResolveParams, g loom.LedgerGateway, ns string, account loom.LedgerAccount, unit string) (any, error)) error {
			args := gql.FieldConfigArgument{"namespace": {Type: gql.NewNonNull(scalarNamespace)}, "unit": {Type: unit}}
			if a.HasID {
				args["id"] = &gql.ArgumentConfig{Type: gql.NewNonNull(scalarUUID)}
			}
			for name, arg := range more {
				args[name] = arg
			}
			b.gated("query", gate{roles: a.ReadRoles, rules: a.ReadAllow}, true, name)
			return b.addQuery(name, &gql.Field{Type: out, Description: strings.TrimSpace(desc + " " + a.Doc), Args: args, Resolve: func(p gql.ResolveParams) (any, error) {
				account := loom.LedgerAccount{Ledger: l.Name, Name: a.Name}
				if a.HasID {
					var err error
					if account.ID, err = uuid.Parse(fmt.Sprint(p.Args["id"])); err != nil {
						return nil, fmt.Errorf("bad id %q", p.Args["id"])
					}
				}
				unit, _ := p.Args["unit"].(string)
				return resolve(p, cli.LedgerGateway(selectedFields(p)...), fmt.Sprint(p.Args["namespace"]), account, unit)
			}})
		}
		unit := gql.Input(gql.String)
		if l.UnitPerTransfer {
			unit = gql.NewNonNull(gql.String)
		}
		of := "account " + a.Name + " of ledger " + l.Name
		if err := read(ledgername.Balance(l.Name, a.Name), gql.NewNonNull(b.ledgerOut.balance), "What "+of+" has now.", unit, nil,
			func(p gql.ResolveParams, g loom.LedgerGateway, ns string, account loom.LedgerAccount, unit string) (any, error) {
				return g.Balance(p.Context, ns, account, unit)
			}); err != nil {
			return err
		}
		if err := read(ledgername.Statement(l.Name, a.Name), gql.NewNonNull(gql.NewList(gql.NewNonNull(b.ledgerOut.entry))),
			"The steps of "+of+", in the order in which they were recorded.", gql.String,
			gql.FieldConfigArgument{
				"after": {Type: scalarLong, Description: "The globalSeq of the last entry of the page before."},
				"limit": {Type: gql.Int, Description: "From 1 to 1000, 100 unless given."},
			},
			func(p gql.ResolveParams, g loom.LedgerGateway, ns string, account loom.LedgerAccount, unit string) (any, error) {
				query := loom.StatementQuery{Namespace: ns, Account: account, Unit: unit, After: asInt64(p.Args["after"]), Limit: 100}
				if limit, ok := p.Args["limit"].(int); ok {
					query.Limit = limit
				}
				return g.Statement(p.Context, query)
			}); err != nil {
			return err
		}
		for _, d := range l.Totals {
			if d.On != a.Name {
				continue
			}
			desc := strings.TrimSpace(fmt.Sprintf("Total %s of %s in one calendar year in %s. %s", d.Name, of, d.Zone, d.Doc))
			if err := read(ledgername.Total(l.Name, a.Name, d.Name), gql.NewNonNull(b.ledgerOut.total), desc, unit,
				gql.FieldConfigArgument{"year": {Type: gql.NewNonNull(gql.Int)}},
				func(p gql.ResolveParams, g loom.LedgerGateway, ns string, account loom.LedgerAccount, unit string) (any, error) {
					year, _ := p.Args["year"].(int)
					return g.Total(p.Context, loom.TotalQuery{Namespace: ns, Account: account, Total: d.Name, Unit: unit, Year: year})
				}); err != nil {
				return err
			}
		}
	}
	for i := range l.Transfers {
		t := &l.Transfers[i]
		required := append([]string{"transfer_id", "amount"}, t.Required...)
		for _, a := range l.Accounts {
			if a.HasID {
				required = append(required, a.Name, "from_"+a.Name, "to_"+a.Name) // whichever it has
			}
		}
		if l.UnitPerTransfer {
			required = append(required, "unit")
		}
		if err := b.ledgerMutation(cli, t.Command, t.New, gate{roles: t.Roles, rules: t.Allow}, required); err != nil {
			return err
		}
	}
	for _, step := range []struct {
		loom.LedgerStepDef
		doc string
	}{
		{l.Settle, "A pending transfer of ledger " + l.Name + " arrived."},
		{l.Fail, "A pending transfer of ledger " + l.Name + " failed."},
		{l.Return, "A settled transfer of ledger " + l.Name + " came back, or a part of it."},
	} {
		b.docs[step.Command] = step.doc
		if err := b.ledgerMutation(cli, step.Command, step.New, gate{roles: step.Roles, rules: step.Allow}, []string{"transfer_id", "return_id", "amount", "reason"}); err != nil {
			return err
		}
	}
	return nil
}

// ledgerMutation adds the mutation of a command, if the schema opens it.
func (b *builder) ledgerMutation(cli *loom.Client, name string, newCmd func() loom.Command, g gate, required []string) error {
	if len(g.roles)+len(g.rules) == 0 {
		return nil
	}
	field := ledgername.Command(name)
	if _, dup := b.muts[field]; dup {
		return fmt.Errorf("graphql: mutation %q defined by two services — rename one side", field)
	}
	fields, err := structFields(reflect.TypeOf(newCmd()))
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	cfg, convs := gql.InputObjectConfigFieldMap{}, map[string]fieldConv{}
	for _, f := range fields {
		in, conv, err := b.ledgerInput(f)
		if err != nil {
			return fmt.Errorf("%s.%s: %w", name, f.snake, err)
		}
		if _, isEnum := in.(*gql.Enum); slices.Contains(required, f.snake) && !isEnum || f.snake == "namespace" {
			in = gql.NewNonNull(in)
		}
		cfg[f.camel] = &gql.InputObjectFieldConfig{Type: in, Description: b.docs[name+"."+f.snake]}
		convs[f.camel] = fieldConv{snake: f.snake, conv: conv}
	}
	input := gql.NewInputObject(gql.InputObjectConfig{Name: name + "Input", Fields: cfg, Description: b.docs[name]})
	b.gated("mutation", g, true, field)
	b.muts[field] = &gql.Field{
		Description: b.docs[name], Type: gql.NewNonNull(dispatchResult),
		Args: gql.FieldConfigArgument{"input": {Type: gql.NewNonNull(input)}},
		Resolve: func(p gql.ResolveParams) (any, error) {
			body := structConv(convs)(p.Args["input"])
			if replaced(body) {
				return nil, fmt.Errorf("the text has the sign U+FFFD, which is also what is read for a byte that is not UTF-8. A transfer is never changed, so it is not taken")
			}
			raw, err := json.Marshal(body)
			if err != nil {
				return nil, err
			}
			ctx, replayed := keyed(p.Context)
			if err := cli.LedgerGateway(selectedFields(p)...).Dispatch(ctx, name, raw); err != nil {
				return nil, err
			}
			return dispatched(replayed), nil
		},
	}
	return nil
}

// ledgerInput is inputType, with whole numbers that are taken as they are or not at all.
func (b *builder) ledgerInput(f fieldInfo) (gql.Input, converter, error) {
	switch t := f.t; {
	case f.snake == "namespace":
		return scalarNamespace, identity, nil
	case f.snake == "amount":
		return scalarAmount, identity, nil
	case t.Kind() == reflect.Array: // the reference to an account
		return scalarUUID, identity, nil
	case t.Kind() == reflect.Int64:
		return scalarInteger, identity, nil
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Int64:
		return gql.NewList(gql.NewNonNull(scalarInteger)), identity, nil
	default:
		return b.inputType(t)
	}
}

// replaced reports whether a text in v has U+FFFD. The JSON of the request was read by then, and with
// it goes what tells a wrong byte from this sign. REST reads the bytes, and takes it.
func replaced(v any) bool {
	switch v := v.(type) {
	case string:
		return strings.ContainsRune(v, '\ufffd')
	case []any:
		return slices.ContainsFunc(v, replaced)
	case map[string]any:
		for _, item := range v {
			if replaced(item) {
				return true
			}
		}
	}
	return false
}

// ledgerErrors has every root field answer the refusal of a ledger as its caller may have it,
// whatever the field is: a policy may post a transfer for any command, and a hand-written Field
// may dispatch one.
func (b *builder) ledgerErrors() {
	if !slices.ContainsFunc(b.services, func(c *loom.Client) bool { return len(c.Registry().Ledgers) > 0 }) {
		return
	}
	for _, fields := range []gql.Fields{b.queries, b.muts} {
		for _, f := range fields {
			resolve := f.Resolve
			f.Resolve = func(p gql.ResolveParams) (any, error) {
				out, err := resolve(p)
				return out, loom.LedgerOutside(p.Context, err)
			}
		}
	}
}
