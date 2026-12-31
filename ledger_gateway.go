package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/ledgername"
)

// What somebody outside may do with the ledgers of a service. REST, GraphQL and MCP all come
// here, so that one place asks who may do it, and no surface can forget to.
//
// Who may is asked before the store is read, and an answer that would differ by what an
// account has, or by whether there is a transfer, is given only to who may read it.

// LedgerAsk is what a caller wants to do with a ledger.
type LedgerAsk struct {
	// Kind is query or mutation, and Field its name in GraphQL, on every surface.
	Kind, Field string
	// Namespace is one namespace, or "*" for all of them (LedgerGateway.ReadsEvery).
	Namespace string
	// Args are the arguments by their names in GraphQL. An amount is a string of digits.
	Args map[string]any
	// Fields are what a GraphQL query selects.
	Fields []string
	// Roles (@role) and Rules (@allow) are what the schema declares.
	Roles []string
	Rules []Rule
	// Target is what the Own pairs of the rules compare: the id of the account, or for a
	// command the accounts that it names.
	Target map[string]any
}

// LedgerGate says whether the caller of a context may do it. Nil is yes.
type LedgerGate func(ctx context.Context, ask LedgerAsk) error

type ledgerGateKey struct{}

// WithLedgerGate has the gate asked for whatever this context does through a
// LedgerGateway. The gateway of package graphql puts its Auth and Policy there
// (graphql.WithAccess, graphql.Protect). Without a gate everybody may, as on an open mount.
func WithLedgerGate(ctx context.Context, gate LedgerGate) context.Context {
	return context.WithValue(ctx, ledgerGateKey{}, gate)
}

func ledgerGate(ctx context.Context) LedgerGate {
	gate, _ := ctx.Value(ledgerGateKey{}).(LedgerGate)
	return gate
}

func (ask LedgerAsk) allowed(ctx context.Context) error {
	gate := ledgerGate(ctx)
	if gate == nil {
		return nil
	}
	if err := gate(ctx, ask); err != nil {
		return &ledgerDeniedError{err}
	}
	return nil
}

// LedgerGateway serves the ledgers of a service to callers from outside, each as the gate of
// its context allows.
type LedgerGateway struct {
	c      *Client
	fields []string
}

// LedgerGateway — see the type. fields are what a GraphQL query selects, for its Policy.
func (c *Client) LedgerGateway(fields ...string) LedgerGateway {
	return LedgerGateway{c: c, fields: fields}
}

// ledgerDeniedError is the refusal of a gate.
type ledgerDeniedError struct{ err error }

func (e *ledgerDeniedError) Error() string { return e.err.Error() }
func (e *ledgerDeniedError) Unwrap() error { return e.err }

// ledgerAskError is a command or a query that nothing could make right: what is wrong is in what was
// asked, and not in what the ledger has.
type ledgerAskError struct{ err error }

func (e *ledgerAskError) Error() string { return e.err.Error() }
func (e *ledgerAskError) Unwrap() error { return e.err }

// ErrCommandNotOpen is the answer to a command of a ledger that the schema does not open
// (@role, @allow), the same one as to a command that there is not.
var ErrCommandNotOpen = errors.New("unknown command")

func (r *Registry) ledger(name string) *LedgerDef {
	for _, l := range r.Ledgers {
		if l.Name == name {
			return l
		}
	}
	return nil
}

func (l *LedgerDef) account(name string) *LedgerAccountDef {
	for i := range l.Accounts {
		if l.Accounts[i].Name == name {
			return &l.Accounts[i]
		}
	}
	return nil
}

// reads asks whether the caller may read the account, under the name that the read has. An
// account that this build does not declare has nobody who may.
func (g LedgerGateway) reads(ctx context.Context, field, namespace string, a LedgerAccount, args map[string]any) error {
	l := g.c.reg.ledger(a.Ledger)
	if l == nil {
		return &ledgerAskError{fmt.Errorf("there is no ledger %q", a.Ledger)}
	}
	d := l.account(a.Name)
	if d == nil {
		return &ledgerAskError{fmt.Errorf("ledger %s has no account %q", l.Name, a.Name)}
	}
	ask := LedgerAsk{Kind: "query", Field: field, Namespace: namespace, Args: map[string]any{"namespace": namespace}, Fields: g.fields, Roles: d.ReadRoles, Rules: d.ReadAllow}
	if d.HasID {
		ask.Args["id"] = a.ID.String()
		if a.ID != uuid.Nil {
			ask.Target = map[string]any{"id": a.ID.String()}
		}
	}
	maps.Copy(ask.Args, args)
	return ask.allowed(ctx)
}

// asked is what a read checks before it asks the store: that the caller may, and that it is
// about one account in one namespace.
func (g LedgerGateway) asked(ctx context.Context, field, namespace string, ref AccountRef, args map[string]any) (LedgerAccount, error) {
	if ref == nil {
		return LedgerAccount{}, &ledgerAskError{errors.New("the account is missing")}
	}
	if namespace == "" || namespace == "*" {
		return LedgerAccount{}, &ledgerAskError{errors.New("namespace is required, and names one")}
	}
	a := ref.LoomAccount()
	return a, g.reads(ctx, field, namespace, a, args)
}

// Balance is Client.Balance for a caller from outside, with the unit of a ledger that has one.
func (g LedgerGateway) Balance(ctx context.Context, namespace string, account AccountRef, unit string) (*AccountBalance, error) {
	args := map[string]any{"unit": unit}
	field := ""
	if account != nil {
		field = ledgername.Balance(account.LoomAccount().Ledger, account.LoomAccount().Name)
	}
	a, err := g.asked(ctx, field, namespace, account, args)
	if err != nil {
		return nil, err
	}
	b, err := g.c.Balance(ctx, namespace, a, unit)
	if err != nil {
		return nil, LedgerOutside(ctx, err)
	}
	l := g.c.reg.ledger(a.Ledger) // whose scale is that of the store, or Balance had refused
	return &AccountBalance{Namespace: namespace, Account: a, Unit: g.unit(a.Ledger, unit), Scale: strconv.Itoa(l.Scale), LedgerBalance: b}, nil
}

func (g LedgerGateway) unit(ledger, asked string) string {
	if l := g.c.reg.ledger(ledger); l != nil && !l.UnitPerTransfer {
		return l.Unit
	}
	return asked
}

// Statement is Client.Statement for a caller from outside.
func (g LedgerGateway) Statement(ctx context.Context, query StatementQuery) ([]StatementEntry, error) {
	field := ""
	if query.Account != nil {
		field = ledgername.Statement(query.Account.LoomAccount().Ledger, query.Account.LoomAccount().Name)
	}
	if _, err := g.asked(ctx, field, query.Namespace, query.Account, map[string]any{"unit": query.Unit, "after": query.After, "limit": query.Limit}); err != nil {
		return nil, err
	}
	entries, err := g.c.Statement(ctx, query)
	return entries, LedgerOutside(ctx, err)
}

// Total is Client.Total for a caller from outside.
func (g LedgerGateway) Total(ctx context.Context, query TotalQuery) (*AccountTotal, error) {
	field := ""
	if query.Account != nil {
		a := query.Account.LoomAccount()
		field = ledgername.Total(a.Ledger, a.Name, query.Total)
	}
	a, err := g.asked(ctx, field, query.Namespace, query.Account, map[string]any{"unit": query.Unit, "year": query.Year})
	if err != nil {
		return nil, err
	}
	total, err := g.c.Total(ctx, query)
	if err != nil {
		return nil, LedgerOutside(ctx, err)
	}
	return &AccountTotal{Account: a, Unit: g.unit(a.Ledger, query.Unit), LedgerTotal: total}, nil
}

// OutsideTransfer is a transfer with its declared fields, by their names in the schema.
type OutsideTransfer struct {
	*LedgerTransfer
	Fields map[string]any `json:"fields,omitempty"`
}

// Transfer is Client.Transfer for a caller from outside who may read both of its accounts. It is
// nil for any other caller, as for a transfer that there is not. Replaces is empty if they may not read
// both accounts of that one too.
func (g LedgerGateway) Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*OutsideTransfer, error) {
	l := g.c.reg.ledger(ledger)
	if l == nil {
		return nil, &ledgerAskError{fmt.Errorf("there is no ledger %q", ledger)}
	}
	if namespace == "" || namespace == "*" {
		return nil, &ledgerAskError{errors.New("namespace is required, and names one")}
	}
	err := LedgerAsk{
		Kind: "query", Field: ledgername.Transfer(ledger), Namespace: namespace, Fields: g.fields,
		Args: map[string]any{"namespace": namespace, "id": id.String()},
	}.allowed(ctx)
	if err != nil {
		return nil, err
	}
	if ok, err := g.readsTransfer(ctx, ledger, namespace, id); !ok {
		return nil, err
	}
	t, err := g.c.Transfer(ctx, ledger, namespace, id)
	if err != nil || t == nil {
		return nil, err
	}
	if t.Replaces != uuid.Nil && ledgerGate(ctx) != nil {
		if ok, err := g.readsTransfer(ctx, ledger, namespace, t.Replaces); err != nil {
			return nil, err
		} else if !ok {
			t.Replaces = uuid.Nil
		}
	}
	content, err := decodeExact(t.Posted.raw)
	if err != nil {
		return nil, err
	}
	out := &OutsideTransfer{LedgerTransfer: t, Fields: map[string]any{}}
	for _, d := range l.Transfers {
		if d.Name != t.Name {
			continue
		}
		// the event has none of the names that the command gives to its accounts
		for field := range commandFields(d.New()) {
			if v := content[field]; v != nil && !ledgerOwnFields[field] {
				out.Fields[field] = v
			}
		}
	}
	return out, nil
}

// ledgerOwnFields are those that the command of every transfer has.
var ledgerOwnFields = map[string]bool{"namespace": true, "transfer_id": true, "amount": true, "unit": true, "at": true, "replaces": true}

// commandFields are the names that the fields of a generated command have in JSON.
func commandFields(cmd Command) map[string]bool {
	fields, t := map[string]bool{}, reflect.TypeOf(cmd).Elem()
	for i := range t.NumField() {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		fields[name] = true
	}
	return fields
}

// readsAll reports whether the caller may read all of the accounts.
func (g LedgerGateway) readsAll(ctx context.Context, namespace string, accounts ...LedgerAccount) bool {
	if ledgerGate(ctx) == nil {
		return true
	}
	for _, a := range accounts {
		if g.reads(ctx, ledgername.Balance(a.Ledger, a.Name), namespace, a, nil) != nil {
			return false
		}
	}
	return true
}

// readsTransfer reports whether there is such a transfer whose accounts the caller may read. The
// two are not told apart, not even to the code that asks: it has only one answer to give.
func (g LedgerGateway) readsTransfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (bool, error) {
	rows, err := g.c.db.Query(ctx, `
		SELECT account, account_id FROM loom_ledger_entries
		WHERE service=$1 AND namespace=$2 AND ledger=$3 AND transfer_id=$4 AND version=1`, g.c.reg.Service, namespace, ledger, id)
	if err != nil {
		return false, noLedgerError("transfer", err)
	}
	defer rows.Close()
	var accounts []LedgerAccount
	for rows.Next() {
		a := LedgerAccount{Ledger: ledger}
		if err := rows.Scan(&a.Name, &a.ID); err != nil {
			return false, err
		}
		accounts = append(accounts, a)
	}
	if err := rows.Err(); err != nil {
		return false, noLedgerError("transfer", err)
	}
	rows.Close() // a policy may read the store too, and the pool may have one connection
	return len(accounts) > 0 && g.readsAll(ctx, namespace, accounts...), nil
}

// ReadsEvery is nil if the caller may read every account of every ledger, in all namespaces. That is
// asked for what does not go by accounts: the lists for an operator, and the log. A caller may
// have another role in one namespace, and a policy may have a rule of its own for one, so it is
// asked for all of them ("*") and for each that has a balance.
//
// The store may have accounts of a build that declares more than this one, and the lists have them too.
// This build does not know who may read those, so it asks for a role that nobody has: only a caller for whom
// no role counts may. So it is for a build that declares no ledger at all, if its store has one.
func (g LedgerGateway) ReadsEvery(ctx context.Context) error {
	_, err := g.readsEvery(ctx)
	return err
}

// ledgerView is what the store has that decides who may read every account.
type ledgerView struct {
	namespaces []string
	undeclared []LedgerAccount
}

func (v ledgerView) is(other ledgerView) bool {
	return slices.Equal(v.namespaces, other.namespaces) && slices.Equal(v.undeclared, other.undeclared)
}

// view reads it. It is empty if the store has no ledger of the service.
func (g LedgerGateway) view(ctx context.Context, q querier) (v ledgerView, err error) {
	if kept, err := g.c.keepsLedgers(ctx, q); err != nil || !kept {
		return v, err
	}
	if v.namespaces, err = g.namespaces(ctx, q); err != nil {
		return v, err
	}
	v.undeclared, err = g.undeclared(ctx, q)
	return v, err
}

// readsEvery is ReadsEvery, and answers what the caller was asked for.
func (g LedgerGateway) readsEvery(ctx context.Context) (v ledgerView, err error) {
	if ledgerGate(ctx) == nil {
		return v, nil
	}
	if kept, err := g.c.keepsLedgers(ctx, g.c.db); err != nil || !kept {
		return v, err
	}
	denied := &ledgerDeniedError{errors.New("access denied: this is for a caller who may read every account of every ledger, in all namespaces")}
	ask := func(namespace string) error {
		for _, l := range g.c.reg.Ledgers {
			for _, d := range l.Accounts {
				if g.reads(ctx, ledgername.Balance(l.Name, d.Name), namespace, LedgerAccount{Ledger: l.Name, Name: d.Name}, nil) != nil {
					return denied
				}
			}
		}
		for _, a := range v.undeclared {
			ask := LedgerAsk{Kind: "query", Field: ledgername.Balance(a.Ledger, a.Name), Namespace: namespace, Args: map[string]any{"namespace": namespace}, Fields: g.fields, Roles: []string{roleOfNobody}}
			if ask.allowed(ctx) != nil {
				return denied
			}
		}
		return nil
	}
	if err := ask("*"); err != nil {
		return v, err
	}
	if v, err = g.view(ctx, g.c.db); err != nil {
		return v, err
	}
	namespaces := v.namespaces
	if len(v.undeclared) > 0 {
		namespaces = append([]string{"*"}, namespaces...)
	}
	for _, namespace := range namespaces {
		if err := ask(namespace); err != nil {
			return v, err
		}
	}
	return v, nil
}

// roleOfNobody is asked for an account whose rule this build does not have. A schema cannot say it.
const roleOfNobody = "(an account that this build does not declare)"

// undeclared are the accounts that the store knows and this build does not. No transfer is posted to
// an account before Migrate has written it there, so none with a balance is missing.
func (g LedgerGateway) undeclared(ctx context.Context, q querier) ([]LedgerAccount, error) {
	rows, err := q.Query(ctx, `SELECT ledger, account FROM loom_ledger_accounts WHERE service=$1 ORDER BY ledger, account`, g.c.reg.Service)
	if err != nil {
		return nil, noLedgerError("accounts", err)
	}
	kept, err := collectRows(rows, func(r ScanRow) (a LedgerAccount, err error) { return a, r.Scan(&a.Ledger, &a.Name) })
	return slices.DeleteFunc(kept, func(a LedgerAccount) bool {
		l := g.c.reg.ledger(a.Ledger)
		return l != nil && l.account(a.Name) != nil
	}), err
}

// namespaces are those that have a balance. Each is one look into the index, however many accounts
// it has.
func (g LedgerGateway) namespaces(ctx context.Context, q querier) ([]string, error) {
	rows, err := q.Query(ctx, `
		WITH RECURSIVE found AS (
			SELECT MIN(namespace) AS namespace FROM loom_ledger_balances WHERE service=$1
			UNION ALL
			SELECT (SELECT MIN(b.namespace) FROM loom_ledger_balances b WHERE b.service=$1 AND b.namespace > found.namespace)
			FROM found WHERE found.namespace IS NOT NULL
		)
		SELECT namespace FROM found WHERE namespace IS NOT NULL`, g.c.reg.Service)
	if err != nil {
		return nil, noLedgerError("namespaces", err)
	}
	return collectRows(rows, func(r ScanRow) (namespace string, err error) { return namespace, r.Scan(&namespace) })
}

// opened is who outside may give the command, and whether anybody may.
func (l *LedgerDef) opened(command string) (roles []string, rules []Rule, open bool) {
	if t := l.transferFor(command); t != nil {
		roles, rules = t.Roles, t.Allow
	}
	for _, step := range []LedgerStepDef{l.Settle, l.Fail, l.Return} {
		if step.Command == command {
			roles, rules = step.Roles, step.Allow
		}
	}
	return roles, rules, len(roles)+len(rules) > 0
}

// Command reads a command that a caller from outside gives, as JSON, and asks whether they may. One
// that the schema does not open is ErrCommandNotOpen. Its amount is a string of digits: a
// number is refused, since what sent it may have rounded it.
func (g LedgerGateway) Command(ctx context.Context, name string, body []byte) (Command, error) {
	l := g.c.reg.ledgerForCommand(name)
	if l == nil {
		return nil, fmt.Errorf("%w %s", ErrCommandNotOpen, name)
	}
	roles, rules, open := l.opened(name)
	if !open {
		return nil, fmt.Errorf("%w %s", ErrCommandNotOpen, name)
	}
	cmd := g.c.reg.newLedgerCommand(name)
	args, err := readOutsideCommand(body, cmd)
	if err != nil {
		return nil, &ledgerAskError{fmt.Errorf("bad command body: %w", err)}
	}
	namespace, _ := cmd.CommandTarget()
	if namespace == "" || namespace == "*" {
		return nil, &ledgerAskError{errors.New("command needs a namespace")}
	}
	ask := LedgerAsk{Kind: "mutation", Field: ledgername.Command(name), Namespace: namespace, Args: args, Fields: g.fields, Roles: roles, Rules: rules}
	if t := l.transferFor(name); t != nil {
		p, err := readPosting(l, t, cmd)
		if err != nil {
			return nil, &ledgerAskError{err}
		}
		ask.Target = map[string]any{}
		from, to := l.accountFields(t)
		if from != "" {
			ask.Target[from] = p.from.ID.String()
		}
		if to != "" {
			ask.Target[to] = p.to.ID.String()
		}
		if err := ask.allowed(ctx); err != nil {
			return nil, err
		}
		// Whatever the ledger answers would say how far the transfer to replace has come
		if p.replaces != uuid.Nil && ledgerGate(ctx) != nil {
			if ok, err := g.readsTransfer(ctx, l.Name, namespace, p.replaces); err != nil {
				return nil, err
			} else if !ok {
				return nil, transferNotFound(l.Name, p.replaces)
			}
		}
		return cmd, nil
	}
	if err := ask.allowed(ctx); err != nil {
		return nil, err
	}
	if _, err := readLaterStep(l, cmd); err != nil {
		return nil, &ledgerAskError{err}
	}
	return cmd, nil
}

// Dispatch runs a command that a caller from outside gives (Command), and answers a refusal as
// LedgerOutside does.
func (g LedgerGateway) Dispatch(ctx context.Context, name string, body []byte) error {
	cmd, err := g.Command(ctx, name, body)
	if err != nil {
		return err
	}
	namespace, id := cmd.CommandTarget()
	ctx = context.WithValue(ctx, ledgerSaidKey{}, id)
	err = g.c.Dispatch(ctx, cmd)
	var failed *ledgerCommandError
	var ask *ledgerAskError
	if errors.As(err, &failed) {
		err, failed = failed.forFreeID(ctx, err)
	}
	own := failed != nil && failed.command == name && failed.namespace == namespace && failed.transfer == id
	if own && errors.As(failed.err, &ask) {
		return LedgerOutside(ctx, ask) // it is about the caller's own words
	}
	return LedgerOutside(ctx, err)
}

var digits = regexp.MustCompile(`^"[1-9][0-9]*"$`)

// readOutsideCommand reads the JSON of a command from outside. The answer is what it says by the
// names of GraphQL.
func readOutsideCommand(body []byte, cmd Command) (map[string]any, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, err
	}
	known := commandFields(cmd)
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		raw := fields[name]
		if !known[name] { // Go would take Amount for amount
			return nil, fmt.Errorf("json: unknown field %q", name)
		}
		if !saysText(raw) {
			return nil, fmt.Errorf("%s has %w", name, errNotText)
		}
	}
	if known["amount"] {
		raw := bytes.TrimSpace(fields["amount"])
		if len(raw) == 0 {
			return nil, errors.New("amount is missing")
		}
		if !digits.Match(raw) {
			return nil, errors.New(`amount is a string of digits, above zero and in the smallest part of the unit, such as "1050"`)
		}
		amount := raw[1 : len(raw)-1]
		if _, err := strconv.ParseInt(string(amount), 10, 64); err != nil {
			return nil, errors.New("amount does not fit 64 bits")
		}
		fields["amount"] = amount
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	if err := readLedgerCommand(raw, cmd); err != nil {
		return nil, err
	}
	said, err := decodeExact(raw)
	if err != nil {
		return nil, err
	}
	args := map[string]any{}
	for name, v := range said {
		if name == "amount" {
			v = fmt.Sprint(v)
		}
		args[ledgername.Field(name)] = v
	}
	return args, nil
}

// ledgerCommandError is a command of a ledger that was refused or failed, with what it takes to
// say who may be told why. Its text is what it was before it was one.
type ledgerCommandError struct {
	c         *Client
	ledger    *LedgerDef
	command   string
	namespace string
	transfer  uuid.UUID
	accounts  []LedgerAccount // of a new transfer
	replaces  uuid.UUID       // of a new transfer
	// before are the commands of a ledger that the unit of work ran before this one
	before []*ledgerCommandError
	err    error
}

func (e *ledgerCommandError) Error() string { return e.command + ": " + e.err.Error() }
func (e *ledgerCommandError) Unwrap() error { return e.err }

// unseen is the one answer to a caller who may not read what the command is about, nil if they may.
func (e *ledgerCommandError) unseen(ctx context.Context) *LedgerRefusal {
	switch {
	case len(e.accounts) == 0:
		if !e.readsTransfer(ctx, e.transfer) {
			return e.notFound(ctx, e.transfer)
		}
	case e.replaces != uuid.Nil && !e.readsTransfer(ctx, e.replaces):
		return e.notFound(ctx, e.replaces)
	case !e.c.LedgerGateway().readsAll(ctx, e.namespace, e.accounts...):
		return transferRefused(e.ledger.Name)
	}
	return nil
}

// unseenBefore is what a refusal is to a caller who may not know that it came to that. The first refusal
// ends a unit of work, so one of a later command says that those before it were not refused, and one
// of the accounts says that the transfer to replace may be replaced.
func (e *ledgerCommandError) unseenBefore(ctx context.Context) *LedgerRefusal {
	for _, b := range e.before {
		if answer := b.unseen(ctx); answer != nil {
			return answer
		}
	}
	if e.replaces != uuid.Nil && !e.readsTransfer(ctx, e.replaces) {
		return e.notFound(ctx, e.replaces)
	}
	return nil
}

// ledgerSaidKey is the id of the transfer in the command that a caller from outside gave.
type ledgerSaidKey struct{}

// notFound is transferNotFound, without the id if a policy named the transfer. The caller has it from nobody
// then, and it may be that of a transfer that they may not read. One to replace that the caller named was
// looked for before the command ran (Command).
func (e *ledgerCommandError) notFound(ctx context.Context, id uuid.UUID) *LedgerRefusal {
	if said, _ := ctx.Value(ledgerSaidKey{}).(uuid.UUID); ledgerGate(ctx) == nil || said == id {
		return transferNotFound(e.ledger.Name, id)
	}
	return refusal(CodeTransferNotFound, fmt.Errorf("ledger %s does not have a transfer that the command led to, or this caller may not read it", e.ledger.Name), "ledger", e.ledger.Name)
}

// ledgerUnit is the commands of a ledger that a unit of work has run so far. It is kept only for a
// caller from outside, for unseenBefore.
type ledgerUnit struct{ commands []*ledgerCommandError }

type ledgerUnitKey struct{}

func withLedgerUnit(ctx context.Context) context.Context {
	if ledgerGate(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, ledgerUnitKey{}, &ledgerUnit{})
}

func ledgerUnitOf(ctx context.Context) *ledgerUnit {
	u, _ := ctx.Value(ledgerUnitKey{}).(*ledgerUnit)
	return u
}

func (u *ledgerUnit) done() []*ledgerCommandError {
	if u == nil {
		return nil
	}
	return u.commands
}

func (u *ledgerUnit) add(e *ledgerCommandError) {
	if u != nil {
		u.commands = append(u.commands, e)
	}
}

// refusedAccounts is why a new transfer is refused, by each account that refuses it, for a caller from
// outside. If only the first one were asked, a caller who may read the second would be told its reason or
// not, by whether the first has enough. As an error it is the first one.
type refusedAccounts []error

func (e refusedAccounts) Error() string { return e[0].Error() }
func (e refusedAccounts) Unwrap() error { return e[0] }

// add reports whether err is a refusal of an account. Any other error is no answer of the ledger.
func (e *refusedAccounts) add(err error) bool {
	if refusingAccount(err) == nil {
		return false
	}
	*e = append(*e, err)
	return true
}

func (e refusedAccounts) orNil() error {
	if len(e) == 0 {
		return nil
	}
	return e
}

func refusingAccount(err error) *LedgerAccount {
	switch err := err.(type) {
	case *InsufficientError:
		return &err.Account
	case *LedgerRangeError:
		return &err.Account
	case *AccountHeldError:
		return &err.Account
	}
	return nil
}

// takenIDError is the refusal of a new transfer because of another one, by: that has its id already, or is the live
// replacement of the transfer that it replaces. asNew is what the ledger says to the same transfer without
// that (takenID), nil if it would post it. It may be a takenIDError as well.
type takenIDError struct {
	err   error
	by    uuid.UUID
	asNew error
}

func (e *takenIDError) Error() string { return e.err.Error() }
func (e *takenIDError) Unwrap() error { return e.err }

// errNotPosted stands for the refusal of an id that is taken, or of a second replacement, for a caller who may not know that it is.
var errNotPosted = errors.New("the ledger does not post it")

// freeIDError is err with another ledgerCommandError in it, and its text in the place of the
// first one.
type freeIDError struct {
	text   string
	failed *ledgerCommandError
}

func (e *freeIDError) Error() string { return e.text }
func (e *freeIDError) Unwrap() error { return e.failed }

// forFreeID is err, in which e is, as the caller may have it: if e refuses an id that a transfer
// has which they may not read, it is what they would get for an id that is free. Otherwise a
// transfer that the balance does not allow would tell whether the id is taken, and move nothing. The same goes
// for a transfer that they may replace, and whose live replacement they may not read.
func (e *ledgerCommandError) forFreeID(ctx context.Context, err error) (error, *ledgerCommandError) {
	free, changed := *e, false
	var taken *takenIDError
	for errors.As(free.err, &taken) && !e.readsTransfer(ctx, taken.by) {
		if free.err, changed = taken.asNew, true; free.err == nil {
			free.err = errNotPosted
		}
	}
	if !changed {
		return err, e
	}
	return &freeIDError{text: strings.Replace(err.Error(), e.Error(), free.Error(), 1), failed: &free}, &free
}

// readsTransfer reports whether the caller may read a transfer of the ledger. If the store does not
// answer, they may not. One that the unit of work itself has posted is not in the store any more.
func (e *ledgerCommandError) readsTransfer(ctx context.Context, id uuid.UUID) bool {
	ok, err := e.looksUp(ctx, id)
	return ok && err == nil
}

// looksUp is readsTransfer, with the error of a store that does not answer.
func (e *ledgerCommandError) looksUp(ctx context.Context, id uuid.UUID) (bool, error) {
	if ledgerGate(ctx) == nil {
		return true, nil
	}
	for _, b := range e.before {
		if len(b.accounts) > 0 && b.transfer == id && b.namespace == e.namespace && b.ledger.Name == e.ledger.Name {
			return e.c.LedgerGateway().readsAll(ctx, e.namespace, b.accounts...), nil
		}
	}
	return e.c.LedgerGateway().readsTransfer(ctx, e.ledger.Name, e.namespace, id)
}

// The codes of a LedgerRefusal.
const (
	// CodeInsufficient — see InsufficientError.
	CodeInsufficient = "INSUFFICIENT"
	// CodeTransferState — see TransferStateError.
	CodeTransferState = "TRANSFER_STATE"
	// CodeTransferMismatch — see TransferMismatchError.
	CodeTransferMismatch = "TRANSFER_MISMATCH"
	// CodeTransferReplaced — see TransferReplacedError.
	CodeTransferReplaced = "TRANSFER_REPLACED"
	// CodeLedgerRange — see LedgerRangeError.
	CodeLedgerRange = "LEDGER_RANGE"
	// CodeAccountHeld — see AccountHeldError.
	CodeAccountHeld = "ACCOUNT_HELD"
	// CodeTotalNotFilled — see TotalNotFilledError.
	CodeTotalNotFilled = "TOTAL_NOT_FILLED"
	// CodeTransferNotFound: there is no transfer with this id that the caller may read.
	CodeTransferNotFound = "TRANSFER_NOT_FOUND"
	// CodeTransferRefused: the ledger refused a new transfer, and the caller may not read
	// every account that the reason is about.
	CodeTransferRefused = "TRANSFER_REFUSED"
)

// LedgerRefusal is a refusal of a ledger as a caller from outside gets it. Its text starts with the
// code, for a surface that has nothing but text (MCP).
type LedgerRefusal struct {
	Code string
	// Details are what the error of the Go API says, by the names that JSON gives them. An
	// amount is a string of digits, as everything here.
	Details map[string]string

	text string
}

func (e *LedgerRefusal) Error() string { return e.Code + ": " + e.text }

// Extensions puts the code on an error of GraphQL.
func (e *LedgerRefusal) Extensions() map[string]any {
	out := map[string]any{"code": e.Code}
	if len(e.Details) > 0 {
		out["details"] = e.Details
	}
	return out
}

func refusal(code string, err error, details ...string) *LedgerRefusal {
	r := &LedgerRefusal{Code: code, Details: map[string]string{}, text: err.Error()}
	for i := 0; i < len(details); i += 2 {
		if details[i+1] != "" {
			r.Details[details[i]] = details[i+1]
		}
	}
	return r
}

func accountDetails(a LedgerAccount, more ...string) []string {
	id := ""
	if a.ID != uuid.Nil {
		id = a.ID.String()
	}
	return append([]string{"ledger", a.Ledger, "account", a.Name, "account_id", id}, more...)
}

func amountText(n int64) string { return strconv.FormatInt(n, 10) }

func transferRefused(ledger string) *LedgerRefusal {
	return refusal(CodeTransferRefused, fmt.Errorf("ledger %s refused the transfer. Why is said to a caller who may read all of its accounts", ledger), "ledger", ledger)
}

func transferNotFound(ledger string, id uuid.UUID) *LedgerRefusal {
	return refusal(CodeTransferNotFound, fmt.Errorf("ledger %s has no transfer %s that this caller may read", ledger, id), "ledger", ledger, "transfer_id", id.String())
}

// LedgerOutside is an error as a caller from outside may have it. A refusal of a ledger becomes a
// LedgerRefusal, whichever command led to it: a policy may post a transfer for a
// command of the service that the caller gave. What it says of an account goes only to who may
// read that account, by the gate of ctx. Any other error is answered as it is.
func LedgerOutside(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var said *LedgerRefusal
	if errors.As(err, &said) {
		return err
	}
	var failed *ledgerCommandError
	inCommand := errors.As(err, &failed)
	var short *InsufficientError
	var state *TransferStateError
	var mismatch *TransferMismatchError
	var second *TransferReplacedError
	var tooLarge *LedgerRangeError
	var held *AccountHeldError
	var notFilled *TotalNotFilledError
	if !inCommand {
		// a query, or what the caller says is wrong by itself
		var ask *ledgerAskError
		switch {
		case errors.As(err, &notFilled):
			return refusal(CodeTotalNotFilled, notFilled, "ledger", notFilled.Ledger, "total", notFilled.Total)
		case errors.As(err, &ask) && errors.As(ask.err, &tooLarge):
			return refusal(CodeLedgerRange, tooLarge, accountDetails(tooLarge.Account, "unit", tooLarge.Unit, "amount", amountText(tooLarge.Amount))...)
		}
		return err
	}
	err, failed = failed.forFreeID(ctx, err)
	g, ledger := failed.c.LedgerGateway(), failed.ledger.Name
	refused := transferRefused(ledger)
	if byLedger(failed.err) {
		if answer := failed.unseenBefore(ctx); answer != nil {
			return answer
		}
	}
	var each refusedAccounts
	if errors.As(failed.err, &each) {
		// the first account that the caller may read says why, whatever the other one has
		i := slices.IndexFunc(each, func(err error) bool { return g.readsAll(ctx, failed.namespace, *refusingAccount(err)) })
		if i < 0 {
			return refused
		}
		told := *failed
		told.err, failed = each[i], &told
	}
	switch {
	case errors.Is(failed.err, errNotPosted):
		return refused
	case errors.As(failed.err, &short):
		if !g.readsAll(ctx, failed.namespace, short.Account) {
			return refused
		}
		return refusal(CodeInsufficient, short, accountDetails(short.Account, "unit", short.Unit,
			"available", amountText(short.Available), "asked", amountText(short.Asked), "min", amountText(short.Min))...)
	case errors.As(failed.err, &tooLarge):
		if !g.readsAll(ctx, failed.namespace, tooLarge.Account) {
			return refused
		}
		return refusal(CodeLedgerRange, tooLarge, accountDetails(tooLarge.Account, "unit", tooLarge.Unit, "amount", amountText(tooLarge.Amount), "total", tooLarge.Total)...)
	case errors.As(failed.err, &held):
		if !g.readsAll(ctx, failed.namespace, held.Account) {
			return refused
		}
		return refusal(CodeAccountHeld, held, accountDetails(held.Account, "unit", held.Unit)...)
	case errors.As(failed.err, &state):
		if state.State == "" || !failed.readsTransfer(ctx, state.TransferID) {
			return failed.notFound(ctx, state.TransferID)
		}
		details := []string{"ledger", ledger, "transfer_id", state.TransferID.String(), "state", string(state.State), "asked", state.Asked}
		if state.Asked == string(TransferReturned) {
			details = append(details, "amount", amountText(state.Amount), "left", amountText(state.Left))
		}
		return refusal(CodeTransferState, state, details...)
	case errors.As(failed.err, &mismatch):
		if !failed.readsTransfer(ctx, mismatch.TransferID) { // of a later step: see forFreeID for a new one
			return failed.notFound(ctx, mismatch.TransferID)
		}
		returnID := ""
		if mismatch.ReturnID != uuid.Nil {
			returnID = mismatch.ReturnID.String()
		}
		return refusal(CodeTransferMismatch, mismatch, "ledger", ledger, "transfer_id", mismatch.TransferID.String(),
			"step", string(mismatch.Step), "return_id", returnID, "fields", strings.Join(mismatch.Fields, ","))
	case errors.As(failed.err, &second): // both may be read: see unseenBefore and forFreeID
		return refusal(CodeTransferReplaced, second, "ledger", ledger, "transfer_id", second.TransferID.String(), "replaced_by", second.ReplacedBy.String())
	}
	// Something else: the store does not answer, or another build has written what this one cannot
	// read. That is no refusal of the ledger, and has no code.
	there := failed.transfer // the one that has to be there already, if any
	if len(failed.accounts) > 0 {
		there = failed.replaces
	}
	seen, notRead := true, error(nil)
	if there != uuid.Nil {
		seen, notRead = failed.looksUp(ctx, there)
	}
	if seen && notRead == nil && g.readsAll(ctx, failed.namespace, failed.accounts...) {
		return err
	}
	failed.c.log.WarnContext(ctx, "a command of a ledger failed, and its caller may not read why", "command", failed.command, "namespace", failed.namespace, "transfer", failed.transfer, "error", failed.err)
	if !seen && notRead == nil { // the words for a transfer that there is not, or this would say that there is one
		return failed.notFound(ctx, there)
	}
	return fmt.Errorf("ledger %s could not run the command. Why is in the service's log", ledger)
}

// byLedger reports whether err is what a ledger says to a command, and not that it could not be asked.
func byLedger(err error) bool {
	var short *InsufficientError
	var tooLarge *LedgerRangeError
	var held *AccountHeldError
	var state *TransferStateError
	var mismatch *TransferMismatchError
	var second *TransferReplacedError
	var ask *ledgerAskError
	return errors.As(err, &short) || errors.As(err, &tooLarge) || errors.As(err, &held) || errors.As(err, &state) || errors.As(err, &mismatch) ||
		errors.As(err, &second) || errors.As(err, &ask) || errors.Is(err, errNotPosted)
}

// OutsidePlan is a plan as a caller from outside may have it: with amounts as strings of
// digits, and without what it says of accounts that the caller may not read. The id of such a transfer is
// uuid.Nil, unless it is that of the planned command.
func (g LedgerGateway) OutsidePlan(ctx context.Context, p *Plan) *Plan {
	if p == nil || len(g.c.reg.Ledgers) == 0 {
		return p
	}
	type transfer struct {
		ledger, namespace string
		id                uuid.UUID
	}
	planned := map[transfer][]LedgerAccount{} // the store does not have those of the plan
	accounts := func(l *LedgerDef, data any) []LedgerAccount {
		raw, err := json.Marshal(data)
		var step transferStep
		if err == nil {
			err = json.Unmarshal(raw, &step)
		}
		if err != nil {
			return []LedgerAccount{{}} // which nobody may read
		}
		return []LedgerAccount{{Ledger: l.Name, Name: step.From, ID: step.FromID}, {Ledger: l.Name, Name: step.To, ID: step.ToID}}
	}
	for _, e := range p.Events {
		if l := g.c.reg.ledger(e.Aggregate); l != nil {
			planned[transfer{l.Name, e.namespace, e.AggregateID}] = accounts(l, e.Data)
		}
	}
	reads := func(l *LedgerDef, namespace string, id uuid.UUID) bool {
		if of, there := planned[transfer{l.Name, namespace, id}]; there {
			return g.readsAll(ctx, namespace, of...)
		}
		if ledgerGate(ctx) == nil {
			return true
		}
		ok, _ := g.readsTransfer(ctx, l.Name, namespace, id)
		return ok
	}
	// shown is the content of an event or a command, and the id of its transfer
	shown := func(l *LedgerDef, namespace string, id uuid.UUID, data any, ok bool) (any, uuid.UUID) {
		if !ok {
			if id != p.TargetID {
				id = uuid.Nil
			}
			return nil, id
		}
		raw, err := json.Marshal(data)
		if err != nil {
			return nil, id
		}
		content, err := decodeExact(quoteAmounts(raw))
		if err != nil {
			return nil, id
		}
		if old, _ := content["replaces"].(string); old != "" {
			if of, err := uuid.Parse(old); err != nil || of != uuid.Nil && !reads(l, namespace, of) {
				delete(content, "replaces")
			}
		}
		return content, id
	}
	out := *p
	out.Events = slices.Clone(p.Events)
	for i := range out.Events {
		e := &out.Events[i]
		if l := g.c.reg.ledger(e.Aggregate); l != nil {
			e.Data, e.AggregateID = shown(l, e.namespace, e.AggregateID, e.Data, reads(l, e.namespace, e.AggregateID))
		}
		e.Reactions = slices.Clone(e.Reactions)
		for j := range e.Reactions {
			r := &e.Reactions[j]
			var failed *ledgerCommandError
			if errors.As(r.err, &failed) {
				r.Detail = LedgerOutside(ctx, r.err).Error()
			}
			r.Commands = slices.Clone(r.Commands)
			for k := range r.Commands {
				d := &r.Commands[k]
				l := g.c.reg.ledgerForCommand(d.Command)
				if l == nil {
					continue
				}
				ok := false
				_, there := planned[transfer{l.Name, d.Namespace, d.TargetID}]
				if t := l.transferFor(d.Command); t != nil && !there {
					if cmd, is := d.Data.(Command); is {
						if p, err := readPosting(l, t, cmd); err == nil {
							ok = g.readsAll(ctx, d.Namespace, p.from, p.to)
						}
					}
				} else {
					ok = reads(l, d.Namespace, d.TargetID)
				}
				d.Data, d.TargetID = shown(l, d.Namespace, d.TargetID, d.Data, ok)
			}
		}
	}
	return &out
}

// quoteAmounts is the JSON of an event or a command of a ledger with its amounts as strings of
// digits. In the log they are numbers.
func quoteAmounts(raw json.RawMessage) json.RawMessage {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return raw
	}
	for _, name := range []string{"amount", "returned", "left"} { // no declared field has these names
		if v := fields[name]; len(v) > 0 && v[0] != '"' && v[0] != 'n' {
			fields[name] = json.RawMessage(`"` + string(v) + `"`)
		}
	}
	quoted, err := json.Marshal(fields)
	if err != nil {
		return raw
	}
	return quoted
}

// What a build that declares more has stored is told by its fields, since this one has no type for it: a
// step of a transfer, and a command of a ledger. What this build declares is what it says, and an event of another
// service is never a step of this one. Commands are only of this one.

func (r *Registry) isLedgerStep(stream string, data json.RawMessage) bool {
	if r.ledger(stream) != nil {
		return true
	}
	if strings.HasPrefix(stream, anothersStream) {
		return false
	}
	declared := slices.ContainsFunc(r.Aggregates, func(d *AggregateDef) bool { return d.Name == stream }) ||
		slices.ContainsFunc(r.Records, func(d *RecordDef) bool { return d.Name == stream })
	return !declared && hasFields(data, "transfer", "from", "to", "amount", "counts_from")
}

func (r *Registry) isLedgerCommand(name string, raw json.RawMessage) bool {
	if r.ledgerForCommand(name) != nil {
		return true
	}
	_, aggregate := r.aggregateForCommand(name)
	_, record := r.recordForCommand(name)
	// the command of an aggregate has an aggregate_id, and that of a transfer only in a timer, which says it twice (timerJSON)
	return aggregate == nil && record == nil && hasFields(withoutTarget(raw), "namespace", "transfer_id") && !hasFields(withoutTarget(raw), "aggregate_id")
}

func hasFields(raw json.RawMessage, names ...string) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	return !slices.ContainsFunc(names, func(name string) bool { return fields[name] == nil })
}

// outsideEntry is an entry of the log as HTTP answers it.
func (r *Registry) outsideEntry(e LogEntry) LogEntry {
	if r.isLedgerStep(e.AggregateType, e.Data) {
		e.Data = quoteAmounts(e.Data)
	}
	return e
}

// ledgerSteps is what a stream of the log asks ReadsEvery about once: the steps between two accounts in one
// namespace. Either may be new since the stream began.
type ledgerSteps struct{ namespace, ledger, from, to string }

func (r *Registry) stepsOf(e LogEntry) (of ledgerSteps, is bool) {
	if !r.isLedgerStep(e.AggregateType, e.Data) {
		return of, false
	}
	var step struct{ From, To string }
	_ = json.Unmarshal(e.Data, &step) // without them it is asked about all the same
	return ledgerSteps{e.Namespace, e.AggregateType, step.From, step.To}, true
}

// outsideCommand is the JSON of a stored command as HTTP answers it.
func (r *Registry) outsideCommand(name string, raw json.RawMessage) json.RawMessage {
	if r.isLedgerCommand(name, raw) {
		return quoteAmounts(raw)
	}
	return raw
}

// outsideEnvelope is what a dead letter holds, an event or a command, as HTTP answers it.
func (r *Registry) outsideEnvelope(raw json.RawMessage) json.RawMessage {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return raw
	}
	text := func(field string) (s string) {
		_ = json.Unmarshal(fields[field], &s)
		return s
	}
	// one that names no service may be this one's, so that no amount of a ledger goes out as a number
	service := text("service")
	another := service != "" && service != r.Service
	switch {
	case len(fields["data"]) > 0 && !another && r.isLedgerStep(text("aggregate_type"), fields["data"]):
		fields["data"] = quoteAmounts(fields["data"])
	case len(fields["command"]) > 0 && r.isLedgerCommand(text("command_type"), fields["command"]):
		fields["command"] = quoteAmounts(fields["command"])
	default:
		return raw
	}
	quoted, err := json.Marshal(fields)
	if err != nil {
		return raw
	}
	return quoted
}
