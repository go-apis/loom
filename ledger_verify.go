package loom

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/zone"
)

// LedgerDifference is where the tables of a ledger do not say what they should.
type LedgerDifference struct {
	// Kind is what is wrong, one of the Differs constants.
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Ledger    string `json:"ledger"`
	// Account and AccountID are the account, empty for what is about none.
	Account   string    `json:"account,omitempty"`
	AccountID uuid.UUID `json:"account_id,omitzero"`
	Unit      string    `json:"unit,omitempty"`
	// Total is a yearly total, and Year the year of it.
	Total string `json:"total,omitempty"`
	Year  *int   `json:"year,omitempty"`
	// TransferID and Version are the step of a transfer, and GlobalSeq its place in the log.
	TransferID uuid.UUID `json:"transfer_id,omitzero"`
	Version    int       `json:"version,omitempty"`
	GlobalSeq  int64     `json:"global_seq,omitempty"`
	// Has is what the store has, and Want what it should have, in words: only what differs. An
	// empty Has is a row that is missing, and an empty Want one that should not be there.
	Has  string `json:"has,omitempty"`
	Want string `json:"want,omitempty"`

	// table and row are set for a row in a form that Loom does not write.
	table *keptTable
	row   string
	// flag is set for loom_ledgers.totals.
	flag bool
}

// The kinds of a LedgerDifference.
const (
	// DiffersLog is a step that the log lacks, or that is not as Loom writes it, and with an
	// Account an entry of such a step. No rebuild repairs it, since everything else is computed from
	// the log, and until it is whole again none writes anything in that ledger or lets go of an account there.
	DiffersLog = "log"
	// DiffersDeclaration is what the store declares of a ledger, if it cannot be right. A rebuild sets right whether the ledger
	// has totals (loom_ledgers.totals). With any other one it leaves the ledger alone.
	DiffersDeclaration = "declaration"
	// DiffersEntry is an entry that is not what the step in the log says.
	DiffersEntry = "entry"
	// DiffersPending is a wrong row in the list of what is pending.
	DiffersPending = "pending"
	// DiffersBalance is a balance that is not the sum of its entries.
	DiffersBalance = "balance"
	// DiffersHeld is an account that a rebuild holds, or held when it was stopped: no new
	// transfer takes from it if it has a minimum.
	DiffersHeld = "held"
	// DiffersUnit is a unit whose balances do not add up to zero in a namespace.
	DiffersUnit = "unit"
	// DiffersReplaced is a second live replacement of one transfer, whose TransferID it has. The balances may be right all the
	// same, so no rebuild does anything about it: let one of the two fail or come back, or both are paid.
	DiffersReplaced = "replaced"
	// DiffersTotal is a yearly total that is not what the entries say, or is not filled.
	DiffersTotal = "total"
)

// LedgerProof is what VerifyLedgers has compared.
type LedgerProof struct {
	// Steps are the steps in the log, each compared with its entries. Balances and Totals
	// are the accounts that were added up, one for each unit, and for each year of a total.
	Steps       int64 `json:"steps"`
	Balances    int64 `json:"balances"`
	Totals      int64 `json:"totals"`
	Differences int64 `json:"differences"`
}

// ErrLedgerDiffers is VerifyLedgers finding a difference.
var ErrLedgerDiffers = errors.New("the tables of a ledger differ from its log")

// VerifyLedgers proves every ledger of the service. It compares
//
//   - the form of each value with what Loom writes, as SQLite keeps any,
//   - what the store declares of a ledger with the rows that it has, and with this build,
//   - each step in the log with what Loom would write for it, and with the other steps of its transfer,
//   - each entry, and the list of what is pending, with the steps in the log,
//   - each balance with the sum of its entries,
//   - the transfers that replace the same one with each other, as only one of these may live,
//   - each yearly total, and the steps that it counted, with the entries, and
//   - the sum of all balances of a unit in a namespace with zero.
//
// Each difference goes to found, which may be nil. An error of found ends it. If there was any, the
// error is ErrLedgerDiffers. It goes by what the store keeps, so the build need not declare the ledgers: Migrate
// has written there how each transfer was ever declared. A build that does also compares its own declaration with that, and knows
// the values of the enums, unless its Config.Release is older than the newest that the store has seen.
//
// The log is what all is compared with. So it cannot find a step that was changed into another one that Loom could have written, with the
// entries changed to match, or in something that no table repeats, such as the reason.
//
// All of it is read in one snapshot of the store and it takes no lock, so transfers go on, and
// one that commits meanwhile is not half seen. It writes nothing, which PostgreSQL sees to. It
// reads page by page: of what it has read it keeps 500 steps, or the sums of 2000 units and of one more with all
// its years, whatever the size of the ledger and however many units an account has, and the ids of the returns in these. On PostgreSQL the snapshot keeps VACUUM from removing what was
// deleted since, for as long as it takes.
func (c *Client) VerifyLedgers(ctx context.Context, found func(LedgerDifference) error) (LedgerProof, error) {
	w := &ledgerWalk{c: c, forms: true, log: true, steps: true, balances: true, units: true, replacements: true, unknown: true, total: func(string, string) bool { return true }}
	w.found = func(d LedgerDifference) error {
		w.proof.Differences++
		if found == nil {
			return nil
		}
		return found(d)
	}
	tx, err := c.beginHistory(ctx)
	if err == nil {
		defer tx.Rollback(ctx)
		w.page = func(read func(querier) error) error { return read(tx) }
		err = w.walk(ctx)
	}
	if err == nil && w.proof.Differences > 0 {
		err = fmt.Errorf("%w in %d places", ErrLedgerDiffers, w.proof.Differences)
	}
	if err != nil {
		return w.proof, fmt.Errorf("loom: ledger verify: %w", err)
	}
	return w.proof, nil
}

// ledgerWalk goes through the ledgers of a service in the order of their keys and compares what
// it finds. VerifyLedgers and RebuildLedgers share it, so what the one calls wrong is what the other
// writes again.
type ledgerWalk struct {
	c *Client
	// page runs one read. All that is compared with each other is in one.
	page func(read func(querier) error) error
	// found gets each difference, while the page is read.
	found func(LedgerDifference) error
	// ledger leaves out the others, if it is not empty.
	ledger string
	// forms finds the rows that have another form than Loom writes, before anything is compared. Then
	// odd are the tables that have any, and whatever is compared leaves these rows out.
	forms bool
	odd   map[*keptTable]bool
	// log finds the steps that are where nothing looks for them.
	log bool
	// What to compare: the steps with the entries, the entries with the balances, the balances
	// with zero, and the entries with those totals.
	steps, balances, units bool
	total                  func(ledger, total string) bool
	// replacements finds the transfers that have two live ones.
	replacements bool
	// unknown finds the rows of totals that the store does not declare.
	unknown bool

	// doubts gets the steps that their entries contradict, and sums what the log says more than the entries of the
	// accounts in it (ledgerDoubts). Either may be nil.
	doubts map[balanceOf][]LedgerDifference
	sums   map[balanceOf]*[6]sum128

	proof LedgerProof
	// ledgers are those that the store declares, kept their names, and rules their totals. totals is whether
	// the store has the tables of these.
	ledgers map[string]*declaredLedger
	kept    []string
	rules   map[string][]totalRule
	totals  bool
}

func (w *ledgerWalk) reader(ledger string) *stepReader {
	return &stepReader{c: w.c, l: w.ledgers[ledger]}
}

// How many are read at a time. An account may have any number of units, so what is kept is counted by these.
const (
	walkSteps    = 500
	walkAccounts = 100
	walkUnits    = 2000
)

// sqlArgs numbers the arguments of a statement as they are written into it.
type sqlArgs []any

func (a *sqlArgs) add(v any) string {
	*a = append(*a, v)
	return "$" + strconv.Itoa(len(*a))
}

func (a *sqlArgs) list(items []string) string {
	in := make([]string, len(items))
	for i, item := range items {
		in[i] = a.add(item)
	}
	return strings.Join(in, ",")
}

// past is the condition for what comes after the last one. Before the first there is none, so that a
// row is found also if its name is empty, which Loom writes nowhere.
func past(args *sqlArgs, last *string) func(column string) string {
	if last == nil {
		return func(string) string { return "" }
	}
	arg := args.add(*last)
	return func(column string) string { return " AND " + column + ">" + arg }
}

// firstOf finds the smallest value of the queries, each of which selects one column v. Each is
// a look into an index.
func firstOf(ctx context.Context, q querier, args sqlArgs, queries ...string) (v string, found bool, err error) {
	for i, query := range queries {
		queries[i] = fmt.Sprintf("SELECT * FROM (%s ORDER BY v LIMIT 1) AS q%d", query, i)
	}
	err = q.QueryRow(ctx, `SELECT v FROM (`+strings.Join(queries, " UNION ALL ")+`) AS q ORDER BY v LIMIT 1`, args...).Scan(&v)
	if errors.Is(err, ErrNoRows) {
		return "", false, nil
	}
	return v, err == nil, err
}

// tables are those that have rows of a transfer.
func (w *ledgerWalk) tables() []*keptTable {
	tables := []*keptTable{&entryTable, &balanceTable, &pendingTable}
	if w.totals {
		tables = append(tables, totalTables...)
	}
	return tables
}

func (w *ledgerWalk) walk(ctx context.Context) error {
	w.odd = map[*keptTable]bool{}
	if err := w.page(func(q querier) error { return w.declared(ctx, q) }); err != nil {
		return err
	}
	if w.forms {
		if err := w.checkForms(ctx); err != nil {
			return err
		}
	}
	if w.log {
		if err := w.strays(ctx); err != nil {
			return fmt.Errorf("the steps in the log: %w", err)
		}
	}
	return w.each(func(q querier, last *string) (string, bool, error) { return w.nextNamespace(ctx, q, last) }, func(namespace string) error {
		return w.each(func(q querier, last *string) (string, bool, error) { return w.nextLedger(ctx, q, namespace, last) }, func(ledger string) error {
			if err := w.walkLedger(ctx, ledgerOf{namespace, ledger}); err != nil {
				return fmt.Errorf("ledger %s in namespace %s: %w", ledger, namespace, err)
			}
			return nil
		})
	})
}

// each calls do for each name that next finds after the last one.
func (w *ledgerWalk) each(next func(q querier, last *string) (string, bool, error), do func(name string) error) error {
	for last := (*string)(nil); ; {
		var name string
		var found bool
		if err := w.page(func(q querier) (err error) {
			name, found, err = next(q, last)
			return err
		}); err != nil || !found {
			return err
		}
		if err := do(name); err != nil {
			return err
		}
		last = &name
	}
}

// declared reads what the store declares, finds what cannot be right of it, and the totals that are not filled.
func (w *ledgerWalk) declared(ctx context.Context, q querier) error {
	service := w.c.reg.Service
	ledgers, totals, err := w.c.declaredLedgers(ctx, q, w.ledger)
	switch {
	case missingTable(err):
		return errNoLedger
	case err != nil:
		return err
	case len(ledgers) == 0 && w.ledger != "":
		return fmt.Errorf("the store has no ledger %s of service %s", w.ledger, service)
	case len(ledgers) == 0:
		return fmt.Errorf("the store has no ledger of service %s", service)
	}
	w.ledgers, w.kept, w.rules, w.totals = map[string]*declaredLedger{}, nil, map[string][]totalRule{}, totals
	for _, l := range ledgers {
		name := l.def.Name
		w.ledgers[name], w.rules[name] = l, l.rules
		w.kept = append(w.kept, name)
		for _, wrong := range l.wrong {
			if err := w.found(LedgerDifference{Kind: DiffersDeclaration, Ledger: name, Has: wrong[0], Want: wrong[1]}); err != nil {
				return err
			}
		}
		if l.wrongFlag {
			if err := w.found(LedgerDifference{Kind: DiffersDeclaration, Ledger: name, flag: true,
				Has: "totals " + l.flag, Want: fmt.Sprintf("totals %t, as it has %d in loom_ledger_total_rules", len(l.rules) > 0, len(l.rules))}); err != nil {
				return err
			}
		}
		for _, r := range l.rules {
			if r.filled || !w.total(name, r.name) {
				continue
			}
			if err := w.found(LedgerDifference{Kind: DiffersTotal, Ledger: name, Account: r.account, Total: r.name,
				Has: "it does not count all transfers yet, and cannot be read", Want: "loom ledger rebuild fills it"}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *ledgerWalk) nextNamespace(ctx context.Context, q querier, last *string) (string, bool, error) {
	args := sqlArgs{w.c.reg.Service}
	later := past(&args, last)("namespace") + w.c.ofText("namespace")
	queries := []string{`SELECT namespace AS v FROM loom_events WHERE service=$1` + later + ` AND aggregate_type IN (` + args.list(w.kept) + `)`}
	for _, table := range w.tables() {
		queries = append(queries, `SELECT namespace AS v FROM `+w.from(table)+` WHERE service=$1`+later)
	}
	return firstOf(ctx, q, args, queries...)
}

func (w *ledgerWalk) nextLedger(ctx context.Context, q querier, namespace string, last *string) (string, bool, error) {
	args := sqlArgs{w.c.reg.Service, namespace}
	than := past(&args, last)
	later := func(column string) string { return than(column) + w.c.ofText(column) }
	and := later
	if w.ledger != "" {
		only := args.add(w.ledger)
		and = func(column string) string { return later(column) + " AND " + column + "=" + only }
	}
	var queries []string
	for _, ledger := range w.kept {
		name := args.add(ledger)
		queries = append(queries, `SELECT v FROM (SELECT CAST(`+name+` AS text) AS v) AS name WHERE EXISTS (
			SELECT 1 FROM loom_events e WHERE e.service=$1 AND e.namespace=$2 AND e.aggregate_type=`+name+`)`+and("v"))
	}
	for _, table := range w.tables() {
		queries = append(queries, `SELECT ledger AS v FROM `+w.from(table)+` WHERE service=$1 AND namespace=$2`+and("ledger"))
	}
	return firstOf(ctx, q, args, queries...)
}

// ledgerOf is a ledger in a namespace.
type ledgerOf struct{ namespace, name string }

func (w *ledgerWalk) walkLedger(ctx context.Context, l ledgerOf) error {
	if w.steps {
		if err := w.checkSteps(ctx, l); err != nil {
			return err
		}
		steps := w.reader(l.name)
		for at, done := (*stepKey)(nil), false; !done; {
			if err := w.page(func(q querier) (err error) {
				at, done, err = w.compareSteps(ctx, q, l, at, steps)
				return err
			}); err != nil {
				return err
			}
		}
	}
	if w.replacements && w.ledgers[l.name] != nil {
		if err := w.page(func(q querier) error { return w.compareReplacements(ctx, q, l) }); err != nil {
			return fmt.Errorf("the transfers that are replaced: %w", err)
		}
	}
	if err := w.each(func(q querier, last *string) (string, bool, error) { return w.nextAccount(ctx, q, l, last) }, func(account string) error {
		for a := (accountWalk{l: l, account: account, rules: w.rulesOn(l, account)}); !a.done; {
			if err := w.page(func(q querier) error { return w.compareAccounts(ctx, q, &a) }); err != nil {
				return fmt.Errorf("account %s: %w", account, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if w.units {
		if err := w.page(func(q querier) error { return w.compareUnits(ctx, q, l) }); err != nil {
			return err
		}
	}
	if !w.unknown || !w.totals {
		return nil
	}
	return w.each(func(q querier, last *string) (string, bool, error) { return w.nextTotal(ctx, q, l, last) }, func(total string) error {
		if slices.ContainsFunc(w.rules[l.name], func(r totalRule) bool { return r.name == total }) {
			return nil
		}
		return w.page(func(querier) error {
			return w.found(LedgerDifference{Kind: DiffersTotal, Namespace: l.namespace, Ledger: l.name, Total: total,
				Has: fmt.Sprintf("rows of a total %q that the store does not declare", total)})
		})
	})
}

// nextAccount is the next name of an account that has rows, or a total to compare.
func (w *ledgerWalk) nextAccount(ctx context.Context, q querier, l ledgerOf, last *string) (string, bool, error) {
	args := sqlArgs{w.c.reg.Service, l.namespace, l.name}
	later := past(&args, last)("account") + w.c.ofText("account")
	var queries []string
	if w.balances {
		for _, table := range []*keptTable{&entryTable, &balanceTable} {
			queries = append(queries, `SELECT account AS v FROM `+w.from(table)+` WHERE service=$1 AND namespace=$2 AND ledger=$3`+later)
		}
	}
	var totals []string
	for _, r := range w.rules[l.name] {
		if w.compares(l, &r) {
			totals = append(totals, r.name)
		}
	}
	if len(totals) > 0 {
		// $2 is named for a store that wants the type of each argument
		queries = append(queries, `SELECT account AS v FROM loom_ledger_total_rules WHERE service=$1 AND CAST($2 AS text) IS NOT NULL AND ledger=$3`+later+` AND total IN (`+args.list(totals)+`)`)
	}
	if len(queries) == 0 {
		return "", false, nil
	}
	return firstOf(ctx, q, args, queries...)
}

// nextTotal is the next name of a total that has rows.
func (w *ledgerWalk) nextTotal(ctx context.Context, q querier, l ledgerOf, last *string) (string, bool, error) {
	args := sqlArgs{w.c.reg.Service, l.namespace, l.name}
	later := past(&args, last)("total") + w.c.ofText("total")
	var queries []string
	for _, table := range totalTables {
		queries = append(queries, `SELECT total AS v FROM `+w.from(table)+` WHERE service=$1 AND namespace=$2 AND ledger=$3`+later)
	}
	return firstOf(ctx, q, args, queries...)
}

// compares says whether a total can be compared, and is to be.
func (w *ledgerWalk) compares(l ledgerOf, r *totalRule) bool {
	return r.filled && w.total(l.name, r.name)
}

// rulesOn are the totals to compare on accounts of that name.
func (w *ledgerWalk) rulesOn(l ledgerOf, account string) (rules []totalRule) {
	for _, r := range w.rules[l.name] {
		if r.account == account && w.compares(l, &r) {
			rules = append(rules, r)
		}
	}
	return rules
}

// kept64 is a number as a table has it. SQLite may have one that is not whole, if something
// other than Loom wrote it: odd is that one, and is equal to no number that Loom writes.
type kept64 struct {
	n   int64
	odd string
}

func (k *kept64) Scan(v any) error {
	if n, ok := v.(int64); ok {
		*k = kept64{n: n}
		return nil
	}
	if raw, ok := v.([]byte); ok {
		v = string(raw)
	}
	*k = kept64{odd: fmt.Sprintf("%v, which is no whole number", v)}
	return nil
}

func (k kept64) String() string {
	if k.odd != "" {
		return k.odd
	}
	return strconv.FormatInt(k.n, 10)
}

// sum128 adds up numbers of 64 bits. Entries that something has changed may add up to more
// than 64 bits hold, and 2^63 of them do not reach the end of 128.
type sum128 struct {
	hi int64
	lo uint64
}

// add adds a number, and nothing for one that is not whole: that entry differs from its step.
func (s *sum128) add(k kept64) {
	var carry uint64
	s.lo, carry = bits.Add64(s.lo, uint64(k.n), 0)
	s.hi += k.n>>63 + int64(carry)
}

func (s *sum128) plus(o sum128) {
	var carry uint64
	s.lo, carry = bits.Add64(s.lo, o.lo, 0)
	s.hi += o.hi + int64(carry)
}

func (s sum128) kept() kept64 {
	if s.hi != int64(s.lo)>>63 {
		return kept64{odd: "more than 64 bits hold"}
	}
	return kept64{n: int64(s.lo)}
}

// counterNames are the columns of ledgerCounters, in the order of its list.
var counterNames = [6]string{"available", "balance", "pending_in", "pending_out", "moved_in", "moved_out"}

const counterColumns = `available, balance, pending_in, pending_out, moved_in, moved_out`

type keptCounters [6]kept64

func (n *keptCounters) into() []any {
	into := make([]any, len(n))
	for i := range n {
		into[i] = &n[i]
	}
	return into
}

// saidOf is a row in words, with those that differ from the other row alone. Without another row it
// is all of them.
func saidOf(names []string, row, other []string) string {
	var said []string
	for i, name := range names {
		if other == nil || row[i] != other[i] {
			said = append(said, name+" "+row[i])
		}
	}
	return strings.Join(said, ", ")
}

func (n *keptCounters) words() []string {
	out := make([]string, len(n))
	for i := range n {
		out[i] = n[i].String()
	}
	return out
}

func microsTime(us int64) time.Time { return time.UnixMicro(us).UTC() }

func microsWord(us int64) string { return microsTime(us).Format(time.RFC3339Nano) }

// accountUnit is a balance of an account name.
type accountUnit struct {
	id   uuid.UUID
	unit string
}

func byAccountUnit(a, b accountUnit) int {
	if c := slices.Compare(a.id[:], b.id[:]); c != 0 {
		return c
	}
	return strings.Compare(a.unit, b.unit)
}

const ledgerAccountKey = `service=$1 AND namespace=$2 AND ledger=$3 AND account=$4`

// accountRange is some accounts of one name, from an id to another one. If after is set it leaves out the
// units up to that one, and with last those that come after it.
type accountRange struct {
	l           ledgerOf
	account     string
	from, to    uuid.UUID
	after, last *accountUnit
}

// units is the condition for the units in the range. The database compares them as it sorts them.
func (r *accountRange) units(args *sqlArgs) string {
	is := ` AND account_id>=` + args.add(r.from) + ` AND account_id<=` + args.add(r.to)
	if r.after != nil {
		is += ` AND (account_id, unit) > (` + args.add(r.after.id) + `,` + args.add(r.after.unit) + `)`
	}
	if r.last != nil {
		is += ` AND (account_id, unit) <= (` + args.add(r.last.id) + `,` + args.add(r.last.unit) + `)`
	}
	return is
}

// entrySums adds up the entries in the range, by unit. If there are more units than walkUnits, it
// adds up the first of these and sets the last of the range to where it has come.
func (w *ledgerWalk) entrySums(ctx context.Context, q querier, r *accountRange) (map[accountUnit]*[6]sum128, error) {
	args := sqlArgs{w.c.reg.Service, r.l.namespace, r.l.name, r.account}
	rows, err := q.Query(ctx, `SELECT account_id, unit, `+counterColumns+` FROM `+w.from(&entryTable)+` WHERE `+ledgerAccountKey+r.units(&args)+` ORDER BY account_id, unit`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sums := map[accountUnit]*[6]sum128{}
	var of, last accountUnit
	var n keptCounters
	into := append([]any{&of.id, &of.unit}, n.into()...)
	for rows.Next() {
		if err := rows.Scan(into...); err != nil {
			return nil, err
		}
		sum := sums[of]
		if sum == nil {
			if len(sums) == walkUnits {
				r.last = &last
				return sums, nil
			}
			sum = new([6]sum128)
			sums[of], last = sum, of
		}
		for i := range n {
			sum[i].add(n[i])
		}
	}
	return sums, rows.Err()
}

// nextAccounts are the next ids of accounts of that name, of all tables that are compared.
func (w *ledgerWalk) nextAccounts(ctx context.Context, q querier, a *accountWalk) (ids []uuid.UUID, err error) {
	args := sqlArgs{w.c.reg.Service, a.l.namespace, a.l.name, a.account}
	later := "" // an account without an id has the smallest one there is
	if a.past != nil {
		later = ` AND account_id>` + args.add(*a.past)
	}
	page := func(table *keptTable, is string) string {
		return fmt.Sprintf(`SELECT DISTINCT account_id FROM %s WHERE service=$1 AND namespace=$2 AND ledger=$3 AND %s%s ORDER BY account_id LIMIT %d`, w.from(table), is, later, walkAccounts)
	}
	queries := []string{page(&entryTable, "account=$4")}
	if w.balances {
		queries = append(queries, page(&balanceTable, "account=$4"))
	}
	for _, r := range a.rules {
		is := "total=" + args.add(r.name)
		for _, table := range totalTables {
			queries = append(queries, page(table, is))
		}
	}
	for i := range queries {
		queries[i] = fmt.Sprintf("SELECT * FROM (%s) AS q%d", queries[i], i)
	}
	rows, err := q.Query(ctx, fmt.Sprintf(`SELECT account_id FROM (%s) AS q ORDER BY account_id LIMIT %d`, strings.Join(queries, " UNION "), walkAccounts), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// accountWalk is how far the accounts of one name have been compared: hundred by hundred, first
// their balances and then one total after the other, and of each as many units at a time as are kept.
type accountWalk struct {
	l       ledgerOf
	account string
	rules   []totalRule

	past  *uuid.UUID    // the last account of the hundred before
	some  *accountRange // the hundred that is being compared, nil before it is read
	ended bool          // no account comes after these
	part  int           // 0 is the balances, and then the rules
	done  bool
}

// compareAccounts compares the next units of the accounts: their balances, or one of their totals, with their
// entries.
func (w *ledgerWalk) compareAccounts(ctx context.Context, q querier, a *accountWalk) error {
	if a.some == nil {
		ids, err := w.nextAccounts(ctx, q, a)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			a.done = true
			return nil
		}
		a.some = &accountRange{l: a.l, account: a.account, from: ids[0], to: ids[len(ids)-1]}
		a.past, a.ended, a.part = &a.some.to, len(ids) < walkAccounts, 0
	}
	a.some.last = nil
	if a.part > 0 {
		r := &a.rules[a.part-1]
		if err := w.compareTotal(ctx, q, a.some, r); err != nil {
			return fmt.Errorf("total %s: %w", r.name, err)
		}
	} else if w.balances {
		if err := w.compareBalances(ctx, q, a.some); err != nil {
			return err
		}
	}
	if a.some.after = a.some.last; a.some.last != nil {
		return nil // there are more units
	}
	if a.part++; a.part > len(a.rules) {
		a.some, a.done = nil, a.ended
	}
	return nil
}

// compareBalances compares the balances in the range, or the first of them, and then sets its last.
func (w *ledgerWalk) compareBalances(ctx context.Context, q querier, r *accountRange) error {
	key := sqlArgs{w.c.reg.Service, r.l.namespace, r.l.name, r.account}
	// a page ends earlier if there are more balances than units in the entries
	args := slices.Clone(key)
	var most accountUnit
	err := q.QueryRow(ctx, `SELECT account_id, unit FROM `+w.from(&balanceTable)+` WHERE `+ledgerAccountKey+r.units(&args)+fmt.Sprintf(` ORDER BY account_id, unit LIMIT 1 OFFSET %d`, walkUnits), args...).
		Scan(&most.id, &most.unit)
	if err == nil {
		r.last = &most
	} else if !errors.Is(err, ErrNoRows) {
		return err
	}
	sums, err := w.entrySums(ctx, q, r)
	if err != nil {
		return err
	}
	w.proof.Balances += int64(len(sums))
	differs := func(kind string, of accountUnit, has, want string) error {
		return w.found(LedgerDifference{Kind: kind, Namespace: r.l.namespace, Ledger: r.l.name, Account: r.account, AccountID: of.id, Unit: of.unit, Has: has, Want: want})
	}
	args = slices.Clone(key)
	rows, err := q.Query(ctx, `SELECT account_id, unit, held IS NOT NULL, `+counterColumns+` FROM `+w.from(&balanceTable)+` WHERE `+ledgerAccountKey+r.units(&args)+` ORDER BY account_id, unit`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var of accountUnit
		var held bool
		var has keptCounters
		if err := rows.Scan(append([]any{&of.id, &of.unit, &held}, has.into()...)...); err != nil {
			return err
		}
		if held {
			if err := differs(DiffersHeld, of, "a rebuild holds it, or was stopped", "loom ledger rebuild puts it right"); err != nil {
				return err
			}
		}
		sum := sums[of]
		delete(sums, of)
		if sum == nil {
			if err := differs(DiffersBalance, of, saidOf(counterNames[:], has.words(), nil), ""); err != nil {
				return err
			}
			continue
		}
		if want := keptSums(sum); want != has {
			if err := differs(DiffersBalance, of, saidOf(counterNames[:], has.words(), want.words()), saidOf(counterNames[:], want.words(), has.words())); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, of := range sortedKeys(sums, byAccountUnit) {
		want := keptSums(sums[of])
		if err := differs(DiffersBalance, of, "", saidOf(counterNames[:], want.words(), nil)); err != nil {
			return err
		}
	}
	return nil
}

func keptSums(sums *[6]sum128) (n keptCounters) {
	for i := range sums {
		n[i] = sums[i].kept()
	}
	return n
}

func sortedKeys[K comparable, V any](m map[K]V, by func(a, b K) int) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, by)
	return keys
}

// compareUnits compares the sum of all balances of each unit with zero.
func (w *ledgerWalk) compareUnits(ctx context.Context, q querier, l ledgerOf) error {
	rows, err := q.Query(ctx, `SELECT unit, `+strings.Join(ledgerPartSums("balance"), ", ")+` FROM `+w.from(&balanceTable)+`
		WHERE service=$1 AND namespace=$2 AND ledger=$3 GROUP BY unit ORDER BY unit`, w.c.reg.Service, l.namespace, l.name)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var unit string
		var parts [ledgerParts]int64
		into := []any{&unit}
		for i := range parts {
			into = append(into, &parts[i])
		}
		if err := rows.Scan(into...); err != nil {
			return err
		}
		if sum := ledgerSum(parts); sum.Sign() != 0 {
			if err := w.found(LedgerDifference{Kind: DiffersUnit, Namespace: l.namespace, Ledger: l.name, Unit: unit,
				Has: "all balances add up to " + sum.String(), Want: "0"}); err != nil {
				return err
			}
		}
	}
	return rows.Err()
}

// totalYear is a year of a total of an account name.
type totalYear struct {
	accountUnit
	year int
}

func byTotalYear(a, b totalYear) int {
	if c := byAccountUnit(a.accountUnit, b.accountUnit); c != 0 {
		return c
	}
	return a.year - b.year
}

// yearSteps is what steps add to one year: their sums, and a fingerprint of all that their rows
// say. Two that have the same steps have the same one, in whatever order these were read. So the steps of
// an account are compared without keeping them.
type yearSteps struct {
	steps             int64
	counted, takenOff sum128
	print             [4]uint64
}

// compareTotal compares a total of the accounts in the range, or of the first units of it, and then sets its last.
func (w *ledgerWalk) compareTotal(ctx context.Context, q querier, r *accountRange, rule *totalRule) error {
	want, err := w.countYears(ctx, q, r, rule)
	if err != nil {
		return err
	}
	w.proof.Totals += int64(len(want))
	type sums struct{ counted, takenOff kept64 }
	differs := func(y totalYear, row *sums, are yearSteps) error {
		of := want[y]
		delete(want, y)
		right := sums{of.counted.kept(), of.takenOff.kept()}
		if (row != nil) == (of.steps > 0) && (row == nil || *row == right) && are == of {
			return nil
		}
		words := func(s sums) string { return fmt.Sprintf("counted %s, taken off %s", s.counted, s.takenOff) }
		d := LedgerDifference{Kind: DiffersTotal, Namespace: r.l.namespace, Ledger: r.l.name, Account: r.account, AccountID: y.id, Unit: y.unit, Total: rule.name, Year: &y.year}
		if of.steps > 0 {
			d.Want = fmt.Sprintf("%s, by %d steps", words(right), of.steps)
		}
		if row != nil {
			d.Has = words(*row)
		}
		if are != of && are.steps > 0 {
			d.Has = strings.TrimPrefix(fmt.Sprintf("%s; by its %d steps, of which one or more differ, %s", d.Has, are.steps, words(sums{are.counted.kept(), are.takenOff.kept()})), "; ")
		} else if are != of {
			d.Has = strings.TrimPrefix(d.Has+"; and no steps", "; and ")
		}
		return w.found(d)
	}

	// the steps of a year and then its row, one year after the other: no more than one of them is kept
	args := sqlArgs{w.c.reg.Service, r.l.namespace, r.l.name, rule.name}
	in := ` WHERE service=$1 AND namespace=$2 AND ledger=$3 AND total=$4` + r.units(&args)
	rows, err := q.Query(ctx, `
		SELECT account_id, unit, year, 0 AS part, counted, taken_off, global_seq, transfer_id, version, step, at, counts_from, recorded_at FROM `+w.from(&totalStepTable)+in+`
		UNION ALL SELECT account_id, unit, year, 1, counted, taken_off, 0, account_id, 0, '', NULL, NULL, NULL FROM `+w.from(&totalTable)+in+`
		ORDER BY account_id, unit, year, part`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var of *totalYear
	var row *sums
	var are yearSteps
	for rows.Next() {
		var y totalYear
		var part int
		var s yearStep
		var at, countsFrom, recordedAt *time.Time
		if err := rows.Scan(&y.id, &y.unit, &y.year, &part, &s.counted, &s.takenOff, &s.seq, &s.transfer, &s.version, &s.step, &at, &countsFrom, &recordedAt); err != nil {
			return err
		}
		if of != nil && *of != y {
			if err := differs(*of, row, are); err != nil {
				return err
			}
			row, are = nil, yearSteps{}
		}
		of = &y
		if part == 1 {
			row = &sums{s.counted, s.takenOff}
			continue
		}
		s.at, s.countsFrom, s.recordedAt = *at, *countsFrom, *recordedAt
		are.add(&s)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if of != nil {
		if err := differs(*of, row, are); err != nil {
			return err
		}
	}
	for _, y := range sortedKeys(want, byTotalYear) {
		if err := differs(y, nil, yearSteps{}); err != nil {
			return err
		}
	}
	return nil
}

// yearStep is a step that a total counts, or that takes off from what it has counted.
type yearStep struct {
	seq                        int64
	transfer                   uuid.UUID
	version                    int
	step                       string
	counted, takenOff          kept64
	at, countsFrom, recordedAt time.Time
}

func (y *yearSteps) add(s *yearStep) {
	y.steps++
	y.counted.add(s.counted)
	y.takenOff.add(s.takenOff)
	print := sha256.Sum256(fmt.Appendf(nil, "%d %s %d %q %s %s %d %d %d", s.seq, s.transfer, s.version, s.step, s.counted, s.takenOff,
		s.at.UnixMicro(), s.countsFrom.UnixMicro(), s.recordedAt.UnixMicro()))
	for i := range y.print {
		y.print[i] += binary.BigEndian.Uint64(print[8*i:])
	}
}

// countYears works out from the entries what a total of the accounts in the range has to be. It reads each entry
// once, by transfer: the one that counts, and after it those that take off. A join would find the same, and
// PostgreSQL may read the whole ledger again for each row of it until it has statistics, as after a restore.
// With more years than walkUnits it ends after the unit in which it has these, and sets the last of the range.
func (w *ledgerWalk) countYears(ctx context.Context, q querier, r *accountRange, rule *totalRule) (map[totalYear]yearSteps, error) {
	z, err := zone.Load(rule.zone)
	if err != nil {
		return nil, err
	}
	args := sqlArgs{w.c.reg.Service, r.l.namespace, r.l.name, r.account}
	is, amount := rule.counted()
	rows, err := q.Query(ctx, `SELECT n.account_id, n.unit, n.global_seq, n.transfer_id, n.version, n.step, n.at, n.counts_from, n.recorded_at, n.balance, `+amount+`,
			n.transfer IN (`+args.list(rule.transfers)+`) AND `+is+`
		FROM `+w.fromAs(&entryTable, "n")+` WHERE `+ledgerAccountKey+r.units(&args)+` ORDER BY n.account_id, n.unit, n.transfer_id, n.version`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	years := map[totalYear]yearSteps{}
	var unit accountUnit
	var counted struct { // the last entry that counts
		of       accountUnit
		transfer uuid.UUID
		year     int
	}
	for rows.Next() {
		var y totalYear
		var s yearStep
		var balance, amount kept64
		var counts bool
		if err := rows.Scan(&y.id, &y.unit, &s.seq, &s.transfer, &s.version, &s.step, &s.at, &s.countsFrom, &s.recordedAt, &balance, &amount, &counts); err != nil {
			return nil, err
		}
		if y.accountUnit != unit && len(years) >= walkUnits {
			r.last = &unit
			return years, nil
		}
		unit = y.accountUnit
		switch {
		case counts:
			s.counted = amount
			counted.of, counted.transfer, counted.year = unit, s.transfer, z.Year(s.countsFrom)
		case unit == counted.of && s.transfer == counted.transfer && balance.n < 0:
			s.takenOff = kept64{n: -balance.n}
		default:
			continue
		}
		y.year = counted.year
		sum := years[y]
		sum.add(&s)
		years[y] = sum
	}
	return years, rows.Err()
}
