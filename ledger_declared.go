package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/zone"
)

// What the store declares of its ledgers may be damaged like all else. So verify and rebuild do not take one table's word
// for what another one has: a ledger is there if any table names it, and it has totals if there are rows of any.

// declaredLedger is what the store declares of a ledger.
type declaredLedger struct {
	// def is by the store: the name, the unit and the accounts.
	def LedgerDef
	// forms are those in which its transfers were ever declared, by the name of the transfer.
	forms map[string][]*transferForm
	// build is what this build declares of it, nil for nothing. knows is whether it is as new as the newest that
	// the store has seen: an older one may declare a transfer in a way that Migrate has not kept.
	build *LedgerDef
	knows bool
	rules []totalRule
	// flag is loom_ledgers.totals in words, and wrongFlag that it does not say whether there are rules.
	flag      string
	wrongFlag bool
	// wrong is what else is wrong, by what the table has and what it should have.
	wrong [][2]string
}

func (l *declaredLedger) account(name string) *LedgerAccountDef {
	for i := range l.def.Accounts {
		if l.def.Accounts[i].Name == name {
			return &l.def.Accounts[i]
		}
	}
	return nil
}

// currencyUnit is the unit of a ledger whose transfers each say their own (schema.CurrencyUnit).
const currencyUnit = "currency"

// wholeOf is a whole number as a store gives it. SQLite may have anything there.
func wholeOf(v any) (n int64, ok bool) {
	switch v := v.(type) {
	case int64:
		return v, true
	case int32:
		return int64(v), true
	}
	return 0, false
}

// flagOf is a boolean as a store gives it.
func flagOf(v any) (is, ok bool) {
	if is, ok := v.(bool); ok {
		return is, true
	}
	n, ok := wholeOf(v)
	return n == 1, ok && (n == 0 || n == 1)
}

// declaredLedgers reads the declaration of each ledger, or of that one, in the order of their names. totals is whether the store has
// the tables of the totals, whatever loom_ledgers says.
func (c *Client) declaredLedgers(ctx context.Context, q querier, only string) (ledgers []*declaredLedger, totals bool, err error) {
	// a statement that names a table which is not there would end the transaction of PostgreSQL
	var ledgersThere, totalsThere bool
	if err := q.QueryRow(ctx, `SELECT to_regclass('loom_ledgers') IS NOT NULL OR to_regclass('loom_ledger_accounts') IS NOT NULL,
		to_regclass('loom_ledger_total_rules') IS NOT NULL OR to_regclass('loom_ledger_totals') IS NOT NULL OR to_regclass('loom_ledger_total_steps') IS NOT NULL`).Scan(&ledgersThere, &totalsThere); err != nil {
		return nil, false, err
	}
	if !ledgersThere {
		return nil, false, errNoLedger
	}
	totals = totalsThere
	if err := c.checkDeclared(ctx, q, totals); err != nil {
		return nil, false, err
	}
	by := map[string]*declaredLedger{}
	of := func(name string) *declaredLedger {
		if by[name] == nil {
			by[name] = &declaredLedger{def: LedgerDef{Name: name}, build: c.reg.ledger(name), flag: "no row"}
		}
		return by[name]
	}
	args := []any{c.reg.Service, only}
	rows, err := q.Query(ctx, `SELECT ledger, account, has_id FROM loom_ledger_accounts WHERE service=$1 AND ($2='' OR ledger=$2) ORDER BY ledger, account`, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var ledger, account string
		var hasID any
		if err := rows.Scan(&ledger, &account, &hasID); err != nil {
			return nil, false, err
		}
		l, a := of(ledger), LedgerAccountDef{Name: account}
		var ok bool
		if a.HasID, ok = flagOf(hasID); !ok {
			l.wrong = append(l.wrong, [2]string{fmt.Sprintf("has_id %q of account %s", wordOf(hasID), account), "true or false"})
		}
		l.def.Accounts = append(l.def.Accounts, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if err := c.keptForms(ctx, q, of, args); err != nil {
		return nil, false, err
	}
	if totals {
		names, err := c.namesOf(ctx, q, `SELECT DISTINCT ledger FROM loom_ledger_total_rules WHERE service=$1 AND ($2='' OR ledger=$2)`, args...)
		if err != nil {
			return nil, false, err
		}
		for _, name := range names {
			if of(name).rules, err = c.keptTotals(ctx, q, name); err != nil {
				return nil, false, err
			}
		}
	}
	there, err := c.declaredRows(ctx, q, of, args)
	if err != nil {
		return nil, false, err
	}
	for _, name := range sortedKeys(by, strings.Compare) {
		l := by[name]
		if !there[name] {
			l.def.UnitPerTransfer = true // nobody can say which it is
			l.wrong = append(l.wrong, [2]string{"", "a row in loom_ledgers, which says its unit and scale"})
		}
		if len(l.def.Accounts) == 0 {
			l.wrong = append(l.wrong, [2]string{"no account in loom_ledger_accounts", "two or more"})
		}
		l.checkRules()
		l.checkForms(c.reg)
		if l.build != nil {
			if err := c.checkBuild(ctx, q, l, there[name]); err != nil {
				return nil, false, err
			}
		}
		ledgers = append(ledgers, l)
	}
	return ledgers, totals, nil
}

func (c *Client) namesOf(ctx context.Context, q querier, query string, args ...any) (names []string, err error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// declaredRows reads loom_ledgers, and answers which ledgers have a row there.
func (c *Client) declaredRows(ctx context.Context, q querier, of func(string) *declaredLedger, args []any) (there map[string]bool, err error) {
	rows, err := q.Query(ctx, `SELECT name, unit, scale, release, totals FROM loom_ledgers WHERE service=$1 AND ($2='' OR name=$2)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	there = map[string]bool{}
	for rows.Next() {
		var name string
		var unit, scale, release, totals any
		if err := rows.Scan(&name, &unit, &scale, &release, &totals); err != nil {
			return nil, err
		}
		l := of(name)
		there[name] = true
		wrong := func(column string, has any, want string) {
			l.wrong = append(l.wrong, [2]string{fmt.Sprintf("%s %q", column, wordOf(has)), want})
		}
		var ok bool
		if l.def.Unit, ok = unit.(string); !ok || l.def.Unit == "" || l.def.Unit != strings.TrimSpace(l.def.Unit) {
			wrong("unit", unit, "the name of a unit")
			l.def.Unit = currencyUnit // so that not each step is one that is wrong too
		}
		l.def.UnitPerTransfer = l.def.Unit == currencyUnit
		if n, ok := wholeOf(scale); !ok || n < 0 || n > 8 {
			wrong("scale", scale, "a number from 0 to 8")
		} else {
			l.def.Scale = int(n)
		}
		n, ok := wholeOf(release)
		if !ok || n < 0 {
			wrong("release", release, "the release of a build")
		}
		l.knows = l.build != nil && ok && (c.release == 0 || c.release >= n)
		is, ok := flagOf(totals)
		l.flag, l.wrongFlag = wordOf(totals), !ok || is != (len(l.rules) > 0)
	}
	return there, rows.Err()
}

// checkRules finds what no declaration of a total says.
func (l *declaredLedger) checkRules() {
	for i := range l.rules {
		r := &l.rules[i]
		if r.step != TransferPending && r.step != TransferSettled {
			l.wrong = append(l.wrong, [2]string{fmt.Sprintf("total %s counts step %q", r.name, r.step), "pending or settled"})
		}
		if len(l.def.Accounts) > 0 && l.account(r.account) == nil {
			l.wrong = append(l.wrong, [2]string{fmt.Sprintf("total %s on account %q", r.name, r.account), "an account of the ledger"})
		}
		if _, err := zone.Load(r.zone); err != nil {
			l.wrong = append(l.wrong, [2]string{fmt.Sprintf("total %s: %v", r.name, err), "a time zone"})
		}
	}
}

// checkBuild compares the declaration with that of this build. Unit and scale never change once a transfer is posted, and a
// total never does.
func (c *Client) checkBuild(ctx context.Context, q querier, l *declaredLedger, there bool) error {
	if there && len(l.wrong) == 0 && (l.def.Unit != l.build.Unit || l.def.Scale != l.build.Scale) {
		posted, err := c.ledgerPosted(ctx, q, l.build)
		if err != nil {
			return err
		}
		if posted {
			l.wrong = append(l.wrong, [2]string{fmt.Sprintf("unit %s with %d decimals", l.def.Unit, l.def.Scale),
				fmt.Sprintf("%s with %d, as this build declares", l.build.Unit, l.build.Scale)})
			l.def.UnitPerTransfer = true
		}
	}
	for i := range l.rules {
		if d := l.build.total(l.rules[i].name); d != nil {
			if err := l.rules[i].differs(d); err != nil {
				l.wrong = append(l.wrong, [2]string{err.Error(), "the total as it was declared first"})
			}
		}
	}
	return nil
}

// setTotalsFlags sets loom_ledgers.totals right, before a total is written again: a transfer counts
// itself only where it is set.
func (r *ledgerRepair) setTotalsFlags(ctx context.Context) error {
	for _, name := range sortedKeys(r.declared, strings.Compare) {
		if !r.declared[name].wrongFlag || r.broken[name] {
			continue
		}
		if err := r.c.underLogLock(ctx, func(tx Tx) error {
			// what is there under the lock decides: Migrate may have declared one meanwhile
			now, _, err := r.c.declaredLedgers(ctx, tx, name)
			if err != nil || len(now) != 1 || !now[0].wrongFlag {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE loom_ledgers SET totals=$3 WHERE service=$1 AND name=$2`, r.c.reg.Service, name, len(now[0].rules) > 0)
			return err
		}); err != nil {
			return fmt.Errorf("whether ledger %s has totals: %w", name, err)
		}
	}
	return nil
}

// stepTypes are the events of the steps of a ledger. They are by its name, as the generator has them.
func stepTypes(ledger string) map[string]TransferState {
	return map[string]TransferState{
		ledger + "Pending": TransferPending, ledger + "Settled": TransferSettled, ledger + "Failed": TransferFailed, ledger + "Returned": TransferReturned,
	}
}

// strays finds steps that stand in the log where no transfer looks for them: under another aggregate type than that of
// their ledger, or of no service. An aggregate of an older schema may have had an event of that name, so only one that
// looks like a step is one.
func (w *ledgerWalk) strays(ctx context.Context) error {
	of := map[string]string{} // the ledger of each type
	for _, ledger := range w.kept {
		for name := range stepTypes(ledger) {
			of[name] = ledger
		}
	}
	var elsewhere []string
	var types sqlArgs
	for i, ledger := range w.kept {
		if i == 0 {
			types = sqlArgs{"", int64(0)}
		}
		elsewhere = append(elsewhere, `type IN (`+types.list(slices.Sorted(maps.Keys(stepTypes(ledger))))+`) AND aggregate_type<>`+types.add(ledger))
	}
	for _, service := range []string{w.c.reg.Service, ""} {
		if err := w.straysOf(ctx, service, of, `(`+strings.Join(elsewhere, " OR ")+` OR $1='')`, types); err != nil {
			return err
		}
	}
	return nil
}

// straysOf reads the steps in the log of one service for which is, whose first two arguments are the service and the last position that was read.
func (w *ledgerWalk) straysOf(ctx context.Context, service string, of map[string]string, is string, args sqlArgs) error {
	args = slices.Clone(args)
	args[0] = service
	names := args.list(sortedKeys(of, strings.Compare))
	for last := int64(math.MinInt64); ; { // also before the first place that Loom gives
		n := 0
		args[1] = last
		if err := w.page(func(q querier) error {
			events, err := w.c.queryEvents(ctx, q, `SELECT `+eventColumns+` FROM `+w.from(&eventTable)+`
				WHERE service=$1 AND global_seq>$2 AND type IN (`+names+`) AND `+is+`
				ORDER BY global_seq LIMIT `+fmt.Sprint(walkSteps), args...)
			if err != nil {
				return err
			}
			n = len(events)
			for _, evt := range events {
				last = evt.GlobalSeq
				ledger := of[evt.Type]
				if !strayStep(evt) {
					continue
				}
				if err := w.found(LedgerDifference{Kind: DiffersLog, Namespace: evt.Namespace, Ledger: ledger, TransferID: evt.AggregateID, Version: evt.Version, GlobalSeq: evt.GlobalSeq,
					Has: fmt.Sprintf("a %s of aggregate type %q of service %q, where nothing finds it", evt.Type, evt.AggregateType, service), Want: fmt.Sprintf("aggregate type %q of service %q", ledger, w.c.reg.Service)}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil || n < walkSteps {
			return err
		}
	}
}

// strayStep reports whether an event with the type of a step, which is not in the stream of its ledger, is a step all the same. One of another
// service is not, which may have a ledger of the same name.
func strayStep(evt *Event) bool {
	return !strings.HasPrefix(evt.AggregateType, anothersStream) && looksLikeStep(evt.raw)
}

// looksLikeStep reports whether the content of an event is that of a step, also of one that is damaged: it has half of the fields that every
// step has, or it is none that an aggregate could have.
func looksLikeStep(raw json.RawMessage) bool {
	var has map[string]json.RawMessage
	if json.Unmarshal(raw, &has) != nil || has == nil {
		return true
	}
	of, n := []string{"transfer", "from", "from_id", "to", "to_id", "unit", "amount", "at", "counts_from", "replaces"}, 0
	for _, name := range of {
		if _, there := has[name]; there {
			n++
		}
	}
	return 2*n >= len(of)
}

// orphan is an entry that no step at its place has written.
type orphan struct {
	stepKey
	seq int64
}

// orphans looks for the steps of such entries in a page, some at a time.
func (w *ledgerWalk) orphans(ctx context.Context, q querier, p *stepPage, in string, args sqlArgs) error {
	for last := (*orphan)(nil); ; {
		args, later := slices.Clone(args), ""
		if last != nil {
			later = ` AND (transfer_id, version, global_seq) > (` + args.add(last.id) + `,` + args.add(last.version) + `,` + args.add(last.seq) + `)`
		}
		rows, err := q.Query(ctx, `SELECT DISTINCT transfer_id, version, global_seq FROM `+w.from(&entryTable)+` WHERE `+transferKey+in+later+
			fmt.Sprintf(` ORDER BY transfer_id, version, global_seq LIMIT %d`, walkSteps), args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		var some []orphan
		n := 0
		for ; rows.Next(); n++ {
			var o orphan
			if err := rows.Scan(&o.id, &o.version, &o.seq); err != nil {
				return err
			}
			last = &o
			if _, logged := p.steps[o.stepKey]; !logged && !p.unread[o.stepKey] {
				some = append(some, o)
			}
		}
		rows.Close()
		if err := errors.Join(rows.Err(), w.elsewhere(ctx, q, p.l, some)); err != nil || n < walkSteps {
			return err
		}
	}
}

// elsewhere finds what the log has of the transfers of some entries that no step has written. An entry whose place in the log has a sound step was
// changed itself. Any other one is lost only if the log has no event with the id of its transfer: whatever such an event is called and says,
// it may be the step, and without its entry money that was spent would come back. If the id cannot be read, any event at the place of the entry is one.
func (w *ledgerWalk) elsewhere(ctx context.Context, q querier, l ledgerOf, orphans []orphan) error {
	sound := map[int64]bool{}
	reported := map[int64]bool{} // by the walk or by strays, for this ledger
	read := func(seqs map[int64]bool) error {
		if len(seqs) == 0 {
			return nil
		}
		args := sqlArgs{w.c.reg.Service}
		var in []string
		for seq := range seqs {
			in = append(in, args.add(seq))
		}
		is := ""
		if form := w.c.rowForm(&eventTable); form != "" {
			is = " AND " + form
		}
		events, err := w.c.queryEvents(ctx, q, `SELECT `+eventColumns+` FROM loom_events WHERE service=$1 AND global_seq IN (`+strings.Join(in, ",")+`)`+is, args...)
		for _, evt := range events {
			if w.ledgers[evt.AggregateType] != nil {
				_, _, err := w.reader(evt.AggregateType).content(evt)
				sound[evt.GlobalSeq], reported[evt.GlobalSeq] = err == nil, err != nil && evt.AggregateType == l.name
			} else if _, is := stepTypes(l.name)[evt.Type]; is && w.log {
				reported[evt.GlobalSeq] = strayStep(evt)
			}
		}
		return err
	}
	at := map[int64]bool{}
	for _, o := range orphans {
		at[o.seq] = true
	}
	if err := read(at); err != nil {
		return err
	}
	orphans = slices.DeleteFunc(orphans, func(o orphan) bool { return sound[o.seq] })
	if len(orphans) == 0 {
		return nil
	}

	// the event with the version of the entry, or else the first one of the transfer
	type event struct {
		seq                    int64
		service, stream, named string
		version                int64
	}
	found := map[orphan]event{}
	args, id := sqlArgs{}, "aggregate_id"
	if w.c.pool == nil {
		id = "lower(CAST(aggregate_id AS text))"
	}
	ids := map[uuid.UUID][]orphan{}
	for _, o := range orphans {
		ids[o.id] = append(ids[o.id], o)
	}
	var in, places []string
	for of, some := range ids {
		if in = append(in, args.add(of)); of == uuid.Nil {
			for _, o := range some {
				places = append(places, args.add(o.seq))
			}
		}
	}
	is := id + ` IN (` + strings.Join(in, ",") + `)`
	if len(places) > 0 {
		is += ` OR global_seq IN (` + strings.Join(places, ",") + `)`
	}
	rows, err := q.Query(ctx, `SELECT global_seq, CAST(service AS text), CAST(aggregate_type AS text), CAST(type AS text), CAST(version AS bigint), CAST(`+id+` AS text)
		FROM loom_events WHERE `+is+` ORDER BY global_seq`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var e event
		var id string
		if err := rows.Scan(&e.seq, &e.service, &e.stream, &e.named, &e.version, &id); err != nil {
			return err
		}
		transfer, _ := uuid.Parse(id)
		for _, o := range slices.Concat(ids[transfer], ids[uuid.Nil]) {
			if o.id == uuid.Nil && o.seq != e.seq {
				continue
			}
			if was, there := found[o]; !there || was.version != int64(o.version) && e.version == int64(o.version) {
				found[o] = e
			}
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	chosen := map[int64]bool{}
	for _, e := range found {
		chosen[e.seq] = true
	}
	if err := read(chosen); err != nil {
		return err
	}
	for _, o := range orphans {
		e, there := found[o]
		if _, read := sound[e.seq]; !there || reported[e.seq] || !read && w.forms && w.ledgers[l.name] != nil && e.service == w.c.reg.Service && e.stream == l.name {
			continue // the last is one in a form that Loom does not write
		}
		reported[e.seq] = true
		if err := w.found(LedgerDifference{Kind: DiffersLog, Namespace: l.namespace, Ledger: l.name, TransferID: o.id, Version: o.version, GlobalSeq: e.seq,
			Has:  fmt.Sprintf("a %s of aggregate type %q of service %q as event %d of this transfer, and entries that no step has written", e.named, e.stream, e.service, e.version),
			Want: "the step that has written them"}); err != nil {
			return err
		}
	}
	return nil
}
