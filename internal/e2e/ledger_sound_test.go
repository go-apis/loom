package e2e_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// damagedStep is a step in the log of soundLog, whose content and columns are damaged.
type damagedStep struct {
	event   any // the generated event, whose fields are those of the step
	step    string
	version int
	// only is a transfer that has no other step. No later one repeats its declared fields.
	only bool
}

var damagedSteps = map[string]damagedStep{
	"what was bought":   {booksgen.CreditsSettled{}, "bought", 1, true},
	"what was spent":    {booksgen.CreditsSettled{}, "spent", 1, true},
	"instant":           {booksgen.PayoutsSettled{}, "fee", 1, true},
	"pending":           {booksgen.PayoutsPending{}, "waits", 1, true},
	"the first of four": {booksgen.PayoutsPending{}, "paid", 1, false},
	"settled":           {booksgen.PayoutsSettled{}, "paid", 2, false},
	"returned in part":  {booksgen.PayoutsReturned{}, "paid", 3, false},
	"returned":          {booksgen.PayoutsReturned{}, "paid", 4, false},
	"failed":            {booksgen.PayoutsFailed{}, "failed", 2, false},
	"every field":       {booksgen.StockPending{}, "received", 1, true},
}

// ledger is that of the step.
func (of damagedStep) ledger() string {
	name := reflect.TypeOf(of.event).Name()
	for _, state := range []string{"Pending", "Settled", "Failed", "Returned"} {
		name = strings.TrimSuffix(name, state)
	}
	return name
}

// soundLog is a log with each kind of step. A test damages many steps at once, each in a transfer of its own (copies). The balances of a customer
// and of a payee say 1000 more than there is (tooMuch). Both accounts have a minimum of 0.
type soundLog struct {
	*ledgerBooks
	customer, payee uuid.UUID
	steps           map[string]uuid.UUID
	alone           *loom.Client // a build that declares nothing
}

var soundTables = []string{"loom_events", "loom_ledgers", "loom_ledger_accounts", "loom_ledger_transfers", "loom_ledger_total_rules", "loom_ledger_entries", "loom_ledger_balances", "loom_ledger_pending"}

func (b *ledgerBooks) soundLog() *soundLog {
	b.t.Helper()
	b.exec(`UPDATE loom_ledger_accounts SET minimum=0 WHERE ledger='Payouts' AND account='payee'`)
	org, l := uuid.New(), &soundLog{ledgerBooks: b, customer: uuid.New(), payee: uuid.New(), steps: map[string]uuid.UUID{}}
	bought, spent, received := purchase(l.customer, 100_000), unlock(l.customer, 60), contentReceive()
	paid, waits, failed := pay(org, l.payee, 105), pay(org, l.payee, 7), pay(org, l.payee, 8)
	paid.Method, waits.Method = booksgen.PayMethodAch, booksgen.PayMethodWire
	fee := &booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Amount: 3, Unit: "USD"}
	b.must(bought, spent, received, paid, waits, failed, fee)
	back := func(amount int64) *booksgen.ReturnPayouts {
		return &booksgen.ReturnPayouts{Namespace: "eu", TransferID: paid.TransferID, ReturnID: uuid.New(), Amount: amount, Reason: "R10"}
	}
	b.must(&booksgen.SettlePayouts{Namespace: "eu", TransferID: paid.TransferID}, &booksgen.FailPayouts{Namespace: "eu", TransferID: failed.TransferID, Reason: "R03"}, back(10), back(50))
	for name, id := range map[string]uuid.UUID{"bought": bought.TransferID, "spent": spent.TransferID, "received": received.TransferID, "paid": paid.TransferID, "waits": waits.TransferID, "failed": failed.TransferID, "fee": fee.TransferID} {
		l.steps[name] = id
	}
	l.alone = booksClient(b.t, b.store, 0, &loom.Registry{Service: b.Registry().Service})
	return l
}

// contentReceive sets each declared field that a transfer may have.
func contentReceive() *booksgen.PostReceive {
	day := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	pieces, memo, ach := int64(12), "memo", booksgen.PayMethodAch
	return &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 5, OrderID: uuid.New(), Line: 3, Pieces: &pieces, Checked: true,
		Note: "note", Memo: &memo, Due: day, Until: &day, Method: booksgen.PayMethodWire, Tags: []string{"a", "b"}, Days: []time.Time{day}, Seals: []int64{7, 8}, Ways: []booksgen.PayMethod{"ach", "wire"}, Tried: []*booksgen.PayMethod{&ach, nil}}
}

// tooMuch makes two balances too high. It is what the tables then are, and what restore makes of them.
func (l *soundLog) tooMuch() {
	l.t.Helper()
	l.exec(`UPDATE loom_ledger_balances SET available=available+1000, balance=balance+1000 WHERE account IN ('customer', 'payee')`)
}

func (l *soundLog) keep() {
	l.t.Helper()
	for _, table := range soundTables {
		l.exec(`CREATE TABLE kept_` + table + ` AS SELECT * FROM ` + table)
	}
}

func (l *soundLog) unkeep() {
	l.t.Helper()
	for _, table := range soundTables {
		l.exec(`DROP TABLE kept_` + table)
	}
}

// all runs statements in one go.
func (l *soundLog) all(stmts []string) {
	l.t.Helper()
	if l.lite != nil {
		stmts = []string{"BEGIN;" + strings.Join(stmts, ";") + ";COMMIT"}
	}
	for _, stmt := range stmts {
		l.exec(stmt)
	}
}

// restore puts every table back as it was kept.
func (l *soundLog) restore() {
	l.t.Helper()
	var all []string
	for _, table := range soundTables {
		into := ""
		if l.lite == nil && table == "loom_events" {
			into = " OVERRIDING SYSTEM VALUE"
		}
		all = append(all, `DELETE FROM `+table, `INSERT INTO `+table+into+` SELECT * FROM kept_`+table)
	}
	l.all(all)
}

// numbers are all balances without the hold.
func (l *soundLog) numbers() []string {
	l.t.Helper()
	return l.lines(`SELECT namespace, ledger, account, CAST(account_id AS text), unit, available, balance, pending_in, pending_out, moved_in, moved_out FROM loom_ledger_balances ORDER BY namespace, ledger, account, account_id, unit`)
}

// overspend asks for a payment which only a wrong balance allows.
func (l *soundLog) overspend(what, ledger string) {
	l.t.Helper()
	// what the entries add up to, and 500 more
	above := func(id uuid.UUID) int64 {
		n, err := strconv.ParseInt(l.lines(`SELECT CAST(SUM(available) AS text) FROM loom_ledger_entries WHERE account_id='` + id.String() + `'`)[0], 10, 64)
		if err != nil {
			l.t.Fatal(err)
		}
		return n + 500
	}
	var cmd loom.Command
	switch ledger {
	case "Credits":
		cmd = unlock(l.customer, above(l.customer))
	case "Payouts":
		cmd = &booksgen.PostPayOut{Namespace: "eu", TransferID: uuid.New(), Payee: booksgen.PayoutsPayee(l.payee), Provider: booksgen.PayoutsProvider(uuid.New()), Amount: above(l.payee), Unit: "USD"}
	default:
		return // nobody there has a minimum
	}
	if err := l.Dispatch(l.t.Context(), cmd); err == nil {
		l.t.Errorf("%s: a payment that only the wrong balance allows went through", what)
	}
}

// What verify and rebuild make of a damage.
const (
	// refused: verify names the step, and rebuild changes no number, lets nobody go and says so.
	refused = iota
	// doubted: the step is another one that Loom could have written, and moves other money than its entries do. Verify names it by these. The balances
	// are the sum of the entries and not of the log, so rebuild refuses it as well.
	doubted
	// another: the step is now another one that Loom could have written, and no money depends on what differs. Verify names it, as its entries
	// say otherwise, and rebuild goes by the log.
	another
	// unseen: so it is, and no table repeats what differs. This is the limit of a proof by the log.
	unseen
)

// stepDamage is one thing that is done to a step, which is in a transfer of its own.
type stepDamage struct {
	what string
	// sql has {id} for the transfer, and version is the step that verify has to name.
	sql     string
	version int
	want    int
	// gone is a sound step that is not where the ones after it are. Verify names it by its entries, and the next one as the second of nothing.
	gone bool

	id  string
	seq int64
}

// copies gives each damage a transfer of its own, which is a copy of the one named from, and adds one more that stays sound. The log, the entries and
// the list of what is pending get the rows that posting them would have written, and the balances their sums.
func (l *soundLog) copies(from string, damages []stepDamage) {
	l.t.Helper()
	rows := make([]string, len(damages)+1)
	for i := range rows {
		id := uuid.NewString()
		if rows[i] = fmt.Sprintf("(%d, '%s')", i, id); i < len(damages) {
			damages[i].id = id
		}
	}
	id := "uuid"
	if l.lite != nil {
		id = "text"
	}
	const event = `service, namespace, aggregate_type, version, type, schema_version, at, correlation_id, causation_id, actor, data, command`
	const row = `service, namespace, ledger, account, account_id, unit, transfer, x.version, step, available, balance, pending_in, pending_out, moved_in, moved_out, x.at, counts_from, recorded_at`
	whose := `='` + l.steps[from].String() + `'`
	l.all([]string{
		`DROP TABLE IF EXISTS copies`,
		`CREATE TABLE copies (n int, copy ` + id + ` PRIMARY KEY)`,
		`INSERT INTO copies VALUES ` + strings.Join(rows, ","),
		`INSERT INTO loom_events (aggregate_id, ` + event + `) SELECT copy, ` + event + ` FROM loom_events x CROSS JOIN copies WHERE aggregate_id` + whose + ` ORDER BY n, version`,
		`INSERT INTO loom_ledger_entries (transfer_id, global_seq, ` + strings.ReplaceAll(row, "x.", "") + `)
			SELECT copy, e.global_seq, ` + strings.NewReplacer("service", "x.service", "namespace", "x.namespace").Replace(row) + `
			FROM copies JOIN loom_events e ON e.aggregate_id=copy JOIN loom_ledger_entries x ON x.version=e.version AND x.transfer_id` + whose,
		`INSERT INTO loom_ledger_pending (transfer_id, global_seq, service, namespace, ledger, transfer, recorded_at)
			SELECT copy, e.global_seq, x.service, x.namespace, ledger, transfer, recorded_at
			FROM copies JOIN loom_events e ON e.aggregate_id=copy AND e.version=1 JOIN loom_ledger_pending x ON x.transfer_id` + whose,
	})
	var sums []string
	for _, column := range []string{"available", "balance", "pending_in", "pending_out", "moved_in", "moved_out"} {
		sums = append(sums, column+`=(SELECT SUM(x.`+column+`) FROM loom_ledger_entries x WHERE x.namespace=b.namespace AND x.ledger=b.ledger AND x.account=b.account AND x.account_id=b.account_id AND x.unit=b.unit)`)
	}
	l.exec(`UPDATE loom_ledger_balances AS b SET ` + strings.Join(sums, ", "))
	for i := range damages {
		d := &damages[i]
		if _, err := fmt.Sscan(l.lines(fmt.Sprintf(`SELECT global_seq FROM loom_events WHERE aggregate_id='%s' AND version=%d`, d.id, d.version))[0], &d.seq); err != nil {
			l.t.Fatal(err)
		}
	}
}

// damage does all of them at once.
func (l *soundLog) damage(damages []stepDamage) {
	l.t.Helper()
	l.tooMuch()
	var stmts []string
	for _, d := range damages {
		stmts = append(stmts, strings.ReplaceAll(d.sql, "{id}", d.id))
	}
	l.all(stmts)
}

// named checks that one verify names each step that was damaged, and no transfer that was not.
func (l *soundLog) named(damages []stepDamage) {
	t := l.t
	t.Helper()
	owner := map[int64]string{} // by the place of a step in the log, which no damage changes
	byID, steps := map[string]*stepDamage{}, map[int64]*stepDamage{}
	for i := range damages {
		byID[damages[i].id], steps[damages[i].seq] = &damages[i], &damages[i]
	}
	for _, line := range l.lines(`SELECT global_seq, CAST(transfer_id AS text) FROM loom_ledger_entries`) {
		seq, id, _ := strings.Cut(line, " ")
		n, err := strconv.ParseInt(seq, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		owner[n] = id
	}
	for _, c := range []*loom.Client{l.Client, l.alone} {
		found, _ := verify(t, c)
		seen, extra := map[string]bool{}, 0
		for _, d := range found {
			if d.GlobalSeq == 0 && d.TransferID == uuid.Nil && (d.Kind == loom.DiffersBalance || d.Kind == loom.DiffersUnit || d.Kind == loom.DiffersHeld) {
				continue
			}
			of := byID[owner[d.GlobalSeq]]
			if of == nil {
				of = byID[d.TransferID.String()]
			}
			if of == nil || of.want == unseen {
				if extra++; extra < 4 {
					t.Errorf("alone %v: verify names what was not damaged: %+v", c == l.alone, d)
				}
				continue
			}
			if d.GlobalSeq == of.seq && (d.Kind == loom.DiffersLog || d.Kind == loom.DiffersEntry && (of.want != refused || of.gone)) {
				seen[of.id] = true
			}
		}
		for _, d := range damages {
			if d.want != unseen && !seen[d.id] {
				t.Errorf("%s: alone %v, verify does not name step %d of transfer %s", d.what, c == l.alone, d.version, d.id)
			}
		}
	}
}

// refuses checks that a rebuild says that n steps or more are not sound, changes nothing in their ledger and lets nobody go.
func (l *soundLog) refuses(c *loom.Client, o loom.LedgerRebuildOptions, ledger string, n int) {
	t := l.t
	t.Helper()
	of := ` FROM loom_ledger_balances WHERE ledger='` + ledger + `' ORDER BY 1, 2, 3, 4`
	rows := func() (numbers, held, rest []string) {
		for _, line := range l.kept() {
			if !strings.HasPrefix(line, "balance ") {
				rest = append(rest, line)
			}
		}
		numbers = l.lines(`SELECT namespace, account, CAST(account_id AS text), unit, available, balance, pending_in, pending_out, moved_in, moved_out` + of)
		held = l.lines(`SELECT namespace, account, CAST(account_id AS text), unit, held IS NOT NULL` + of)
		return numbers, slices.DeleteFunc(held, func(line string) bool { return strings.HasSuffix(line, " false") || strings.HasSuffix(line, " 0") }), rest
	}
	numbers, held, rest := rows()
	done, err := c.RebuildLedgers(t.Context(), o)
	var said int
	if err != nil {
		if i := strings.Index(err.Error(), " steps are missing in the log, or are not as Loom writes them"); i > 0 {
			said, _ = strconv.Atoi(err.Error()[strings.LastIndex(err.Error()[:i], " ")+1 : i])
		}
	}
	if said < n || !slices.ContainsFunc(done, func(r loom.LedgerRebuild) bool { return r.Ledger == ledger && !r.Done && r.Steps+r.Accounts == 0 }) {
		t.Errorf("with %+v the rebuild answered %+v, %v, and not that %d steps are not sound", o, done, err, n)
	}
	nowNumbers, nowHeld, nowRest := rows()
	if !slices.Equal(nowNumbers, numbers) {
		t.Errorf("with %+v the rebuild has made the balances\n%s\nof\n%s", o, strings.Join(nowNumbers, "\n"), strings.Join(numbers, "\n"))
	}
	if !slices.Equal(nowRest, rest) {
		t.Errorf("with %+v the rebuild has changed the entries, the totals or what is pending", o)
	}
	for _, was := range held {
		if !slices.Contains(nowHeld, was) {
			t.Errorf("with %+v the rebuild has let go %s", o, was)
		}
	}
	if guard := map[string]string{"Credits": "eu customer", "Payouts": "eu payee"}[ledger]; !slices.ContainsFunc(nowHeld, func(line string) bool { return strings.HasPrefix(line, guard) }) && guard != "" {
		t.Errorf("with %+v the wrong balance is not held: %v", o, nowHeld)
	}
	l.overspend(fmt.Sprintf("after a rebuild with %+v", o), ledger)
}

// content is that of a step.
func (l *soundLog) content(of damagedStep) (content map[string]json.RawMessage) {
	l.t.Helper()
	data := l.lines(fmt.Sprintf(`SELECT CAST(data AS text) FROM loom_events WHERE version=%d AND aggregate_id='%s'`, of.version, l.steps[of.step]))
	if err := json.Unmarshal([]byte(data[0]), &content); err != nil {
		l.t.Fatal(err)
	}
	return content
}

// otherForms are values that a field may be changed to, by how: another type, an empty value, the same one in another spelling and, for
// what says who gets how much, another value of the same kind.
func otherForms(name string, value json.RawMessage) map[string]string {
	text := strings.Trim(string(value), `"`)
	_, isID := uuid.Parse(text)
	_, isDate := time.Parse(time.RFC3339Nano, text)
	out := map[string]string{"another type": `7`, "an empty text": `""`}
	switch {
	case string(value) == "null":
		out = map[string]string{"another type": `{}`}
	case string(value) == "true":
		out = map[string]string{"another type": `"true"`, "an empty value": `false`, "another spelling": `1`}
	case value[0] == '[':
		out = map[string]string{"another type": `{}`, "an empty value": `[]`, "another spelling": `[` + string(value) + `]`}
	case value[0] != '"':
		out = map[string]string{"another type": `"` + text + `"`, "an empty value": `0`, "another spelling": text + `.0`}
		if name == "amount" {
			out["another value"] = "1"
		}
	case isID == nil:
		if out["an empty value"] = `"` + uuid.Nil.String() + `"`; text != uuid.Nil.String() {
			out["another spelling"], out["another value"] = `"`+strings.ToUpper(text)+`"`, `"`+uuid.NewString()+`"`
		} else {
			delete(out, "an empty value")
			out["another spelling"], out["another value"] = `"{`+text+`}"`, `"`+uuid.NewString()+`"`
		}
	case isDate == nil:
		out["another spelling"], out["another spelling of the zone"] = `"`+strings.TrimSuffix(text, "Z")+`+00:00"`, `"`+strings.Replace(strings.TrimSuffix(text, "Z"), "T", "t", 1)+`Z"`
	case text == strings.ToUpper(text):
		out["another spelling"] = `"` + strings.ToLower(text) + `"`
	default:
		out["another spelling"] = `"` + strings.ToUpper(text) + `"`
	}
	return out
}

// ofLoom are the fields that Loom itself writes. All others are declared in the schema.
var ofLoom = []string{"transfer", "from", "from_id", "to", "to_id", "unit", "amount", "at", "counts_from", "replaces", "reason", "return_id", "returned", "left"}

// limits is what is expected of a change of one field, if that is not refused: what makes it another step that Loom could have
// written.
func limits(of damagedStep, field, how string) int {
	declared := !slices.Contains(ofLoom, field)
	switch {
	case of.only && (how == "another value" && slices.Contains([]string{"amount", "from_id", "to_id"}, field) || how == "another spelling" && field == "unit" && of.ledger() == "Payouts"):
		return doubted
	case field == "reason" && (how == "an empty text" || how == "another spelling"):
		return unseen // any text is one, and only the event has it
	case field == "return_id" && how == "another value":
		return unseen // no other step names it
	case declared && of.only:
		// no other step repeats it: so may a transfer have been posted. One that is missing is damage: Loom writes null for a field without a value,
		// and no form that the store keeps lacks it
		text := field == "note" || field == "memo"
		empty := how == "an empty text" && field == "memo" || how == "an empty value" && slices.Contains([]string{"pieces", "tags", "days", "seals", "ways", "tried"}, field)
		if how == "null" || how == "another value" || empty || text && how == "another spelling" {
			return unseen
		}
	}
	return refused
}

// fieldDamages change each field of a step, as the generated event has them: it is removed, null, of another type, empty and written in
// another way. A field that the event gets later is in them.
func (l *soundLog) fieldDamages(of damagedStep) (out []stepDamage) {
	t := l.t
	t.Helper()
	content, event := l.content(of), reflect.TypeOf(of.event)
	if len(content) != event.NumField() {
		t.Fatalf("the step has %v, and its event %d fields", slices.Sorted(maps.Keys(content)), event.NumField())
	}
	add := func(what, data string, want int) {
		out = append(out, stepDamage{what: what, sql: fmt.Sprintf(`UPDATE loom_events SET data='%s' WHERE aggregate_id='{id}' AND version=%d`, data, of.version), version: of.version, want: want})
	}
	with := func(field, value string, there bool) string {
		damaged := maps.Clone(content)
		if damaged[field] = json.RawMessage(value); !there {
			delete(damaged, field)
		}
		raw, err := json.Marshal(damaged)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	for i := range event.NumField() {
		field := event.Field(i).Tag.Get("json")
		value, there := content[field]
		if !there {
			t.Fatalf("the step has no %s", field)
		}
		forms := otherForms(field, value)
		forms["missing"] = ""
		if string(value) != "null" {
			forms["null"] = "null"
		}
		for _, how := range slices.Sorted(maps.Keys(forms)) {
			add(fmt.Sprintf("%s %s: %s of %s", field, how, forms[how], value), with(field, forms[how], how != "missing"), limits(of, field, how))
		}
		// a list of an enum, of which one is no value
		if list := event.Field(i).Type; list.Kind() == reflect.Slice && strings.Contains(list.Elem().String(), "PayMethod") {
			for _, value := range []string{`["WIRE"]`, `["ach","cash"]`, `[""]`} {
				add(field+": "+value, with(field, value, true), refused)
			}
		}
	}
	// a field that no transfer has, one that Loom has in other steps, and those that no transfer may have, whatever they say
	for _, extra := range []string{"left", "reason", "Amount", "fee", "transfer_id", "namespace", "payee", "loom_event"} {
		if _, there := content[extra]; !there {
			for _, value := range []string{`5`, `null`, `"text"`, `""`, `false`, `[]`} {
				add(extra+" too many: "+value, with(extra, value, true), refused)
			}
		}
	}
	add("no content", `{}`, refused)
	add("null", `null`, refused)
	if l.lite != nil {
		raw, _ := json.Marshal(content)
		for _, data := range []string{``, `{`, string(raw) + `{}`, strings.Replace(string(raw), `{`, `{"amount":1,`, 1)} {
			add("data "+data, data, refused)
		}
	}
	return out
}

// tryExec is exec for a statement that the store may refuse.
func (b *ledgerBooks) tryExec(stmt string) error {
	if b.lite != nil {
		_, err := b.lite.ExecContext(b.t.Context(), stmt)
		return err
	}
	_, err := b.store.DB.Exec(b.t.Context(), stmt)
	return err
}

// columnDamages change each column of a step that says where it belongs and when it was recorded.
func (l *soundLog) columnDamages(of damagedStep) (out []stepDamage) {
	texts, numbers := []string{"service", "namespace", "aggregate_type", "type"}, []string{"version", "schema_version"}
	add := func(column, to string, want int) {
		out = append(out, stepDamage{what: column + "=" + to, sql: fmt.Sprintf(`UPDATE loom_events SET %s=%s WHERE aggregate_id='{id}' AND version=%d`, column, to, of.version), version: of.version, want: want, gone: of.version == 1 && (column == "namespace" || column == "aggregate_id")})
	}
	for _, column := range texts {
		other := refused
		if column == "namespace" && of.only {
			other = doubted // any text is one
		}
		add(column, `''`, refused)
		add(column, `upper(`+column+`)`, other)
		add(column, column+` || ' '`, other)
	}
	for _, column := range numbers {
		add(column, `0`, refused)
		add(column, `-1`, refused)
		add(column, column+`+7`, refused)
	}
	moved := refused // a step among others of its transfer
	if of.only {
		moved = another // it is another transfer, and moves the same
	}
	add("aggregate_id", `'`+uuid.Nil.String()+`'`, refused)
	add("aggregate_id", `'`+uuid.NewString()+`'`, moved)
	early := `'1970-01-01 00:00:00Z'`
	if l.lite == nil {
		add("at", `'infinity'`, refused)
	} else {
		early = `0`
		add("aggregate_id", `upper(aggregate_id)`, refused)
		add("aggregate_id", `''`, refused)
		add("at", `''`, refused)
		add("at", `'2026-01-01T00:00:00Z'`, refused)
		for _, column := range slices.Concat(texts, numbers, []string{"aggregate_id", "at"}) {
			add(column, `CAST(`+column+` AS blob)`, refused)
		}
	}
	add("at", early, another) // some clock said so
	return out
}

// testVerifySteps damages a kind of step in every field and column, each in a transfer of its own. One verify names them all, and no rebuild touches the
// ledger.
func testVerifySteps(t *testing.T, b *ledgerBooks, of damagedStep) {
	l := b.soundLog()
	damages := slices.DeleteFunc(append(l.fieldDamages(of), l.columnDamages(of)...), func(d stepDamage) bool { return d.want != refused })
	if fields := reflect.TypeOf(of.event).NumField(); len(damages) < 2*fields {
		t.Errorf("only %d damages of %d fields", len(damages), fields)
	}
	l.refusesAll(of.step, of.ledger(), damages)
}

func (l *soundLog) refusesAll(step, ledger string, damages []stepDamage) {
	l.t.Helper()
	l.copies(step, damages)
	l.proven()
	l.damage(damages)
	l.named(damages)
	l.refuses(l.Client, loom.LedgerRebuildOptions{}, ledger, len(damages))
	// what is held stays so, whatever the options say
	l.refuses(l.alone, loom.LedgerRebuildOptions{Ledger: ledger, DropLost: true, All: true}, ledger, len(damages))
}

// misnamed are the ways to change what an event is called or where it stands, with and without a change of what it says. Its transfer keeps the id.
func (l *soundLog) misnamed(of damagedStep) (out []stepDamage) {
	names := []string{`type='CreditsPaused'`, `type=''`, `type=upper(type)`, `type='PayoutsSettled'`, `type='PaymentApproved'`,
		`aggregate_type='Nowhere'`, `aggregate_type=''`, `aggregate_type=upper(aggregate_type)`, `aggregate_type='Payouts'`, `aggregate_type='Payment'`,
		`service=''`, `service='another'`, `namespace='us'`, `namespace=''`, `version=version+7`, `version=0`,
		`type='CreditsPaused', aggregate_type='Nowhere'`, `type='PaymentApproved', aggregate_type='Payment'`, `type='PayoutsSettled', aggregate_type='Payouts'`,
		`type='PaymentApproved', aggregate_type='Payment', service='another', namespace='us', version=version+7`, `type='CreditsPaused', aggregate_type='Nowhere', at='1970-01-01 00:00:00Z'`}
	if l.lite != nil {
		names[len(names)-1] = `type='CreditsPaused', aggregate_type='Nowhere', at=0`
		for _, column := range []string{"type", "aggregate_type", "service", "namespace", "version", "aggregate_id"} {
			names = append(names, column+`=CAST(`+column+` AS blob)`, column+`=CAST(`+column+` AS blob), type='PaymentApproved'`)
		}
		names = append(names, `aggregate_id=upper(aggregate_id)`, `aggregate_id=upper(aggregate_id), type='PaymentApproved', aggregate_type='Payment'`)
	}
	content := l.content(of)
	delete(content, "from_id")
	without, err := json.Marshal(content)
	if err != nil {
		l.t.Fatal(err)
	}
	for _, name := range names {
		for _, data := range []string{``, string(without), `{}`, `null`, `{"amount":5,"payee":"somebody"}`} {
			if data != "" {
				data = `, data='` + data + `'`
			} else if name == `namespace='us'` {
				continue // a sound step of another account (doubted)
			}
			out = append(out, stepDamage{what: name + data, sql: fmt.Sprintf(`UPDATE loom_events SET %s%s WHERE aggregate_id='{id}' AND version=%d`, name, data, of.version), version: of.version, want: refused})
		}
	}
	return out
}

// testVerifyMisnamed: an entry is lost only if the log has no event with the id of its transfer. A debit whose step is misnamed is not, whatever that
// event is called and says, so --drop-lost does not give back what was spent.
func testVerifyMisnamed(t *testing.T, b *ledgerBooks, mine func(damage int) bool) {
	l := b.soundLog()
	of := damagedSteps["what was spent"]
	var damages []stepDamage
	for i, d := range l.misnamed(of) {
		if mine(i) {
			damages = append(damages, d)
		}
	}
	l.copies(of.step, damages)
	l.proven()
	l.damage(damages)
	l.named(damages)
	l.refuses(l.Client, loom.LedgerRebuildOptions{DropLost: true}, "Credits", len(damages))
	l.refuses(l.alone, loom.LedgerRebuildOptions{Ledger: "Credits", DropLost: true, All: true}, "Credits", len(damages))
}

// testVerifyMisnamedAlone: one such event is enough, also if its entries cannot be read, or if it has become a sound step of another ledger.
func testVerifyMisnamedAlone(t *testing.T, b *ledgerBooks, mine func(damage int) bool) {
	l := b.soundLog()
	l.tooMuch()
	l.keep()
	id := l.steps["spent"].String()
	content := l.content(damagedStep{step: "spent", version: 1})
	delete(content, "from_id")
	without, err := json.Marshal(content)
	if err != nil {
		t.Fatal(err)
	}
	fee, err := json.Marshal(l.content(damagedStep{step: "fee", version: 1}))
	if err != nil {
		t.Fatal(err)
	}
	of := ` WHERE aggregate_id='` + id + `'`
	damages := map[string][]string{
		"undeclared, without from_id":        {`UPDATE loom_events SET aggregate_type='Nowhere', data='` + string(without) + `'` + of},
		"undeclared, says nothing":           {`UPDATE loom_events SET aggregate_type='Nowhere', data='{}'` + of},
		"of an aggregate, says nothing":      {`UPDATE loom_events SET type='PaymentApproved', aggregate_type='Payment', data='{}'` + of},
		"a sound step of another ledger":     {`UPDATE loom_events SET type='PayoutsSettled', aggregate_type='Payouts', data='` + string(fee) + `'` + of},
		"misplaced, and its entries are out": {`UPDATE loom_events SET aggregate_type='Nowhere', data='` + string(without) + `'` + of, `DELETE FROM loom_ledger_entries WHERE transfer_id='` + id + `'`},
	}
	if l.lite != nil {
		damages["undeclared, and its entries are in capitals"] = []string{`UPDATE loom_events SET aggregate_type='Nowhere', data='{}'` + of, `UPDATE loom_ledger_entries SET transfer_id=upper(transfer_id) WHERE transfer_id='` + id + `'`}
		damages["undeclared, and its entries have no id"] = []string{`UPDATE loom_events SET aggregate_type='Nowhere', data='{}'` + of, `UPDATE loom_ledger_entries SET transfer_id='' WHERE transfer_id='` + id + `'`}
	}
	for i, what := range slices.Sorted(maps.Keys(damages)) {
		if !mine(i) {
			continue
		}
		for _, o := range []loom.LedgerRebuildOptions{{}, {DropLost: true}, {Ledger: "Credits", DropLost: true, All: true}} {
			for _, c := range []*loom.Client{l.Client, l.alone} {
				for _, stmt := range damages[what] {
					l.exec(stmt)
				}
				credits := func() []string { // the other ledger may be sound, and is then repaired
					return slices.DeleteFunc(l.numbers(), func(line string) bool { return !strings.Contains(line, " Credits ") })
				}
				before := credits()
				if _, err := c.RebuildLedgers(t.Context(), o); err == nil || !strings.Contains(err.Error(), "1 steps are missing") && !strings.Contains(err.Error(), "2 steps are missing") {
					t.Errorf("%s: with %+v the rebuild answered %v", what, o, err)
				}
				if now := credits(); !slices.Equal(now, before) {
					t.Errorf("%s: with %+v the rebuild has made the balances\n%s\nof\n%s", what, o, strings.Join(now, "\n"), strings.Join(before, "\n"))
				}
				l.overspend(what, "Credits")
				l.restore()
			}
		}
	}

	// without any event of the transfer it is lost, and goes if somebody says so
	l.exec(`DELETE FROM loom_events` + of)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err == nil || !strings.Contains(err.Error(), "--drop-lost") {
		t.Errorf("without the event the rebuild answered %v", err)
	}
	if _, err := l.alone.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: true}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testVerifyLimits: changes that make another step of it that Loom could have written. What a table repeats is
// found and written again by the log, and the rest cannot be seen.
func testVerifyLimits(t *testing.T, b *ledgerBooks) {
	l := b.soundLog()
	var all []stepDamage
	for _, kind := range slices.Sorted(maps.Keys(damagedSteps)) {
		of := damagedSteps[kind]
		damages := slices.DeleteFunc(append(l.fieldDamages(of), l.columnDamages(of)...), func(d stepDamage) bool { return d.want == refused || d.want == doubted })
		l.copies(of.step, damages)
		all = append(all, damages...)
	}
	b.proven()
	l.damage(all)
	l.named(all)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
	l.tooMuch()
	if _, err := l.alone.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// doubted is a kind of step, and those of its damages that make it another one that Loom could have written.
func (l *soundLog) doubted(kind string) (step damagedStep, damages []stepDamage) {
	step = damagedSteps[kind]
	return step, slices.DeleteFunc(append(l.fieldDamages(step), l.columnDamages(step)...), func(d stepDamage) bool { return d.want != doubted })
}

// testVerifyDoubted: a step that was changed into another which Loom could have written, and its entries were not. The balances decide on each by
// itself, so the rebuild has one at a time.
func testVerifyDoubted(t *testing.T, b *ledgerBooks, kind string) {
	l := b.soundLog()
	step, damages := l.doubted(kind)
	l.keep()
	for _, d := range damages {
		l.exec(strings.ReplaceAll(d.sql, "{id}", l.steps[step.step].String()))
		l.refusedNow(d.what, step.ledger(), 1)
		// one entry is enough, if it is one that the step contradicts
		for _, account := range []string{"customer", "payee", "sales", "org"} {
			l.restore()
			l.exec(strings.ReplaceAll(d.sql, "{id}", l.steps[step.step].String()))
			l.exec(`DELETE FROM loom_ledger_entries WHERE account='` + account + `' AND transfer_id='` + l.steps[step.step].String() + `'`)
			if len(l.lines(`SELECT 1 FROM loom_ledger_entries WHERE transfer_id='`+l.steps[step.step].String()+`'`)) == 1 &&
				// the one that is left has to say something else than the step
				!(strings.HasPrefix(d.what, "to_id") && (account == "payee" || account == "sales")) && !(strings.HasPrefix(d.what, "from_id") && (account == "customer" || account == "org")) {
				l.refusedNow(d.what+", and no entry of "+account, step.ledger(), 1)
			}
		}
		if strings.HasPrefix(d.what, "amount") {
			// somebody who is sure of the log takes the entries away
			l.exec(`DELETE FROM loom_ledger_entries WHERE transfer_id='` + l.steps[step.step].String() + `'`)
			if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
				t.Error(err)
			}
			b.proven()
		}
		l.restore()
	}
	l.unkeep()
}

// testVerifyDoubtedTogether: the same with every kind of step. All are named at once.
func testVerifyDoubtedTogether(t *testing.T, b *ledgerBooks) {
	l := b.soundLog()
	// both are pending first and go from the employer to a worker, but only one counts in the total that is by its name
	worker := uuid.New()
	named := salary(worker, 5)
	b.must(named, arrived(named.TransferID, time.Now()))
	l.keep()
	for _, rest := range []string{``, ` AND account='worker'`, ` AND account='employer'`} {
		if rest != "" {
			l.exec(`DELETE FROM loom_ledger_entries WHERE transfer_id='` + named.TransferID.String() + `'` + rest)
		}
		l.exec(`UPDATE loom_ledger_entries SET transfer='Wage' WHERE transfer_id='` + named.TransferID.String() + `'`)
		l.refusedNow("the entries name another transfer"+rest, "Wages", 2)
		l.restore()
	}
	l.unkeep()

	var all []stepDamage
	for _, kind := range slices.Sorted(maps.Keys(damagedSteps)) {
		step, damages := l.doubted(kind)
		if step.only && len(damages) < 5 {
			t.Errorf("%s: only %d damages", kind, len(damages))
		}
		l.copies(step.step, damages)
		all = append(all, damages...)
	}
	b.proven()
	l.damage(all)
	l.named(all)
	for _, ledger := range []string{"Credits", "Payouts", "Stock"} {
		l.refuses(l.Client, loom.LedgerRebuildOptions{Ledger: ledger, DropLost: true}, ledger, 1)
	}
}

// testVerifyInstant: the first step of a transfer is changed to one that this transfer never has: one that waits is said to have settled, which would
// give the payee money that is still pending, one that settles at once is said to wait, and one goes the other way. That is not sound, whatever is left
// of its entries.
func testVerifyInstant(t *testing.T, b *ledgerBooks) {
	l := b.soundLog()
	l.keep()
	turned := l.content(damagedSteps["what was bought"])
	turned["from"], turned["from_id"], turned["to"], turned["to_id"] = turned["to"], turned["to_id"], turned["from"], turned["from_id"]
	raw, err := json.Marshal(turned)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ step, ledger, set, why string }{
		{"waits", "Payouts", `type='PayoutsSettled'`, "a Pay is pending first"},
		{"fee", "Payouts", `type='PayoutsPending'`, "a Fee settles as it is posted"},
		{"bought", "Credits", `data='` + string(raw) + `'`, "a Purchase goes from sales to customer"},
	} {
		whose := `='` + l.steps[tc.step].String() + `'`
		for i, gone := range []string{``, ` AND balance<0`, ` AND balance>0`, ` AND balance<>0`} {
			l.exec(`UPDATE loom_events SET ` + tc.set + ` WHERE aggregate_id` + whose)
			if gone != "" {
				l.exec(`DELETE FROM loom_ledger_entries WHERE transfer_id` + whose + gone)
			}
			for _, c := range []*loom.Client{l.Client, l.alone} {
				if found, _ := verify(t, c); !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
					return d.Kind == loom.DiffersLog && d.TransferID == l.steps[tc.step] && strings.Contains(d.Has, tc.why)
				}) {
					t.Errorf("%s, without the entries%s: alone %v, verify found %+v", tc.why, gone, c == l.alone, found)
				}
			}
			l.refusedNow(tc.why+gone, tc.ledger, 1)
			if i == 0 {
				l.tooMuch()
				l.refuses(l.alone, loom.LedgerRebuildOptions{DropLost: true}, tc.ledger, 1)
			}
			l.restore()
		}
	}
}

// refusedNow checks that a rebuild says that a step is not sound and leaves the numbers of balances that were right.
func (l *soundLog) refusedNow(what, ledger string, n int) {
	l.t.Helper()
	before := l.numbers()
	if _, err := l.alone.RebuildLedgers(l.t.Context(), loom.LedgerRebuildOptions{Ledger: ledger}); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%d steps are missing in the log, or are not as Loom writes them", n)) {
		l.t.Errorf("%s: the rebuild answered %v", what, err)
	}
	if now := l.numbers(); !slices.Equal(now, before) {
		l.t.Errorf("%s: the rebuild has made the balances\n%s\nof\n%s", what, strings.Join(now, "\n"), strings.Join(before, "\n"))
	}
}

// testVerifyOneStep: one step that is not sound is enough, whatever the rebuild is asked for. Once it is put back, the ledger is repaired.
func testVerifyOneStep(t *testing.T, b *ledgerBooks) {
	l := b.soundLog()
	l.tooMuch()
	l.keep()
	for _, column := range []string{"service", "namespace", "aggregate_type", "aggregate_id", "version", "type", "schema_version", "at", "data"} {
		if err := l.tryExec(`UPDATE loom_events SET ` + column + `=NULL`); err == nil {
			t.Errorf("the store takes a step without its %s", column)
			l.restore()
		}
	}
	for _, of := range []struct{ ledger, step, field string }{{"Credits", "spent", "from_id"}, {"Payouts", "paid", "from_id"}, {"Credits", "spent", "transfer_id"}, {"Payouts", "fee", "transfer_id"}, {"Credits", "bought", "fee"}} {
		ledger, step := of.ledger, of.step
		content := l.content(damagedStep{step: step, version: 1})
		if _, there := content[of.field]; there {
			delete(content, of.field)
		} else {
			content[of.field] = json.RawMessage(`5`)
		}
		raw, err := json.Marshal(content)
		if err != nil {
			t.Fatal(err)
		}
		for i, o := range []loom.LedgerRebuildOptions{{}, {DropLost: true}, {Ledger: ledger}, {Ledger: ledger, DropLost: true, All: true}} {
			l.exec(fmt.Sprintf(`UPDATE loom_events SET data='%s' WHERE version=1 AND aggregate_id='%s'`, raw, l.steps[step]))
			l.refuses([]*loom.Client{l.Client, l.alone}[i%2], o, ledger, 1)
			l.restore()
		}
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testVerifyMissingField: a declared field is missing in every step of a transfer, which has one or several, so they agree. It is a field of the
// transfer or of another one of its ledger, with a value or null. No form that the store keeps lacks it, so the steps are damaged.
func testVerifyMissingField(t *testing.T, b *ledgerBooks, mine func(damage int) bool) {
	l := b.soundLog()
	l.tooMuch()
	l.keep()
	for n, of := range []struct{ ledger, step, field string }{{"Payouts", "waits", "method"}, {"Payouts", "fee", "method"}, {"Stock", "received", "note"}, {"Payouts", "failed", "method"}, {"Payouts", "paid", "method"}, {"Payouts", "paid", "payment_id"}} {
		if !mine(n) {
			continue
		}
		id := l.steps[of.step].String()
		for i, o := range []loom.LedgerRebuildOptions{{}, {DropLost: true}, {Ledger: of.ledger, DropLost: true, All: true}} {
			l.exec(strings.ReplaceAll(l.without(of.field), "{id}", id))
			c := []*loom.Client{l.Client, l.alone}[(n+i)%2]
			if i < 2 { // by both
				if found, _ := verify(t, c); !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
					return d.Kind == loom.DiffersLog && d.TransferID.String() == id && d.Version == 1 && strings.Contains(d.Has, of.field+" is missing")
				}) {
					t.Errorf("%s without %s: alone %v, verify found %+v", of.step, of.field, c == l.alone, found)
				}
			}
			l.refuses(c, o, of.ledger, 1)
			if _, err := c.RebuildLedgers(t.Context(), o); err == nil || !strings.Contains(err.Error(), id) {
				t.Errorf("%s without %s: with %+v the rebuild does not name the transfer: %v", of.step, of.field, o, err)
			}
			l.restore()
		}
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// without takes a field out of every step of the transfer {id}.
func (b *ledgerBooks) without(field string) string {
	if b.lite != nil {
		return `UPDATE loom_events SET data=json_remove(data, '$.` + field + `') WHERE aggregate_id='{id}'`
	}
	return `UPDATE loom_events SET data=data - '` + field + `' WHERE aggregate_id='{id}'`
}

// testVerifyFollow: the steps of a transfer are each sound by themselves, and not together.
func testVerifyFollow(t *testing.T, b *ledgerBooks) {
	l := b.soundLog()
	set := func(field, value string) string { // in every step but the third
		if l.lite != nil {
			return `UPDATE loom_events SET data=json_set(data, '$.` + field + `', json('` + value + `')) WHERE version<>3 AND aggregate_id='{id}'`
		}
		return `UPDATE loom_events SET data=jsonb_set(data, '{` + field + `}', '` + value + `') WHERE version<>3 AND aggregate_id='{id}'`
	}
	third := `(SELECT json_extract(k.data, '$.return_id') FROM loom_events k WHERE k.version=3 AND k.aggregate_id='{id}')`
	again := `json_set(data, '$.return_id', ` + third + `)`
	if l.lite == nil {
		again = `jsonb_set(data, '{return_id}', (SELECT k.data->'return_id' FROM loom_events k WHERE k.version=3 AND k.aggregate_id='{id}'))`
	}
	l.refusesAll("paid", "Payouts", []stepDamage{
		{what: "another account", sql: set("to_id", `"`+uuid.NewString()+`"`), version: 3},
		{what: "another unit", sql: set("unit", `"EUR"`), version: 3},
		{what: "another transfer", sql: set("transfer", `"PayOut"`), version: 1}, // which goes from elsewhere
		{what: "a transfer that nobody declared", sql: set("transfer", `"Pay out"`), version: 1},
		{what: "another field", sql: set("payment_id", `"`+uuid.NewString()+`"`), version: 3},
		{what: "another amount", sql: set("amount", `104`), version: 3},
		{what: "a declared field is in no step", sql: l.without("method"), version: 1},
		{what: "a declared field is in no step, by the last one", sql: l.without("payment_id"), version: 4},
		{what: "the first is gone", sql: `DELETE FROM loom_events WHERE version=1 AND aggregate_id='{id}'`, version: 2},
		{what: "the second is gone", sql: `DELETE FROM loom_events WHERE version=2 AND aggregate_id='{id}'`, version: 3},
		{what: "it comes back before it settled", sql: `UPDATE loom_events SET type='PayoutsReturned' WHERE version=2 AND aggregate_id='{id}'`, version: 2},
		{what: "it fails after it settled", sql: `UPDATE loom_events SET type='PayoutsFailed' WHERE version=4 AND aggregate_id='{id}'`, version: 4},
		{what: "the same return again", sql: `UPDATE loom_events SET data=` + again + ` WHERE version=4 AND aggregate_id='{id}'`, version: 4},
	})
}

// movable lets the test change the place of a step in the log, which PostgreSQL alone would refuse.
func (l *soundLog) movable() {
	l.t.Helper()
	if l.lite == nil {
		l.exec(`ALTER TABLE loom_events ALTER COLUMN global_seq SET GENERATED BY DEFAULT`)
	}
}

// place gives a step another place in the log, and with all its rows in the tables as well.
func (l *soundLog) place(id uuid.UUID, version int, seq int64, all bool) {
	l.t.Helper()
	l.exec(fmt.Sprintf(`UPDATE loom_events SET global_seq=%d WHERE aggregate_id='%s' AND version=%d`, seq, id, version))
	if all {
		for _, table := range []string{"loom_ledger_entries", "loom_ledger_total_steps"} {
			l.exec(fmt.Sprintf(`UPDATE %s SET global_seq=%d WHERE transfer_id='%s' AND version=%d`, table, seq, id, version))
		}
		if version == 1 {
			l.exec(fmt.Sprintf(`UPDATE loom_ledger_pending SET global_seq=%d WHERE transfer_id='%s'`, seq, id))
		}
	}
}

func (l *soundLog) placeOf(id uuid.UUID, version int) (seq int64) {
	l.t.Helper()
	if _, err := fmt.Sscan(l.lines(fmt.Sprintf(`SELECT global_seq FROM loom_events WHERE aggregate_id='%s' AND version=%d`, id, version))[0], &seq); err != nil {
		l.t.Fatal(err)
	}
	return seq
}

// farPlace is after every step of a test.
const farPlace = 1_000_000

// refusesStep checks that verify names one step in the log and why, by a build with the schema and by one without, and that no rebuild touches its ledger.
func (l *soundLog) refusesStep(what, ledger string, id uuid.UUID, version int, why string) {
	t := l.t
	t.Helper()
	for i, c := range []*loom.Client{l.Client, l.alone} {
		if found, _ := verify(t, c); !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
			return d.Kind == loom.DiffersLog && d.TransferID == id && d.Version == version && strings.Contains(d.Has, why)
		}) {
			t.Errorf("%s: alone %v, verify found %+v", what, c == l.alone, found)
		}
		o := []loom.LedgerRebuildOptions{{}, {Ledger: ledger, DropLost: true, All: true}}[i]
		l.refuses(c, o, ledger, 1)
		if _, err := c.RebuildLedgers(t.Context(), o); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("step %d of transfer %s", version, id)) {
			t.Errorf("%s: with %+v the rebuild answered %v", what, o, err)
		}
	}
}

// testVerifyOrder: each step of a transfer stands in the log after the one before it. One that does not is not sound, also if its entries say the same place.
func testVerifyOrder(t *testing.T, b *ledgerBooks, mine func(damage int) bool) {
	l := b.soundLog()
	l.movable()
	l.keep()
	paid, failed := l.steps["paid"], l.steps["failed"]
	for i, tc := range []struct {
		what    string
		id      uuid.UUID
		version int // which verify names
		move    func(all bool)
	}{
		{"the first after the last", paid, 2, func(all bool) { l.place(paid, 1, farPlace, all) }},
		{"it was pending after it failed", failed, 2, func(all bool) { l.place(failed, 1, farPlace, all) }},
		{"the third after the fourth", paid, 4, func(all bool) { l.place(paid, 3, farPlace, all) }},
		{"the third and the fourth have changed places", paid, 4, func(all bool) {
			third, fourth := l.placeOf(paid, 3), l.placeOf(paid, 4)
			l.place(paid, 3, farPlace, all)
			l.place(paid, 4, third, all)
			l.place(paid, 3, fourth, all)
		}},
	} {
		if !mine(i) {
			continue
		}
		for _, all := range []bool{true, false} {
			what := fmt.Sprintf("%s, and its entries say so: %v", tc.what, all)
			tc.move(all)
			l.refusedNow(what, "Payouts", 1) // also if no balance differs
			l.tooMuch()
			l.refusesStep(what, "Payouts", tc.id, tc.version, "in the log")
			l.restore()
		}
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testVerifyFirstPlace: the log begins at 1, and all that reads it in its order begins after 0. A step before that is in no statement and no rebuild would
// count it in a total, so it is not sound, also if every table says the same place.
func testVerifyFirstPlace(t *testing.T, b *ledgerBooks) {
	l := b.soundLog()
	l.movable()
	worker := uuid.New()
	got, promised := bonus(worker, 100), salary(worker, 20)
	got.At = time.Date(2025, 5, 6, 7, 8, 9, 0, time.UTC)
	promised.At = got.At
	b.must(got, promised, arrived(promised.TransferID, got.At))
	total := func(what string) {
		t.Helper()
		if is, err := b.Total(t.Context(), b.totalOf("earned", worker, 2025)); err != nil || is.Counted != 120 || is.TakenOff != 0 {
			t.Errorf("%s: the total is %+v, %v, and 120 was earned", what, is, err)
		}
	}
	total("before")
	for i, tc := range []struct {
		id  uuid.UUID
		seq int64
	}{{got.TransferID, 0}, {promised.TransferID, -1}} {
		was, what := l.placeOf(tc.id, 1), fmt.Sprintf("a step at %d", tc.seq)
		l.place(tc.id, 1, tc.seq, true)
		l.refusesStep(what, "Wages", tc.id, 1, "and the log begins at 1")
		for _, o := range []loom.LedgerRebuildOptions{{All: true}, {Ledger: "Wages", All: true}, {Ledger: "Wages", Total: "earned", All: true}} {
			c := []*loom.Client{l.Client, l.alone}[i]
			if _, err := c.RebuildLedgers(t.Context(), o); err == nil || !strings.Contains(err.Error(), "step 1 of transfer "+tc.id.String()) {
				t.Errorf("%s: with %+v the rebuild answered %v", what, o, err)
			}
			total(what)
		}
		l.place(tc.id, 1, was, true)
	}

	// only the rows of a total are there: the log says what is right
	was := l.placeOf(got.TransferID, 1)
	l.exec(`UPDATE loom_ledger_total_steps SET global_seq=0 WHERE transfer_id='` + got.TransferID.String() + `'`)
	if found, _ := verify(t, b.Client); !strings.Contains(kinds(found), "total") {
		t.Errorf("a step of a total at 0: verify found %+v", found)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	total("after a rebuild")
	b.proven()

	// a step that is under another name as well, and has no entries left
	l.place(got.TransferID, 1, 0, true)
	l.exec(`UPDATE loom_events SET aggregate_type='Nowhere' WHERE aggregate_id='` + got.TransferID.String() + `'`)
	l.exec(`DELETE FROM loom_ledger_entries WHERE transfer_id='` + got.TransferID.String() + `'`)
	if found, _ := verify(t, b.Client); !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
		return d.Kind == loom.DiffersLog && d.TransferID == got.TransferID
	}) {
		t.Errorf("a step at 0 under another name: verify found %+v, and it was at %d", found, was)
	}
}

// testVerifyReplaces: a transfer may stand in place of one of its ledger and namespace that had failed or come back in full before it. That is
// no damage, and any other one is.
func testVerifyReplaces(t *testing.T, b *ledgerBooks, mine func(damage int) bool) {
	l := b.soundLog()
	org := uuid.New()
	instead := func(id uuid.UUID) *booksgen.PostPay {
		cmd := pay(org, l.payee, 5)
		cmd.Replaces = id
		return cmd
	}
	// one after the other, by a failure and by returns in parts
	lost, back := pay(org, l.payee, 5), pay(org, l.payee, 5)
	b.must(lost, back, fail(lost.TransferID), settle(back.TransferID), giveBack(back.TransferID, 2), giveBack(back.TransferID, 3))
	first := instead(lost.TransferID)
	b.must(first, fail(first.TransferID))
	second := instead(first.TransferID)
	b.must(second, settle(second.TransferID), giveBack(second.TransferID, 5), instead(second.TransferID))
	fee := &booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Amount: 1, Unit: "USD", Replaces: back.TransferID}
	// one that fails only after another transfer is posted, and those of elsewhere that are over
	late, gone, abroad, credit := pay(org, l.payee, 5), pay(org, l.payee, 5), pay(org, l.payee, 5), purchase(uuid.New(), 5)
	abroad.Namespace = "us"
	kept := instead(gone.TransferID)
	b.must(fee, late, gone, abroad, credit, fail(gone.TransferID), &booksgen.FailPayouts{Namespace: "us", TransferID: abroad.TransferID, Reason: "R03"},
		&booksgen.ReturnCredits{Namespace: "eu", TransferID: credit.TransferID, ReturnID: uuid.New(), Amount: 5}, kept, settle(kept.TransferID), fail(late.TransferID))
	for _, c := range []*loom.Client{l.Client, l.alone} {
		if found, _ := verify(t, c); len(found) > 0 {
			t.Errorf("verify found %+v", found)
		}
		if _, err := c.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
			t.Error(err)
		}
	}

	l.movable()
	l.tooMuch()
	l.keep()
	const why = "had not failed or come back in full before it"
	for i, tc := range []struct {
		what string
		by   uuid.UUID // the transfer that replaces, in all of its steps
		id   uuid.UUID
	}{
		{"one that is pending", kept.TransferID, l.steps["waits"]},
		{"one that came back in part", fee.TransferID, l.steps["paid"]},
		{"one that settled", fee.TransferID, l.steps["fee"]},
		{"one that failed later", kept.TransferID, late.TransferID},
		{"nothing", kept.TransferID, uuid.New()},
		{"one of another ledger", kept.TransferID, credit.TransferID},
		{"one of another namespace", fee.TransferID, abroad.TransferID},
	} {
		if !mine(i) {
			continue
		}
		set := `json_set(data, '$.replaces', '` + tc.id.String() + `')`
		if l.lite == nil {
			set = `jsonb_set(data, '{replaces}', '"` + tc.id.String() + `"')`
		}
		l.exec(`UPDATE loom_events SET data=` + set + ` WHERE aggregate_id='` + tc.by.String() + `'`)
		l.refusesStep(tc.what, "Payouts", tc.by, 1, why)
		l.restore()
	}
	if mine(7) {
		l.place(gone.TransferID, 2, farPlace, true)
		l.refusesStep("the failure stands after it", "Payouts", kept.TransferID, 1, why)
		l.restore()
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testVerifyReplacesPages: the transfer that is replaced may be on any page, and a step of the one that replaces it on the next.
func testVerifyReplacesPages(t *testing.T, b *ledgerBooks) {
	const n = 250 // of four steps each
	org, payee := uuid.New(), uuid.New()
	var posts, fails, again, settles []loom.Command
	var last uuid.UUID
	for range n {
		lost, instead := pay(org, payee, 5), pay(org, payee, 5)
		instead.Replaces, last = lost.TransferID, instead.TransferID
		posts, fails = append(posts, lost), append(fails, fail(lost.TransferID))
		again, settles = append(again, instead), append(settles, settle(instead.TransferID))
	}
	b.must(slices.Concat(posts, fails, again, settles)...)
	if found, proof := verify(t, b.Client); len(found) > 0 || proof.Steps != 4*n {
		t.Errorf("verify found %+v, and compared %+v", found, proof)
	}
	b.exec(strings.ReplaceAll(strings.ReplaceAll(`UPDATE loom_events SET data=(SELECT k.data FROM loom_events k WHERE k.version=1 AND k.aggregate_id='{first}') WHERE version=1 AND aggregate_id='{last}'`,
		"{first}", again[0].(*booksgen.PostPay).TransferID.String()), "{last}", posts[n-1].(*booksgen.PostPay).TransferID.String()))
	// a lost one now says that it replaces the first, which failed after it was posted
	if found, _ := verify(t, b.Client); !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
		return d.Kind == loom.DiffersLog && d.Version == 1 && strings.Contains(d.Has, "had not failed")
	}) || slices.ContainsFunc(found, func(d loom.LedgerDifference) bool { return d.TransferID == last }) {
		t.Errorf("verify found %+v", found)
	}
}

// testVerifyLaterSchema: a transfer is given a field, and builds from before and after that post side by side. A step lacks the field if its build did,
// also one of another transfer of the ledger. None of that is damage, and a field that no form lacks is still missed.
func testVerifyLaterSchema(t *testing.T, b *ledgerBooks) {
	b.exec(`DELETE FROM loom_ledger_transfers`) // so far only the older build was there
	older := b.olderBooks()
	alone := booksClient(t, b.store, 0, &loom.Registry{Service: b.Registry().Service})
	org, payee := uuid.New(), uuid.New()
	early := func() *olderPostPay {
		return &olderPostPay{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Payee: booksgen.PayoutsPayee(payee), Amount: 5, Unit: "USD", PaymentID: uuid.New()}
	}
	fee := func() *booksgen.PostFee {
		return &booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Amount: 3, Unit: "USD"}
	}
	settle := func(id uuid.UUID) *booksgen.SettlePayouts {
		return &booksgen.SettlePayouts{Namespace: "eu", TransferID: id}
	}
	post := func(c *loom.Client, cmds ...loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmds...); err != nil {
			t.Fatal(err)
		}
	}
	sound := func(when string, clients ...*loom.Client) {
		t.Helper()
		for _, c := range clients {
			if found, _ := verify(t, c); len(found) > 0 {
				t.Errorf("%s: verify found %+v", when, found)
			}
			if _, err := c.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
				t.Errorf("%s: %v", when, err)
			}
		}
	}
	fields := func(id uuid.UUID, want bool) {
		t.Helper()
		for _, data := range b.lines(`SELECT CAST(data AS text) FROM loom_events WHERE aggregate_id='` + id.String() + `'`) {
			if strings.Contains(data, `"method"`) != want {
				t.Errorf("a step has the new field, %v, and it is %s", !want, data)
			}
		}
	}
	if err := older.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	waits, over, spent := early(), early(), fee()
	post(older, waits, over, spent, settle(over.TransferID))
	sound("before the field", older, alone)

	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	sound("after Migrate", older, b.Client, alone)
	with, null, newFee, late, lateFee := pay(org, payee, 5), pay(org, payee, 5), fee(), early(), fee()
	with.Method = booksgen.PayMethodAch
	post(b.Client, with, null, newFee, settle(waits.TransferID))
	post(older, late, lateFee, settle(with.TransferID))
	post(b.Client, settle(late.TransferID), &booksgen.ReturnPayouts{Namespace: "eu", TransferID: over.TransferID, ReturnID: uuid.New(), Amount: 2, Reason: "R10"})
	for _, id := range []uuid.UUID{waits.TransferID, over.TransferID, spent.TransferID, late.TransferID, lateFee.TransferID} {
		fields(id, false)
	}
	for _, id := range []uuid.UUID{with.TransferID, null.TransferID, newFee.TransferID} {
		fields(id, true)
	}
	sound("with steps of both builds", older, b.Client, alone)
	b.proven()

	// each form has payment_id, so a step without it is of none, whichever build has posted it
	clients := []*loom.Client{older, b.Client, alone}
	for n, id := range []uuid.UUID{waits.TransferID, spent.TransferID, with.TransferID, null.TransferID, newFee.TransferID} {
		was := b.lines(`SELECT CAST(data AS text) FROM loom_events WHERE aggregate_id='` + id.String() + `' ORDER BY version`)
		b.exec(strings.ReplaceAll(b.without("payment_id"), "{id}", id.String()))
		c := clients[n%3]
		if found, _ := verify(t, c); !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
			return d.Kind == loom.DiffersLog && d.TransferID == id && strings.Contains(d.Has, "payment_id is missing")
		}) {
			t.Errorf("without payment_id verify found %+v", found)
		}
		if _, err := c.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: true}); err == nil || !strings.Contains(err.Error(), id.String()) {
			t.Errorf("without payment_id the rebuild answered %v", err)
		}
		for i, data := range was {
			b.exec(fmt.Sprintf(`UPDATE loom_events SET data='%s' WHERE aggregate_id='%s' AND version=%d`, data, id, i+1))
		}
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil { // what was held is let go
		t.Fatal(err)
	}
	b.proven()
}

// testVerifyEarlierSchema: a build whose schema has one field less, or has made one of another kind of it. The store knows how it was.
func testVerifyEarlierSchema(t *testing.T, b *ledgerBooks) {
	b.must(contentReceive())
	b.proven()
	reg := books.NewRegistry()
	reg.Ledgers[2].Transfers[0].New = func() loom.Command { return &olderReceive{} }
	for _, e := range reg.Events {
		if e.Name == "StockPending" {
			e.New = func() any { return &olderStockPending{} }
		}
	}
	newer, err := loom.New(loom.Config{DB: b.store.DB, SQLitePath: b.store.SQLitePath, Registry: reg, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { newer.Close(t.Context()) })
	if found, _ := verify(t, newer); kinds(found) != "declaration 1" || !strings.Contains(found[0].Want, "for transfer Receive as this build declares it, which Migrate writes") {
		t.Errorf("a build for which Migrate has not run found %+v", found)
	}
	if err := newer.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	alone := booksClient(t, b.store, 0, &loom.Registry{Service: b.Registry().Service})
	for _, c := range []*loom.Client{newer, b.Client, alone} {
		if found, _ := verify(t, c); len(found) > 0 {
			t.Errorf("after the schema has changed verify found %+v", found)
		}
		if _, err := c.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
			t.Error(err)
		}
	}
}

// testVerifyDeclaration changes each column of loom_ledgers. What only a build says is seen by a build that declares the ledger.
func testVerifyDeclaration(t *testing.T, b *ledgerBooks, mine func(damage int) bool) {
	l := b.soundLog()
	l.tooMuch()
	l.keep()
	type change struct {
		to          string
		seen, alone bool
	}
	changes := map[string][]change{
		"service": {{`''`, true, true}, {`upper(service)`, true, true}},
		"name":    {{`''`, true, true}, {`upper(name)`, true, true}, {`'Credits '`, true, true}},
		"unit":    {{`''`, true, true}, {`upper(unit)`, true, true}, {`' credit'`, true, true}, {`'currency'`, true, false}},
		"scale":   {{`-1`, true, true}, {`9`, true, true}, {`scale+1`, true, false}},
		"release": {{`-1`, true, true}, {`release+1`, false, false}}, // no table and no build says which was the newest
	}
	if l.lite != nil {
		for column := range changes {
			changes[column] = append(changes[column], change{`CAST(` + column + ` AS blob)`, true, true})
		}
		changes["scale"] = append(changes["scale"], change{`''`, true, true}, change{`'zero'`, true, true}, change{`0.5`, true, true})
		changes["release"] = append(changes["release"], change{`''`, true, true}, change{`0.5`, true, true})
	}
	names := `SELECT CAST(column_name AS text) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='loom_ledgers'`
	if l.lite != nil {
		names = `SELECT name FROM pragma_table_info('loom_ledgers')`
	}
	columns := l.lines(names)
	if len(columns) != 6 {
		t.Errorf("loom_ledgers has the columns %v", columns)
	}
	damage := -1
	for _, column := range columns {
		if column == "totals" {
			continue // testVerifyTotalsFlag
		}
		if len(changes[column]) == 0 {
			t.Errorf("column %s is in no test", column)
		}
		if err := l.tryExec(`UPDATE loom_ledgers SET ` + column + `=NULL WHERE name='Credits'`); err == nil {
			t.Errorf("the store takes a ledger without its %s", column)
			l.restore()
		}
		for i, c := range changes[column] {
			if damage++; !mine(damage) {
				continue
			}
			what := column + "=" + c.to
			l.exec(`UPDATE loom_ledgers SET ` + what + ` WHERE name='Credits'`)
			before := l.numbers()
			for client, sees := range map[*loom.Client]bool{l.Client: c.seen, l.alone: c.alone} {
				var found []loom.LedgerDifference
				_, err := client.VerifyLedgers(t.Context(), func(d loom.LedgerDifference) error { found = append(found, d); return nil })
				declared := slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
					return d.Kind == loom.DiffersDeclaration && !strings.HasPrefix(d.Has, "totals")
				}) ||
					strings.Contains(fmt.Sprint(err), "a declaration in loom_ledgers") || column == "unit" && strings.Contains(kinds(found), "log")
				if err == nil || declared != sees {
					t.Errorf("%s: alone %v, verify answered %v, %+v", what, client == l.alone, err, found)
				}
			}
			client := l.Client
			if c.alone && i%2 == 1 {
				client = l.alone
			}
			done, err := client.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: i%2 == 0})
			if c.seen != (err != nil) || c.seen && slices.ContainsFunc(done, func(r loom.LedgerRebuild) bool { return r.Ledger == "Credits" && (r.Done || r.Steps+r.Accounts > 0) }) {
				t.Errorf("%s: the rebuild answered %+v, %v", what, done, err)
			}
			credits := func(line string) bool { return !strings.Contains(line, " Credits ") }
			if now := slices.DeleteFunc(l.numbers(), credits); c.seen && !slices.Equal(now, slices.DeleteFunc(before, credits)) {
				t.Errorf("%s: the rebuild has made the balances %v", what, now)
			}
			l.overspend(what, "Credits")
			l.restore()
		}
	}
}

// testVerifyTotalsFlag: with loom_ledgers.totals cleared, transfers are not counted any more and what a total had can still be read. Neither command goes
// by it.
func testVerifyTotalsFlag(t *testing.T, b *ledgerBooks) {
	h := b.history()
	right := b.lines(`SELECT name, totals FROM loom_ledgers ORDER BY name`)
	alone := booksClient(t, b.store, 0, &loom.Registry{Service: b.Registry().Service})
	flags := map[string]string{"cleared": `UPDATE loom_ledgers SET totals=false`, "set": `UPDATE loom_ledgers SET totals=true`, "the wrong way round": `UPDATE loom_ledgers SET totals=NOT totals`}
	if b.lite != nil {
		flags["no boolean"] = `UPDATE loom_ledgers SET totals=7`
		flags["a text"] = `UPDATE loom_ledgers SET totals='true'`
	}
	for what, damage := range flags {
		for _, c := range []*loom.Client{b.Client, alone} {
			b.exec(damage)
			stale := what == "cleared" || what == "the wrong way round"
			if stale {
				b.must(bonus(h.worker, 9)) // which no total counts
			}
			found, _ := verify(t, c)
			n := strings.Count(kinds(found), loom.DiffersDeclaration)
			if n == 0 || stale && !strings.Contains(kinds(found), "total") || slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
				return d.Kind == loom.DiffersDeclaration && !strings.HasPrefix(d.Want, "totals ")
			}) {
				t.Errorf("%s: verify found %+v", what, found)
			}
			if _, err := c.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			if now := b.lines(`SELECT name, totals FROM loom_ledgers ORDER BY name`); !slices.Equal(now, right) {
				t.Errorf("%s: after the rebuild the ledgers are %v, and were %v", what, now, right)
			}
			b.must(bonus(h.worker, 1)) // counts again
			b.proven()
		}
	}

	// no rule is left, and what it counted is: neither command goes by the rules alone
	b.exec(`DELETE FROM loom_ledger_total_rules`)
	if found, _ := verify(t, alone); !strings.Contains(kinds(found), "declaration 1") || !strings.Contains(kinds(found), "total") {
		t.Errorf("without a rule verify found %+v", found)
	}
	if _, err := alone.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	if found, _ := verify(t, alone); len(found) > 0 {
		t.Errorf("without a rule verify found %+v after the rebuild", found)
	}
	b.exec(`UPDATE loom_ledgers SET totals=true WHERE name='Wages'`)

	// a store in which no ledger ever had a total has no table for one
	for _, table := range []string{"loom_ledger_totals", "loom_ledger_total_steps", "loom_ledger_total_rules"} {
		b.exec(`DROP TABLE ` + table)
	}
	if found, _ := verify(t, alone); kinds(found) != "declaration 1" {
		t.Errorf("without the tables verify found %+v", found)
	}
	if _, err := alone.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	if found, _ := verify(t, alone); len(found) > 0 {
		t.Errorf("after the rebuild verify found %+v", found)
	}
}

// testVerifyDeclarationRows: a ledger is not left out because one table does not have it.
func testVerifyDeclarationRows(t *testing.T, b *ledgerBooks) {
	l := b.soundLog()
	l.tooMuch()
	l.keep()
	for _, damage := range []string{
		`DELETE FROM loom_ledgers WHERE name='Credits'`,
		`DELETE FROM loom_ledgers WHERE name IN ('Credits', 'Wages')`,
		`DELETE FROM loom_ledger_accounts WHERE ledger='Credits'`,
		`DELETE FROM loom_ledger_accounts WHERE ledger='Credits' AND account='customer'`,
		`UPDATE loom_ledger_accounts SET account='CUSTOMER' WHERE ledger='Credits' AND account='customer'`,
		`UPDATE loom_ledger_accounts SET has_id=false WHERE ledger='Credits' AND account='customer'`,
		`DELETE FROM loom_ledger_transfers WHERE ledger='Credits'`,
		`DELETE FROM loom_ledger_transfers WHERE ledger='Credits' AND transfer='Unlock'`,
		`UPDATE loom_ledger_transfers SET transfer='UNLOCK' WHERE transfer='Unlock'`,
		`UPDATE loom_ledger_transfers SET form='' WHERE transfer='Unlock'`,
		`UPDATE loom_ledger_transfers SET form=form || ' ' WHERE transfer='Unlock'`,
		`UPDATE loom_ledger_transfers SET form=replace(form, '"instant":true', '"instant":false') WHERE transfer='Unlock'`,
		`UPDATE loom_ledger_transfers SET form=replace(form, 'customer', 'consumer') WHERE transfer='Unlock'`,
		`UPDATE loom_ledger_transfers SET form=replace(form, '"fields":{}', '"fields":{"fee":"money"}') WHERE transfer='Unlock'`,
	} {
		l.exec(damage)
		before := l.numbers()
		for _, c := range []*loom.Client{l.Client, l.alone} {
			found, _ := verify(t, c)
			if !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
				return d.Ledger == "Credits" && (d.Kind == loom.DiffersDeclaration || d.Kind == loom.DiffersLog)
			}) {
				t.Errorf("%s: verify found %+v", damage, found)
			}
			if _, err := c.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Ledger: "Credits", DropLost: true}); err == nil {
				t.Errorf("%s: the rebuild says that all is well", damage)
			}
		}
		if now := l.numbers(); !slices.Equal(now, before) {
			t.Errorf("%s: the rebuild has made the balances %v", damage, now)
		}
		l.overspend(damage, "Credits")
		l.restore()
	}

	// a total that is not what it was declared as is not counted anew by that
	for damage, alone := range map[string]bool{`account='sales'`: true, `step='PENDING'`: true, `zone='Mars/Olympus'`: true, `zone='Europe/Berlin'`: false, `transfers='["Bonus"]'`: false} {
		l.exec(`UPDATE loom_ledger_total_rules SET ` + damage + ` WHERE total='earned'`)
		clients := []*loom.Client{l.Client}
		if alone {
			clients = append(clients, l.alone)
		}
		for _, c := range clients {
			_, wrong := c.VerifyLedgers(t.Context(), nil)
			if found := (*loom.LedgerRebuild)(nil); wrong == nil || found != nil {
				t.Errorf("%s: verify found nothing", damage)
			}
			if _, err := c.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Ledger: "Wages", All: true}); err == nil || errors.Is(err, loom.ErrLedgerDiffers) {
				t.Errorf("%s: the rebuild answered %v", damage, err)
			}
		}
		l.restore()
	}
}
