package loom

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// SQLite keeps any value in any column. An id in capitals, or a name that is a blob, reads as the right one in Go, but no
// statement that looks for it finds it, and none adds it up. PostgreSQL has a type for each, and dates that are none
// (infinity), which cannot be read. So the form of each value is checked first, in the database. A row in which one
// has another form than Loom writes is a difference, and to all else that is compared it is not there: for Loom
// it is not there either.

// keptTable is a table with rows of transfers, and its columns by what Loom writes in them. The counters are not among
// them, since kept64 reads any of these.
type keptTable struct {
	name, kind string
	// small are whole numbers of 32 bits, and large of 64.
	texts, ids, small, large, times []string
	// refs are ids that may be null.
	refs []string
}

var (
	entryTable = keptTable{name: "loom_ledger_entries", kind: DiffersEntry, texts: []string{"service", "namespace", "ledger", "account", "unit", "transfer", "step"},
		ids: []string{"account_id", "transfer_id"}, small: []string{"version"}, large: []string{"global_seq"}, times: []string{"at", "counts_from", "recorded_at"}, refs: []string{"replaces"}}
	balanceTable = keptTable{name: "loom_ledger_balances", kind: DiffersBalance, texts: []string{"service", "namespace", "ledger", "account", "unit"}, ids: []string{"account_id"}}
	pendingTable = keptTable{name: "loom_ledger_pending", kind: DiffersPending, texts: []string{"service", "namespace", "ledger", "transfer"},
		ids: []string{"transfer_id"}, large: []string{"global_seq"}, times: []string{"recorded_at"}}
	totalStepTable = keptTable{name: "loom_ledger_total_steps", kind: DiffersTotal, texts: []string{"service", "namespace", "ledger", "total", "unit", "step"},
		ids: []string{"account_id", "transfer_id"}, small: []string{"version", "year"}, large: []string{"global_seq"}, times: []string{"at", "counts_from", "recorded_at"}}
	totalTable = keptTable{name: "loom_ledger_totals", kind: DiffersTotal, texts: []string{"service", "namespace", "ledger", "total", "unit"}, ids: []string{"account_id"}, small: []string{"year"}}

	// totalTables have the rows of the totals.
	totalTables = []*keptTable{&totalStepTable, &totalTable}

	// eventTable is what a ledger reads of the log, besides what a step says.
	eventTable = keptTable{name: "loom_events", kind: DiffersLog, texts: []string{"service", "namespace", "aggregate_type", "type"}, ids: []string{"aggregate_id"}, small: []string{"version", "schema_version"}, times: []string{"at"}}
)

func (t *keptTable) columns() []string {
	return slices.Concat(t.texts, t.ids, t.small, t.large, t.times, t.refs)
}

// uuidGlob is an id as Loom writes it.
var uuidGlob = func() string {
	hex := func(n int) string { return strings.Repeat("[0-9a-f]", n) }
	return strings.Join([]string{hex(8), hex(4), hex(4), hex(4), hex(12)}, "-")
}()

// asWritten is the condition for a column to have the form that Loom writes. It is empty if the store sees to that.
func (c *Client) asWritten(t *keptTable, column string) string {
	if c.pool != nil {
		if slices.Contains(t.times, column) {
			return "isfinite(" + column + ")"
		}
		return ""
	}
	id := "typeof(" + column + ")='text' AND length(CAST(" + column + " AS blob))=36 AND " + column + " GLOB '" + uuidGlob + "'" // GLOB ends at a zero byte
	switch {
	case slices.Contains(t.ids, column):
		return id
	case slices.Contains(t.refs, column):
		return "(" + column + " IS NULL OR " + id + ")"
	case slices.Contains(t.small, column):
		return fmt.Sprintf("typeof(%s)='integer' AND %s BETWEEN %d AND %d", column, column, math.MinInt32, math.MaxInt32)
	case slices.Contains(t.texts, column):
		return "typeof(" + column + ")='text'"
	}
	return "typeof(" + column + ")='integer'"
}

// ofText leaves out a name that is a blob, in what goes from one name to the next: SQLite puts these after every text, so
// a walk would find the same ones again and again, also while such rows are left alone.
func (c *Client) ofText(column string) string {
	if c.pool != nil {
		return ""
	}
	return " AND typeof(" + column + ")='text'"
}

// rowForm is the condition for a row to have the form that Loom writes, and empty if every row has it.
func (c *Client) rowForm(t *keptTable) string {
	var all []string
	for _, column := range t.columns() {
		if is := c.asWritten(t, column); is != "" {
			all = append(all, is)
		}
	}
	return strings.Join(all, " AND ")
}

// from is a table without the rows of another form, for a FROM. It costs nothing if checkForms has found none.
func (w *ledgerWalk) from(t *keptTable) string { return w.fromAs(t, t.name) }

func (w *ledgerWalk) fromAs(t *keptTable, alias string) string {
	if !w.odd[t] {
		return t.name + " AS " + alias
	}
	return "(SELECT * FROM " + t.name + " WHERE " + w.c.rowForm(t) + ") AS " + alias
}

// checkDeclared is an error if SQLite has a declaration under a name that is a blob. It would be left out, with all that
// belongs to it.
func (c *Client) checkDeclared(ctx context.Context, q querier, totals bool) error {
	if c.pool != nil {
		return nil
	}
	names := map[string][]string{"loom_ledgers": {"service", "name"}, "loom_ledger_accounts": {"service", "ledger", "account"}, "loom_ledger_transfers": {"service", "ledger", "transfer", "form"}}
	if totals {
		names["loom_ledger_total_rules"] = []string{"service", "ledger", "total", "account"}
	}
	for table, columns := range names {
		var odd bool
		if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+table+` WHERE (service=$1 OR service=CAST($1 AS blob)) AND (typeof(`+
			strings.Join(columns, `)<>'text' OR typeof(`)+`)<>'text'))`, c.reg.Service).Scan(&odd); err != nil {
			return err
		}
		if odd {
			return fmt.Errorf("a declaration in %s has a name that is no text, so nothing finds it", table)
		}
	}
	return nil
}

// checkForms finds the rows of the tables that have another form than Loom writes, entries first. Of a name in another
// form it gives the text.
func (w *ledgerWalk) checkForms(ctx context.Context) error {
	if w.c.pool == nil {
		// all of the log: a step whose namespace is a blob is in none that the walk comes to
		if err := w.checkForm(ctx, &eventTable, func(args *sqlArgs) string {
			return " AND CAST(aggregate_type AS text) IN (" + args.list(w.kept) + ")"
		}); err != nil {
			return fmt.Errorf("the steps in the log: %w", err)
		}
	}
	for _, t := range w.tables() {
		if err := w.checkForm(ctx, t, func(args *sqlArgs) string {
			if w.ledger == "" {
				return ""
			}
			return " AND CAST(ledger AS text)=" + args.add(w.ledger)
		}); err != nil {
			return fmt.Errorf("the rows of %s: %w", t.name, err)
		}
	}
	return nil
}

// checkSteps finds the steps in the log of PostgreSQL that have another form. It looks at one ledger, as the log of a service may be large and
// the names in it are what they say.
func (w *ledgerWalk) checkSteps(ctx context.Context, l ledgerOf) error {
	if w.c.pool == nil {
		return nil // checkForms has seen to these
	}
	return w.checkForm(ctx, &eventTable, func(args *sqlArgs) string {
		return " AND namespace=" + args.add(l.namespace) + " AND aggregate_type=" + args.add(l.name)
	})
}

func (w *ledgerWalk) checkForm(ctx context.Context, t *keptTable, of func(*sqlArgs) string) error {
	form := w.c.rowForm(t)
	if form == "" {
		return nil
	}
	columns := t.columns()
	// a blob is no text of the same letters
	row, service, after := "rowid", "(service=$1 OR service=CAST($1 AS blob))", func(at string) string { return "CAST(" + at + " AS integer)" }
	if w.c.pool != nil {
		row, service, after = "ctid", "service=$1", func(at string) string { return "CAST(" + at + " AS tid)" }
	}
	say := []string{"CAST(" + row + " AS text)"}
	for _, column := range columns {
		is := w.c.asWritten(t, column)
		if is == "" {
			is = "true"
		}
		say = append(say, column, is)
	}
	if t == &eventTable {
		columns = append(columns, "global_seq")
		say = append(say, "global_seq", "true")
	}
	for last := ""; ; {
		n := 0
		if err := w.page(func(q querier) error {
			args := sqlArgs{w.c.reg.Service}
			where := of(&args)
			if last != "" {
				where += " AND " + row + ">" + after(args.add(last))
			}
			rows, err := q.Query(ctx, fmt.Sprintf(`SELECT %s FROM %s WHERE %s%s AND NOT (%s) ORDER BY %s LIMIT %d`,
				strings.Join(say, ", "), t.name, service, where, form, row, walkSteps), args...)
			if err != nil {
				return err
			}
			defer rows.Close()
			var entries []LedgerDifference
			for rows.Next() {
				has, right := make([]any, len(columns)), make([]bool, len(columns))
				into := []any{&last}
				for i := range columns {
					into = append(into, &has[i], &right[i])
				}
				if err := rows.Scan(into...); err != nil {
					return err
				}
				n++
				w.odd[t] = true
				d := oddRow(t, last, columns, has, right)
				if t == &entryTable {
					entries = append(entries, d)
				}
				if err := w.found(d); err != nil {
					return err
				}
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
			return w.oddEntries(ctx, q, entries)
		}); err != nil || n < walkSteps {
			return err
		}
	}
}

// oddEntries looks for the steps of entries that have another form. One whose step is where the entry says is written again from that.
func (w *ledgerWalk) oddEntries(ctx context.Context, q querier, entries []LedgerDifference) error {
	of := map[ledgerOf][]orphan{}
	for _, d := range entries {
		l, o := ledgerOf{d.Namespace, d.Ledger}, orphan{stepKey{d.TransferID, d.Version}, d.GlobalSeq}
		there, err := w.c.hasStep(ctx, q, l, o.stepKey)
		if err != nil {
			return err
		}
		if !there && !slices.Contains(of[l], o) {
			of[l] = append(of[l], o)
		}
	}
	for l, orphans := range of {
		if err := w.elsewhere(ctx, q, l, orphans); err != nil {
			return err
		}
	}
	return nil
}

// oddRow is the difference for a row that has another form, with all that can be read of it.
func oddRow(t *keptTable, row string, columns []string, has []any, right []bool) LedgerDifference {
	d := LedgerDifference{Kind: t.kind, table: t, row: row}
	var said []string
	for i, column := range columns {
		word := wordOf(has[i])
		n, whole := has[i].(int64)
		if n32, ok := has[i].(int32); ok {
			n, whole = int64(n32), true
		}
		switch column {
		case "namespace":
			d.Namespace = word
		case "ledger", "aggregate_type":
			d.Ledger = word
		case "account":
			d.Account = word
		case "unit":
			d.Unit = word
		case "total":
			d.Total = word
		case "account_id":
			d.AccountID, _ = uuid.Parse(word)
		case "transfer_id", "aggregate_id":
			d.TransferID, _ = uuid.Parse(word)
		case "version":
			d.Version = int(n)
		case "global_seq":
			d.GlobalSeq = n
		case "year":
			if year := int(n); whole {
				d.Year = &year
			}
		}
		if !right[i] {
			said = append(said, fmt.Sprintf("%s %q", column, word))
		}
	}
	d.Has = strings.Join(said, ", ") + ", in a form that Loom does not write and cannot find"
	return d
}

// wordOf is a value as a store gives it.
func wordOf(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case [16]byte:
		return uuid.UUID(v).String()
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(v)
}

// writeForm removes a row of another form, since what it should be is written again from the log or the entries. An entry whose step is gone
// from the log stays, unless the caller has said otherwise. Nobody can say then whose it is, so nothing that differs in
// its ledger and namespace is let go. The rows of a ledger whose log is broken all stay.
func (r *ledgerRepair) writeForm(ctx context.Context, tx Tx, d LedgerDifference) error {
	l := ledgerOf{d.Namespace, d.Ledger}
	done := r.of(d.Ledger)
	if r.shut(l) || d.table.kind == DiffersTotal && r.o.Total != "" && r.o.Total != d.Total {
		return nil
	}
	if d.table == &entryTable && !r.o.DropLost {
		known, err := r.readable(ctx, tx, `namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND version=$5`, l.namespace, l.name, d.TransferID, d.Version)
		if err == nil && !known {
			known, err = r.stepAt(ctx, tx, d.GlobalSeq)
		}
		if err != nil {
			return err
		}
		if !known {
			r.unknown[l], r.stays[d.Ledger] = true, true
			r.odd++
			return nil
		}
	}
	if d.table == &entryTable || d.table == &pendingTable {
		done.Steps++
	}
	row := "rowid=CAST($1 AS integer)"
	if r.c.pool != nil {
		row = "ctid=CAST($1 AS tid)"
	}
	_, err := tx.Exec(ctx, `DELETE FROM `+d.table.name+` WHERE `+row+` AND NOT (`+r.c.rowForm(d.table)+`)`, d.row)
	return err
}

// stepAt says whether the log has a step of any ledger at that place.
func (r *ledgerRepair) stepAt(ctx context.Context, tx Tx, seq int64) (known bool, err error) {
	return r.readable(ctx, tx, `global_seq=$2`, seq)
}

// readable says whether the log has that step and says what it wrote. Only then are its entries written again, and may one
// that is not where it should be go. If there is a step that cannot be read, the entry is the last that says what it was.
func (r *ledgerRepair) readable(ctx context.Context, tx Tx, is string, args ...any) (bool, error) {
	events, err := r.c.queryEvents(ctx, tx, `SELECT `+eventColumns+` FROM loom_events WHERE service=$1 AND `+is+` AND `+ofLedger+` AND `+r.c.rowForm(&eventTable), append([]any{r.c.reg.Service}, args...)...)
	if err != nil || len(events) == 0 {
		return false, err
	}
	l := r.declared[events[0].AggregateType]
	if l == nil {
		return false, nil
	}
	_, _, err = (&stepReader{c: r.c, l: l}).content(events[0])
	return err == nil, nil
}
