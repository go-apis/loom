package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// lawStore is what one case finds: the ledgers that it declares, and nothing in them.
type lawStore struct {
	*lawHome
	rules   *ledgerlaws.Rules
	service string
	file    string
	turns   *lawTurns
	clients []*lawClient
	last    *ledgerlaws.State
}

func (h *lawHome) begin(rules *ledgerlaws.Rules, clients int) *lawStore {
	h.t.Helper()
	h.cases++
	h.nextPlain()
	s := &lawStore{lawHome: h, rules: rules, service: fmt.Sprintf("laws%d", h.cases), turns: newLawTurns(h.waiting())}
	if h.pool == nil {
		if h.cases == 1 {
			h.template()
		}
		s.file = s.copyOf(h.path("template"))
	}
	for range clients {
		s.clients = append(s.clients, s.client())
	}
	h.migrate(s.clients[0].c)
	return s
}

// template is a file that has all tables, on which most of the time of a case would go.
func (h *lawHome) template() {
	total := ledgerlaws.Total{Ledger: "Cash", Name: "earned", On: "hand", Step: "settled", Zone: "UTC", Transfers: []string{"Give"}}
	c := h.open(lawRegistry("template", &ledgerlaws.Rules{Totals: []ledgerlaws.Total{total}}), h.path("template"), nil)
	h.migrate(c.c)
	h.close(c) // which folds the log of SQLite into the file
}

func (s *lawStore) client() *lawClient {
	p := s.open(lawRegistry(s.service, s.rules), s.file, s.turns)
	if s.pool == nil {
		// what is in the file and in its log at that moment is what the next process finds
		p.die = func() { s.file = s.copyOf(s.file) }
	}
	// A client looks for this table once in its life, and holds a mutex meanwhile: another call of it could not have a turn then.
	if there, err := p.c.floorsKept(s.t.Context(), p.c.db); err != nil || !there {
		s.t.Fatalf("the table of the event floors: %v, %v", there, err)
	}
	return p
}

func (h *lawHome) copyOf(path string) string {
	h.files++
	to := h.path(fmt.Sprintf("file%d", h.files))
	for _, part := range []string{"", "-wal"} {
		raw, err := os.ReadFile(path + part)
		if errors.Is(err, os.ErrNotExist) && part != "" {
			continue
		}
		if err == nil {
			err = os.WriteFile(to+part, raw, 0o600)
		}
		if err != nil {
			h.t.Errorf("copy a store: %v", err)
		}
	}
	return to
}

func (s *lawStore) end() {
	for _, p := range s.clients {
		s.close(p)
	}
	if s.pool == nil {
		files, _ := filepath.Glob(filepath.Join(s.dir, "file*"))
		for _, file := range files {
			os.Remove(file)
		}
	}
}

func (s *lawStore) Do(m ledgerlaws.Move) []ledgerlaws.Result {
	if p := m.Calls[0].Plain; p != nil {
		return []ledgerlaws.Result{s.doPlain(p)}
	}
	tasks := make([]*lawTask, len(m.Calls))
	says := make([]func(func(int64) int) string, len(m.Calls))
	for i, p := range s.clients {
		p.clock.Jump(m.At(i).Sub(p.clock.Now()))
	}
	for i, call := range m.Calls {
		tasks[i] = &lawTask{process: s.clients[call.Client].lawProcess, cut: call.Cut}
	}
	err := s.turns.run(s.t.Context(), m.Order, tasks, func(ctx context.Context, i int) {
		c := s.clients[m.Calls[i].Client].c
		if r := m.Calls[i].Read; r != nil {
			says[i] = lawAnswer(ctx, c, r, s.last, m.Overlap)
			return
		}
		var cmds []Command
		for _, cmd := range m.Calls[i].Do {
			cmds = append(cmds, lawCommand(cmd))
		}
		err := c.Dispatch(ctx, cmds...)
		if err == nil && !tasks[i].process.dead {
			tasks[i].isCut = false // it did without what failed
		}
		says[i] = func(func(int64) int) string { return lawRefusal(err) }
	})
	if err != nil {
		s.stop(tasks)
	}
	results := make([]ledgerlaws.Result, len(tasks))
	for i, t := range tasks {
		results[i] = ledgerlaws.Result{Says: says[i], Cut: t.isCut || t.process.dead}
		if err != nil {
			results[i] = ledgerlaws.Result{Says: func(func(int64) int) string { return "nothing: " + err.Error() }}
		}
	}
	for i, p := range s.clients {
		if p.dead {
			s.close(p)
			s.clients[i] = s.client()
		}
	}
	return results
}

// stop ends calls that hang.
func (s *lawStore) stop(tasks []*lawTask) {
	for _, p := range s.clients {
		p.kill()
	}
	if err := s.turns.await("calls to end that hang", func() bool {
		over := true
		for _, t := range tasks {
			over = over && t.at == lawOver
			if t.at == lawAsks || t.at == lawBusy {
				t.at = lawRuns
				go func() { t.turn <- struct{}{} }()
			}
		}
		return over
	}); err != nil {
		s.t.Fatal(err)
	}
}

func (s *lawStore) doPlain(call *ledgerlaws.Plain) ledgerlaws.Result {
	says, sent, err := s.sendPlain(call)
	if err != nil {
		says = "an error: " + err.Error()
	}
	r := ledgerlaws.Result{Says: func(func(int64) int) string { return says }}
	store := "postgres"
	if s.pool == nil {
		store = "sqlite"
	}
	if most := lawStatements[store][call.What]; len(sent) > most {
		r.More = fmt.Sprintf("sends %d statements to %s, and sent %d before there were ledgers:\n  %s", len(sent), call.What, most, strings.Join(sent, "\n  "))
	}
	return r
}

func (s *lawStore) State() *ledgerlaws.State {
	s.t.Helper()
	state, err := s.state(s.t.Context(), s.clients[0].c)
	if err != nil {
		s.t.Fatalf("read the store: %v", err)
	}
	s.last = state
	return state
}

func (s *lawStore) state(ctx context.Context, c *Client) (*ledgerlaws.State, error) {
	out := &ledgerlaws.State{Balances: map[string][4]int64{}, Sums: map[string][4]int64{}, Totals: map[string][2]int64{}}
	read := func(row func(ScanRow) error, sql string, args ...any) error {
		rows, err := c.db.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		_, err = collectRows(rows, func(r ScanRow) (struct{}, error) { return struct{}{}, row(r) })
		return err
	}
	posted := map[string]*ledgerlaws.Step{}
	tables := []string{"loom_events", "loom_ledger_entries"}
	if len(s.rules.Totals) > 0 {
		tables = append(tables, "loom_ledger_total_steps")
	}
	err := errors.Join(
		read(func(r ScanRow) error {
			var e lawLogged
			var data []byte
			if err := r.Scan(&e.seq, &e.ns, &e.ledger, &e.id, &e.version, &e.event, &data); err != nil {
				return err
			}
			step, err := e.step(data, posted)
			out.Steps, out.Positions = append(out.Steps, step), append(out.Positions, e.seq)
			return err
		}, `SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, data FROM loom_events WHERE service=$1 ORDER BY global_seq`, s.service),
		read(func(r ScanRow) error {
			var ns, ledger, account, unit string
			var id uuid.UUID
			var seq int64
			var by [4]int64
			if err := r.Scan(&seq, &ns, &ledger, &account, &id, &unit, &by[0], &by[1], &by[2], &by[3]); err != nil {
				return err
			}
			out.Entries = append(out.Entries, seq)
			key := ledgerlaws.AccountKey(ns, ledger, lawAccountName(account, id), unit)
			sum := out.Sums[key]
			for i := range sum {
				sum[i] += by[i]
			}
			out.Sums[key] = sum
			return nil
		}, `SELECT global_seq, namespace, ledger, account, account_id, unit, available, balance, pending_in, pending_out FROM loom_ledger_entries WHERE service=$1`, s.service),
	)
	if err != nil {
		return nil, err
	}
	for after := (AccountBalance{}); ; {
		page, err := c.AccountBalances(ctx, after, 1000)
		if err != nil {
			return nil, err
		}
		for _, b := range page {
			out.Balances[ledgerlaws.AccountKey(b.Namespace, b.Account.Ledger, lawAccountName(b.Account.Name, b.Account.ID), b.Unit)] = [4]int64{b.Available, b.Balance, b.PendingIn, b.PendingOut}
		}
		if len(page) < 1000 {
			break
		}
		after = page[len(page)-1]
	}
	if len(s.rules.Totals) > 0 {
		on := map[string]string{}
		for _, t := range s.rules.Totals {
			on[t.Ledger+" "+t.Name] = t.On
		}
		err = errors.Join(
			read(func(r ScanRow) error {
				var ns, ledger, total, unit string
				var id uuid.UUID
				var year int
				var n [2]int64
				err := r.Scan(&ns, &ledger, &total, &id, &unit, &year, &n[0], &n[1])
				out.Totals[ledgerlaws.TotalKey(ns, ledger, total, lawAccountName(on[ledger+" "+total], id), unit, year)] = n
				return err
			}, `SELECT namespace, ledger, total, account_id, unit, year, counted, taken_off FROM loom_ledger_totals WHERE service=$1`, s.service),
			read(func(r ScanRow) error {
				var ledger, total string
				err := r.Scan(&ledger, &total)
				out.Unread = append(out.Unread, ledger+" "+total)
				return err
			}, `SELECT ledger, total FROM loom_ledger_total_rules WHERE service=$1 AND NOT filled`, s.service),
		)
		if err != nil {
			return nil, err
		}
	}
	for _, table := range tables {
		if err := s.whole(ctx, c, table, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// whole reads every column of a table, whatever they are.
func (s *lawStore) whole(ctx context.Context, c *Client, table string, out *ledgerlaws.State) error {
	if s.pool != nil {
		rows, err := s.pool.Query(ctx, `SELECT to_jsonb(r)::text FROM `+table+` r WHERE service=$1`, s.service)
		if err != nil {
			return err
		}
		all, err := pgx.CollectRows(rows, pgx.RowTo[string])
		for _, row := range all {
			out.Rows = append(out.Rows, table+" "+row)
		}
		return err
	}
	rows, err := c.db.(*workflowTestStorage).store.(*sqliteStorage).db.QueryContext(ctx, `SELECT * FROM `+table+` WHERE service=?`, s.service)
	if err != nil {
		return err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return err
	}
	for rows.Next() {
		values, into := make([]any, len(names)), make([]any, len(names))
		for i := range values {
			into[i] = &values[i]
		}
		if err := rows.Scan(into...); err != nil {
			return err
		}
		row := table
		for i, name := range names {
			if raw, ok := values[i].([]byte); ok {
				values[i] = string(raw)
			}
			row += fmt.Sprintf(" %s=%v", name, values[i])
		}
		out.Rows = append(out.Rows, row)
	}
	return rows.Err()
}

// lawLogged is an event of a ledger as the log has it.
type lawLogged struct {
	seq               int64
	ns, ledger, event string
	id                uuid.UUID
	version           int
}

// step reads it without the code of the ledger. posted has the first step of each transfer.
func (e *lawLogged) step(raw []byte, posted map[string]*ledgerlaws.Step) (ledgerlaws.Step, error) {
	var d struct {
		Transfer   string     `json:"transfer"`
		From       string     `json:"from"`
		FromID     uuid.UUID  `json:"from_id"`
		To         string     `json:"to"`
		ToID       uuid.UUID  `json:"to_id"`
		Amount     int64      `json:"amount"`
		Unit       string     `json:"unit"`
		At         time.Time  `json:"at"`
		CountsFrom time.Time  `json:"counts_from"`
		Replaces   *uuid.UUID `json:"replaces"`
		Note       string     `json:"note"`
		Memo       *string    `json:"memo"`
		Reason     string     `json:"reason"`
		ReturnID   uuid.UUID  `json:"return_id"`
		Returned   int64      `json:"returned"`
		Left       int64      `json:"left"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return ledgerlaws.Step{}, fmt.Errorf("%s at %d: %w", e.event, e.seq, err)
	}
	s := ledgerlaws.Step{
		Command: ledgerlaws.Command{NS: e.ns, Ledger: e.ledger, ID: lawNumber(e.id), Kind: d.Transfer, From: lawAccountName(d.From, d.FromID), To: lawAccountName(d.To, d.ToID),
			Amount: d.Amount, Unit: d.Unit, Note: d.Note, Memo: d.Memo},
		Version: e.version, State: strings.ToLower(strings.TrimPrefix(e.event, e.ledger)), Moved: d.Amount, Happened: d.At, CountsFrom: d.CountsFrom,
		Reason: d.Reason, Return: lawNumber(d.ReturnID), Returned: d.Returned, Left: d.Left,
	}
	if d.Replaces != nil {
		s.Replaces = lawNumber(*d.Replaces)
	}
	key := fmt.Sprint(e.ns, e.ledger, e.id)
	if e.version == 1 || posted[key] == nil {
		posted[key] = &s
	}
	s.Amount = posted[key].Amount
	return s, nil
}

// lawReader is what the ledger in memory can be asked as well.
type lawReader interface {
	LedgerReader
	BalanceAt(context.Context, BalanceQuery) (LedgerBalance, error)
	Statement(context.Context, StatementQuery) ([]StatementEntry, error)
}

// lawAnswer asks a question, and says the answer in the words of the model. A question for a list asks for page after page, but not beside
// other calls: what is written between two pages is in the second one, and no law is against that.
func lawAnswer(ctx context.Context, c lawReader, r *ledgerlaws.Read, state *ledgerlaws.State, overlap bool) func(func(int64) int) string {
	at := func(place int) int64 { // that place in the log
		if place <= 0 {
			return 0
		}
		return state.Positions[place-1]
	}
	var by *int64
	if r.By >= 0 {
		seq := at(r.By)
		by = &seq
	}
	account := lawAccount(r.Ledger, cmp.Or(r.Account, "box"))
	fails := func(err error) func(func(int64) int) string {
		return func(func(int64) int) string { return "an error: " + err.Error() }
	}
	text := func(s string) func(func(int64) int) string { return func(func(int64) int) string { return s } }
	switch r.What {
	case "balance":
		b, err := c.Balance(ctx, r.NS, account, r.Unit)
		if err != nil {
			return fails(err)
		}
		return text(lawSums(b))
	case "balanceat":
		b, err := c.BalanceAt(ctx, BalanceQuery{Namespace: r.NS, Account: account, Unit: r.Unit, At: r.At, RecordedBy: by})
		if err != nil && strings.Contains(err.Error(), "does not fit 64 bits") {
			return text("too large")
		}
		if err != nil {
			return fails(err)
		}
		return text(lawSums(b))
	case "statement":
		page, err := c.Statement(ctx, StatementQuery{Namespace: r.NS, Account: account, Unit: r.Unit, After: at(r.After), Limit: r.Limit})
		if err != nil {
			return fails(err)
		}
		return lawLines(page, func(e StatementEntry, place func(int64) int) string {
			by := [4]int64{e.Change.Available, e.Change.Balance, e.Change.PendingIn, e.Change.PendingOut}
			return fmt.Sprintf("%d: t%d v%d %s %v %q at %s counts from %s", place(e.GlobalSeq), lawNumber(e.TransferID), e.Version, e.Step, by, e.Unit, ledgerlaws.Date(e.At), ledgerlaws.Date(e.CountsFrom))
		})
	case "transfer":
		t, err := c.Transfer(ctx, r.Ledger, r.NS, lawTransferID(r.ID))
		if err != nil {
			return fails(err)
		}
		return lawTransfer(t)
	case "total":
		t, err := c.Total(ctx, TotalQuery{Namespace: r.NS, Account: account, Total: r.Total, Unit: r.Unit, Year: r.Year, RecordedBy: by})
		if err != nil {
			return fails(err)
		}
		return text(fmt.Sprintf("%d %d %d", t.Counted, t.TakenOff, t.Net))
	}
	client, ok := c.(*Client)
	if !ok {
		return nil
	}
	limit := r.Limit
	if overlap {
		limit = 1000
	}
	switch r.What {
	case "totals":
		var lines []string
		for q := (TotalsQuery{Namespace: r.NS, Ledger: r.Ledger, Total: r.Total, Year: r.Year, Unit: r.Unit, Least: r.Least, RecordedBy: by, Limit: limit}); ; {
			page, err := client.Totals(ctx, q)
			if err != nil {
				return fails(err)
			}
			for _, t := range page {
				lines = append(lines, fmt.Sprintf("%s %q %d %d %d", lawAccountName(t.Account.Name, t.Account.ID), t.Unit, t.Counted, t.TakenOff, t.Net))
			}
			if len(page) < limit {
				slices.Sort(lines)
				return text(strings.Join(lines, "\n"))
			}
			q.After = page[len(page)-1]
		}
	case "changes":
		page, err := client.TotalChanges(ctx, TotalChangesQuery{Namespace: r.NS, Ledger: r.Ledger, Total: r.Total, Year: r.Year, After: at(r.After), Limit: r.Limit})
		if err != nil {
			return fails(err)
		}
		return lawLines(page, func(e TotalChange, place func(int64) int) string {
			return fmt.Sprintf("%d: t%d v%d %s %s %q %d %d at %s counts from %s", place(e.GlobalSeq), lawNumber(e.TransferID), e.Version, e.Step,
				lawAccountName(e.Account.Name, e.Account.ID), e.Unit, e.Counted, e.TakenOff, ledgerlaws.Date(e.At), ledgerlaws.Date(e.CountsFrom))
		})
	case "pending":
		page, err := client.PendingTransfers(ctx, 0, at(r.After), r.Limit)
		if err != nil {
			return fails(err)
		}
		return lawLines(page, func(p PendingTransfer, place func(int64) int) string {
			return fmt.Sprintf("%d: %s %s t%d %s %s>%s %d %q at %s", place(p.GlobalSeq), p.Namespace, p.Ledger, lawNumber(p.ID), p.Name,
				lawAccountName(p.From.Name, p.From.ID), lawAccountName(p.To.Name, p.To.ID), p.Amount, p.Unit, ledgerlaws.Date(p.At))
		})
	case "overdrawn":
		var lines []string
		for after := (OverdrawnAccount{}); ; {
			page, err := client.OverdrawnAccounts(ctx, after, limit)
			if err != nil {
				return fails(err)
			}
			for _, o := range page {
				lines = append(lines, fmt.Sprintf("%s %d %d %d", ledgerlaws.AccountKey(o.Namespace, o.Account.Ledger, lawAccountName(o.Account.Name, o.Account.ID), o.Unit), o.Available, o.Balance, o.Min))
			}
			if len(page) < limit {
				slices.Sort(lines)
				return text(strings.Join(lines, "\n"))
			}
			after = page[len(page)-1]
		}
	case "verify":
		var wrong []string
		_, err := client.VerifyLedgers(ctx, func(d LedgerDifference) error {
			wrong = append(wrong, fmt.Sprintf("%+v", d))
			return nil
		})
		if err != nil {
			return fails(fmt.Errorf("%w\n%s", err, strings.Join(wrong, "\n")))
		}
		return text("sound")
	}
	report, err := client.RebuildLedgers(ctx, LedgerRebuildOptions{All: true})
	if err != nil {
		return fails(err)
	}
	for _, l := range report {
		if l.Held > 0 || l.Steps > 0 || !l.Done {
			return text(fmt.Sprintf("it had to put this right: %+v", l))
		}
	}
	return text("sound")
}

func lawSums(b LedgerBalance) string {
	return fmt.Sprintf("%d %d %d %d", b.Available, b.Balance, b.PendingIn, b.PendingOut)
}

func lawLines[T any](page []T, line func(T, func(int64) int) string) func(func(int64) int) string {
	return func(place func(int64) int) string {
		lines := make([]string, len(page))
		for i, one := range page {
			lines[i] = line(one, place)
		}
		return strings.Join(lines, "\n")
	}
}

func lawTransfer(t *LedgerTransfer) func(func(int64) int) string {
	return func(place func(int64) int) string {
		if t == nil {
			return ""
		}
		var lines []string
		first := ledgerlaws.Step{Command: ledgerlaws.Command{NS: t.Namespace, Ledger: t.Ledger, ID: lawNumber(t.ID), Kind: t.Name, From: lawAccountName(t.From.Name, t.From.ID),
			To: lawAccountName(t.To.Name, t.To.ID), Amount: t.Amount, Unit: t.Unit, Replaces: lawNumber(t.Replaces)}}
		raw, err := json.Marshal(t.Posted.Data)
		if err == nil {
			var own struct{ Note, Memo *string }
			if err = json.Unmarshal(raw, &own); err == nil {
				if first.Memo = own.Memo; own.Note != nil {
					first.Note = *own.Note
				}
			}
		}
		if err != nil {
			return "an error: " + err.Error()
		}
		back := int64(0)
		for i, was := range t.Steps {
			s := first
			s.Version, s.State, s.Moved, s.Happened, s.CountsFrom, s.Reason, s.Return = i+1, string(was.Step), was.Amount, was.At, was.CountsFrom, was.Reason, lawNumber(was.ReturnID)
			if was.Step == TransferReturned {
				back += was.Amount
				s.Returned, s.Left = back, t.Amount-back
			}
			lines = append(lines, fmt.Sprintf("%d: %s", place(was.GlobalSeq), s))
		}
		return strings.Join(append(lines, fmt.Sprintf("%s, returned %d, left %d", t.State, t.Returned, t.Left)), "\n")
	}
}
