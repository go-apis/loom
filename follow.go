package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/jsondoc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Following a list. A list read answers rows as they are, so of two commits
// between two reads the first is never seen. A Follower reads a journal of
// what was committed instead, which triggers write while somebody follows:
//
//	loom_followers    who follows which table, until when, and from where on
//	loom_follow_log   PostgreSQL: every followed table's rows, in and out
//	loom_follow_log_* SQLite: one for each followed table, with its columns
//	loom_follow_clock SQLite: tells the journal's writes apart
//	loom_follow_commits the order of the commits, on SQLite those of many writes
//
// The rows of a list depend on the rows its conditions relate them to, so
// those tables are followed too. The journal has each row before a write and
// after it. With the first, a table can be read as it was after any commit
// (Follower.past), and with that a list and its conditions, whatever has been
// committed since.
//
// The journal's unit is what a transaction leaves of a row. A row deleted and
// written again in one transaction (an online rebuild's switch) was never gone
// to any reader, and is one entry here. SQLite's triggers cannot tell where a
// transaction ends. They number each write, and Loom's own transactions add
// which writes they were (sealFollowed). What anything else writes is taken one
// write at a time, so that no commit is lost in the next.
//
// A follower holds a lease on each table. The first lease on one waits for the
// writers under way, so every later commit is in the journal. Without a live
// lease the triggers write nothing, and entries every follower has read are
// deleted.

const (
	followLease  = 120 // seconds
	followMargin = 30  // a lease this close to its end is not relied on
	followRenew  = 30 * time.Second
	followed     = "loom_followed"
)

// ErrFollowLapsed ends a Follower that was not read for two minutes, or whose
// journal was started over: changes may be missing. Follow the list again,
// and read it from its start.
var ErrFollowLapsed = errors.New("loom: a followed list was not read in time to keep every change: follow it again")

// RowChange is what one transaction left of a row. Row is nil when the row is
// not, or no longer, one that the query answers.
type RowChange struct {
	Namespace, ID string
	Row           *Row
	// Matches is whether Row meets each of the predicates given to Follow
	// beside the query, in their order.
	Matches []bool
}

// FollowStep is the next of what a Follower reads: commits to the list's own
// rows, oldest first, or with List a page of the whole list. A list is read
// whole when it is first read, and as each commit to a related row left it.
// All its pages are of one moment. A row that is on none of them, up to and
// with the Last, is not in the list then.
type FollowStep struct {
	Changes    []RowChange
	List, Last bool
}

// Follower reads a list and every change to it. It is for one goroutine.
type Follower struct {
	c      *Client
	id     string
	name   string
	q      Query
	fields []Where
	// sources are the list's own rows and then those it is related to, and
	// tables where they are kept.
	sources []followSource
	tables  []string
	// at is a position in the journal: a snapshot on PostgreSQL, where
	// entries can commit out of order, and the next write on SQLite,
	// which has one writer at a time. pending are the commits up to it that
	// are not yet read.
	at      string
	pending []followCommit
	// walk reads the whole list, past after, as the last commit read left it.
	walk    bool
	after   *Cursor
	renewed time.Time
}

type followSource struct {
	rel     relation
	related bool // a condition reads these rows
}

// followCommit is one transaction: its entries of the list's own rows, and
// whether it wrote to related ones.
type followCommit struct {
	tx      string
	order   int64
	related bool
	seqs    []int64
}

// Follow begins to follow q, a list of an entity, a @table aggregate or a
// record. It keeps every change committed from now on for this Follower until
// Close: those to the rows, and those to the rows that q's Where and fields
// relate them to. Each of fields is tested for every row (RowChange.Matches).
// q's order, After and Limit have no meaning here. The first Follow of a type
// installs its triggers (EnableFollowing).
func (c *Client) Follow(ctx context.Context, name string, q Query, fields ...Where) (*Follower, error) {
	ctx, leave, err := c.enter(ctx, "follow")
	if err != nil {
		return nil, err
	}
	defer leave()
	rel, err := c.rows(name)
	if err != nil {
		return nil, err
	}
	if q.Namespace == "" && !q.AllNamespaces {
		return nil, fmt.Errorf("loom: query needs a namespace")
	}
	q.After, q.OrderBy, q.Limit = nil, "updated_at", MaxPage
	f := &Follower{c: c, id: uuid.NewString(), name: name, q: q, fields: fields, walk: true, renewed: time.Now()}
	if err := c.EnableFollowing(ctx, name); err != nil {
		return nil, err
	}
	f.sources, f.tables = []followSource{{rel: rel}}, []string{rel.table}
	for _, where := range slices.Concat(q.Where, fields) {
		if err := f.relate(ctx, where); err != nil {
			return nil, err
		}
	}
	for _, table := range f.tables {
		if err := f.lease(ctx, table); err != nil {
			_ = f.Close(context.WithoutCancel(ctx)) // the leases there are end by themselves
			return nil, err
		}
	}
	if f.at, err = f.head(ctx, c.db); err != nil {
		_ = f.Close(context.WithoutCancel(ctx))
		return nil, err
	}
	return f, nil
}

// relate follows what the conditions of where are about.
func (f *Follower) relate(ctx context.Context, where Where) error {
	for _, conds := range where {
		for _, cond := range conds {
			if cond.Related == nil {
				continue
			}
			rel, err := f.c.rows(cond.Related.Entity)
			if err != nil {
				return err
			}
			i := slices.IndexFunc(f.sources, func(s followSource) bool {
				return s.rel.table == rel.table && s.rel.typeName == rel.typeName
			})
			if i < 0 {
				if err := f.c.EnableFollowing(ctx, cond.Related.Entity); err != nil {
					return err
				}
				i = len(f.sources)
				f.sources = append(f.sources, followSource{rel: rel})
				if !slices.Contains(f.tables, rel.table) {
					f.tables = append(f.tables, rel.table)
				}
			}
			f.sources[i].related = true
			if err := f.relate(ctx, Where{cond.Related.Where}); err != nil {
				return err
			}
		}
	}
	return nil
}

// lease has the triggers of table write for this follower. Each lease has a
// transaction of its own: one that held the lock of a table while it waited
// for the next could deadlock with a writer of both.
func (f *Follower) lease(ctx context.Context, table string) error {
	tx, err := f.c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if f.c.pool == nil {
		// no entry from before a time without a lease counts as this write's
		if _, err := tx.Exec(ctx, `UPDATE loom_follow_clock SET n=n+1, dirty=false`); err != nil {
			return err
		}
	}
	clock := f.c.followClock()
	var kept bool
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM loom_followers WHERE source=$1 AND expires_at > %s + %d)`,
		clock, followMargin), table).Scan(&kept); err != nil {
		return err
	}
	if !kept && f.c.pool != nil {
		// a writer under way did not see a lease; the ones after it will
		if _, err := tx.Exec(ctx, "LOCK TABLE "+quoteIdent(table)+" IN SHARE MODE"); err != nil {
			return err
		}
	}
	at, err := f.head(ctx, tx)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO loom_followers (id, source, pos, expires_at) VALUES ($1, $2, $3, %s + %d)`,
		clock, followLease), f.id, table, at); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Close ends the follower's leases.
func (f *Follower) Close(ctx context.Context) error {
	ctx, leave, err := f.c.enter(ctx, "follow")
	if err != nil {
		return err // a closed client: the leases end by themselves
	}
	defer leave()
	if _, err := f.c.db.Exec(ctx, `DELETE FROM loom_followers WHERE id=$1`, f.id); err != nil {
		return err
	}
	return f.trim(ctx)
}

// Read gives each what was committed before Read was called and was not given
// yet, in the order it was committed. The first Read begins with the whole
// list, as it was when Follow answered. A step that each fails on is not given
// again. each may take its time: no transaction is open.
func (f *Follower) Read(ctx context.Context, each func(FollowStep) error) error {
	ctx, leave, err := f.c.enter(ctx, "follow")
	if err != nil {
		return err
	}
	defer leave()
	for taken := false; ; {
		if time.Since(f.renewed) >= followRenew {
			if err := f.renew(ctx); err != nil {
				return err
			}
		}
		if !f.walk && len(f.pending) == 0 {
			if taken {
				return nil
			}
			taken = true
		}
		step, err := f.next(ctx)
		if err != nil {
			return err
		}
		if len(step.Changes) > 0 || step.List {
			if err := each(step); err != nil {
				return err
			}
		}
	}
}

// Again has the next Read begin with the whole list, as the last one left it,
// before what was committed since. It is for a reader that keeps something
// beside each row that the journal does not have.
func (f *Follower) Again() {
	if !f.walk {
		f.walk, f.after = true, nil
	}
}

// next is one snapshot. It takes the commits up to it when none are left, and
// reads one step.
func (f *Follower) next(ctx context.Context) (step FollowStep, err error) {
	tx, err := f.c.beginHistory(ctx)
	if err != nil {
		return step, err
	}
	defer tx.Rollback(ctx)
	var kept int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM loom_followers WHERE id=$1 AND expires_at > `+f.c.followClock(), f.id).Scan(&kept); err != nil {
		return step, err
	}
	if kept < len(f.tables) {
		return step, ErrFollowLapsed
	}
	at, pending, walk, after := f.at, f.pending, f.walk, f.after
	if !walk && len(pending) == 0 {
		if pending, err = f.since(ctx, tx); err != nil {
			return step, err
		}
		if at, err = f.head(ctx, tx); err != nil {
			return step, err
		}
	}
	if !walk && len(pending) > 0 && pending[0].related {
		walk, after, pending = true, nil, pending[1:]
	}
	if walk {
		past, err := f.past(ctx, tx, at, pending)
		if err != nil {
			return step, err
		}
		q := f.q
		q.After = after
		rows, err := f.list(ctx, past, q)
		if err != nil {
			return step, err
		}
		for i := range rows {
			step.Changes = append(step.Changes, RowChange{Namespace: rows[i].Namespace, ID: rows[i].ID, Row: &rows[i]})
		}
		if err := f.match(ctx, past, step.Changes); err != nil {
			return step, err
		}
		walk, after = len(rows) == q.Limit, nil
		if walk {
			c, err := rows[len(rows)-1].Cursor(q.OrderBy)
			if err != nil {
				return step, err
			}
			after = &c
		}
		step.List, step.Last = true, !walk
	} else if len(pending) > 0 {
		var seqs []int64
		for len(pending) > 0 && !pending[0].related && len(seqs) < MaxPage {
			next := pending[0]
			n := min(len(next.seqs), MaxPage-len(seqs))
			seqs = append(seqs, next.seqs[:n]...)
			if pending = pending[1:]; n < len(next.seqs) { // no condition reads what is left of it
				next.seqs = next.seqs[n:]
				pending = append([]followCommit{next}, pending...)
			}
		}
		past := followQuerier{querier: tx}
		if len(f.sources) > 1 {
			if past, err = f.past(ctx, tx, at, pending); err != nil {
				return step, err
			}
		}
		if step.Changes, err = f.changes(ctx, past, seqs); err != nil {
			return step, err
		}
		if err := f.match(ctx, past, step.Changes); err != nil {
			return step, err
		}
	}
	f.at, f.pending, f.walk, f.after = at, pending, walk, after
	return step, nil
}

// head is the position of everything q can see.
func (f *Follower) head(ctx context.Context, q querier) (at string, err error) {
	query := `SELECT pg_current_snapshot()::text`
	if f.c.pool == nil {
		query = `SELECT CAST(n+dirty AS text) FROM loom_follow_clock`
	}
	err = q.QueryRow(ctx, query).Scan(&at)
	return at, err
}

// entries selects sel from the journal's entries of each source that meet
// cond, with the source's place first and grouped by group.
func (f *Follower) entries(ctx context.Context, db querier, sel, cond, group string, args ...any) (Rows, error) {
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	scope := "service=" + arg(f.c.reg.Service)
	if !f.q.AllNamespaces {
		scope += " AND namespace=" + arg(f.q.Namespace)
	}
	parts := make([]string, len(f.sources))
	for i, s := range f.sources {
		only := ""
		if f.c.pool != nil {
			only = " AND source=" + arg(s.rel.table) + " AND kind=" + arg(s.rel.typeName)
		} else if s.rel.typeCol != "" {
			only = " AND " + s.rel.typeCol + "=" + arg(s.rel.typeName)
		}
		parts[i] = fmt.Sprintf(`SELECT %d, %s FROM %s WHERE %s%s AND %s GROUP BY %s`,
			i, sel, f.c.followLog(s.rel.table), scope, only, cond, group)
	}
	return db.Query(ctx, strings.Join(parts, " UNION ALL "), args...)
}

// afterPos is what was committed after the position $1.
func (c *Client) afterPos() string {
	if c.pool == nil {
		return "loom_tx >= CAST($1 AS integer)"
	}
	return "(loom_tx >= pg_snapshot_xmin($1::text::pg_snapshot) AND NOT pg_visible_in_snapshot(loom_tx, $1::text::pg_snapshot))"
}

// since are the commits after f.at with the last entry of each row, in the
// order they were committed. That is not the order of their entries on
// PostgreSQL, where a transaction may write first and commit last.
func (f *Follower) since(ctx context.Context, db querier) ([]followCommit, error) {
	// on SQLite a commit goes by the first of its writes
	tx := "coalesce((SELECT CASE WHEN loom_tx <= c.last_tx THEN c.first_tx END FROM loom_follow_commits c WHERE c.first_tx <= loom_tx ORDER BY c.first_tx DESC LIMIT 1), loom_tx)"
	order := tx
	if f.c.pool != nil {
		tx, order = "loom_tx", "(SELECT n FROM loom_follow_commits c WHERE c.loom_tx=loom_follow_log.loom_tx)"
	}
	rows, err := f.entries(ctx, db, "CAST("+tx+" AS text), "+order+", max(loom_seq)", f.c.afterPos()+" AND NOT loom_before", tx+", namespace, id", f.at)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	commits := map[string]*followCommit{}
	for rows.Next() {
		var source int
		var tx string
		var order, seq int64
		if err := rows.Scan(&source, &tx, &order, &seq); err != nil {
			return nil, err
		}
		commit := commits[tx]
		if commit == nil {
			commit = &followCommit{tx: tx, order: order}
			commits[tx] = commit
		}
		commit.related = commit.related || f.sources[source].related
		if source == 0 {
			commit.seqs = append(commit.seqs, seq)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]followCommit, 0, len(commits))
	for _, commit := range commits {
		slices.Sort(commit.seqs)
		out = append(out, *commit)
	}
	slices.SortFunc(out, func(a, b followCommit) int { return cmp.Compare(a.order, b.order) })
	return out, nil
}

// past reads the followed tables as they were at a position, without the
// commits of pending: each row that was written later is the one its first
// later entry has as it was before, or none.
func (f *Follower) past(ctx context.Context, db querier, at string, pending []followCommit) (followQuerier, error) {
	past := followQuerier{querier: db}
	cond, args := f.c.afterPos(), []any{at}
	if len(pending) > 0 && f.c.pool == nil {
		args[0] = pending[0].tx
	} else if len(pending) > 0 {
		txs := make([]string, len(pending))
		for i, commit := range pending {
			txs[i] = commit.tx
		}
		cond, args = "("+cond+" OR loom_tx = ANY($2::text[]::xid8[]))", append(args, txs)
	}
	rows, err := f.entries(ctx, db, "min(loom_seq)", cond, "namespace, id", args...)
	if err != nil {
		return past, err
	}
	defer rows.Close()
	first := map[string][]int64{}
	for rows.Next() {
		var source int
		var seq int64
		if err := rows.Scan(&source, &seq); err != nil {
			return past, err
		}
		table := f.sources[source].rel.table
		first[table] = append(first[table], seq)
	}
	if err := rows.Err(); err != nil {
		return past, err
	}
	rows.Close()
	for _, s := range f.sources {
		seqs := first[s.rel.table]
		if len(seqs) == 0 {
			continue
		}
		delete(first, s.rel.table)
		before, err := f.c.journaled(ctx, db, s.rel.table, "loom_before AND ")
		if err != nil {
			return past, err
		}
		cols, from, kind := "t.*", quoteIdent(s.rel.table), ""
		if f.c.pool == nil {
			names, err := followColumns(ctx, db, s.rel.table)
			if err != nil {
				return past, err
			}
			cols, from = strings.Join(followNames(names, "t."), ", "), "main."+from // not the name being defined
		}
		if s.rel.typeCol != "" {
			kind = " AND l." + map[bool]string{true: "kind", false: s.rel.typeCol}[f.c.pool != nil] + "=t." + s.rel.typeCol
		}
		past.views = append(past.views, followView{name: s.rel.table, seqs: f.c.followSeqs(seqs), rows: func(arg string) string {
			return fmt.Sprintf(`SELECT %s FROM %s t WHERE NOT EXISTS (SELECT 1 FROM %s l WHERE %s AND l.service=t.service AND l.namespace=t.namespace AND l.id=t.id%s) UNION ALL %s`,
				cols, from, f.c.followLog(s.rel.table), f.c.amongSeqs("l.loom_seq", arg), kind, before(arg))
		}})
	}
	return past, nil
}

// journaled is the rows of a table as entries of its journal have them.
func (c *Client) journaled(ctx context.Context, db querier, table, cond string) (func(arg string) string, error) {
	if c.pool != nil {
		return func(arg string) string {
			return fmt.Sprintf(`SELECT r.* FROM loom_follow_log l, jsonb_populate_record(null::%s, l.doc) r WHERE %sl.doc IS NOT NULL AND %s`,
				quoteIdent(table), cond, c.amongSeqs("l.loom_seq", arg))
		}, nil
	}
	cols, err := followColumns(ctx, db, table)
	if err != nil {
		return nil, err
	}
	return func(arg string) string {
		return fmt.Sprintf(`SELECT %s FROM %s WHERE %sNOT loom_gone AND %s`,
			strings.Join(followNames(cols, ""), ", "), c.followLog(table), cond, c.amongSeqs("loom_seq", arg))
	}, nil
}

// list is one list read, as QueryEntities and QueryRecords do it.
func (f *Follower) list(ctx context.Context, db querier, q Query) ([]Row, error) {
	if f.sources[0].rel.typeCol == "record_type" {
		return f.c.queryRecords(ctx, db, f.name, q)
	}
	return f.c.queryEntities(ctx, db, f.name, q)
}

// match tests the rows of changes with the predicates of the fields.
func (f *Follower) match(ctx context.Context, db querier, changes []RowChange) error {
	if len(f.fields) == 0 {
		return nil
	}
	var docs []map[string]any
	var in []*RowChange
	for i := range changes {
		row := changes[i].Row
		if row == nil {
			continue
		}
		doc, err := jsondoc.DecodeExact(row.Data)
		if err != nil {
			doc = map[string]any{}
		}
		doc["id"], doc["namespace"] = row.ID, row.Namespace
		docs, in = append(docs, doc), append(in, &changes[i])
	}
	for _, where := range f.fields {
		is, err := f.c.matchRows(ctx, db, f.name, docs, []Where{where})
		if err != nil {
			return err
		}
		for i := range in {
			in[i].Matches = append(in[i].Matches, is[i])
		}
	}
	return nil
}

// followEntry is one entry of the journal without its row.
type followEntry struct {
	seq  int64
	key  [2]string
	gone bool
}

// changes reads entries by the list's own statement, over the journal's rows
// in place of the table's. A statement holds a row once, so entries go in
// runs that name each row once.
func (f *Follower) changes(ctx context.Context, db followQuerier, seqs []int64) ([]RowChange, error) {
	table, gone := f.sources[0].rel.table, "doc IS NULL"
	if f.c.pool == nil {
		gone = "loom_gone"
	}
	rows, err := db.querier.Query(ctx, fmt.Sprintf(`SELECT loom_seq, namespace, CAST(id AS text), %s FROM %s WHERE %s ORDER BY loom_seq`,
		gone, f.c.followLog(table), f.c.amongSeqs("loom_seq", "$1")), f.c.followSeqs(seqs))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []followEntry
	for rows.Next() {
		var e followEntry
		if err := rows.Scan(&e.seq, &e.key[0], &e.key[1], &e.gone); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	after, err := f.c.journaled(ctx, db.querier, table, "")
	if err != nil {
		return nil, err
	}
	out := make([]RowChange, 0, len(entries))
	for len(entries) > 0 {
		run := map[[2]string]*Row{}
		var there []int64
		n := 0
		for _, e := range entries {
			if _, again := run[e.key]; again {
				break
			}
			run[e.key] = nil
			if !e.gone {
				there = append(there, e.seq)
			}
			n++
		}
		if len(there) > 0 {
			over := db
			over.views = append(slices.Clip(db.views), followView{name: followed, rows: after, seqs: f.c.followSeqs(there)})
			listed, err := f.followed(ctx, over)
			if err != nil {
				return nil, err
			}
			for i, r := range listed {
				run[[2]string{r.Namespace, r.ID}] = &listed[i]
			}
		}
		for _, e := range entries[:n] {
			out = append(out, RowChange{Namespace: e.key[0], ID: e.key[1], Row: run[e.key]})
		}
		entries = entries[n:]
	}
	return out, nil
}

// followed is the list's own statement over the relation loom_followed.
func (f *Follower) followed(ctx context.Context, over followQuerier) ([]Row, error) {
	if table := f.c.tables[f.name]; table != nil {
		ts, def := *table, *table.def
		def.Name, ts.def = followed, &def
		return f.c.queryTable(ctx, over, &ts, f.q)
	}
	rel := f.sources[0].rel
	return f.c.queryDocs(ctx, over, followed, rel.typeCol, rel.typeName, f.q)
}

// followQuerier runs a statement with some relations it names replaced: a
// view of a table's name stands before the table.
type followQuerier struct {
	querier
	views []followView
}

// followView is the rows of a relation, by the entries that seqs name in the
// journal. seqs is bound after the statement's own arguments.
type followView struct {
	name string
	rows func(arg string) string
	seqs any
}

func (q followQuerier) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	if len(q.views) == 0 {
		return q.querier.Query(ctx, query, args...)
	}
	args = slices.Clone(args)
	with := make([]string, len(q.views))
	for i, v := range q.views {
		args = append(args, v.seqs)
		with[i] = fmt.Sprintf("%s AS NOT MATERIALIZED (%s)", quoteIdent(v.name), v.rows("$"+strconv.Itoa(len(args))))
	}
	sep := " "
	if rest, ok := strings.CutPrefix(query, "WITH "); ok {
		sep, query = ", ", rest
	}
	return q.querier.Query(ctx, "WITH "+strings.Join(with, ", ")+sep+query, args...)
}

// followSeqs is seqs as each store binds a list, and amongSeqs whether col is
// in it.
func (c *Client) followSeqs(seqs []int64) any {
	if c.pool != nil {
		return seqs
	}
	raw, _ := json.Marshal(seqs) // numbers: cannot fail
	return string(raw)
}

func (c *Client) amongSeqs(col, arg string) string {
	if c.pool != nil {
		return col + " = ANY(" + arg + "::bigint[])"
	}
	return col + " IN (SELECT value FROM json_each(" + arg + "))"
}

// renew extends the leases and lets go of what has been read. A lease near its
// end is not extended: a writer may already have found it over.
func (f *Follower) renew(ctx context.Context) error {
	clock := f.c.followClock()
	set, args := "", []any{f.id}
	if len(f.pending) == 0 {
		set, args = ", pos=$2", append(args, f.at)
	}
	tag, err := f.c.db.Exec(ctx, fmt.Sprintf(`UPDATE loom_followers SET expires_at=%[1]s + %[2]d%[3]s WHERE id=$1 AND expires_at > %[1]s + %[4]d`,
		clock, followLease, set, followMargin), args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() < int64(len(f.tables)) {
		return ErrFollowLapsed
	}
	f.renewed = time.Now()
	return f.trim(ctx)
}

// trim deletes leases that ended, and the entries that no follower left has
// still to read.
func (f *Follower) trim(ctx context.Context) error {
	if _, err := f.c.db.Exec(ctx, `DELETE FROM loom_followers WHERE expires_at <= `+f.c.followClock()); err != nil {
		return err
	}
	for _, table := range f.tables {
		query := `DELETE FROM loom_follow_log l WHERE source=$1 AND NOT EXISTS (SELECT 1 FROM loom_followers f
			WHERE f.source=$1 AND NOT pg_visible_in_snapshot(l.loom_tx, f.pos::pg_snapshot))`
		if f.c.pool == nil {
			query = `DELETE FROM ` + f.c.followLog(table) + ` WHERE NOT EXISTS (SELECT 1 FROM loom_followers f
				WHERE f.source=$1 AND loom_tx >= CAST(f.pos AS integer))`
		}
		if _, err := f.c.db.Exec(ctx, query, table); err != nil {
			return err
		}
	}
	query := `DELETE FROM loom_follow_commits c WHERE NOT EXISTS (SELECT 1 FROM loom_followers f
		WHERE NOT pg_visible_in_snapshot(c.loom_tx, f.pos::pg_snapshot))`
	if f.c.pool == nil {
		query = `DELETE FROM loom_follow_commits WHERE NOT EXISTS (SELECT 1 FROM loom_followers f WHERE last_tx >= CAST(f.pos AS integer))`
	}
	_, err := f.c.db.Exec(ctx, query)
	return err
}

// followClock is the store's own clock in seconds, in statements and triggers
// alike. It is neither now() nor clock_timestamp(), which a test may bind to
// a clock that triggers do not see.
func (c *Client) followClock() string {
	if c.pool != nil {
		return "extract(epoch FROM statement_timestamp())::bigint"
	}
	return "CAST(strftime('%s', 'now') AS integer)"
}

// followLog is the journal of a table's rows.
func (c *Client) followLog(table string) string {
	if c.pool != nil {
		return "loom_follow_log"
	}
	return quoteIdent("loom_follow_log_" + table)
}

// EnableFollowing installs the triggers that Follow needs on the table of an
// entity, a @table aggregate or a record. Follow does it when they are
// missing, for the list and for every type its conditions are related to. Call it at deployment, as the owner of the tables, when the
// service's own database role may not create triggers; that role then needs to
// read and write loom_followers, loom_follow_log and loom_follow_commits. On PostgreSQL the
// installation waits for the writers of the table and holds up new ones.
func (c *Client) EnableFollowing(ctx context.Context, name string) error {
	ctx, leave, err := c.enter(ctx, "enable following")
	if err != nil {
		return err
	}
	defer leave()
	rel, err := c.rows(name)
	if err != nil {
		return err
	}
	if ready, err := c.following(ctx, c.db, rel.table); err != nil || ready {
		return err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_follow'))`); err != nil {
		return err
	}
	if ready, err := c.following(ctx, tx, rel.table); err != nil || ready {
		return err
	}
	install := c.installFollowing
	if c.pool == nil {
		install = c.installSQLiteFollowing
	}
	if err := install(ctx, tx, rel); err != nil {
		return fmt.Errorf("loom: install the triggers that follow %s (EnableFollowing does it, as the owner of %s): %w", name, rel.table, err)
	}
	// whoever followed the table has missed what the triggers did
	if _, err := tx.Exec(ctx, `DELETE FROM loom_followers WHERE source=$1`, rel.table); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// following reports whether table has its triggers and, on SQLite, a journal
// with its columns.
func (c *Client) following(ctx context.Context, db querier, table string) (ready bool, err error) {
	if c.pool != nil {
		err = db.QueryRow(ctx, `SELECT to_regclass('loom_follow_commits') IS NOT NULL AND (SELECT count(*) FROM pg_trigger
			WHERE tgrelid=to_regclass($1) AND tgname LIKE 'loom\_follow\_%') = 4`, quoteIdent(table)).Scan(&ready)
		return ready, err
	}
	var n int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name=$1 AND name GLOB 'loom_follow_*'`, table).Scan(&n); err != nil || n != 8 {
		return false, err
	}
	cols, err := followColumns(ctx, db, table)
	if err != nil {
		return false, err
	}
	logged, err := followColumns(ctx, db, "loom_follow_log_"+table)
	return err == nil && len(logged) > 4 && slices.Equal(logged[4:], cols), err
}

func (c *Client) installFollowing(ctx context.Context, tx Tx, rel relation) error {
	var schema string
	if err := tx.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		return err
	}
	kind := "''"
	if rel.typeCol != "" {
		kind = "'" + rel.typeCol + "'"
	}
	table := quoteIdent(rel.table)
	// to_jsonb(name) is a column when the table has one of that name
	kindOf := func(row string) string {
		return "CASE TG_ARGV[1] WHEN '' THEN '' ELSE to_jsonb(" + row + ")->>TG_ARGV[1] END"
	}
	// Only the first installation touches what all tables share: a writer that
	// holds rel's lock may be waiting for it.
	var there bool
	if err := tx.QueryRow(ctx, "SELECT to_regclass('loom_follow_commits') IS NOT NULL").Scan(&there); err != nil {
		return err
	}
	ddl := ""
	if !there {
		ddl = fmt.Sprintf(`CREATE TABLE IF NOT EXISTS loom_followers (
			id text NOT NULL, source text NOT NULL, pos text NOT NULL, expires_at bigint NOT NULL, PRIMARY KEY (id, source));
		CREATE TABLE IF NOT EXISTS loom_follow_log (
			loom_seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, loom_tx xid8 NOT NULL DEFAULT pg_current_xact_id(),
			loom_before boolean NOT NULL DEFAULT false,
			source text NOT NULL, service text NOT NULL, namespace text NOT NULL, kind text NOT NULL, id uuid NOT NULL, doc jsonb);
		CREATE INDEX IF NOT EXISTS loom_follow_log_tx ON loom_follow_log (source, service, kind, loom_tx);
		CREATE TABLE loom_follow_commits (loom_tx xid8 PRIMARY KEY, n bigint GENERATED ALWAYS AS IDENTITY);
		-- Runs as the transaction commits. The lock is let go once others see
		-- the commit, so n is in the order in which readers see them.
		CREATE OR REPLACE FUNCTION loom_follow_commit() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, %[1]s, pg_temp AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(hashtextextended('loom_follow_commits', TG_RELID::bigint));
			UPDATE loom_follow_commits SET n = DEFAULT WHERE loom_tx = NEW.loom_tx;
			RETURN NULL;
		END; $$;
		CREATE CONSTRAINT TRIGGER loom_follow_commit AFTER INSERT ON loom_follow_commits
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION loom_follow_commit();
		ALTER TABLE loom_follow_commits ENABLE ALWAYS TRIGGER loom_follow_commit;`, pgx.Identifier{schema}.Sanitize())
	}
	ddl += fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION loom_follow_write() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, %[1]s, pg_temp AS $$
		BEGIN
			IF TG_OP = 'TRUNCATE' THEN
				DELETE FROM loom_followers WHERE source = TG_ARGV[0];
				RETURN NULL;
			END IF;
			-- a writer with an older snapshot cannot see a new lease
			IF current_setting('transaction_isolation') = 'read committed' AND NOT EXISTS (
				SELECT 1 FROM loom_followers WHERE source = TG_ARGV[0] AND expires_at > %[2]s) THEN
				RETURN NULL;
			END IF;
			-- a row whose first entry is not of before was not there
			IF TG_OP <> 'INSERT' THEN
				INSERT INTO loom_follow_log (loom_before, source, service, namespace, kind, id, doc)
				SELECT true, TG_ARGV[0], loom_old.service, loom_old.namespace, %[3]s, loom_old.id, to_jsonb(loom_old) FROM old_rows loom_old;
			END IF;
			IF TG_OP = 'DELETE' THEN
				INSERT INTO loom_follow_log (source, service, namespace, kind, id)
				SELECT TG_ARGV[0], loom_old.service, loom_old.namespace, %[3]s, loom_old.id FROM old_rows loom_old;
			ELSE
				IF TG_OP = 'UPDATE' THEN -- a row whose key moved is gone from the old one
					INSERT INTO loom_follow_log (source, service, namespace, kind, id)
					SELECT TG_ARGV[0], m.* FROM (SELECT loom_old.service, loom_old.namespace, %[3]s, loom_old.id FROM old_rows loom_old
						EXCEPT SELECT loom_new.service, loom_new.namespace, %[4]s, loom_new.id FROM new_rows loom_new) m;
				END IF;
				INSERT INTO loom_follow_log (source, service, namespace, kind, id, doc)
				SELECT TG_ARGV[0], loom_new.service, loom_new.namespace, %[4]s, loom_new.id, to_jsonb(loom_new) FROM new_rows loom_new;
			END IF;
			IF FOUND THEN -- any row was written
				INSERT INTO loom_follow_commits (loom_tx) VALUES (pg_current_xact_id()) ON CONFLICT DO NOTHING;
			END IF;
			RETURN NULL;
		END; $$;`, pgx.Identifier{schema}.Sanitize(), c.followClock(), kindOf("loom_old"), kindOf("loom_new"))
	for _, op := range []string{"truncate", "insert", "update", "delete"} {
		rows := map[string]string{
			"insert": "REFERENCING NEW TABLE AS new_rows",
			"update": "REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows",
			"delete": "REFERENCING OLD TABLE AS old_rows",
		}[op]
		ddl += fmt.Sprintf(`
		DROP TRIGGER IF EXISTS loom_follow_%[1]s ON %[2]s;
		CREATE TRIGGER loom_follow_%[1]s AFTER %[1]s ON %[2]s %[3]s FOR EACH STATEMENT EXECUTE FUNCTION loom_follow_write('%[4]s', %[5]s);
		ALTER TABLE %[2]s ENABLE ALWAYS TRIGGER loom_follow_%[1]s;`, op, table, rows, rel.table, kind)
	}
	_, err := tx.Exec(ctx, ddl)
	return err
}

type followColumn struct{ name, typ string }

func followColumns(ctx context.Context, db querier, table string) ([]followColumn, error) {
	rows, err := db.Query(ctx, `SELECT name, type FROM pragma_table_info($1) ORDER BY cid`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []followColumn
	for rows.Next() {
		var col followColumn
		if err := rows.Scan(&col.name, &col.typ); err != nil {
			return nil, err
		}
		out = append(out, col)
	}
	return out, rows.Err()
}

func followNames(cols []followColumn, prefix string) []string {
	out := make([]string, len(cols))
	for i, col := range cols {
		out[i] = prefix + quoteIdent(col.name)
	}
	return out
}

func (c *Client) installSQLiteFollowing(ctx context.Context, tx Tx, rel relation) error {
	cols, err := followColumns(ctx, tx, rel.table)
	if err != nil {
		return err
	}
	table, log := quoteIdent(rel.table), c.followLog(rel.table)
	var defs strings.Builder
	for _, col := range cols {
		fmt.Fprintf(&defs, ", %s %s", quoteIdent(col.name), col.typ)
	}
	key := []string{"service", "namespace", "id"}
	if rel.typeCol != "" {
		key = append(key, rel.typeCol)
	}
	same := func(as, side string) string {
		parts := make([]string, len(key))
		for i, col := range key {
			parts[i] = as + col + "=" + side + "." + col
		}
		return strings.Join(parts, " AND ")
	}
	// A write is numbered when it begins: at the first entry of before that
	// follows one of after. One that moves a row's key has two of each.
	const stamp = "(SELECT n FROM loom_follow_clock)"
	const wrote = ` UPDATE loom_follow_clock SET dirty=true WHERE NOT dirty;`
	// what the table holds, not NEW: another trigger of the same write may
	// have changed the row (installMirrorTriggers)
	names, held := strings.Join(followNames(cols, ""), ", "), strings.Join(followNames(cols, "t."), ", ")
	there := fmt.Sprintf(`INSERT INTO %s (loom_tx, loom_before, loom_gone, %s) SELECT %s, false, false, %s FROM %s t WHERE %s;`,
		log, names, stamp, held, table, same("t.", "NEW")) + wrote
	gone := fmt.Sprintf(`INSERT INTO %s (loom_tx, loom_before, loom_gone, %s) SELECT %s, false, true, OLD.%s`,
		log, strings.Join(key, ", "), stamp, strings.Join(key, ", OLD."))
	// the row as the write found it, or that there was none
	before := func(side string) string {
		found := make([]string, len(cols))
		for i, col := range cols {
			if found[i] = "t." + quoteIdent(col.name); slices.Contains(key, col.name) {
				found[i] = side + "." + quoteIdent(col.name)
			}
		}
		return fmt.Sprintf(`UPDATE loom_follow_clock SET n=n+1, dirty=false WHERE dirty;
			INSERT INTO %[1]s (loom_tx, loom_before, loom_gone, %[2]s) SELECT %[3]s, true, t.id IS NULL, %[4]s FROM (SELECT 1) LEFT JOIN %[5]s t ON %[6]s
			WHERE NOT EXISTS (SELECT 1 FROM %[1]s l WHERE l.loom_tx=%[3]s AND %[7]s);`,
			log, names, stamp, strings.Join(found, ", "), table, same("t.", side), same("l.", side))
	}
	ddl := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS loom_followers (
			id text NOT NULL, source text NOT NULL, pos text NOT NULL, expires_at bigint NOT NULL, PRIMARY KEY (id, source));
		CREATE TABLE IF NOT EXISTS loom_follow_clock (n bigint NOT NULL, dirty boolean NOT NULL);
		CREATE TABLE IF NOT EXISTS loom_follow_commits (first_tx integer PRIMARY KEY, last_tx bigint NOT NULL);
		INSERT INTO loom_follow_clock SELECT 0, false WHERE NOT EXISTS (SELECT 1 FROM loom_follow_clock);
		DROP TABLE IF EXISTS %[1]s;
		CREATE TABLE %[1]s (loom_seq integer PRIMARY KEY AUTOINCREMENT, loom_tx bigint NOT NULL,
			loom_before boolean NOT NULL, loom_gone boolean NOT NULL%[2]s);
		CREATE INDEX %[3]s ON %[1]s (loom_tx, namespace, id);`,
		log, defs.String(), quoteIdent("loom_follow_log_"+rel.table+"_tx"))
	// Every write of the table compiles the triggers it may fire, so a change
	// of a row's key has its own, which an update of other columns leaves out.
	rekey := "UPDATE OF " + strings.Join(key, ", ")
	for _, trigger := range []struct{ name, on, body string }{
		{"before_insert", "BEFORE INSERT", before("NEW")},
		{"after_insert", "AFTER INSERT", there},
		{"before_update", "BEFORE UPDATE", before("OLD")},
		{"after_update", "AFTER UPDATE", there},
		{"before_rekey", "BEFORE " + rekey, before("NEW")},
		{"after_rekey", "AFTER " + rekey, gone + " WHERE NOT (" + same("NEW.", "OLD") + ");" + wrote},
		{"before_delete", "BEFORE DELETE", before("OLD")},
		{"after_delete", "AFTER DELETE", gone + ";" + wrote},
	} {
		ddl += fmt.Sprintf(`
		DROP TRIGGER IF EXISTS %[1]s;
		CREATE TRIGGER %[1]s %[2]s ON %[3]s
			WHEN EXISTS (SELECT 1 FROM loom_followers WHERE source='%[4]s' AND expires_at > %[5]s)
			BEGIN %[6]s END;`, quoteIdent("loom_follow_"+trigger.name+"_"+rel.table), trigger.on, table, rel.table, c.followClock(), trigger.body)
	}
	_, err = tx.Exec(ctx, ddl)
	return err
}

// followedFrom is the number of the next write that the triggers will have in
// a SQLite journal, or -1 where nothing was ever followed.
func followedFrom(ctx context.Context, ex sqlExecer) (first int64, err error) {
	err = ex.QueryRowContext(ctx, `SELECT n+dirty FROM loom_follow_clock`).Scan(&first)
	if err != nil && strings.Contains(err.Error(), "no such table: loom_follow_clock") {
		return -1, nil
	}
	return first, err
}

// sealFollowed makes the writes of a SQLite transaction, from first on, one
// commit in the journal.
func sealFollowed(ctx context.Context, ex sqlExecer, first int64) error {
	if first < 0 {
		return nil
	}
	_, err := ex.ExecContext(ctx, `INSERT INTO loom_follow_commits (first_tx, last_tx) SELECT ?1, n+dirty-1 FROM loom_follow_clock WHERE n+dirty-1 > ?1`, first)
	return err
}
