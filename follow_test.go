package loom

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
)

// A Follower is given each committed state of each row once, in order. The
// subscriptions over it have their own TestProductGapG67 in internal/e2e.
func TestProductGapG67(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			reg := onlineRebuildRegistry(false)
			reg.Records = []*RecordDef{{Name: "Memo", NewState: func() any { return &onlineNoteState{} }}}
			c := featureClient(t, store == "postgres", reg)
			t.Run("every commit once", func(t *testing.T) { followCommits(t, c) })
			t.Run("writes outside of a transaction", func(t *testing.T) { followAlone(t, c) })
			t.Run("one statement of many rows", func(t *testing.T) { followStatement(t, c) })
			t.Run("related rows", func(t *testing.T) { followRelated(t, c) })
			t.Run("a list longer than a page", func(t *testing.T) { followLong(t, c) })
			t.Run("a concurrent writer that commits late", func(t *testing.T) { followLateCommit(t, c) })
			t.Run("more than one read holds", func(t *testing.T) { followMany(t, c) })
			t.Run("online rebuild and reset", func(t *testing.T) { followRebuild(t, c) })
			t.Run("lease", func(t *testing.T) { followLeases(t, c) })
			t.Run("a new column", func(t *testing.T) { followAltered(t, c) })
		})
	}
}

type followTest struct {
	t *testing.T
	c *Client
	f *Follower
	// typ is what put writes
	typ string
}

func (f followTest) of(typ string) *followTest {
	f.typ = typ
	return &f
}

func follow(t *testing.T, c *Client, name string) *followTest {
	t.Helper()
	f := followQuery(t, c, name, Query{Namespace: "default", Filters: []Filter{{Field: "email", Value: "in"}}})
	if got := f.read(); got[0] != "all" {
		t.Fatalf("a list opens with %q", got)
	}
	return f
}

func followQuery(t *testing.T, c *Client, name string, q Query, fields ...Where) *followTest {
	t.Helper()
	f, err := c.Follow(t.Context(), name, q, fields...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return &followTest{t, c, f, name}
}

// put commits, in one transaction, each state as a write of the row of its own.
func (f *followTest) put(ns string, id uuid.UUID, states ...string) {
	f.t.Helper()
	tx, err := f.c.db.Begin(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	defer tx.Rollback(f.t.Context())
	f.write(tx, ns, id, states...)
	if err := tx.Commit(f.t.Context()); err != nil {
		f.t.Fatal(err)
	}
}

func (f *followTest) write(tx Tx, ns string, id uuid.UUID, states ...string) {
	f.t.Helper()
	rel, err := f.c.rows(f.typ)
	if err != nil {
		f.t.Fatal(err)
	}
	version, value := "", ""
	if rel.table == "loom_records" {
		version, value = ", version", ", 1"
	}
	for _, state := range states {
		if state == "" {
			pagingExec(f.t, tx, `DELETE FROM `+rel.table+` WHERE service=$1 AND namespace=$2 AND id=$3 AND `+rel.typeCol+`=$4`, f.c.reg.Service, ns, id, f.typ)
			continue
		}
		pagingExec(f.t, tx, fmt.Sprintf(`INSERT INTO %[1]s (service, namespace, %[2]s, id, data, updated_at%[3]s) VALUES ($1, $2, $3, $4, $5, $6%[4]s)
			ON CONFLICT (service, namespace, %[2]s, id) DO UPDATE SET data=excluded.data, updated_at=excluded.updated_at`, rel.table, rel.typeCol, version, value),
			f.c.reg.Service, ns, f.typ, id, state, nowUTC())
	}
}

func note(email string, count int) string {
	return fmt.Sprintf(`{"email":%q,"count":%d}`, email, count)
}

// read is what the next Read gives: each change with the row's count and the
// fields it shows, and "all" before a list read whole.
func (f *followTest) read() (got []string) {
	f.t.Helper()
	walking := false
	if err := f.f.Read(f.t.Context(), func(step FollowStep) error {
		if step.List && !walking {
			got = append(got, "all")
		}
		walking = step.List && !step.Last
		for _, c := range step.Changes {
			state := "out"
			if c.Row != nil {
				var data onlineNoteState
				err := json.Unmarshal(c.Row.Data, &data)
				state = fmt.Sprint(data.Count)
				if err != nil || c.Row.ID != c.ID || c.Row.UpdatedAt.IsZero() {
					f.t.Errorf("row %+v of %s", c.Row, c.ID)
				}
				for _, shown := range c.Matches {
					state += fmt.Sprint(" ", shown)
				}
			}
			got = append(got, c.ID[:4]+" "+state)
		}
		return nil
	}); err != nil {
		f.t.Fatal(err)
	}
	return got
}

// given wants the next Read to give exactly these changes.
func (f *followTest) given(want ...string) {
	f.t.Helper()
	if got := f.read(); !slices.Equal(got, want) {
		f.t.Fatalf("given %q, want %q", got, want)
	}
}

func followCommits(t *testing.T, c *Client) {
	for _, name := range []string{"NoteView", "Memo"} {
		t.Run(name, func(t *testing.T) {
			f := follow(t, c, name)
			a, b := uuid.New(), uuid.New()
			as, bs := a.String()[:4], b.String()[:4]
			f.given()
			f.put("default", a, note("in", 1))
			f.put("default", a, note("in", 2))
			f.put("default", b, note("in", 7))
			f.put("other", uuid.New(), note("in", 9)) // not of this list
			f.put("default", a, note("elsewhere", 2))
			f.put("default", a, note("in", 2))
			f.put("default", b, "")
			f.given(as+" 1", as+" 2", bs+" 7", as+" out", as+" 2", bs+" out")
			f.given()

			// what no reader could see is not a change
			f.put("default", a, note("in", 3), "", note("in", 4))
			f.given(as + " 4")
			tx, err := c.db.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			f.write(tx, "default", a, note("in", 5))
			if err := tx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.given()

			// a row that moves is gone from where it was
			rel, err := c.rows(name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.db.Exec(t.Context(), `UPDATE `+rel.table+` SET id=$1 WHERE id=$2`, b, a); err != nil {
				t.Fatal(err)
			}
			got, want := f.read(), []string{as + " out", bs + " 4"}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("a move gives %q, want %q", got, want)
			}
			f.put("default", b, "")
			f.given(bs + " out")
		})
	}
}

// Statements that commit by themselves are each a change, whether Loom's store
// or another handle on the database runs them.
func followAlone(t *testing.T, c *Client) {
	ctx := t.Context()
	set := `UPDATE loom_entities SET data=$1 WHERE service='` + c.reg.Service + `' AND entity_type='NoteView' AND id=$2`
	handles := map[string]func(query string, args ...any) error{
		"store": func(query string, args ...any) error {
			_, err := c.db.Exec(ctx, query, args...)
			return err
		},
		"connection": func(query string, args ...any) error {
			conn, err := c.db.Acquire(ctx)
			if err != nil {
				return err
			}
			defer conn.Release()
			_, err = conn.Exec(ctx, query, args...)
			return err
		},
	}
	if c.pool == nil {
		var path string
		if err := c.db.QueryRow(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		handles["another handle"] = func(query string, args ...any) error {
			_, err := db.ExecContext(ctx, query, args...)
			return err
		}
	}
	for name, exec := range handles {
		t.Run(name, func(t *testing.T) {
			run := func(query string, args ...any) {
				t.Helper()
				if err := exec(query, args...); err != nil {
					t.Fatal(err)
				}
			}
			f := follow(t, c, "NoteView")
			a, b := uuid.New(), uuid.New()
			as, bs := a.String()[:4], b.String()[:4]
			f.put("default", a, note("in", 1))
			run(set, note("in", 2), a.String())
			run(set, note("in", 3), a.String())
			f.put("default", a, note("in", 4), note("in", 5)) // one commit, right after
			run(set, note("in", 6), a.String())
			f.put("default", b, note("in", 7), note("in", 8))
			f.put("default", b, note("in", 9))
			run(`DELETE FROM loom_entities WHERE id=$1`, b.String())
			run(set, note("out", 6), a.String())
			run(set, note("in", 6), a.String())
			f.given(as+" 1", as+" 2", as+" 3", as+" 5", as+" 6", bs+" 8", bs+" 9", bs+" out", as+" out", as+" 6")
			f.given()

			// a commit that is let go of with its writes leaves the next alone
			f.f.renewed = time.Time{}
			run(set, note("in", 7), a.String())
			run(set, note("in", 8), a.String())
			f.given(as+" 7", as+" 8")
			run(`DELETE FROM loom_entities WHERE id=$1`, a.String())
			f.given(as + " out")

			// each commit to a related row, with the rows as they were then
			m := uuid.New()
			r := followQuery(t, c, "NoteView", Query{Namespace: "default", Where: []Where{{{Condition{Related: &Related{Entity: "Memo",
				On: map[string]string{"email": "email"}, Where: []Condition{{Field: "count", Values: []string{"1"}}}}}}}}})
			memos := r.of("Memo")
			r.put("default", a, note("alone", 1))
			memos.put("default", m, note("alone", 1))
			r.given("all", as+" out", "all", as+" 1")
			memo := `UPDATE loom_records SET data=$1 WHERE id=$2`
			run(memo, note("alone", 2), m.String())
			run(memo, note("alone", 1), m.String())
			run(set, note("alone", 3), a.String())
			run(memo, note("alone", 2), m.String())
			r.given("all", "all", as+" 1", as+" 3", "all")
			r.given()
			r.put("default", a, "")
			memos.put("default", m, "")
		})
	}
}

// A statement of Loom's own that writes many rows is one commit.
func followStatement(t *testing.T, c *Client) {
	f := followQuery(t, c, "NoteView", Query{Namespace: "default", Where: []Where{{{Condition{Related: &Related{Entity: "Memo",
		On: map[string]string{"email": "email"}, Where: []Condition{{Field: "count", Values: []string{"1"}}}}}}}}})
	memos := f.of("Memo")
	id, m, n := uuid.New(), uuid.New(), uuid.New()
	f.put("default", id, note("either", 1))
	memos.put("default", m, note("either", 1))
	memos.put("default", n, note("either", 2))
	f.given("all", id.String()[:4]+" out", "all", id.String()[:4]+" 1", "all", id.String()[:4]+" 1")
	if _, err := c.db.Exec(t.Context(), `UPDATE loom_records SET data=CASE WHEN id=$1 THEN $2::jsonb ELSE $3::jsonb END WHERE id IN ($1, $4)`,
		m, note("either", 2), note("either", 1), n); err != nil {
		t.Fatal(err)
	}
	f.given("all", id.String()[:4]+" 1")
}

// On PostgreSQL a transaction can commit after one that began later, whose
// entries were already read.
func followLateCommit(t *testing.T, c *Client) {
	if c.pool == nil {
		return // one writer at a time
	}
	f := follow(t, c, "NoteView")
	late, soon := uuid.New(), uuid.New()
	tx, err := c.db.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	f.write(tx, "default", late, note("in", 1))
	f.put("default", soon, note("in", 2))
	f.given(soon.String()[:4] + " 2")
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.given(late.String()[:4] + " 1")
	f.given()
}

func followMany(t *testing.T, c *Client) {
	f := follow(t, c, "NoteView")
	id := uuid.New()
	var want []string
	for n := range MaxPage + 20 {
		other := uuid.New()
		tx, err := c.db.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		f.write(tx, "default", other, note("in", n))
		if n%50 == 0 {
			f.write(tx, "default", id, note("in", n))
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		want = append(want, fmt.Sprint(other.String()[:4], " ", n))
		if n%50 == 0 {
			want = append(want, fmt.Sprint(id.String()[:4], " ", n))
		}
	}
	f.given(want...)
	f.given()
}

func followRebuild(t *testing.T, c *Client) {
	ctx := t.Context()
	if _, err := c.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	appendNotes(t, c, []uuid.UUID{id}, 2, map[string]any{"email": "in"})
	if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
		t.Fatal(err)
	}
	f := follow(t, c, "NoteView")
	if err := c.RebuildOnline(ctx, "Notes", nil); err != nil {
		t.Fatal(err)
	}
	f.given(id.String()[:4] + " 2") // never out: a reader saw it throughout
	if _, err := c.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	f.given(id.String()[:4] + " out")
}

func (f *followTest) lapsed() {
	f.t.Helper()
	if err := f.f.Read(f.t.Context(), func(FollowStep) error { return nil }); !errors.Is(err, ErrFollowLapsed) {
		f.t.Fatalf("read after the lease ended: %v", err)
	}
}

// journal counts the transactions in it.
func (f *followTest) journal() (n int) {
	f.t.Helper()
	if err := f.c.db.QueryRow(f.t.Context(), `SELECT count(DISTINCT loom_tx) FROM `+f.c.followLog("loom_entities")).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func followLeases(t *testing.T, c *Client) {
	id := uuid.New()
	f, slow := follow(t, c, "NoteView"), follow(t, c, "NoteView")
	f.put("default", id, note("in", 1))
	f.given(id.String()[:4] + " 1")
	f.f.renewed = time.Time{}
	f.given()
	if n := f.journal(); n != 1 {
		t.Fatalf("%d transactions, want the one the other follower has not read", n)
	}
	slow.given(id.String()[:4] + " 1")

	// one that is not read long enough learns that it is, and holds up no trim
	pagingExec(t, c.db, `UPDATE loom_followers SET expires_at=0 WHERE id=$1`, slow.f.id)
	slow.lapsed()
	slow.f.renewed = time.Time{}
	slow.lapsed()
	f.f.renewed = time.Time{}
	f.given()
	if n := f.journal(); n != 0 {
		t.Fatalf("%d transactions that all have read", n)
	}

	if err := f.f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.put("default", id, note("in", 2))
	if n := f.journal(); n != 0 {
		t.Fatalf("%d transactions that nobody follows", n)
	}
}

// Changes hold what a migrated table has. SQLite's journal has the columns of
// its table, so it is made again, and who followed before starts over.
func followAltered(t *testing.T, c *Client) {
	old := follow(t, c, "NoteView")
	pagingExec(t, c.db, `ALTER TABLE loom_entities ADD COLUMN extra text`)
	f := follow(t, c, "NoteView")
	id := uuid.New()
	f.put("default", id, note("in", 1))
	f.given(id.String()[:4] + " 1")
	if c.pool != nil {
		old.given(id.String()[:4] + " 1")
	} else {
		old.lapsed()
	}
}

// A commit to a related row is a change to every row it lets in, leaves out,
// or shows a field of, and is seen as it was committed: with the rows as they
// were then, whatever came after.
func followRelated(t *testing.T, c *Client) {
	memo := func(email string, conds ...Condition) Condition {
		return Condition{Related: &Related{Entity: "Memo", On: map[string]string{"email": email}, Where: conds}}
	}
	one := Condition{Field: "count", Values: []string{"1"}}
	fresh := func(q Query, fields ...Where) *followTest {
		pagingExec(t, c.db, `DELETE FROM loom_entities`)
		pagingExec(t, c.db, `DELETE FROM loom_records`)
		q.Namespace = "default"
		return followQuery(t, c, "NoteView", q, fields...)
	}
	a, b, m := uuid.New(), uuid.New(), uuid.New()
	as, bs := a.String()[:4], b.String()[:4]

	t.Run("a row is let in and left out", func(t *testing.T) {
		f := fresh(Query{Where: []Where{{{memo("email", one)}}}})
		memos := f.of("Memo")
		f.put("default", a, note("x", 7)) // after Follow, before the first Read
		memos.put("default", m, note("x", 1))
		f.given("all", as+" out", "all", as+" 7")
		memos.put("default", m, note("x", 2))
		memos.put("default", m, note("x", 1))
		f.put("default", a, note("x", 8))
		memos.put("default", m, "")
		f.put("default", b, note("x", 9))
		memos.put("default", m, note("x", 1), note("x", 2), note("x", 1))
		memos.put("other", uuid.New(), note("x", 1)) // not of this list
		f.given("all", "all", as+" 7", as+" 8", "all", bs+" out", "all", as+" 8", bs+" 9")
		f.given()

		// one transaction with both
		tx, err := c.db.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		f.write(tx, "default", a, note("x", 10))
		memos.write(tx, "default", m, note("y", 1))
		f.write(tx, "default", b, note("y", 11))
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		memos.put("default", m, note("x", 1))
		f.given("all", bs+" 11", "all", as+" 10")
	})
	t.Run("in the order of the commits", func(t *testing.T) {
		if c.pool == nil {
			return // one writer at a time
		}
		// a write of the memo that commits after the rows' own, made later
		around := func(memos *followTest, state string, between func()) {
			t.Helper()
			tx, err := c.db.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(t.Context())
			memos.write(tx, "default", m, state)
			between()
			if err := tx.Commit(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		f := fresh(Query{Where: []Where{{{memo("email", one)}}}})
		memos := f.of("Memo")
		memos.put("default", m, note("x", 2))
		f.put("default", a, note("x", 7))
		f.given("all", "all", as+" out")
		around(memos, note("x", 1), func() { f.put("default", a, "") }) // was never in
		f.given(as+" out", "all")
		f.put("default", b, note("x", 7))
		f.given(bs + " 7")
		around(memos, note("x", 2), func() { f.put("default", b, note("x", 8)) }) // was in still
		f.given(bs+" 8", "all")
	})
	t.Run("a field is shown and not", func(t *testing.T) {
		f := fresh(Query{}, Where{{memo("email", one)}}, Where{{Condition{Field: "count", Values: []string{"8"}}}})
		memos := f.of("Memo")
		f.put("default", a, note("x", 7))
		memos.put("default", m, note("x", 1))
		memos.put("default", m, note("x", 2))
		f.put("default", a, note("x", 8))
		f.given("all", as+" 7 false false", "all", as+" 7 true false", "all", as+" 7 false false", as+" 8 false true")
	})
	t.Run("through another, back to the list itself", func(t *testing.T) {
		f := fresh(Query{Where: []Where{{{memo("email", Condition{Not: true, Related: &Related{
			Entity: "NoteView", On: map[string]string{"email": "email"}, Where: []Condition{{Field: "count", Values: []string{"0"}}}}})}}}})
		memos := f.of("Memo")
		memos.put("default", m, note("x", 1))
		f.put("default", a, note("x", 7))
		f.put("default", b, note("x", 0)) // stands in the way of both
		f.put("default", b, note("x", 9))
		f.put("default", a, "")
		f.given("all", "all", "all", as+" 7", "all", "all", as+" 7", bs+" 9", "all", bs+" 9")
	})
}

// A list of more than one page is read as of one moment, with writes between
// its pages, which are given after it.
func followLong(t *testing.T, c *Client) {
	pagingExec(t, c.db, `DELETE FROM loom_entities`)
	pagingExec(t, c.db, `DELETE FROM loom_records`)
	f := followQuery(t, c, "NoteView", Query{Namespace: "default", Where: []Where{{{Condition{Not: true, Related: &Related{Entity: "Memo", On: map[string]string{"email": "email"}}}}}}})
	memos, m := f.of("Memo"), uuid.New()
	f.given("all")
	ids := make([]uuid.UUID, MaxPage+20)
	tx, err := c.db.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for n := range ids {
		ids[n] = uuid.New()
		f.write(tx, "default", ids[n], note("x", 1))
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	memos.put("default", m, note("x", 1))
	memos.put("default", m, note("y", 1))
	var steps []string
	listed := map[string]int{}
	wrote := false
	read := func() {
		t.Helper()
		if err := f.f.Read(t.Context(), func(step FollowStep) error {
			steps = append(steps, fmt.Sprint(len(step.Changes), step.List, step.Last))
			for _, c := range step.Changes {
				if step.List {
					listed[c.ID]++
				}
			}
			if step.List && len(step.Changes) == MaxPage && !wrote {
				wrote = true
				for _, id := range ids[:3] { // of either page
					f.put("default", id, note("x", 2))
				}
				f.put("default", ids[4], "")
				f.put("default", ids[len(ids)-1], "")
				f.put("default", uuid.New(), note("x", 2))
				memos.put("default", m, note("x", 1))
				memos.put("default", m, "")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	read()
	if want := []string{"500 false false", "20 false false", "0 true true", "500 true false", "20 true true"}; !slices.Equal(steps, want) {
		t.Fatalf("steps %q, want %q", steps, want)
	}
	for _, id := range ids {
		if listed[id.String()] != 1 {
			t.Fatalf("%s is on %d pages", id, listed[id.String()])
		}
	}
	steps = nil
	read()
	if want := []string{"6 false false", "0 true true", "500 true false", "19 true true"}; !slices.Equal(steps, want) {
		t.Fatalf("steps %q, want %q", steps, want)
	}
}
