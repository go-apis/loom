package loom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom/internal/e2e"
)

// moveTest is a store whose data keys are to go from one master to another.
type moveTest struct {
	replacedStore
	store    e2e.ResourceStore
	old, new KeyWrapper
	ids      []uuid.UUID // in the order of the primary key
}

// numbered is the stream at a place in the order.
func numbered(n int) uuid.UUID {
	return uuid.MustParse(fmt.Sprintf("%08x-0000-4000-8000-000000000000", n))
}

func testMaster(t *testing.T, of string) KeyWrapper {
	t.Helper()
	master, err := LocalKeys(bytes.Repeat([]byte(of), 32))
	if err != nil {
		t.Fatal(err)
	}
	return master
}

// moving is a store with n streams, numbered 10, 20 and so on.
func moving(t *testing.T, store e2e.ResourceStore, n int) *moveTest {
	t.Helper()
	m := &moveTest{replacedStore: replacedClient(t, store, 100), store: store, new: testMaster(t, "n")}
	m.old = m.keys.KeyWrapper
	for i := range n {
		m.ids = append(m.ids, numbered(10*(i+1)))
		m.tell(m.ids[i], "original")
	}
	return m
}

// run is RewrapKeys with pages of two keys.
func (m *moveTest) run(from, to KeyWrapper, dry bool) (RewrapReport, error) {
	return rewrapKeys(m.t.Context(), m.db, RewrapConfig{From: from, To: to, DryRun: dry}, 2)
}

func (m *moveTest) reports(from, to KeyWrapper, dry bool, want RewrapReport) {
	m.t.Helper()
	if got, err := m.run(from, to, dry); err != nil || got != want {
		m.t.Fatalf("the report is %+v (%v), want %+v", got, err, want)
	}
}

// rows is every key as it is stored, with what else its row has.
func (m *moveTest) rows() map[string]string {
	m.t.Helper()
	rows, err := m.db.Query(m.t.Context(), `SELECT service, namespace, stream_id, wrapped_dek, created_at, COALESCE(minted_after,-1) FROM loom_keys`)
	m.ok(err)
	out := map[string]string{}
	_, err = collectRows(rows, func(r ScanRow) (_ struct{}, err error) {
		var k storedKey
		var created time.Time
		var minted int64
		err = r.Scan(&k.service, &k.namespace, &k.id, &k.wrapped, &created, &minted)
		out[fmt.Sprintf("%s/%s/%s at %d after %d", k.service, k.namespace, k.id, created.UnixMicro(), minted)] = string(k.wrapped)
		return struct{}{}, err
	})
	m.ok(err)
	return out
}

func (m *moveTest) under(id uuid.UUID, master KeyWrapper) bool {
	_, err := master.Unwrap(context.Background(), []byte(m.keyRow(id)))
	return err == nil
}

// atOpen runs then before one call of Unwrap.
type atOpen struct {
	KeyWrapper
	call, calls int
	then        func()
}

func (h *atOpen) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if h.calls++; h.calls == h.call {
		h.then()
	}
	return h.KeyWrapper.Unwrap(ctx, wrapped)
}

// answers gives the same answer to each Unwrap, or to each Wrap.
type answers struct {
	KeyWrapper
	wrap, unwrap error
}

func (a answers) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	if a.wrap != nil {
		return nil, a.wrap
	}
	return a.KeyWrapper.Wrap(ctx, dek)
}

func (a answers) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if a.unwrap != nil {
		return nil, a.unwrap
	}
	return a.KeyWrapper.Unwrap(ctx, wrapped)
}

// pageWatch keeps the most rows that a query has given, and counts the queries.
type pageWatch struct {
	dbConn
	queries, most int
}

type watchedRows struct {
	Rows
	n *pageWatch
	i int
}

func (w *pageWatch) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	w.queries++
	rows, err := w.dbConn.Query(ctx, sql, args...)
	return &watchedRows{Rows: rows, n: w}, err
}

func (r *watchedRows) Next() bool {
	next := r.Rows.Next()
	if next {
		r.i++
		r.n.most = max(r.n.most, r.i)
	}
	return next
}

// TestRewrap: RewrapKeys goes over the keys in pages. It can run again, or only count.
func TestRewrap(t *testing.T) {
	cases := map[string]func(*testing.T, e2e.ResourceStore){
		"again changes only what came since": rewrapAgain,
		"a key that both open":               rewrapBothOpen,
		"in pages":                           rewrapInPages,
		"a page that is erased meanwhile":    rewrapErasedPage,
		"a key made during the run":          rewrapMadeMeanwhile,
		"a dry run":                          rewrapDry,
		"the first failure":                  rewrapFailure,
		"no answer is no refusal":            rewrapUnavailable,
		"errors that have a key":             rewrapTellsNoKey,
		"a stream shredded meanwhile":        rewrapShredded,
		"a target that cannot open":          rewrapUnproven,
		"wrappers that work in place":        rewrapInPlace,
		"no connection is held":              rewrapHoldsNothing,
		"the stores that it takes":           rewrapStores,
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, name := range slices.Sorted(maps.Keys(cases)) {
			t.Run(name, func(t *testing.T) { t.Parallel(); cases[name](t, store.Own(t)) })
		}
	})
}

func rewrapAgain(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 5)
	before := m.rows()
	m.reports(m.old, m.new, false, RewrapReport{Rewrapped: 5})
	m.allUnder(m.new)
	done := m.rows()
	for row := range before { // when it was made, and after which event, is as it was
		if done[row] == "" || done[row] == before[row] {
			t.Errorf("%s was not only rewrapped", row)
		}
	}
	wraps := &countingKeys{KeyWrapper: m.new}
	m.reports(m.old, wraps, false, RewrapReport{OnTarget: 5})
	if got := m.rows(); !maps.Equal(got, done) {
		t.Error("a second run wrote")
	}
	if n := wraps.asked.Load(); n != 5 {
		t.Errorf("the new master was asked %d times for 5 keys", n)
	}

	since := numbered(25)
	m.tell(since, "since")
	m.reports(m.old, m.new, false, RewrapReport{Rewrapped: 1, OnTarget: 5})
	for row, wrapped := range m.rows() {
		if was, ok := done[row]; ok && was != wrapped {
			t.Errorf("%s was written again", row)
		}
	}
	m.keys.KeyWrapper = m.new
	m.fresh().loads("default", since, "since", 1)
	m.fresh().loads("default", m.ids[4], "original", 1)
}

func rewrapBothOpen(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 3)
	both := MultiKeys(m.new, m.old)

	// As the target: what its primary has wrapped is its own, and nothing else.
	m.reports(m.old, both, true, RewrapReport{UnderOld: 3})
	m.reports(m.old, both, false, RewrapReport{Rewrapped: 3})
	m.allUnder(m.new)
	m.reports(m.old, both, false, RewrapReport{OnTarget: 3})

	// As the source it opens each key, so each counts as under the old one.
	m.reports(both, m.new, true, RewrapReport{UnderOld: 3})
	m.reports(both, m.new, false, RewrapReport{Rewrapped: 3})
	m.allUnder(m.new)

	// A key that only an older one of the target opens is not on the target, also if another wrapper is around it.
	third := testMaster(t, "t")
	wrapped := struct{ KeyWrapper }{MultiKeys(third, m.new)}
	m.reports(m.old, wrapped, true, RewrapReport{UnderOld: 3})
	m.reports(m.old, wrapped, false, RewrapReport{Rewrapped: 3})
	m.allUnder(third)
}

func rewrapInPages(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 5)
	// The same streams in another namespace and another service, on both sides of these in the order.
	for _, at := range [][2]string{{"a", "z"}, {"replaced", "a"}, {"replaced", "z"}, {"z", ""}} {
		for _, id := range m.ids[:3] {
			wrapped, err := m.old.Wrap(t.Context(), bytes.Repeat([]byte("d"), 32))
			m.ok(err)
			pagingExec(t, m.db, v0223Key, at[0], at[1], id, wrapped)
		}
	}
	for page, queries := range map[int]int{1: 18, 2: 9, 17: 2, 18: 1} {
		watch := &pageWatch{dbConn: m.db}
		got, err := rewrapKeys(t.Context(), watch, RewrapConfig{From: m.old, To: m.new, DryRun: true}, page)
		if err != nil || got != (RewrapReport{UnderOld: 17}) {
			t.Errorf("pages of %d: %+v, %v", page, got, err)
		}
		if watch.most != min(page, 17) || watch.queries != queries {
			t.Errorf("pages of %d: %d queries of up to %d rows, want %d", page, watch.queries, watch.most, queries)
		}
	}
	m.reports(m.old, m.new, false, RewrapReport{Rewrapped: 17})
	m.allUnder(m.new)
}

func rewrapErasedPage(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 7)
	from := &atOpen{KeyWrapper: m.old, call: 4, then: func() { // at the end of the second page
		for _, id := range m.ids[:5] {
			m.ok(m.Shred(t.Context(), "default", id))
		}
	}}
	m.reports(from, m.new, false, RewrapReport{Rewrapped: 5, Gone: 1})
	if n := m.count(`SELECT count(*) FROM loom_keys`); n != 2 {
		t.Errorf("%d keys are left, want 2", n)
	}
	m.allUnder(m.new)
}

func rewrapMadeMeanwhile(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 5)
	behind, ahead := numbered(5), numbered(45)
	from := &atOpen{KeyWrapper: m.old, call: 3, then: func() {
		m.tell(behind, "behind")
		m.tell(ahead, "ahead")
	}}
	m.reports(from, m.new, false, RewrapReport{Rewrapped: 6})
	if m.under(behind, m.new) || !m.under(ahead, m.new) {
		t.Error("only the key behind the page is left for the next run")
	}
	m.reports(m.old, m.new, true, RewrapReport{UnderOld: 1, OnTarget: 6})
	m.reports(m.old, m.new, false, RewrapReport{Rewrapped: 1, OnTarget: 6})
	m.allUnder(m.new)

	// A service that always makes the next key does not keep it going.
	n := 100
	busy := &alwaysBefore{KeyWrapper: testMaster(t, "t"), then: func() {
		if n++; n > 200 {
			t.Fatal("it does not end")
		}
		m.tell(numbered(n), "more")
	}}
	m.reports(m.new, busy, false, RewrapReport{Rewrapped: 7})
}

func rewrapDry(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 5)
	m.reports(m.old, m.new, false, RewrapReport{Rewrapped: 5})
	m.tell(numbered(1), "x")
	m.tell(numbered(99), "x")
	before := m.rows()
	never := answers{KeyWrapper: m.new, wrap: errors.New("a dry run wraps nothing")}
	m.reports(m.old, never, true, RewrapReport{UnderOld: 2, OnTarget: 5})
	if !maps.Equal(m.rows(), before) {
		t.Error("a dry run wrote")
	}
}

func rewrapFailure(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 5)
	dek := bytes.Repeat([]byte("D"), 32)
	foreign, err := testMaster(t, "f").Wrap(t.Context(), dek)
	m.ok(err)
	pagingExec(t, m.db, `UPDATE loom_keys SET wrapped_dek=$1 WHERE stream_id=$2`, foreign, m.ids[3])
	fails := func(from, to KeyWrapper, dry bool, want RewrapReport, id uuid.UUID, says ...string) {
		t.Helper()
		got, err := m.run(from, to, dry)
		if err == nil || got != want {
			t.Fatalf("the report is %+v (%v), want %+v and an error", got, err, want)
		}
		for _, says := range append(says, "replaced/default/"+id.String()) {
			if !strings.Contains(err.Error(), says) {
				t.Errorf("the error does not say %q: %v", says, err)
			}
		}
		for _, secret := range [][]byte{dek, foreign, bytes.Repeat([]byte("k"), 32), bytes.Repeat([]byte("n"), 32)} {
			for _, form := range []string{string(secret), hex.EncodeToString(secret), base64.StdEncoding.EncodeToString(secret), fmt.Sprint(secret)} {
				if strings.Contains(err.Error(), form) {
					t.Errorf("the error has a key: %v", err)
				}
			}
		}
	}
	fails(m.old, m.new, true, RewrapReport{UnderOld: 3, Failed: 1}, m.ids[3], "neither key opens it")
	down := errors.New("no right to encrypt")
	fails(m.old, answers{KeyWrapper: m.new, wrap: down}, false, RewrapReport{Failed: 1}, m.ids[0], "wrap with the new key")
	fails(m.old, m.new, false, RewrapReport{Rewrapped: 3, Failed: 1}, m.ids[3], "neither key opens it")
	for i, id := range m.ids {
		if m.under(id, m.new) != (i < 3) || m.under(id, m.old) != (i > 3) {
			t.Errorf("key %d is not as the run should have left it", i)
		}
	}
	fails(m.old, m.new, false, RewrapReport{OnTarget: 3, Failed: 1}, m.ids[3])

	// Once it is mended, or shredded, the next run goes on.
	m.ok(m.Shred(t.Context(), "default", m.ids[3]))
	m.reports(m.old, m.new, false, RewrapReport{Rewrapped: 1, OnTarget: 3})
	m.allUnder(m.new)
}

// tells is a wrapper that says what it was given, and its master, whenever it fails.
type tells struct {
	KeyWrapper
	wraps, opens bool // which of the two work
	passing      error
}

var tellsMaster = bytes.Repeat([]byte("M"), 32)

type tellingError struct {
	given   []byte
	passing error
}

func (e *tellingError) Error() string {
	var said strings.Builder
	for _, key := range [][]byte{e.given, tellsMaster} {
		fmt.Fprintf(&said, "no: %s %q %v %x %X %#v %s ", key, key, key, key, key, key, base64.StdEncoding.EncodeToString(key))
	}
	return said.String()
}

func (e *tellingError) Unwrap() error { return e.passing }

func (w *tells) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	if !w.wraps {
		return nil, &tellingError{bytes.Clone(dek), w.passing}
	}
	return w.KeyWrapper.Wrap(ctx, dek)
}

func (w *tells) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	if !w.opens {
		return nil, &tellingError{bytes.Clone(wrapped), w.passing}
	}
	return w.KeyWrapper.Unwrap(ctx, wrapped)
}

// tellingStore fails to store a key, and says which.
type tellingStore struct{ dbConn }

func (s tellingStore) Exec(_ context.Context, _ string, args ...any) (CommandTag, error) {
	return nil, &tellingError{given: args[3].([]byte)}
}

// rewrapTellsNoKey: a wrapper or a store can have any text in its error, also a key. The error of the run has the stream and
// the step, and not that text. The error itself is still found in it.
func rewrapTellsNoKey(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 2)
	third := testMaster(t, "t")
	for name, c := range map[string]struct {
		db       dbConn
		from, to KeyWrapper
		says     string
	}{
		"both refuse":              {m.db, &tells{KeyWrapper: third}, &tells{KeyWrapper: m.new}, "neither key opens it"},
		"several refuse":           {m.db, MultiKeys(&tells{KeyWrapper: third}, &tells{KeyWrapper: third}), MultiKeys(&tells{KeyWrapper: m.new}, third), "neither key opens it"},
		"the old one is down":      {m.db, &tells{KeyWrapper: m.old, passing: ErrKeysUnavailable}, m.new, "open with the old key: the key service cannot answer now"},
		"the new one is down":      {m.db, third, &tells{KeyWrapper: m.new, passing: context.DeadlineExceeded}, "neither key opens it"},
		"it cannot wrap":           {m.db, m.old, &tells{KeyWrapper: m.new, opens: true}, "wrap with the new key"},
		"it cannot open its own":   {m.db, m.old, &tells{KeyWrapper: m.new, wraps: true}, "does not open what it has just wrapped"},
		"the store does not write": {tellingStore{m.db}, m.old, m.new, "store the key"},
	} {
		got, err := rewrapKeys(t.Context(), c.db, RewrapConfig{From: c.from, To: c.to}, 2)
		if err == nil || got != (RewrapReport{Failed: 1}) {
			t.Errorf("%s: %+v, %v", name, got, err)
			continue
		}
		for _, says := range []string{"replaced/default/" + m.ids[0].String(), c.says} {
			if !strings.Contains(err.Error(), says) {
				t.Errorf("%s: the error does not say %q: %v", name, says, err)
			}
		}
		var told *tellingError
		if !errors.As(err, &told) {
			t.Fatalf("%s: the error itself is lost", name)
		}
		for _, said := range []string{fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err), fmt.Sprintf("%q", err)} {
			if strings.Contains(said, "no: ") || strings.Contains(said, "MMMM") {
				t.Errorf("%s: the error has what may be a key: %s", name, said)
			}
		}
	}
	// A store that repeats what it was given, and one that says a code.
	code := "SQLSTATE 23000" // as translateSQLiteErr has it
	if store.DB != nil {
		code = "SQLSTATE P0001"
		pagingExec(t, m.db, `CREATE FUNCTION tells() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no: %', NEW.wrapped_dek; END $$`)
		pagingExec(t, m.db, `CREATE TRIGGER tells BEFORE UPDATE ON loom_keys FOR EACH ROW EXECUTE FUNCTION tells()`)
	} else {
		pagingExec(t, m.db, `CREATE TRIGGER tells BEFORE UPDATE ON loom_keys BEGIN SELECT RAISE(ABORT, 'no: a key'); END`)
	}
	if got, err := m.run(m.old, m.new, false); err == nil || got != (RewrapReport{Failed: 1}) || strings.Contains(err.Error(), "no: ") || !strings.Contains(err.Error(), code) {
		t.Errorf("a store that refuses: %+v, %v", got, err)
	}
	for _, id := range m.ids {
		if !m.under(id, m.old) {
			t.Error("a key was written")
		}
	}
}

func rewrapUnavailable(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 2)
	third, before := testMaster(t, "t"), m.rows()
	for _, passing := range []error{fmt.Errorf("kms: %w", ErrKeysUnavailable), context.DeadlineExceeded, context.Canceled} {
		for name, sides := range map[string][2]KeyWrapper{
			"the old key, and the new one opens it": {answers{KeyWrapper: third, unwrap: passing}, m.old},
			"the new key":                           {third, answers{KeyWrapper: m.new, unwrap: passing}},
			"the primary of the new ones":           {third, MultiKeys(answers{KeyWrapper: m.new, unwrap: passing}, m.old)},
		} {
			for _, dry := range []bool{true, false} {
				if got, err := m.run(sides[0], sides[1], dry); !errors.Is(err, passing) || got != (RewrapReport{Failed: 1}) {
					t.Errorf("%s, %v: %+v, %v", name, passing, got, err)
				}
			}
		}
	}
	// The end of the context, when the wrapper says something else.
	ctx, stop := context.WithCancel(t.Context())
	ends := answers{KeyWrapper: &atOpen{KeyWrapper: third, call: 1, then: stop}}
	if got, err := rewrapKeys(ctx, m.db, RewrapConfig{From: ends, To: m.old, DryRun: true}, 2); err == nil || got != (RewrapReport{Failed: 1}) {
		t.Errorf("the context has ended: %+v, %v", got, err)
	}
	if !maps.Equal(m.rows(), before) {
		t.Error("a key was written")
	}
}

func rewrapShredded(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 3)
	erased, replaced := m.ids[0], m.ids[1]
	var since string
	to := &wrapHook{m.new, func() { // the first key is read, and so is the second
		m.ok(m.Shred(t.Context(), "default", erased))
		m.ok(m.Shred(t.Context(), "default", replaced))
		m.tell(replaced, "new")
		since = m.keyRow(replaced)
	}}
	m.reports(m.old, to, false, RewrapReport{Rewrapped: 1, Gone: 2})
	if n := m.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1`, erased); n != 0 {
		t.Error("the key of a shredded stream is back")
	}
	if m.keyRow(replaced) != since {
		t.Error("a key made since was overwritten")
	}
	m.reports(m.old, m.new, false, RewrapReport{Rewrapped: 1, OnTarget: 1})
	m.allUnder(m.new)
	m.keys.KeyWrapper = m.new
	m.fresh().loads("default", erased, "", 1)
	m.fresh().loads("default", replaced, "new", 2)
	m.fresh().loads("default", m.ids[2], "original", 1)
}

// garbles wraps something else than it is given.
type garbles struct{ KeyWrapper }

func (g garbles) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	return g.KeyWrapper.Wrap(ctx, append(dek, 'x'))
}

func rewrapUnproven(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 2)
	before := m.rows()
	for _, to := range []KeyWrapper{answers{KeyWrapper: m.new, unwrap: errors.New("no right to decrypt")}, garbles{m.new}} {
		if got, err := m.run(m.old, to, false); err == nil || got != (RewrapReport{Failed: 1}) || !strings.Contains(err.Error(), "what it has just wrapped") {
			t.Errorf("%T: %+v, %v", to, got, err)
		}
	}
	if !maps.Equal(m.rows(), before) {
		t.Error("a key was stored that the new master does not open")
	}
}

func rewrapInPlace(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 5)
	m.reports(&oneBuffer{KeyWrapper: m.old}, &oneBuffer{KeyWrapper: m.new}, false, RewrapReport{Rewrapped: 5})
	m.reports(&oneBuffer{KeyWrapper: m.old}, &oneBuffer{KeyWrapper: m.new}, false, RewrapReport{OnTarget: 5})
	m.keys.KeyWrapper = m.new
	for _, id := range m.ids {
		m.fresh().loads("default", id, "original", 1)
	}
}

func rewrapHoldsNothing(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 3)
	var db dbConn
	if store.DB != nil {
		cfg := store.DB.Config()
		cfg.MaxConns = 1
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		m.ok(err)
		defer pool.Close()
		db = &pgPool{pool: pool}
	} else {
		lite, err := openSQLite(store.SQLitePath)
		m.ok(err)
		defer lite.Close()
		lite.SetMaxOpenConns(1)
		db = &sqliteStorage{db: lite}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second) // and not for ever
	defer cancel()
	asks := func() {
		var one int
		if err := db.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil {
			t.Error(err)
		}
	}
	from, to := &opensAfter{m.old, asks}, &opensAfter{&alwaysBefore{m.new, asks}, asks}
	if got, err := rewrapKeys(ctx, db, RewrapConfig{From: from, To: to}, 2); err != nil || got != (RewrapReport{Rewrapped: 3}) {
		t.Fatalf("%+v, %v", got, err)
	}
}

// opensAfter runs before ahead of each Unwrap.
type opensAfter struct {
	KeyWrapper
	before func()
}

func (h *opensAfter) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	h.before()
	return h.KeyWrapper.Unwrap(ctx, wrapped)
}

func rewrapStores(t *testing.T, store e2e.ResourceStore) {
	m := moving(t, store, 0)
	cfg := RewrapConfig{DB: store.DB, SQLitePath: store.SQLitePath, From: m.old, To: m.new}
	runs := func(dry bool, want RewrapReport) {
		t.Helper()
		cfg.DryRun = dry
		if got, err := RewrapKeys(t.Context(), cfg); err != nil || got != want {
			t.Fatalf("dry %t: %+v (%v), want %+v", dry, got, err, want)
		}
	}
	runs(false, RewrapReport{}) // a store without a key
	m.tell(uuid.New(), "x")
	m.tell(uuid.New(), "x")
	runs(true, RewrapReport{UnderOld: 2})
	runs(false, RewrapReport{Rewrapped: 2})
	runs(true, RewrapReport{OnTarget: 2})
	m.allUnder(m.new)

	missing := filepath.Join(t.TempDir(), "missing.db")
	for name, bad := range map[string]RewrapConfig{
		"no store": {From: m.old, To: m.new}, "two stores": {DB: new(pgxpool.Pool), SQLitePath: missing, From: m.old, To: m.new},
		"no old key": {SQLitePath: missing, To: m.new}, "no new key": {SQLitePath: missing, From: m.old},
		"no such file": {SQLitePath: missing, From: m.old, To: m.new}, "no such file, dry": {SQLitePath: missing, From: m.old, To: m.new, DryRun: true},
	} {
		if got, err := RewrapKeys(t.Context(), bad); err == nil || got != (RewrapReport{}) {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a file was made: %v", err)
	}
}

// TestRewrapPanicIsNoRefusal: what a rewrap asks of the errors of its wrappers is asked in a guard, and one that panics ends the run like an outage.
func TestRewrapPanicIsNoRefusal(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		m := moving(t, store, 2)
		before := m.rows()
		third := testMaster(t, "t")
		for _, method := range []string{"Is", "As", "Error", "Unwrap", unguarded} {
			for at := range 20 { // at once, or from a later question on, each also with itself
				moody := &moodyError{panics: method, itself: at%2 == 1, from: at / 2}
				for name, sides := range map[string][2]KeyWrapper{
					"the old key":           {answers{KeyWrapper: m.old, unwrap: moody}, m.new},
					"the new key":           {third, answers{KeyWrapper: m.new, unwrap: moody}},
					"the new key wraps":     {m.old, answers{KeyWrapper: m.new, wrap: moody}},
					"the new key, its own":  {m.old, answers{KeyWrapper: m.new, unwrap: moody}},
					"the first of the new":  {third, MultiKeys(answers{KeyWrapper: m.new, unwrap: moody}, third)},
					"the second of the old": {MultiKeys(third, answers{KeyWrapper: m.old, unwrap: moody}), third},
				} {
					moody.calls = 0
					got, err := m.run(sides[0], sides[1], false)
					if err == nil || got != (RewrapReport{Failed: 1}) || strings.Contains(err.Error(), "refused by") {
						t.Errorf("%s, %s: %+v, %v", name, moody.name(), got, err)
						continue
					}
					// Until it panics it answers, and refuses. That one method never does without a guard.
					if panicked := method != unguarded && moody.calls >= max(moody.from, 1); panicked && !errors.Is(err, ErrKeysUnavailable) {
						t.Errorf("%s, %s: %v", name, moody.name(), err)
					}
				}
				// The new key opens them: only an old key that has refused without a panic has the run go on to it.
				moody.calls = 0
				got, err := m.run(answers{KeyWrapper: third, unwrap: moody}, m.old, false)
				if panicked := method != unguarded && moody.calls >= max(moody.from, 1); panicked {
					if err == nil || got.Failed != 1 || !errors.Is(err, ErrKeysUnavailable) {
						t.Errorf("the new key opens, %s: %+v, %v", moody.name(), got, err)
					}
				} else if err != nil || got != (RewrapReport{OnTarget: 2}) {
					t.Errorf("the new key opens, %s, which did not panic: %+v, %v", moody.name(), got, err)
				}
				if store.DB != nil && method != unguarded && at < 2 {
					for _, sides := range [][2]KeyWrapper{{answers{KeyWrapper: m.old, unwrap: moody}, m.new}, {m.old, answers{KeyWrapper: m.new, wrap: moody}}} {
						if n, err := Rewrap(t.Context(), store.DB, sides[0], sides[1]); err == nil || n != 0 {
							t.Errorf("Rewrap, %s: %d, %v", moody.name(), n, err)
						}
					}
				}
			}
		}
		if !maps.Equal(m.rows(), before) {
			t.Error("a key was written")
		}
	})
}
