package e2e_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// machineZonesEnv says in a process that testTotalsMachine starts which time zones its machine
// has: none, or wrong ones.
const machineZonesEnv = "LOOM_TEST_MACHINE_ZONES"

// TestLedgerTotals: what came into an account in a calendar year. The ledger Wages has two
// totals on a worker, by the years of New York: earned counts what is pending, and paid what
// has settled.
func TestLedgerTotals(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openBooks(t, store.Own(t)))
			})
		}
		run("new year", testTotalsNewYear)
		t.Run("a machine without zones", func(t *testing.T) { testTotalsMachine(t, "none") })
		t.Run("a machine with other zones", func(t *testing.T) { testTotalsMachine(t, "wrong") })
		run("the ends of the calendar", testTotalsFarYears)
		run("taken off", testTotalsTakenOff)
		run("read", testTotalsRead)
		run("changes", testTotalsChanges)
		run("refused reads", testTotalsRefused)
		run("a transfer between workers", testTotalsBetween)
		run("in a unit of work", testTotalsInUnit)
		run("smallest pool that starts", testTotalsSmallestPool)
		run("rolled back", testTotalsRolledBack)
		run("64 bits", testTotalsRange)
		t.Run("64 bits where the clocks were put back", func(t *testing.T) {
			t.Parallel()
			testTotalsRangePutBack(t, store.Own(t))
		})
		run("another rule", testTotalsRule)
		run("a build without the total", testTotalsTwoBuilds)
		run("set aside", testTotalsAside)
		run("reset", testTotalsReset)
		t.Run("declared later", func(t *testing.T) {
			t.Parallel()
			testTotalsLater(t, store.Own(t))
		})
		t.Run("declared later, many of one account", func(t *testing.T) {
			t.Parallel()
			testTotalsManyLater(t, store.Own(t))
		})
		t.Run("declared later, 64 bits", func(t *testing.T) {
			t.Parallel()
			testTotalsLateRange(t, store.Own(t))
		})
	})
}

func salary(worker uuid.UUID, amount int64) *booksgen.PostSalary {
	return &booksgen.PostSalary{Namespace: "eu", TransferID: uuid.New(), Employer: booksgen.WagesEmployer(uuid.New()), Worker: booksgen.WagesWorker(worker), Amount: amount, Unit: "USD"}
}

func bonus(worker uuid.UUID, amount int64) *booksgen.PostBonus {
	return &booksgen.PostBonus{Namespace: "eu", TransferID: uuid.New(), Employer: booksgen.WagesEmployer(uuid.New()), Worker: booksgen.WagesWorker(worker), Amount: amount, Unit: "USD"}
}

func arrived(id uuid.UUID, at time.Time) *booksgen.SettleWages {
	return &booksgen.SettleWages{Namespace: "eu", TransferID: id, At: at}
}

func bounced(id uuid.UUID, at time.Time) *booksgen.FailWages {
	return &booksgen.FailWages{Namespace: "eu", TransferID: id, Reason: "R03", At: at}
}

func cameBack(id uuid.UUID, amount int64, at time.Time) *booksgen.ReturnWages {
	return &booksgen.ReturnWages{Namespace: "eu", TransferID: id, ReturnID: uuid.New(), Amount: amount, Reason: "R10", At: at}
}

// wagesBuild is a build of the books service whose schema declares other totals, or none.
func wagesBuild(t *testing.T, store e2e.ResourceStore, change func(*loom.LedgerDef)) *loom.Client {
	t.Helper()
	reg := books.NewRegistry()
	change(reg.Ledgers[3])
	return booksClient(t, store, 0, reg)
}

func noTotals(l *loom.LedgerDef) { l.Totals = nil }

func (b *ledgerBooks) totalOf(total string, worker uuid.UUID, year int) loom.TotalQuery {
	return loom.TotalQuery{Namespace: "eu", Account: booksgen.WagesWorker(worker), Total: total, Unit: "USD", Year: year}
}

// total is Client.Total as one line: what was counted, what was taken off, and the net.
func (b *ledgerBooks) total(total string, worker uuid.UUID, year int) string {
	b.t.Helper()
	got, err := b.Total(b.t.Context(), b.totalOf(total, worker, year))
	if err != nil {
		b.t.Fatal(err)
	}
	return totalLine(got)
}

func totalLine(t loom.LedgerTotal) string {
	return fmt.Sprintf("%d-%d=%d", t.Counted, t.TakenOff, t.Net)
}

// newYorkYear is the year at a moment, by a rule that has held there since 1883: at the new
// year its clocks are five hours behind UTC. It asks neither Loom nor the machine.
func newYorkYear(at time.Time) int { return at.UTC().Add(-5 * time.Hour).Year() }

// totalsSound works out both totals of every account from the transfers in the log, by the words of
// section 9 of the spec, and compares them with the rows of the store.
func (b *ledgerBooks) totalsSound() {
	b.t.Helper()
	b.sound()
	names := map[string]string{"earned": "Salary Bonus", "paid": "Salary Bonus Lend"}
	if len(b.lines(`SELECT total FROM loom_ledger_total_rules WHERE total='got'`)) > 0 { // see testTotalsBetween
		names["got"] = "Lend Bonus"
	}
	sums, steps := map[string][2]int64{}, map[string]bool{}
	for _, line := range b.lines(`SELECT DISTINCT namespace, CAST(aggregate_id AS text) FROM loom_events WHERE aggregate_type='Wages'`) {
		namespace, id, _ := strings.Cut(line, " ")
		tr, err := b.Transfer(b.t.Context(), "Wages", namespace, uuid.MustParse(id))
		if err != nil {
			b.t.Fatal(err)
		}
		for total, transfers := range names {
			if !slices.Contains(strings.Fields(transfers), tr.Name) {
				continue
			}
			year, counted := 0, false
			for _, s := range tr.Steps {
				var by [2]int64
				switch {
				case !counted && (total != "paid" || s.Step == loom.TransferSettled):
					counted, year = true, newYorkYear(s.CountsFrom)
					by[0] = tr.Amount
				case counted && (s.Step == loom.TransferFailed || s.Step == loom.TransferReturned):
					by[1] = s.Amount
				default:
					continue
				}
				key := fmt.Sprintf("%s %s %s %s %d", total, namespace, tr.To.ID, tr.Unit, year)
				sum := sums[key]
				sums[key] = [2]int64{sum[0] + by[0], sum[1] + by[1]}
				steps[fmt.Sprintf("%s %d %d %d", key, s.GlobalSeq, by[0], by[1])] = true
			}
		}
	}
	var want []string
	for _, key := range slices.Sorted(maps.Keys(sums)) {
		want = append(want, fmt.Sprintf("%s %d %d", key, sums[key][0], sums[key][1]))
	}
	got := b.lines(`SELECT total, namespace, CAST(account_id AS text), unit, year, counted, taken_off FROM loom_ledger_totals`)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		b.t.Errorf("the totals are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	gotSteps := b.lines(`SELECT total, namespace, CAST(account_id AS text), unit, year, global_seq, counted, taken_off FROM loom_ledger_total_steps`)
	slices.Sort(gotSteps)
	if wantSteps := slices.Sorted(maps.Keys(steps)); !slices.Equal(gotSteps, wantSteps) {
		b.t.Errorf("the steps of the totals are\n%s\nwant\n%s", strings.Join(gotSteps, "\n"), strings.Join(wantSteps, "\n"))
	}
	if off := b.lines(`SELECT * FROM loom_ledger_totals WHERE taken_off<0 OR taken_off>counted`); len(off) > 0 {
		b.t.Errorf("totals below zero: %v", off)
	}
	if b.lite != nil {
		if off := b.lines(`SELECT * FROM loom_ledger_totals WHERE typeof(counted)<>'integer' OR typeof(taken_off)<>'integer' OR typeof(year)<>'integer'`); len(off) > 0 {
			b.t.Errorf("totals that are not whole: %v", off)
		}
	}
}

func testTotalsNewYear(t *testing.T, b *ledgerBooks) {
	machineZones(t)
	midnight := time.Date(2026, 1, 1, 5, 0, 0, 0, time.UTC) // in New York
	c, clock := b.ledgerClock(midnight.Add(-time.Second))
	must := func(cmds ...loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmds...); err != nil {
			t.Fatal(err)
		}
	}
	worker := uuid.New()
	want := func(what string, earned25, earned26, paid25, paid26 string) {
		t.Helper()
		got := []string{b.total("earned", worker, 2025), b.total("earned", worker, 2026), b.total("paid", worker, 2025), b.total("paid", worker, 2026)}
		if want := []string{earned25, earned26, paid25, paid26}; !slices.Equal(got, want) {
			t.Errorf("%s: got %v, want %v", what, got, want)
		}
	}
	const none = "0-0=0"
	want("before any transfer", none, none, none, none)
	before, after := salary(worker, 1), salary(worker, 10)
	must(before, bonus(worker, 100))
	want("a second before midnight", "101-0=101", none, "100-0=100", none)
	clock.Jump(2 * time.Second)
	must(after, bonus(worker, 1000))
	want("a second after", "101-0=101", "1010-0=1010", "100-0=100", "1000-0=1000")
	// what was promised in the old year arrives in the new one
	must(arrived(before.TransferID, time.Time{}))
	want("settled after it", "101-0=101", "1010-0=1010", "100-0=100", "1001-0=1001")

	// an old date, also as another zone writes it, and the microseconds around midnight
	old := bonus(worker, 10000)
	old.At = time.Date(2026, 1, 1, 9, 59, 59, 999999000, time.FixedZone("", 5*3600))
	first := bonus(worker, 100000)
	first.At = midnight
	must(old, first)
	want("with old dates", "10101-0=10101", "101010-0=101010", "10100-0=10100", "101001-0=101001")

	// the bank says that it arrived in the old year, before it was posted: it counts from
	// its pending step
	must(arrived(after.TransferID, midnight.Add(-24*time.Hour)))
	want("settled before it was pending", "10101-0=10101", "101010-0=101010", "10100-0=10100", "101011-0=101011")
	// one that was pending in the old year does count there, if the bank reports it late
	late := salary(worker, 1000000)
	late.At = midnight.Add(-48 * time.Hour)
	must(late, arrived(late.TransferID, midnight.Add(-time.Microsecond)))
	want("reported late", "1010101-0=1010101", "101010-0=101010", "1010100-0=1010100", "101011-0=101011")
	b.totalsSound()
}

// testTotalsMachine runs the case of the new year in a process of its own, whose machine has no
// time zones at all, or says that New York is at UTC. That process checks that it is so.
func testTotalsMachine(t *testing.T, zones string) {
	if os.Getenv(machineZonesEnv) != "" {
		return
	}
	t.Parallel()
	if zones == "none" && runtime.GOOS != "linux" {
		t.Skip("only Linux can hide the zones of the machine")
	}
	dir := t.TempDir()
	if zones == "wrong" {
		if err := os.MkdirAll(filepath.Join(dir, "America"), 0o755); err != nil {
			t.Fatal(err)
		}
		// a zone file without any transition, whose only type is UTC
		utc := "TZif" + strings.Repeat("\x00", 16) + strings.Repeat("\x00", 4*4) + "\x00\x00\x00\x01" + "\x00\x00\x00\x04" + "\x00\x00\x00\x00\x00\x00" + "UTC\x00"
		if err := os.WriteFile(filepath.Join(dir, "America", "New_York"), []byte(utc), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_, store, _ := strings.Cut(t.Name(), "/")
	store, _, _ = strings.Cut(store, "/")
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLedgerTotals$/^"+store+"$/^new_year$", "-test.v")
	cmd.Env = append(os.Environ(), "ZONEINFO="+dir, machineZonesEnv+"="+zones)
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: TestLedgerTotals/"+store+"/new_year") {
		t.Fatalf("%v\n%s", err, out)
	}
}

// machineZones checks what the machine of such a process says of New York.
func machineZones(t *testing.T) {
	t.Helper()
	zones := os.Getenv(machineZonesEnv)
	if zones == "none" {
		hideZones(t)
	}
	loc, err := time.LoadLocation("America/New_York")
	switch zones {
	case "none":
		if err == nil {
			t.Fatal("this machine still has time zones")
		}
	case "wrong":
		if err != nil {
			t.Fatal(err)
		}
		if _, off := time.Date(2026, 1, 1, 0, 0, 0, 0, loc).Zone(); off != 0 {
			t.Fatalf("this machine knows New York, at %d seconds from UTC", off)
		}
	}
}

// testTotalsFarYears: a transfer may have any date that JSON can carry, so in the zone of a
// total its year goes from -1 to 10000. Each of them can be read, and written again.
func testTotalsFarYears(t *testing.T, b *ledgerBooks) {
	b.Client = wagesBuild(t, b.store, func(l *loom.LedgerDef) {
		l.Totals = append(slices.Clone(l.Totals), loom.LedgerTotalDef{Name: "tokyo", On: "worker", Zone: "Asia/Tokyo", Step: loom.TransferPending, Transfers: []string{"Bonus"}})
	})
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	worker := uuid.New()
	for i, at := range []time.Time{
		time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(0, 6, 1, 0, 0, 0, 0, time.UTC), time.Date(1, 6, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 6, 1, 0, 0, 0, 0, time.UTC), time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
	} {
		cmd := bonus(worker, []int64{1, 10, 100, 1000, 10000}[i])
		cmd.At = at
		b.must(cmd)
	}
	check := func(when string) {
		t.Helper()
		for total, years := range map[string]map[int]int64{
			"earned": {-1: 1, 0: 10, 1: 100, 9999: 11000, 10000: 0},
			"tokyo":  {-1: 0, 0: 11, 1: 100, 9999: 1000, 10000: 10000},
		} {
			for year, net := range years {
				one, err := b.Total(t.Context(), b.totalOf(total, worker, year))
				if err != nil || one.Net != net {
					t.Errorf("%s, total %s of the year %d is %v, %v, want %d", when, total, year, one, err, net)
				}
				page, err := b.Totals(t.Context(), loom.TotalsQuery{Namespace: "eu", Ledger: "Wages", Total: total, Year: year, Limit: 5})
				if want := min(int(net), 1); err != nil || len(page) != want || want == 1 && page[0].Net != net {
					t.Errorf("%s, a page of total %s in the year %d is %v, %v, want %d", when, total, year, page, err, net)
				}
				sum := int64(0)
				changes, err := b.TotalChanges(t.Context(), loom.TotalChangesQuery{Namespace: "eu", Ledger: "Wages", Total: total, Year: year, Limit: 5})
				for _, ch := range changes {
					sum += ch.Counted
				}
				if err != nil || sum != net {
					t.Errorf("%s, total %s changed in the year %d by %v, %v, want %d", when, total, year, changes, err, net)
				}
			}
		}
	}
	check("as posted")
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{All: true}); err != nil {
		t.Fatal(err)
	}
	check("rebuilt")
}

func testTotalsTakenOff(t *testing.T, b *ledgerBooks) {
	day := func(year int, month time.Month, d int) time.Time {
		return time.Date(year, month, d, 12, 0, 0, 0, time.UTC)
	}
	worker := uuid.New()
	step := func(cmd loom.Command, want ...string) {
		t.Helper()
		b.must(cmd)
		b.must(cmd) // the same step again takes nothing off
		got := []string{b.total("earned", worker, 2025), b.total("earned", worker, 2026), b.total("paid", worker, 2025), b.total("paid", worker, 2026)}
		if !slices.Equal(got, want) {
			t.Errorf("%s: earned and paid are %v, want %v", cmd.LoomCommand(), got, want)
		}
	}
	const none = "0-0=0"
	first := salary(worker, 100)
	first.At = day(2025, 12, 10)
	step(first, "100-0=100", none, none, none)
	step(arrived(first.TransferID, day(2025, 12, 20)), "100-0=100", none, "100-0=100", none)
	// it comes back in January, in parts: the old year goes down, and the new one has nothing
	step(cameBack(first.TransferID, 30, day(2026, 1, 5)), "100-30=70", none, "100-30=70", none)
	step(cameBack(first.TransferID, 70, day(2026, 1, 6)), "100-100=0", none, "100-100=0", none)

	// one that fails before it settled was never paid. It was earned, until then
	second := salary(worker, 7)
	second.At = day(2025, 12, 30)
	step(second, "107-100=7", none, "100-100=0", none)
	step(bounced(second.TransferID, day(2026, 1, 2)), "107-107=0", none, "100-100=0", none)

	// promised in December, paid in January, returned in 2027: each total has its own year
	third := salary(worker, 50)
	third.At = day(2025, 12, 31)
	step(third, "157-107=50", none, "100-100=0", none)
	step(arrived(third.TransferID, day(2026, 1, 3)), "157-107=50", none, "100-100=0", "50-0=50")
	step(cameBack(third.TransferID, 20, day(2027, 2, 1)), "157-127=30", none, "100-100=0", "50-20=30")

	// an instant one has both steps at once
	fourth := bonus(worker, 5)
	fourth.At = day(2026, 6, 1)
	step(fourth, "157-127=30", "5-0=5", "100-100=0", "55-20=35")
	step(cameBack(fourth.TransferID, 5, day(2027, 1, 1)), "157-127=30", "5-5=0", "100-100=0", "55-25=30")
	b.totalsSound()

	// what is refused changes nothing: more than is left, and what is over
	b.refused("30 left", cameBack(third.TransferID, 31, time.Time{}))
	b.refused("is returned", cameBack(first.TransferID, 1, time.Time{}))
	b.refused("is failed", arrived(second.TransferID, time.Time{}))
	b.totalsSound()
}

func (b *ledgerBooks) totals(query loom.TotalsQuery) (lines []string) {
	b.t.Helper()
	query.Namespace, query.Ledger = cmp.Or(query.Namespace, "eu"), "Wages"
	for {
		page, err := b.Totals(b.t.Context(), query)
		if err != nil || len(page) > query.Limit {
			b.t.Fatalf("a page of %d has %d lines: %v", query.Limit, len(page), err)
		}
		if len(page) == 0 {
			return lines
		}
		for _, a := range page {
			if a.Account.Ledger != "Wages" || a.Account.Name != "worker" {
				b.t.Errorf("a total of %v", a.Account)
			}
			lines = append(lines, fmt.Sprintf("%d %s %s", a.Account.ID[15], a.Unit, totalLine(a.LedgerTotal)))
		}
		query.After = page[len(page)-1]
	}
}

func testTotalsRead(t *testing.T, b *ledgerBooks) {
	at := time.Date(2025, 7, 1, 0, 0, 0, 0, time.UTC)
	worker := func(n byte) uuid.UUID { return uuid.UUID{0: 1, 15: n} }
	head := func() *int64 {
		t.Helper()
		seq, err := b.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return &seq
	}
	post := func(n byte, unit string, amount int64) uuid.UUID {
		t.Helper()
		cmd := salary(worker(n), amount)
		cmd.At, cmd.Unit = at, unit
		b.must(cmd, arrived(cmd.TransferID, at))
		return cmd.TransferID
	}
	const big = 9007199254740993 // more digits than a float has
	post(1, "USD", 600)
	second := post(2, "USD", 700)
	post(2, "EUR", 50)
	post(3, "USD", 599)
	last := post(4, "USD", big)
	other := salary(worker(5), 1000) // another year
	other.At = at.AddDate(1, 0, 0)
	b.must(other)
	elsewhere := salary(worker(1), 8)
	elsewhere.Namespace, elsewhere.At = "us", at
	b.must(elsewhere)
	filed := head()
	b.must(cameBack(second, 101, time.Time{}))
	afterwards := post(6, "USD", 600)
	b.must(cameBack(last, big, time.Time{}))

	list := func(ns ...byte) []loom.AccountRef {
		out := []loom.AccountRef{}
		for _, n := range ns {
			out = append(out, booksgen.WagesWorker(worker(n)))
		}
		return out
	}
	for name, tc := range map[string]struct {
		query loom.TotalsQuery
		want  string
	}{
		"all":                    {loom.TotalsQuery{}, "1 USD 600-0=600, 2 EUR 50-0=50, 2 USD 700-101=599, 3 USD 599-0=599, 4 USD 9007199254740993-9007199254740993=0, 6 USD 600-0=600"},
		"one unit":               {loom.TotalsQuery{Unit: "EUR"}, "2 EUR 50-0=50"},
		"600 or more":            {loom.TotalsQuery{Unit: "USD", Least: 600}, "1 USD 600-0=600, 6 USD 600-0=600"},
		"a list":                 {loom.TotalsQuery{Accounts: list(6, 2, 5)}, "2 EUR 50-0=50, 2 USD 700-101=599, 6 USD 600-0=600"},
		"a list, 599 or more":    {loom.TotalsQuery{Accounts: list(2, 3, 4), Least: 599}, "2 USD 700-101=599, 3 USD 599-0=599"},
		"an empty list":          {loom.TotalsQuery{Accounts: list()}, ""},
		"another year":           {loom.TotalsQuery{Year: 2026}, "5 USD 1000-0=1000"},
		"a year with nothing":    {loom.TotalsQuery{Year: 2024}, ""},
		"another namespace":      {loom.TotalsQuery{Namespace: "us"}, "1 USD 8-0=8"},
		"as filed":               {loom.TotalsQuery{RecordedBy: filed}, "1 USD 600-0=600, 2 EUR 50-0=50, 2 USD 700-0=700, 3 USD 599-0=599, 4 USD 9007199254740993-0=9007199254740993"},
		"as filed, 600 or more":  {loom.TotalsQuery{RecordedBy: filed, Least: 600}, "1 USD 600-0=600, 2 USD 700-0=700, 4 USD 9007199254740993-0=9007199254740993"},
		"as filed, a list":       {loom.TotalsQuery{RecordedBy: filed, Accounts: list(2, 6), Unit: "USD"}, "2 USD 700-0=700"},
		"before there was a log": {loom.TotalsQuery{RecordedBy: new(int64(0))}, ""},
	} {
		tc.query.Year = cmp.Or(tc.query.Year, 2025)
		for _, total := range []string{"earned", "paid"} {
			if total == "paid" && tc.query.Year == 2026 || total == "paid" && tc.query.Namespace == "us" {
				continue // these did not settle
			}
			for limit := 1; limit <= 7; limit++ {
				tc.query.Total, tc.query.Limit = total, limit
				if got := strings.Join(b.totals(tc.query), ", "); got != tc.want {
					t.Errorf("%s, %s, by %d: got %s\nwant %s", name, total, limit, got, tc.want)
				}
			}
		}
	}

	// one account: now, as it was filed, and before it had any
	query := b.totalOf("paid", worker(2), 2025)
	for want, by := range map[string]*int64{"700-101=599": nil, "700-0=700": filed, "0-0=0": new(int64(0))} {
		query.RecordedBy = by
		if got, err := b.Total(t.Context(), query); err != nil || totalLine(got) != want {
			t.Errorf("one account by %v: got %v, %v, want %s", by, got, err, want)
		}
	}
	query = b.totalOf("paid", worker(6), 2025)
	if now := b.total("paid", worker(6), 2025); now != "600-0=600" {
		t.Errorf("the transfer %s is in no total: %s", afterwards, now)
	}
	query.RecordedBy = filed
	if got, err := b.Total(t.Context(), query); err != nil || got != (loom.LedgerTotal{}) {
		t.Errorf("a transfer that was recorded later is in the total that was filed: %v, %v", got, err)
	}
	b.totalsSound()
}

func testTotalsChanges(t *testing.T, b *ledgerBooks) {
	day := func(year int, month time.Month, d int) time.Time {
		return time.Date(year, month, d, 12, 0, 0, 0, time.UTC)
	}
	c, clock := b.ledgerClock(day(2025, 12, 20))
	must := func(cmds ...loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmds...); err != nil {
			t.Fatal(err)
		}
	}
	ann, bob := uuid.New(), uuid.New()
	changes := func(query loom.TotalChangesQuery) (lines []string) {
		t.Helper()
		query.Namespace, query.Ledger = "eu", "Wages"
		for {
			page, err := c.TotalChanges(t.Context(), query)
			if err != nil || len(page) > query.Limit {
				t.Fatalf("a page of %d has %d changes: %v", query.Limit, len(page), err)
			}
			if len(page) == 0 {
				return lines
			}
			for _, ch := range page {
				if ch.GlobalSeq <= query.After {
					t.Fatalf("a change at %d after %d", ch.GlobalSeq, query.After)
				}
				query.After = ch.GlobalSeq
				who := map[uuid.UUID]string{ann: "ann", bob: "bob"}[ch.Account.ID]
				if ch.Account.Ledger != "Wages" || ch.Account.Name != "worker" || ch.TransferID == uuid.Nil {
					t.Errorf("a change of %+v", ch)
				}
				const date = "06-01-02"
				lines = append(lines, fmt.Sprintf("%s %d %s %s +%d -%d at %s counts %s recorded %s", who, ch.Version, ch.Step, ch.Unit, ch.Counted, ch.TakenOff,
					ch.At.Format(date), ch.CountsFrom.Format(date), ch.RecordedAt.Format(date)))
			}
		}
	}
	first, euro := salary(ann, 100), bonus(bob, 9)
	first.At, euro.Unit = day(2025, 12, 10), "EUR"
	must(first, euro)
	clock.Jump(24 * time.Hour)
	must(arrived(first.TransferID, day(2025, 12, 15)))
	filed, err := c.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	clock.Jump(20 * 24 * time.Hour) // to 10 January
	fresh, late := bonus(ann, 1), bonus(bob, 5)
	late.At = day(2025, 12, 30)
	must(cameBack(first.TransferID, 40, day(2025, 12, 12)), fresh, late, cameBack(first.TransferID, 60, time.Time{}))

	was := []string{
		"ann 1 pending USD +100 -0 at 25-12-10 counts 25-12-10 recorded 25-12-20",
		"bob 1 settled EUR +9 -0 at 25-12-20 counts 25-12-20 recorded 25-12-20",
	}
	since := []string{
		"ann 3 returned USD +0 -40 at 25-12-12 counts 25-12-15 recorded 26-01-10",
		"bob 1 settled USD +5 -0 at 25-12-30 counts 25-12-30 recorded 26-01-10",
		"ann 4 returned USD +0 -60 at 26-01-10 counts 26-01-10 recorded 26-01-10",
	}
	paid := "ann 2 settled USD +100 -0 at 25-12-15 counts 25-12-15 recorded 25-12-21"
	for limit := 1; limit <= 6; limit++ {
		for name, tc := range map[string]struct {
			query loom.TotalChangesQuery
			want  []string
		}{
			"since it was filed": {loom.TotalChangesQuery{Total: "earned", Year: 2025, After: filed}, since},
			"all":                {loom.TotalChangesQuery{Total: "earned", Year: 2025}, slices.Concat(was, since)},
			"all that was paid":  {loom.TotalChangesQuery{Total: "paid", Year: 2025}, slices.Concat(was[1:], []string{paid}, since)},
			"one account":        {loom.TotalChangesQuery{Total: "earned", Year: 2025, Account: booksgen.WagesWorker(bob)}, []string{was[1], since[1]}},
			"one unit":           {loom.TotalChangesQuery{Total: "earned", Year: 2025, Unit: "EUR"}, was[1:]},
			"the new year":       {loom.TotalChangesQuery{Total: "earned", Year: 2026, After: filed}, []string{"ann 1 settled USD +1 -0 at 26-01-10 counts 26-01-10 recorded 26-01-10"}},
			"another year":       {loom.TotalChangesQuery{Total: "earned", Year: 2024}, nil},
		} {
			tc.query.Limit = limit
			if got := changes(tc.query); !slices.Equal(got, tc.want) {
				t.Errorf("%s, by %d:\n%s\nwant\n%s", name, limit, strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		}
	}
	// what changed is the difference between the total that was filed and that of now
	query := b.totalOf("earned", ann, 2025)
	now, errNow := b.Total(t.Context(), query)
	query.RecordedBy = &filed
	then, errThen := b.Total(t.Context(), query)
	if errNow != nil || errThen != nil || then.Net-now.Net != 100 {
		t.Errorf("filed were %v, %v, and now it is %v, %v", then, errThen, now, errNow)
	}
	b.totalsSound()
}

// testTotalsRefused: what cannot be answered is an error, never a total of nothing.
func testTotalsRefused(t *testing.T, b *ledgerBooks) {
	id := uuid.New()
	all := func(c *loom.Client, change func(*loom.TotalQuery, *loom.TotalsQuery, *loom.TotalChangesQuery)) map[string]error {
		one := loom.TotalQuery{Namespace: "eu", Account: booksgen.WagesWorker(id), Total: "earned", Unit: "USD", Year: 2025}
		many := loom.TotalsQuery{Namespace: "eu", Ledger: "Wages", Total: "earned", Year: 2025, Limit: 10}
		steps := loom.TotalChangesQuery{Namespace: "eu", Ledger: "Wages", Total: "earned", Year: 2025, Limit: 10}
		change(&one, &many, &steps)
		_, total := c.Total(t.Context(), one)
		_, totals := c.Totals(t.Context(), many)
		_, changes := c.TotalChanges(t.Context(), steps)
		return map[string]error{"Total": total, "Totals": totals, "TotalChanges": changes}
	}
	refused := func(want string, errs map[string]error) {
		t.Helper()
		for what, err := range errs {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: got %v, want an error with %q", what, err, want)
			}
		}
	}
	nothing := func(*loom.TotalQuery, *loom.TotalsQuery, *loom.TotalChangesQuery) {}
	for what, err := range all(b.Client, nothing) {
		if err != nil {
			t.Errorf("%s: %v", what, err)
		}
	}
	refused("the namespace is missing", all(b.Client, func(a *loom.TotalQuery, b *loom.TotalsQuery, c *loom.TotalChangesQuery) {
		a.Namespace, b.Namespace, c.Namespace = "", "", ""
	}))
	refused(`has no total "earnings" in this build`, all(b.Client, func(a *loom.TotalQuery, b *loom.TotalsQuery, c *loom.TotalChangesQuery) {
		a.Total, b.Total, c.Total = "earnings", "earnings", "earnings"
	}))
	employer := booksgen.WagesEmployer(id)
	refused("is on worker, not on", all(b.Client, func(a *loom.TotalQuery, b *loom.TotalsQuery, c *loom.TotalChangesQuery) {
		a.Account, b.Accounts, c.Account = employer, []loom.AccountRef{employer}, employer
	}))
	refused("id", all(b.Client, func(a *loom.TotalQuery, b *loom.TotalsQuery, c *loom.TotalChangesQuery) {
		a.Account, b.Accounts, c.Account = booksgen.WagesWorker{}, []loom.AccountRef{booksgen.WagesWorker{}}, booksgen.WagesWorker{}
	}))
	refused("has a space around it", all(b.Client, func(a *loom.TotalQuery, b *loom.TotalsQuery, c *loom.TotalChangesQuery) {
		a.Unit, b.Unit, c.Unit = "USD ", "USD ", "USD "
	}))
	pages := func(want string, change func(*loom.TotalQuery, *loom.TotalsQuery, *loom.TotalChangesQuery), of ...string) {
		t.Helper()
		errs := all(b.Client, change)
		maps.DeleteFunc(errs, func(what string, _ error) bool { return !slices.Contains(of, what) })
		refused(want, errs)
	}
	for _, limit := range []int{-1, 0, 1001} {
		pages("from 1 to 1000", func(_ *loom.TotalQuery, b *loom.TotalsQuery, c *loom.TotalChangesQuery) {
			b.Limit, c.Limit = limit, limit
		}, "Totals", "TotalChanges")
	}
	pages("has no ledger", func(_ *loom.TotalQuery, b *loom.TotalsQuery, c *loom.TotalChangesQuery) {
		b.Ledger, c.Ledger = "Pay", "Pay"
	}, "Totals", "TotalChanges")
	pages("no total is below zero", func(_ *loom.TotalQuery, b *loom.TotalsQuery, _ *loom.TotalChangesQuery) { b.Least = -1 }, "Totals")
	pages("at most 1000", func(_ *loom.TotalQuery, b *loom.TotalsQuery, _ *loom.TotalChangesQuery) {
		b.Accounts = make([]loom.AccountRef, 1001)
	}, "Totals")
	pages("the unit is missing", func(a *loom.TotalQuery, _ *loom.TotalsQuery, _ *loom.TotalChangesQuery) { a.Unit = "" }, "Total")

	// outside a handler there is nothing to read with, and a fake may not know ledgers
	_, none := loom.Total(t.Context(), b.totalOf("earned", id, 2025))
	refused("no runtime in context", map[string]error{"loom.Total": none})
	_, none = loom.Total(loom.WithStateReader(t.Context(), &loomtest.Reader{}), b.totalOf("earned", id, 2025))
	refused("reads no ledgers", map[string]error{"loom.Total": none})

	// a store whose Migrate knew no totals was not looked at
	older := b.store.Another(t)
	if err := wagesBuild(t, older, noTotals).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	refused("run Migrate", all(ledgerClient(t, older, 0, nil), nothing))
	other := wagesBuild(t, older, func(l *loom.LedgerDef) { l.Totals = l.Totals[1:] })
	if err := other.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	refused("run Migrate", all(ledgerClient(t, older, 0, nil), nothing))
}

// testTotalsBetween: a transfer between two accounts of one kind counts for the one that gets
// it, and what comes back or fails is taken off there. The total got counts it from its
// pending step, and paid once it has settled.
func testTotalsBetween(t *testing.T, b *ledgerBooks) {
	atOnce := func(*loom.LedgerDef) {}
	declares := func(l *loom.LedgerDef) {
		atOnce(l)
		l.Totals = append(slices.Clone(l.Totals), loom.LedgerTotalDef{Name: "got", On: "worker", Zone: "America/New_York", Step: loom.TransferPending, Transfers: []string{"Bonus", "Lend"}})
	}
	b.Client = wagesBuild(t, b.store, declares)
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	giver, taker := uuid.New(), uuid.New()
	at := time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
	lend := &booksgen.PostLend{Namespace: "eu", TransferID: uuid.New(), FromWorker: booksgen.WagesWorker(giver), ToWorker: booksgen.WagesWorker(taker), Amount: 40, Unit: "USD", At: at}
	levy := &booksgen.PostLevy{Namespace: "eu", TransferID: uuid.New(), Worker: booksgen.WagesWorker(taker), Amount: 3, Unit: "USD", At: at}
	fails := *lend
	fails.TransferID, fails.Amount = uuid.New(), 2
	b.must(lend, arrived(lend.TransferID, at), levy, &fails)
	b.must(cameBack(lend.TransferID, 15, at), bounced(fails.TransferID, at))
	for _, total := range []string{"got", "paid", "earned"} {
		want := map[string]string{"got": "42-17=25", "paid": "40-15=25", "earned": "0-0=0"}[total]
		if got := b.total(total, taker, 2025) + ", " + b.total(total, giver, 2025); got != want+", 0-0=0" {
			t.Errorf("total %s of the taker and the giver is %s, want %s and nothing", total, got, want)
		}
	}
	// one that settles at once has both steps in one
	atOnce = func(l *loom.LedgerDef) {
		for i := range l.Transfers {
			l.Transfers[i].Instant = l.Transfers[i].Instant || l.Transfers[i].Name == "Lend"
		}
	}
	b.Client = wagesBuild(t, b.store, declares)
	if err := b.Migrate(t.Context()); err != nil { // or the store does not know that such a step is right
		t.Fatal(err)
	}
	gift := *lend
	gift.TransferID, gift.Amount = uuid.New(), 1000
	b.must(&gift)
	if got := b.total("paid", taker, 2025) + ", " + b.total("got", taker, 2025) + ", " + b.total("paid", giver, 2025); got != "1040-15=1025, 1042-17=1025, 0-0=0" {
		t.Errorf("with what was given at once, the totals are %s", got)
	}
	b.totalsSound()
	// and so does a rebuild
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{All: true}); err != nil {
		t.Fatal(err)
	}
	b.totalsSound()
}

// testTotalsInUnit: a handler and a policy see what their unit of work has posted, on the one
// connection that it holds.
func testTotalsInUnit(t *testing.T, b *ledgerBooks) {
	worker := uuid.New()
	var saw []string
	c := readingBooks(t, b.store, 1, func(ctx context.Context, where string, _ uuid.UUID) error {
		var line []string
		for _, total := range []string{"earned", "paid"} {
			got, err := loom.Total(ctx, b.totalOf(total, worker, 2025))
			if err != nil {
				return err
			}
			line = append(line, totalLine(got))
		}
		saw = append(saw, where+": "+strings.Join(line, ", "))
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second) // a read on another connection would wait for ever
	defer cancel()
	first, second := salary(worker, 100), bonus(worker, 7)
	first.At = time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
	second.At = first.At
	look := func() loom.Command { return approve(uuid.New(), uuid.New(), uuid.New(), 1) }
	if err := c.Dispatch(ctx, first, look(), second, arrived(first.TransferID, first.At), look(), cameBack(first.TransferID, 30, first.At), look()); err != nil {
		t.Fatal(err)
	}
	handler := slices.DeleteFunc(slices.Clone(saw), func(line string) bool { return !strings.HasPrefix(line, "handler: ") })
	want := []string{"handler: 100-0=100, 0-0=0", "handler: 107-0=107, 107-0=107", "handler: 107-30=77, 107-30=77"}
	if !slices.Equal(handler, want) {
		t.Errorf("the handler saw\n%s\nwant\n%s", strings.Join(handler, "\n"), strings.Join(want, "\n"))
	}
	if !slices.Contains(saw, "policy: 107-30=77, 107-30=77") {
		t.Errorf("the policy saw %q", saw)
	}
	b.totalsSound()
}

// testTotalsSmallestPool runs a whole service with as few connections as Start accepts, and
// many units of work at once, each of which posts and then reads the total in a handler.
func testTotalsSmallestPool(t *testing.T, b *ledgerBooks) {
	worker := uuid.New()
	var mu sync.Mutex
	seen := map[int64]int{}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	read := func(ctx context.Context, where string, _ uuid.UUID) error {
		got, err := loom.Total(ctx, b.totalOf("earned", worker, 2025))
		if err == nil && where == "handler" {
			mu.Lock()
			seen[got.Net]++
			mu.Unlock()
		}
		return err
	}
	var c *loom.Client
	for conns := int32(1); ; conns++ {
		c = readingBooks(t, b.store, conns, read)
		err := c.Start(ctx, 10*time.Millisecond)
		if err == nil {
			break
		}
		if conns == 6 || !strings.Contains(err.Error(), "MaxConns") {
			t.Fatalf("with %d connections: %v", conns, err)
		}
	}
	const posts = 12
	var wg sync.WaitGroup
	for range posts {
		wg.Go(func() {
			cmd := bonus(worker, 2)
			cmd.At = time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
			if err := c.Dispatch(ctx, cmd, approve(uuid.New(), uuid.New(), uuid.New(), 1)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	// they take turns from their transfer on, so each sees its own and those before it
	for n := range int64(posts) {
		if seen[2*(n+1)] != 1 {
			t.Errorf("a total of %d was seen %d times, want once: %v", 2*(n+1), seen[2*(n+1)], seen)
		}
	}
	b.totalsSound()
}

func testTotalsRolledBack(t *testing.T, b *ledgerBooks) {
	worker := uuid.New()
	first := salary(worker, 100)
	b.must(first, arrived(first.TransferID, time.Time{}))
	rows := func() string {
		return strings.Join(append(b.lines(`SELECT total, year, counted, taken_off FROM loom_ledger_totals ORDER BY 1, 2`),
			b.lines(`SELECT total, global_seq, counted, taken_off FROM loom_ledger_total_steps ORDER BY 1, 2`)...), "\n")
	}
	before := rows()
	other := bonus(uuid.New(), 1)
	b.refused("has no transfer", bonus(worker, 1), other, cameBack(first.TransferID, 60, time.Time{}), arrived(uuid.New(), time.Time{}))
	if _, err := b.Plan(t.Context(), cameBack(first.TransferID, 5, time.Time{}), time.Hour); err != nil {
		t.Fatal(err)
	}
	if got := rows(); got != before {
		t.Errorf("before\n%s\nafter\n%s", before, got)
	}
	b.totalsSound()
}

// testTotalsRange: what a year counted fits 64 bits on both stores. Only a new transfer is
// refused for that, and never a step of one that was posted.
func testTotalsRange(t *testing.T, b *ledgerBooks) {
	at := time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
	const huge = half // the most that one transfer may move
	refused := func(total string, worker uuid.UUID, cmd loom.Command) {
		t.Helper()
		var full *loom.LedgerRangeError
		if err := b.refused("does not fit total "+total, cmd); !errors.As(err, &full) || full.Total != total ||
			full.Account != booksgen.WagesWorker(worker).LoomAccount() || full.Unit != "USD" {
			t.Fatalf("got %v", err)
		}
	}
	// all of it comes back, so nothing is left in the balance, and the year has counted it
	worker := uuid.New()
	for range 2 {
		cmd := bonus(worker, huge)
		cmd.At = at
		b.must(cmd, cameBack(cmd.TransferID, huge, at))
	}
	last := bonus(worker, 2)
	last.At = at
	refused("earned", worker, last)
	last.Amount = math.MaxInt64 - 2*huge
	b.must(last, cameBack(last.TransferID, last.Amount, at))
	if got := b.total("earned", worker, 2025) + " " + b.total("paid", worker, 2025); got != "9223372036854775807-9223372036854775807=0 9223372036854775807-9223372036854775807=0" {
		t.Errorf("the year has %s", got)
	}
	next := bonus(worker, huge) // another year has room
	next.At = at.AddDate(1, 0, 0)
	b.must(next)

	// what counts when it settles is refused when it is posted. Which year it will be is not
	// known then, so each year that it can reach has room for all that can reach it
	lent := func(worker uuid.UUID, amount int64) *booksgen.PostLend {
		return &booksgen.PostLend{Namespace: "eu", TransferID: uuid.New(), FromWorker: booksgen.WagesWorker(uuid.New()), ToWorker: booksgen.WagesWorker(worker), Amount: amount, Unit: "USD", At: at}
	}
	worker = uuid.New()
	for range 2 {
		cmd := lent(worker, huge)
		b.must(cmd, arrived(cmd.TransferID, at))
		b.must(cameBack(cmd.TransferID, huge, at))
	}
	refused("paid", worker, lent(worker, 2)) // of which 1 has room
	waits := lent(worker, 1)
	b.must(waits)
	refused("paid", worker, lent(worker, 1)) // the one that waits has it
	atOnce := bonus(worker, 1)
	atOnce.At = at
	refused("paid", worker, atOnce) // also against one that settles at once
	b.must(bounced(waits.TransferID, at))
	later := lent(worker, 5) // it can never settle in 2025, so it has no part of that 1
	later.At = at.AddDate(1, 0, 0)
	b.must(later)
	waits = lent(worker, 1)
	b.must(waits)
	b.must(arrived(waits.TransferID, at))
	b.must(cameBack(waits.TransferID, 1, at))
	if got := b.total("paid", worker, 2025); got != "9223372036854775807-9223372036854775807=0" {
		t.Errorf("the year has paid %s", got)
	}
	// that year is full, which is nothing to one that is posted in May of the next
	another := lent(worker, 5)
	another.At = later.At
	b.must(another)
	refused("paid", worker, lent(worker, 1)) // but this one may settle in it
	early := lent(worker, 5)
	early.At = at.AddDate(-1, 0, 0)
	refused("paid", worker, early) // and so may this one
	paid := bonus(worker, 5)
	paid.At = at.AddDate(-1, 0, 0)
	b.must(paid) // which is in its year at once
	b.must(arrived(later.TransferID, time.Time{}))
	b.totalsSound()
}

// testTotalsRangePutBack: in Phoenix the clocks went back an hour at one minute past midnight
// on 1 January 1944. A transfer that waits since the first minute of that year may still settle
// in 1943, and needs room there.
func testTotalsRangePutBack(t *testing.T, store e2e.ResourceStore) {
	b := openBooksWith(t, store, wagesBuild(t, store, func(l *loom.LedgerDef) {
		l.Totals = []loom.LedgerTotalDef{{Name: "phoenix", On: "worker", Zone: "America/Phoenix", Step: loom.TransferSettled, Transfers: []string{"Lend"}}}
	}))
	lent := func(worker uuid.UUID, amount int64, at time.Time) *booksgen.PostLend {
		return &booksgen.PostLend{Namespace: "eu", TransferID: uuid.New(), FromWorker: booksgen.WagesWorker(uuid.New()), ToWorker: booksgen.WagesWorker(worker), Amount: amount, Unit: "USD", At: at}
	}
	first := time.Date(1944, 1, 1, 6, 0, 30, 0, time.UTC) // 00:00:30, and half a minute later it was 23:01
	again := first.Add(30 * time.Minute)
	worker := uuid.New()
	fill := func(amount int64) {
		cmd := lent(worker, amount, first.AddDate(0, -6, 0))
		b.must(cmd, arrived(cmd.TransferID, cmd.At))
		b.must(cameBack(cmd.TransferID, amount, cmd.At))
	}
	fill(half)
	fill(half)
	waits := lent(worker, 1, first) // the last that 1943 has room for
	b.must(waits)
	for _, at := range []time.Time{first, again} {
		var full *loom.LedgerRangeError
		if err := b.refused("does not fit total phoenix", lent(worker, 1, at)); !errors.As(err, &full) {
			t.Fatalf("got %v", err)
		}
	}
	b.must(arrived(waits.TransferID, again))
	for _, when := range []string{"as posted", "rebuilt"} {
		if got := b.total("phoenix", worker, 1943); got != "9223372036854775807-9223372036854775806=1" {
			t.Errorf("%s, the total is %s", when, got)
		}
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{All: true}); err != nil {
			t.Fatal(err)
		}
	}
}

// testTotalsManyLater: the rebuild reads the transfers of an account a hundred at a time.
func testTotalsManyLater(t *testing.T, store e2e.ResourceStore) {
	b := openBooksWith(t, store, wagesBuild(t, store, noTotals))
	worker := uuid.New()
	midnight := time.Date(2026, 1, 1, 5, 0, 0, 0, time.UTC) // in New York
	var cmds []loom.Command
	for i := range 201 {
		cmd := bonus(worker, 1)
		cmd.At = midnight.Add(time.Duration(i%3-1) * time.Second)
		cmds = append(cmds, cmd)
	}
	b.must(cmds...)
	b.Client = ledgerClient(t, store, 0, nil)
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := b.total("earned", worker, 2025) + " " + b.total("paid", worker, 2026); got != "67-0=67 134-0=134" {
		t.Errorf("the totals are %s", got)
	}
	b.totalsSound()
}

// testTotalsLateRange: the room of a year counts what was posted before the total was declared,
// also while the rebuild has not come to the account.
func testTotalsLateRange(t *testing.T, store e2e.ResourceStore) {
	b := openBooksWith(t, store, wagesBuild(t, store, noTotals))
	at := time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
	full, waiting := uuid.New(), uuid.New()
	lent := func(worker uuid.UUID, amount int64, at time.Time) *booksgen.PostLend {
		return &booksgen.PostLend{Namespace: "eu", TransferID: uuid.New(), FromWorker: booksgen.WagesWorker(uuid.New()), ToWorker: booksgen.WagesWorker(worker), Amount: amount, Unit: "USD", At: at}
	}
	for _, amount := range []int64{half, half, 1} {
		cmd := bonus(full, amount)
		cmd.At = at
		b.must(cmd, cameBack(cmd.TransferID, amount, at))
	}
	for range 2 {
		cmd := bonus(waiting, half)
		cmd.At = at
		b.must(cmd, cameBack(cmd.TransferID, half, at))
	}
	old := lent(waiting, 1, at) // the last that this year has room for
	b.must(old)

	b.Client = ledgerClient(t, store, 0, nil)
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	refused := func(total string, cmd loom.Command) {
		t.Helper()
		var no *loom.LedgerRangeError
		if err := b.refused("does not fit total "+total, cmd); !errors.As(err, &no) || no.Total != total {
			t.Fatalf("got %v", err)
		}
	}
	check := func() {
		t.Helper()
		more := bonus(full, 1)
		more.At = at
		refused("earned", more)
		refused("paid", lent(full, 1, at))
		refused("paid", lent(waiting, 1, at))
		next := bonus(full, 1)
		next.At = at.AddDate(1, 0, 0)
		b.must(next, lent(full, 1, next.At))
	}
	check()
	for range 20 { // and so after each account that is filled
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Progress: func(loom.LedgerRebuild) error { return errStop }}); err == nil {
			break
		} else if !errors.Is(err, errStop) {
			t.Fatal(err)
		}
		check()
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	check()
	b.must(arrived(old.TransferID, at))
	if got := b.total("paid", waiting, 2025); got != "9223372036854775807-9223372036854775806=1" {
		t.Errorf("the year has paid %s", got)
	}
	b.totalsSound()
}

// testTotalsRule: a build that declares another rule under the name of a total does not run.
func testTotalsRule(t *testing.T, b *ledgerBooks) {
	kept := func() string {
		return strings.Join(b.lines(`SELECT ledger, total, account, step, zone, transfers, filled FROM loom_ledger_total_rules ORDER BY ledger, total`), "\n")
	}
	before := kept()
	for _, posted := range []bool{false, true} {
		if posted {
			b.must(bonus(uuid.New(), 5))
		}
		for name, change := range map[string]func(*loom.LedgerTotalDef){
			"the account":     func(d *loom.LedgerTotalDef) { d.On, d.Transfers = "fund", []string{"Levy"} },
			"the step":        func(d *loom.LedgerTotalDef) { d.Step = loom.TransferSettled },
			"the zone":        func(d *loom.LedgerTotalDef) { d.Zone = "US/Eastern" },
			"a transfer more": func(d *loom.LedgerTotalDef) { d.Transfers = []string{"Bonus", "Lend", "Salary"} },
			"a transfer less": func(d *loom.LedgerTotalDef) { d.Transfers = []string{"Bonus"} },
		} {
			c := wagesBuild(t, b.store, func(l *loom.LedgerDef) { l.Totals = slices.Clone(l.Totals); change(&l.Totals[0]) })
			_, read := c.Totals(t.Context(), loom.TotalsQuery{Namespace: "eu", Ledger: "Wages", Total: "earned", Year: 2025, Limit: 1})
			for what, err := range map[string]error{"Migrate": c.Migrate(t.Context()), "Start": c.Start(t.Context(), time.Second), "Totals": read} {
				if err == nil || !strings.Contains(err.Error(), "the store keeps total earned on worker") || !strings.Contains(err.Error(), "declare another one instead") {
					t.Fatalf("%s of a build that changes %s: got %v", what, name, err)
				}
			}
		}
	}
	if got := kept(); got != before {
		t.Errorf("the refused builds changed what the store keeps from\n%s\nto\n%s", before, got)
	}
	// the order of the transfers is no other rule, and what is stored starts
	same := wagesBuild(t, b.store, func(l *loom.LedgerDef) {
		l.Totals = slices.Clone(l.Totals)
		l.Totals[0].Transfers = []string{"Salary", "Bonus"}
	})
	if err := errors.Join(same.Migrate(t.Context()), same.Start(t.Context(), time.Second)); err != nil {
		t.Error(err)
	}
}

// testTotalsTwoBuilds: a build whose schema does not declare the total posts, settles and
// takes back beside one that does, and both keep it. Both are of this Loom.
func testTotalsTwoBuilds(t *testing.T, b *ledgerBooks) {
	older := wagesBuild(t, b.store, noTotals)
	if err := errors.Join(older.Migrate(t.Context()), older.Start(t.Context(), time.Second), b.Start(t.Context(), time.Second)); err != nil {
		t.Fatal(err)
	}
	worker := uuid.New()
	at := time.Date(2025, 12, 1, 0, 0, 0, 0, time.UTC)
	for i, by := range [][4]*loom.Client{
		{older, older, older, older}, {b.Client, older, b.Client, older}, {older, b.Client, older, b.Client}, {b.Client, b.Client, b.Client, b.Client},
	} {
		cmd := salary(worker, 100)
		cmd.At = at
		for step, next := range []loom.Command{cmd, arrived(cmd.TransferID, at), cameBack(cmd.TransferID, 10, at.AddDate(0, 3, 0)), cameBack(cmd.TransferID, 20, at.AddDate(0, 4, 0))} {
			if err := by[step].Dispatch(t.Context(), next); err != nil {
				t.Fatal(err)
			}
		}
		gone := salary(worker, 1)
		gone.At = at
		if err := errors.Join(by[0].Dispatch(t.Context(), gone), by[1].Dispatch(t.Context(), bounced(gone.TransferID, at))); err != nil {
			t.Fatal(err)
		}
		n := i + 1
		want := fmt.Sprintf("%d-%d=%d %d-%d=%d", 101*n, 31*n, 70*n, 100*n, 30*n, 70*n)
		if got := b.total("earned", worker, 2025) + " " + b.total("paid", worker, 2025); got != want {
			t.Fatalf("after %d transfers: %s, want %s", 2*n, got, want)
		}
	}
	if _, err := older.Total(t.Context(), b.totalOf("earned", worker, 2025)); err == nil || !strings.Contains(err.Error(), "in this build") {
		t.Errorf("the older build reads a total that it does not declare: %v", err)
	}
	b.totalsSound()
}

func (b *ledgerBooks) notFilled(total string, worker uuid.UUID) {
	b.t.Helper()
	ctx := b.t.Context()
	_, one := b.Total(ctx, b.totalOf(total, worker, 2025))
	past := b.totalOf(total, worker, 2025)
	past.RecordedBy = new(int64(0))
	_, then := b.Total(ctx, past)
	_, many := b.Totals(ctx, loom.TotalsQuery{Namespace: "eu", Ledger: "Wages", Total: total, Year: 2025, Limit: 5})
	_, none := b.Totals(ctx, loom.TotalsQuery{Namespace: "eu", Ledger: "Wages", Total: total, Year: 1999, Limit: 5})
	_, changes := b.TotalChanges(ctx, loom.TotalChangesQuery{Namespace: "eu", Ledger: "Wages", Total: total, Year: 2025, Limit: 5})
	for what, err := range map[string]error{"Total": one, "Total as recorded by": then, "Totals": many, "Totals of a year without any": none, "TotalChanges": changes} {
		var not *loom.TotalNotFilledError
		if !errors.As(err, &not) || not.Ledger != "Wages" || not.Total != total || !strings.Contains(err.Error(), "loom ledger rebuild") {
			b.t.Errorf("%s: got %v, want that total %s is not filled", what, err, total)
		}
	}
}

var errStop = errors.New("stop here")

// testTotalsLater declares the totals once there is history.
func testTotalsLater(t *testing.T, store e2e.ResourceStore) {
	older := wagesBuild(t, store, noTotals)
	b := openBooksWith(t, store, older)
	day := func(year int, month time.Month) time.Time { return time.Date(year, month, 20, 0, 0, 0, 0, time.UTC) }
	workers := make([]uuid.UUID, 5)
	var open []uuid.UUID // settled, with something left
	for i := range workers {
		workers[i] = uuid.New()
		first, second, waits, fails := salary(workers[i], 100), bonus(workers[i], 10), salary(workers[i], 1), salary(workers[i], 5)
		first.At, second.At, waits.At, fails.At = day(2025, 11), day(2024, 3), day(2025, 12), day(2025, 12)
		if i == 4 {
			waits.Namespace = "us" // the last account of the last namespace
		}
		b.must(first, second, waits, fails)
		b.must(arrived(first.TransferID, day(2025, 12)), cameBack(first.TransferID, 25, day(2026, 2)), bounced(fails.TransferID, day(2026, 1)))
		open = append(open, first.TransferID)
	}

	b.Client = ledgerClient(t, store, 0, nil)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err == nil || !strings.Contains(err.Error(), "no such total") {
		t.Errorf("a rebuild before Migrate: %v", err)
	}
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.notFilled("earned", workers[0])
	b.notFilled("paid", workers[0])
	// what is posted now is counted, and what takes off from a transfer that is not is left to the rebuild
	goOn := func(i int) {
		t.Helper()
		cmd := bonus(workers[i], 1000)
		cmd.At = day(2025, 12)
		b.must(cmd, cameBack(open[i], 1, day(2026, 5)), cameBack(cmd.TransferID, 1, day(2026, 5)))
	}
	goOn(0)
	goOn(4)
	fresh := bonus(uuid.New(), 3) // an account that had nothing before
	b.must(fresh)

	// one account at a time: it stops after each, and transfers go on in between
	stop := loom.LedgerRebuildOptions{Total: "earned", Progress: func(r loom.LedgerRebuild) error {
		if r.Ledger != "Wages" || r.Total != "earned" {
			t.Errorf("the rebuild of one total reports %+v", r)
		}
		return errStop
	}}
	stopped := 0
	for ; ; stopped++ {
		if stopped > 20 {
			t.Fatal("the rebuild does not get to an end")
		}
		got, err := b.RebuildLedgers(t.Context(), stop)
		if !errors.Is(err, errStop) || len(got) != 1 {
			t.Fatalf("got %+v, %v", got, err)
		}
		if got[0].Done {
			break
		}
		if got[0].Accounts != 1 {
			t.Errorf("a call that was stopped after an account wrote %d", got[0].Accounts)
		}
		b.notFilled("earned", workers[0])
		goOn(stopped % 5)
	}
	if stopped != 7 { // five workers and the fresh one, and one of them in us too
		t.Errorf("it stopped after %d accounts, want 7", stopped)
	}
	b.notFilled("paid", workers[0])
	if _, err := b.Total(t.Context(), b.totalOf("earned", workers[0], 2025)); err != nil {
		t.Error(err)
	}

	// the rest at once, and again, which finds nothing to do
	for _, accounts := range []int{7, 0} {
		got, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{})
		want := []loom.LedgerRebuild{{Ledger: "Wages", Total: "earned", Done: true}, {Ledger: "Wages", Total: "paid", Accounts: accounts, Done: true}}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %+v, %v, want %+v", got, err, want)
		}
	}
	b.totalsSound()
	goOn(2)
	b.must(cameBack(open[1], 70, day(2026, 7)))
	b.totalsSound()
	// all of it once more, which changes nothing
	before := b.lines(`SELECT * FROM loom_ledger_total_steps ORDER BY total, namespace, global_seq`)
	if got, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{All: true}); err != nil || got[0].Accounts != 7 || got[1].Accounts != 7 {
		t.Fatalf("got %+v, %v", got, err)
	}
	if after := b.lines(`SELECT * FROM loom_ledger_total_steps ORDER BY total, namespace, global_seq`); !slices.Equal(before, after) {
		t.Errorf("a rebuild of what was right changed it from\n%s\nto\n%s", strings.Join(before, "\n"), strings.Join(after, "\n"))
	}
	b.totalsSound()

	// a position before the total was declared has what was known then
	query := b.totalOf("paid", workers[1], 2025)
	query.RecordedBy = new(int64(0))
	for _, step := range b.lines(fmt.Sprintf(`SELECT global_seq FROM loom_events WHERE CAST(aggregate_id AS text)='%s' AND version=2`, open[1])) {
		fmt.Sscan(step, query.RecordedBy)
	}
	if got, err := b.Total(t.Context(), query); err != nil || totalLine(got) != "100-0=100" {
		t.Errorf("before the first return it was %v, %v", got, err)
	}
}

// testTotalsAside: a total whose rows something else has changed refuses no step. It is not read
// any more, until a rebuild has written it again.
func testTotalsAside(t *testing.T, b *ledgerBooks) {
	at := time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
	for what, damage := range map[string]string{
		"the counted step is gone":   `DELETE FROM loom_ledger_total_steps WHERE total='earned'`,
		"the row is gone":            `DELETE FROM loom_ledger_totals WHERE total='earned'`,
		"the row has less":           `UPDATE loom_ledger_totals SET counted=1 WHERE total='earned'`,
		"a zone that no build knows": `UPDATE loom_ledger_total_rules SET zone='Mars/Base' WHERE total='earned'`,
	} {
		worker := uuid.New()
		cmd := bonus(worker, 100)
		cmd.At = at
		b.must(cmd)
		b.exec(damage)
		b.must(cameBack(cmd.TransferID, 60, at), bonus(worker, 1))
		if what == "a zone that no build knows" {
			if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err == nil || !strings.Contains(err.Error(), "no time zone") {
				t.Errorf("a rebuild with it: got %v", err)
			}
			b.exec(`UPDATE loom_ledger_total_rules SET zone='America/New_York' WHERE total='earned'`)
		}
		b.notFilled("earned", worker)
		if got := b.total("paid", worker, 2025); got != "100-60=40" {
			t.Errorf("%s: the other total has %s", what, got)
		}
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if got := b.total("earned", worker, 2025); got != "100-60=40" {
			t.Errorf("%s: rebuilt, it has %s", what, got)
		}
		b.totalsSound()
	}
}

func testTotalsReset(t *testing.T, b *ledgerBooks) {
	worker := uuid.New()
	b.must(salary(worker, 5))
	if _, err := b.Reset(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.totalsSound()
	cmd := bonus(worker, 7)
	cmd.At = time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
	b.must(cmd)
	if got := b.total("earned", worker, 2025); got != "7-0=7" {
		t.Errorf("after a reset the total has %s", got)
	}
	b.totalsSound()
}

// TestLedgerTotalsTogether: many callers at once, on two clients, and no amount is lost or
// counted twice.
func TestLedgerTotalsTogether(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		at := time.Date(2025, 12, 1, 0, 0, 0, 0, time.UTC)
		// together sends each command on its own, half of them by a build without the totals
		together := func(t *testing.T, b *ledgerBooks, cmds ...loom.Command) (errs []error) {
			t.Helper()
			clients := []*loom.Client{b.Client, wagesBuild(t, b.store, noTotals)}
			errs = make([]error, len(cmds))
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i, cmd := range cmds {
				wg.Go(func() {
					<-start
					errs[i] = clients[i%2].Dispatch(t.Context(), cmd)
				})
			}
			close(start)
			wg.Wait()
			return errs
		}
		t.Run("a year without a row", func(t *testing.T) {
			t.Parallel()
			b := openBooks(t, store.Own(t))
			worker := uuid.New()
			var cmds []loom.Command
			for i := range int64(40) {
				if i%4 < 2 {
					cmd := salary(worker, i+1)
					cmd.At = at
					cmds = append(cmds, cmd)
				} else {
					cmd := bonus(worker, i+1)
					cmd.At = at
					cmds = append(cmds, cmd)
				}
			}
			if err := errors.Join(together(t, b, cmds...)...); err != nil {
				t.Fatal(err)
			}
			if got := b.total("earned", worker, 2025) + " " + b.total("paid", worker, 2025); got != "820-0=820 430-0=430" {
				t.Errorf("40 callers made a total of %s", got)
			}
			b.totalsSound()
		})
		t.Run("more comes back than there is", func(t *testing.T) {
			t.Parallel()
			b := openBooks(t, store.Own(t))
			worker := uuid.New()
			cmd := bonus(worker, 50)
			cmd.At = at
			b.must(cmd)
			var cmds []loom.Command
			for range 20 {
				cmds = append(cmds, cameBack(cmd.TransferID, 7, at.AddDate(0, 2, 0)))
			}
			fit := 0
			for _, err := range together(t, b, cmds...) {
				var state *loom.TransferStateError
				if err == nil {
					fit++
				} else if !errors.As(err, &state) {
					t.Error(err)
				}
			}
			if got := b.total("earned", worker, 2025); fit != 7 || got != "50-49=1" {
				t.Errorf("%d returns of 7 fit into 50, and the total has %s", fit, got)
			}
			b.totalsSound()
		})
		t.Run("one step by all", func(t *testing.T) {
			t.Parallel()
			b := openBooks(t, store.Own(t))
			worker := uuid.New()
			post := salary(worker, 50)
			post.At = at
			back := cameBack(post.TransferID, 20, at)
			for _, cmd := range []loom.Command{post, arrived(post.TransferID, at), back} {
				same := slices.Repeat([]loom.Command{cmd}, 16)
				if err := errors.Join(together(t, b, same...)...); err != nil {
					t.Fatal(err)
				}
			}
			if got := b.total("earned", worker, 2025) + " " + b.total("paid", worker, 2025); got != "50-20=30 50-20=30" {
				t.Errorf("the total has %s", got)
			}
			b.totalsSound()
		})
		t.Run("a rebuild while transfers go on", func(t *testing.T) {
			t.Parallel()
			testTotalsRebuildTogether(t, store.Own(t), at)
		})
	})
}

// testTotalsRebuildTogether fills the totals by two calls beside each other, one of which is
// stopped after each account and starts again. Two builds, with and without the total, post,
// settle and take back all the while: each account that is written lets them go on by a few.
func testTotalsRebuildTogether(t *testing.T, store e2e.ResourceStore, at time.Time) {
	older := wagesBuild(t, store, noTotals)
	b := openBooksWith(t, store, older)
	workers := make([]uuid.UUID, 6)
	was := make([]uuid.UUID, 2*len(workers)) // transfers from before the totals
	var history []loom.Command
	for i := range was {
		workers[i%6] = cmp.Or(workers[i%6], uuid.New())
		cmd := salary(workers[i%6], 100)
		cmd.At, was[i] = at, cmd.TransferID
		history = append(history, cmd)
	}
	b.must(history...)
	b.Client = ledgerClient(t, store, 0, nil)
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	turns := make(chan struct{}, 1000)
	var posters, rebuilds sync.WaitGroup
	clients := []*loom.Client{b.Client, older}
	callers := 4
	if b.lite != nil {
		callers = 2 // SQLite has one writer at a time, and those that wait give up after 5 seconds
	}
	for p := range callers {
		posters.Go(func() {
			for i := range 6 {
				select {
				case <-turns:
				case <-ctx.Done():
					t.Error("the rebuild let no transfer go on")
					return
				}
				// a transfer from before, of an account that is written already or not yet
				old, fresh := was[p*3+i/2], salary(workers[(p+5*i)%6], 10)
				fresh.At = at
				cmds := []loom.Command{fresh, arrived(fresh.TransferID, at), cameBack(fresh.TransferID, 4, at.AddDate(0, 3, 0))}
				if i%2 == 0 {
					cmds = append(cmds, arrived(old, at.AddDate(0, 2, 0)))
				} else {
					cmds = append(cmds, cameBack(old, 30, at.AddDate(0, 3, 0)))
				}
				for j, cmd := range cmds {
					if err := clients[(p+i+j)%2].Dispatch(ctx, cmd); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
	}
	goOn := func(loom.LedgerRebuild) error {
		for range 2 {
			turns <- struct{}{}
		}
		return nil
	}
	rebuilds.Go(func() {
		if _, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{Progress: goOn}); err != nil {
			t.Error(err)
		}
	})
	rebuilds.Go(func() {
		for range 100 {
			_, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
				goOn(r)
				if r.Accounts > 0 {
					return errStop
				}
				return nil
			}})
			if err == nil {
				return
			}
			if !errors.Is(err, errStop) {
				t.Error(err)
				return
			}
		}
		t.Error("the rebuild that is stopped after each account does not get to an end")
	})
	rebuilds.Wait()
	for range 24 {
		turns <- struct{}{} // for those that did not get one
	}
	posters.Wait()
	b.totalsSound()
	if got := b.lines(`SELECT total FROM loom_ledger_total_rules WHERE filled ORDER BY total`); !slices.Equal(got, []string{"earned", "paid"}) {
		t.Errorf("filled are %v", got)
	}
}
