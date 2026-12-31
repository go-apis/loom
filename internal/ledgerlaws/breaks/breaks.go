// Command breaks shows that TestLedgerLaws watches each law: it breaks the ledger's code on purpose, one place at a time, and runs the test on
// that. The files of the repository stay as they are, since the compiler gets the broken ones as an overlay.
//
//	go run ./internal/ledgerlaws/breaks [-law N] [-store postgres] [-runs 3]
//
// It fails if a normal run of the test did not find a break. docs/measurements/ledger.md has what it says.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Break is one place of the code that is made wrong.
type Break struct {
	Law  int
	What string
	File string
	// Old is there once, and New takes its place.
	Old, New string
	// Stores are those that it breaks, empty for postgres and sqlite.
	Stores []string
}

var (
	all    = []string{"postgres", "sqlite", "memory"}
	memory = []string{"memory"}
)

func (b Break) breaks(store string) bool {
	return len(b.Stores) == 0 && store != "memory" || slices.Contains(b.Stores, store)
}

// Breaks has some for each law.
var Breaks = []Break{
	{Law: 1, What: "a failure is not taken from the receiver's balance", File: "ledger_step.go", Stores: all,
		Old: `receiver = ledgerCounters{Balance: -amount, PendingIn: -amount, MovedIn: -amount}`,
		New: `receiver = ledgerCounters{PendingIn: -amount, MovedIn: -amount}`},
	{Law: 2, What: "the same return moves money again", File: "ledger_step.go", Stores: all,
		Old: `step.evt.Version > 1 && step.ReturnID == s.ReturnID`,
		New: `step.evt.Version > 1 && s.to != TransferReturned`},
	{Law: 2, What: "the same id with other content is answered as the same transfer", File: "ledger_post.go",
		Old: "	if len(differs) > 0 {\n		return &TransferMismatchError{Ledger: p.ledger.Name, TransferID: p.id, Fields: differs}\n	}\n",
		New: "	_ = differs\n"},
	{Law: 3, What: "a transfer that failed can still settle", File: "ledger_step.go", Stores: all,
		Old: `	case was.state != from:`,
		New: `	case was.state != from && !(was.state == TransferFailed && s.to == TransferSettled):`},
	{Law: 3, What: "one more comes back than was paid", File: "ledger_step.go", Stores: all,
		Old: `case s.Amount > was.left():`,
		New: `case s.Amount > was.left()+1:`},
	{Law: 4, What: "a transfer may leave one less than the minimum", File: "ledger_store.go", Stores: all,
		Old: `low = max(low, *ch.minimum-by)`,
		New: `low = max(low, *ch.minimum-by-1)`},
	{Law: 5, What: "a return is refused if the receiver has spent the money", File: "ledger_step.go", Stores: all,
		Old: `ID: first.ToID}, by: receiver},`,
		New: `ID: first.ToID}, by: receiver, minimum: new(int64)},`},
	{Law: 6, What: "the totals are written in a transaction of their own", File: "ledger_total.go", Stores: []string{"postgres"},
		Old: "	year := z.Year(e.countsFrom)\n	key := append(",
		New: "	own, err := c.db.Begin(ctx)\n	if err != nil {\n		return false, err\n	}\n	defer func() { err = errors.Join(err, own.Commit(ctx)) }()\n	tx = own\n	year := z.Year(e.countsFrom)\n	key := append("},
	{Law: 6, What: "what a dispatch did before it was refused is committed", File: "dispatch.go",
		Old: "		published, batched, err = c.runUnit(ctx, tx, cmds, meta, nil)\n		if err != nil {\n",
		New: "		published, batched, err = c.runUnit(ctx, tx, cmds, meta, nil)\n		if err != nil {\n			_ = tx.Commit(ctx)\n"},
	{Law: 7, What: "a later step changes the date of the entries before it", File: "ledger_store.go",
		Old: "	return refused.orNil()\n}\n\n// room is",
		New: "	if e.reported {\n		if _, err := tx.Exec(ctx, `UPDATE loom_ledger_entries SET counts_from=$1 WHERE transfer_id=$2`, e.countsFrom, e.evt.AggregateID); err != nil {\n			return err\n		}\n	}\n	return refused.orNil()\n}\n\n// room is"},
	{Law: 8, What: "a total has the year in UTC and not in its time zone", File: "ledger_total.go",
		Old: "	year := z.Year(e.countsFrom)\n	key := append(",
		New: "	_, year := z, e.countsFrom.UTC().Year()\n	key := append("},
	{Law: 8, What: "what came back is taken off the year in which it came back", File: "ledger_total.go",
		Old: "	key = append(key, year)\n	tag, err := tx.Exec(ctx, `UPDATE loom_ledger_totals SET taken_off",
		New: "	if z, err := zone.Load(r.zone); err == nil {\n		year = z.Year(e.countsFrom)\n		if _, err := tx.Exec(ctx, `INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`, append(key[:6:6], year, amount)...); err != nil {\n			return err\n		}\n	}\n	key = append(key, year)\n	tag, err := tx.Exec(ctx, `UPDATE loom_ledger_totals SET taken_off"},
	{Law: 9, What: "a second replacement is not refused", File: "ledger_post.go",
		Old: `		if !p.anyway {`,
		New: `		if false {`},
	{Law: 9, What: "a replacement that came back in part does not count", File: "ledger_step.go",
		Old: `HAVING SUM(moved_out)>0 ORDER BY MIN(global_seq) LIMIT 1`,
		New: `HAVING COUNT(*)<5 AND SUM(moved_out)>0 ORDER BY MIN(global_seq) LIMIT 1`},
	{Law: 10, What: "a command decides before it has the log lock", File: "ledger_step.go", Stores: []string{"postgres"},
		Old: `	if !Planning(ctx) { // see appendEvents`,
		New: `	if false {`},
	{Law: 10, What: "a transaction does not take the lock of the store as it begins", File: "sqlite.go", Stores: []string{"sqlite"},
		Old: `&_txlock=immediate`,
		New: ``},
	{Law: 2, What: "the same id with other content is answered as the same transfer", File: "ledger_memory.go", Stores: memory,
		Old: `		if err == nil && len(differs) > 0 {`,
		New: `		if false {`},
	{Law: 6, What: "what a dispatch did before it was refused is kept", File: "ledger_memory.go", Stores: memory,
		Old: `			m.steps, m.entries, m.timeouts = m.steps[:steps], m.entries[:entries], m.timeouts[:timeouts]`,
		New: `			_, _, _ = steps, entries, timeouts`},
	{Law: 8, What: "a total has the year in UTC and not in its time zone", File: "ledger_memory.go", Stores: memory,
		Old: `			year = z.Year(e.countsFrom)`,
		New: `			_, year = z, e.countsFrom.UTC().Year()`},
	{Law: 9, What: "a second replacement is not refused", File: "ledger_memory.go", Stores: memory,
		Old: `			err = m.refuseSecond(p)`,
		New: `			_ = m.refuseSecond(p)`},
	{Law: 11, What: "each append asks whether the service has a ledger", File: "db_append.go",
		Old: "	sealed := make([][]byte, len(evts))\n	for",
		New: "	if err := tx.QueryRow(ctx, `SELECT to_regclass('loom_ledgers') IS NOT NULL`).Scan(new(bool)); err != nil {\n		return err\n	}\n	sealed := make([][]byte, len(evts))\n	for"},
	{Law: 11, What: "a deletion asks for the ledgers, whatever it removed", File: "delete.go", Stores: []string{"postgres"},
		Old: `	if maybe {`,
		New: `	if maybe || ledgers {`},
}

// apply is the file with the break in it.
func (b Break) apply(root string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(root, b.File))
	if err != nil {
		return "", err
	}
	if n := strings.Count(string(raw), b.Old); n != 1 {
		return "", fmt.Errorf("law %d, %s: %s has %d places with\n%s", b.Law, b.What, b.File, n, b.Old)
	}
	return strings.Replace(string(raw), b.Old, b.New, 1), nil
}

var found = regexp.MustCompile(`law (\d+), [^\n]*(?s:.*?)after (\d+) others in (\S+)\.`)

func main() {
	law, store, runs := flag.Int("law", 0, "only the breaks of this law"), flag.String("store", "", "only on this store: postgres, sqlite or memory"), flag.Int("runs", 3, "how often the test runs on each break")
	show := flag.Bool("show", false, "print all that the test says, with the shortest cases")
	flag.Parse()
	missed, err := run(*law, *store, *runs, *show)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	if err != nil || missed > 0 {
		os.Exit(1)
	}
}

func run(law int, only string, runs int, show bool) (missed int, err error) {
	root, err := os.Getwd()
	if err != nil {
		return 0, err
	}
	dir, err := os.MkdirTemp("", "ledgerlaws")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(dir)
	fmt.Println("| Law | The break | Store | Runs that found it | Named as law | Cases before it, at most | Time to it, at most |\n|---|---|---|---|---|---|---|")
	for _, b := range Breaks {
		if law != 0 && law != b.Law {
			continue
		}
		if only != "" && !b.breaks(only) {
			continue
		}
		text, err := b.apply(root)
		if err != nil {
			return missed, err
		}
		file, overlay, binary := filepath.Join(dir, "broken.go"), filepath.Join(dir, "overlay.json"), filepath.Join(dir, "laws.test")
		list, err := json.Marshal(map[string]any{"Replace": map[string]string{filepath.Join(root, b.File): file}})
		if err != nil {
			return missed, err
		}
		if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
			return missed, err
		}
		if err := os.WriteFile(overlay, list, 0o600); err != nil {
			return missed, err
		}
		if out, err := exec.Command("go", "test", "-overlay", overlay, "-c", "-o", binary, ".").CombinedOutput(); err != nil {
			return missed, fmt.Errorf("law %d, %s: %w\n%s", b.Law, b.What, err, out)
		}
		for _, store := range all {
			if only != "" && only != store || !b.breaks(store) {
				continue
			}
			finds, most, longest := 0, 0, time.Duration(0)
			var laws []string
			for range runs {
				cmd := exec.Command(binary, "-test.run", "^TestLedgerLaws$/^"+store+"$/^random", "-test.timeout", "5m")
				if !show { // long enough to tell which law it is, where calls overlapped
					cmd.Env = append(os.Environ(), "LOOM_LAWS_SHRINK=3s")
				}
				out, _ := cmd.CombinedOutput() // it has to fail
				if show {
					fmt.Printf("%s\n", out)
				}
				// the parts run beside each other: the first of them ends the wait of whoever broke it
				first, others := time.Duration(-1), 0
				for _, m := range found.FindAllStringSubmatch(string(out), -1) {
					if !slices.Contains(laws, m[1]) {
						laws = append(laws, m[1])
					}
					if took, err := time.ParseDuration(m[3]); err == nil && (first < 0 || took < first) {
						first = took
						fmt.Sscan(m[2], &others)
					}
				}
				if first >= 0 {
					finds, most, longest = finds+1, max(most, others), max(longest, first)
				}
			}
			if finds < runs {
				missed++
			}
			fmt.Printf("| %d | %s | %s | %d of %d | %s | %d | %v |\n", b.Law, b.What, store, finds, runs, strings.Join(laws, ", "), most, longest)
		}
	}
	return missed, nil
}
