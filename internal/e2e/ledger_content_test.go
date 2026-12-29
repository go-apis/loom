package e2e_test

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// contentCases are what a caller may put in each kind of field. same asks for the
// same in another way, and is nil where there is none. other asks for something
// else, in the one field.
func contentCases() map[string]struct {
	field            string
	set, same, other func(*booksgen.PostReceive)
} {
	type cmd = *booksgen.PostReceive
	// a zone from before the hour was made round: JSON has no seconds in one
	round, odd := time.FixedZone("", 3600), time.FixedZone("", 19*60+32)
	due := time.Date(2026, 3, 2, 9, 30, 0, 123456789, time.UTC)
	const past = 9007199254740993 // more digits than a float has
	return map[string]struct {
		field            string
		set, same, other func(*booksgen.PostReceive)
	}{
		"a whole number":             {"line", func(c cmd) { c.Line = math.MaxInt64 }, nil, func(c cmd) { c.Line = math.MaxInt64 - 1 }},
		"the lowest whole number":    {"line", func(c cmd) { c.Line = math.MinInt64 }, nil, func(c cmd) { c.Line = math.MinInt64 + 1 }},
		"a whole number, optional":   {"pieces", func(c cmd) { c.Pieces = new(int64(past)) }, nil, func(c cmd) { c.Pieces = new(int64(past - 1)) }},
		"a number that is not given": {"pieces", nil, nil, func(c cmd) { c.Pieces = new(int64(0)) }},
		"a zero":                     {"pieces", func(c cmd) { c.Pieces = new(int64(0)) }, nil, func(c cmd) { c.Pieces = nil }},
		"a list of whole numbers":    {"seals", func(c cmd) { c.Seals = []int64{past, math.MinInt64} }, nil, func(c cmd) { c.Seals = []int64{past - 1, math.MinInt64} }},
		"a bool":                     {"checked", func(c cmd) { c.Checked = true }, nil, func(c cmd) { c.Checked = false }},
		"an id":                      {"order_id", func(c cmd) { c.OrderID = uuid.Max }, nil, func(c cmd) { c.OrderID = uuid.Nil }},
		"text":                       {"note", func(c cmd) { c.Note = "<é>&\"\\\u2028\ufffd\n" }, nil, func(c cmd) { c.Note = "<é>&\"\\\u2028\ufffd" }},
		"text that reads as a date":  {"note", func(c cmd) { c.Note = "2026-03-02T10:30:00+01:00" }, nil, func(c cmd) { c.Note = "2026-03-02T09:30:00Z" }},
		"text that is not given":     {"memo", nil, nil, func(c cmd) { c.Memo = new("") }},
		"empty text":                 {"memo", func(c cmd) { c.Memo = new("") }, nil, func(c cmd) { c.Memo = nil }},
		"one of an enum":             {"method", func(c cmd) { c.Method = booksgen.PayMethodAch }, nil, func(c cmd) { c.Method = "" }},
		"a list of an enum": {"ways", func(c cmd) { c.Ways = []booksgen.PayMethod{booksgen.PayMethodAch} }, nil,
			func(c cmd) { c.Ways = []booksgen.PayMethod{booksgen.PayMethodWire} }},
		"a list of an enum with a null": {"tried", func(c cmd) { c.Tried = []*booksgen.PayMethod{nil, new(booksgen.PayMethodAch)} }, nil,
			func(c cmd) { c.Tried = []*booksgen.PayMethod{new(booksgen.PayMethodAch), nil} }},
		"a list of a null":         {"tried", func(c cmd) { c.Tried = []*booksgen.PayMethod{nil} }, nil, func(c cmd) { c.Tried = []*booksgen.PayMethod{} }},
		"a date":                   {"due", func(c cmd) { c.Due = due.In(round) }, func(c cmd) { c.Due = due }, func(c cmd) { c.Due = due.Add(1) }},
		"a date in an odd zone":    {"due", func(c cmd) { c.Due = due.In(odd) }, func(c cmd) { c.Due = due }, func(c cmd) { c.Due = due.Add(32 * time.Second) }},
		"no date, in an odd zone":  {"due", func(c cmd) { c.Due = c.Due.In(odd) }, func(c cmd) { c.Due = time.Time{} }, func(c cmd) { c.Due = c.Due.Add(1) }},
		"a date, optional":         {"until", func(c cmd) { c.Until = new(due.In(odd)) }, func(c cmd) { c.Until = &due }, func(c cmd) { c.Until = new(due.Add(1)) }},
		"the first date there is":  {"until", func(c cmd) { c.Until = new(time.Time{}.In(odd)) }, func(c cmd) { c.Until = new(time.Time{}) }, func(c cmd) { c.Until = nil }},
		"when, in a zone":          {"at", func(c cmd) { c.At = due.In(round) }, func(c cmd) { c.At = due }, func(c cmd) { c.At = due.Add(time.Microsecond) }},
		"when, in an odd zone":     {"at", func(c cmd) { c.At = due.In(odd) }, func(c cmd) { c.At = due }, func(c cmd) { c.At = due.Add(32 * time.Second) }},
		"when, as early as can be": {"at", func(c cmd) { c.At = time.Time{}.Add(1) }, func(c cmd) { c.At = time.Time{}.Add(999) }, func(c cmd) { c.At = time.Time{} }},
		"when, not given":          {"at", nil, nil, func(c cmd) { c.At = time.Time{}.Add(1) }},
		"a list":                   {"tags", func(c cmd) { c.Tags = []string{"a", "b"} }, nil, func(c cmd) { c.Tags = []string{"b", "a"} }},
		"no list":                  {"tags", nil, nil, func(c cmd) { c.Tags = []string{} }},
		"an empty list":            {"tags", func(c cmd) { c.Tags = []string{} }, nil, func(c cmd) { c.Tags = nil }},
		"empty text in a list":     {"tags", func(c cmd) { c.Tags = []string{""} }, nil, func(c cmd) { c.Tags = []string{} }},
		"a list of dates":          {"days", func(c cmd) { c.Days = []time.Time{due.In(odd), due.In(round)} }, func(c cmd) { c.Days = []time.Time{due, due} }, func(c cmd) { c.Days = []time.Time{due} }},
	}
}

// testPostContent: what a repeat is compared by is what the caller asked, for each
// kind of field, whether a transfer or its repeat comes at once or waits in the
// store first: as a timer, a plan or an item of a batch.
func testPostContent(way string) func(t *testing.T, b *ledgerBooks) {
	return func(t *testing.T, b *ledgerBooks) {
		type ask struct {
			what, field        string
			stored             bool // the first one waits in the store
			first, same, other *booksgen.PostReceive
		}
		var asks []ask
		for what, tc := range contentCases() {
			for _, stored := range []bool{false, true} {
				first := booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 5}
				if tc.set != nil {
					tc.set(&first)
				}
				same, other := first, first
				if tc.same != nil {
					tc.same(&same)
				}
				tc.other(&other)
				if stored {
					what += ", first as a " + way
				}
				asks = append(asks, ask{what: what, field: tc.field, stored: stored, first: &first, same: &same, other: &other})
			}
		}
		if way != "plan" { // which needs no runner
			if err := b.Start(t.Context(), 50*time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}

		var atOnce, stored, again, same []loom.Command
		for _, a := range asks {
			same = append(same, a.same)
			if a.stored {
				stored = append(stored, a.first)
			} else {
				atOnce, again = append(atOnce, a.first), append(again, a.same)
			}
		}
		b.must(atOnce...)
		for _, why := range b.runStored(way, stored) {
			t.Errorf("a transfer as a %s: %s", way, why)
		}
		after := b.everything()
		if got := strings.Count(after, "StockPending"); got != len(asks) {
			t.Errorf("%d transfers are posted, want %d", got, len(asks))
		}
		for _, why := range b.runStored(way, again) {
			t.Errorf("the same as a %s: %s", way, why)
		}
		oneDiffers := b.Dispatch(t.Context(), same...) != nil
		for _, a := range asks {
			if oneDiffers {
				if err := b.Dispatch(t.Context(), a.same); err != nil {
					t.Errorf("%s, then the same at once: %v", a.what, err)
				}
			}
			var mismatch *loom.TransferMismatchError
			if err := b.Dispatch(t.Context(), a.other); !errors.As(err, &mismatch) || !slices.Equal(mismatch.Fields, []string{a.field}) {
				t.Errorf("%s, then another at once: got %v", a.what, err)
			}
		}
		if way == "batch" { // the others end in the same code, and a timer tries again first
			var others []loom.Command
			for _, a := range asks {
				if !a.stored {
					others = append(others, a.other)
				}
			}
			if failed := b.runStored(way, others); len(failed) != len(others) {
				t.Errorf("%d of %d others were refused: %v", len(failed), len(others), failed)
			}
		}
		if got := b.everything(); got != after {
			t.Errorf("the repeats wrote something: before\n%s\nafter\n%s", after, got)
		}
		b.sound()
	}
}

// runStored stores the commands, waits until they ran, and says why any failed.
func (b *ledgerBooks) runStored(way string, cmds []loom.Command) (failed []string) {
	b.t.Helper()
	ctx := b.t.Context()
	switch way {
	case "timer":
		for _, cmd := range cmds {
			if err := b.Schedule(ctx, loom.After(cmd, 0)); err != nil {
				b.t.Fatal(err)
			}
		}
		waitFor(b.t, ctx, "the timers to fire", func() bool {
			return b.lines(`SELECT COUNT(*) FROM loom_timers WHERE command_type='PostReceive'`)[0] == "0"
		})
		letters, err := b.DeadLetters(ctx, 0)
		if err != nil {
			b.t.Fatal(err)
		}
		for _, l := range letters {
			failed = append(failed, l.Error)
		}
	case "plan":
		for _, cmd := range cmds {
			plan, err := b.Plan(ctx, cmd, 0)
			if err == nil {
				err = b.RunPlan(ctx, "eu", plan.ID)
			}
			if err != nil {
				failed = append(failed, err.Error())
			}
		}
	case "batch":
		id, err := b.EnqueueBatch(ctx, "eu", cmds)
		if err != nil {
			b.t.Fatal(err)
		}
		waitFor(b.t, ctx, "the batch to complete", func() bool {
			batch, err := b.GetBatch(ctx, id)
			return err == nil && batch != nil && batch.Status == "completed"
		})
		failures, err := b.BatchFailures(ctx, id)
		if err != nil {
			b.t.Fatal(err)
		}
		for _, f := range failures {
			failed = append(failed, f.Error)
		}
	}
	return failed
}

// unwritable checks that a command which cannot be written down is refused for that
// reason and leaves nothing, whether its id is new or first has it, also if it asks for
// another amount as well: it has no content that could be compared.
func (b *ledgerBooks) unwritable(want string, first *booksgen.PostReceive, change func(*booksgen.PostReceive)) {
	b.t.Helper()
	taken := *first
	change(&taken)
	more, fresh := taken, taken
	more.Amount++
	fresh.TransferID = uuid.New()
	before := b.everything()
	for id, cmd := range map[string]*booksgen.PostReceive{"a new id": &fresh, "an id that is taken": &taken, "a taken id and another amount": &more} {
		_, planned := b.Plan(b.t.Context(), cmd, 0)
		_, batched := b.EnqueueBatch(b.t.Context(), "eu", []loom.Command{cmd})
		for way, err := range map[string]error{
			"at once": b.Dispatch(b.t.Context(), cmd), "timer": b.Schedule(b.t.Context(), loom.After(cmd, time.Hour)), "plan": planned, "batch": batched,
		} {
			var mismatch *loom.TransferMismatchError
			if err == nil || !strings.Contains(err.Error(), want) || errors.As(err, &mismatch) {
				b.t.Errorf("%s, %s: got %v, want an error with %q", id, way, err, want)
			}
		}
	}
	if after := b.everything(); after != before {
		b.t.Errorf("%s: something was left behind: before\n%s\nafter\n%s", want, before, after)
	}
}

// testPostText: JSON writes each byte that is no UTF-8 as one and the same sign,
// so such text is refused, and not taken for other text.
func testPostText(t *testing.T, b *ledgerBooks) {
	const bad = "a\xff"
	first := &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 5}
	first.Note, first.Memo, first.Tags = "a\ufffd", new("a\ufffd"), []string{"a\ufffd", "a"} // what JSON would make of it
	b.must(first)
	for field, change := range map[string]func(*booksgen.PostReceive){
		"note": func(c *booksgen.PostReceive) { c.Note = bad },
		"memo": func(c *booksgen.PostReceive) { c.Memo = new(bad) },
		"tags": func(c *booksgen.PostReceive) { c.Tags = []string{bad, "a"} },
	} {
		b.unwritable(field+" has text that is not UTF-8", first, change)
	}
	b.sound()
}

// testPostFarDates: JSON has no date outside the years 0 to 9999 in UTC, so a command
// with one is refused, and not taken for another transfer.
func testPostFarDates(t *testing.T, b *ledgerBooks) {
	first := &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 5}
	first.Due = time.Date(9999, 12, 31, 23, 30, 0, 0, time.UTC)
	b.must(first)
	for _, far := range []time.Time{
		time.Date(9999, 12, 31, 23, 30, 0, 0, time.FixedZone("", -3600)),
		time.Date(0, 1, 1, 0, 30, 0, 0, time.FixedZone("", 3600)),
	} {
		for field, change := range map[string]func(*booksgen.PostReceive){
			"at":    func(c *booksgen.PostReceive) { c.At = far },
			"due":   func(c *booksgen.PostReceive) { c.Due = far },
			"until": func(c *booksgen.PostReceive) { c.Until = &far },
			"days":  func(c *booksgen.PostReceive) { c.Days = []time.Time{first.Due, far} },
		} {
			b.unwritable(field+" has a date that JSON cannot carry", first, change)
		}
	}
	b.sound()
}

// testPostRawText: a batch that comes over HTTP is JSON that a caller wrote. Go reads
// a wrong byte in it, and half of a pair of \u signs, as the sign U+FFFD and says
// nothing, so what cannot be written down is refused before it is read.
func testPostRawText(t *testing.T, b *ledgerBooks) {
	if err := b.Start(t.Context(), 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(b.HTTPHandler())
	t.Cleanup(srv.Close)
	first := &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 5}
	first.Note, first.Memo, first.Tags = "a\ufffd", new("a\ufffd"), []string{"a\ufffd"} // what Go would make of it
	b.must(first)
	enqueue := func(id uuid.UUID, amount int, fields string) (status int, answer string) {
		t.Helper()
		body := fmt.Sprintf(`{"namespace":"eu","commands":[{"command":"PostReceive","body":{"namespace":"eu","transfer_id":"%s","shelf":"%s","amount":"%d",%s}}]}`,
			id, uuid.UUID(first.Shelf), amount, fields)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/batches", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(raw)
	}

	before := b.everything()
	refused := func(what, want, fields string) {
		t.Helper()
		for id, ask := range map[string]struct {
			id     uuid.UUID
			amount int
		}{"a new id": {uuid.New(), 5}, "an id that is taken": {first.TransferID, 5}, "a taken id and another amount": {first.TransferID, 6}} {
			if status, answer := enqueue(ask.id, ask.amount, fields); status < 400 || status >= 500 || !strings.Contains(answer, want) {
				t.Errorf("%s, %s: got %d %s, want a refusal with %q", what, id, status, answer, want)
			}
		}
	}
	for what, bad := range map[string]string{
		"a wrong byte": "a\xff", "a sign that is cut off": "a\xe2\x82", "a first half alone": `a\ud83d`, "a second half alone": `a\ude00`,
		"a first half before text": `a\ud83dx`, "a first half before another sign": `a\ud83d\u0041`, "two first halves": `a\ud83d\uD83D`,
	} {
		refused(what, "note has text that is not UTF-8", `"memo":"a","note":"`+bad+`"`)
		refused(what, "memo has text that is not UTF-8", `"memo":"`+bad+`"`)
		refused(what, "tags has text that is not UTF-8", `"tags":["`+bad+`","a"]`)
	}
	for _, field := range []string{"at", "due", "until"} {
		refused("a far date", field+" has a date that JSON cannot carry", `"`+field+`":"9999-12-31T23:30:00-01:00"`)
	}
	if got := b.lines(`SELECT COUNT(*) FROM loom_batches`); got[0] != "0" {
		t.Errorf("%s batches are stored", got[0])
	}
	if after := b.everything(); after != before {
		t.Errorf("something was left behind: before\n%s\nafter\n%s", before, after)
	}

	// what can be written down is taken as it is, however JSON spells it
	for spelled, note := range map[string]string{
		`\uD83D\uDE00`: "😀", `\ufffd`: "\ufffd", "\ufffd😀": "\ufffd😀", `\\ud83d`: `\ud83d`, `\\\ud83d\ude00`: `\😀`, `\"\u00e9`: `"é`,
	} {
		again := *first
		again.TransferID, again.Note, again.Memo, again.Tags = uuid.New(), note, nil, nil
		status, answer := enqueue(again.TransferID, 5, `"note":"`+spelled+`"`)
		if status != http.StatusAccepted {
			t.Errorf("%s: got %d %s", spelled, status, answer)
			continue
		}
		waitFor(t, t.Context(), "the transfer with "+spelled, func() bool {
			return b.lines(fmt.Sprintf(`SELECT COUNT(*) FROM loom_events WHERE CAST(aggregate_id AS text)='%s'`, again.TransferID))[0] == "1"
		})
		b.must(&again)
	}
	b.sound()
}
