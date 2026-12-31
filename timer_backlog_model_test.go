package loom

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestTimerPollsReadNoBacklogAgain counts the rows that are read while timers
// fire and polls come: each due row once, and beyond that no more for a large
// backlog than for a small one.
//
// A page, and what is remembered of a lane, are a tenth of a service's. So 20 and 80 pages are due with as many timers as are quickly written.
func TestTimerPollsReadNoBacklogAgain(t *testing.T) {
	const polls, each, page = 12, 5, timerPage / 10
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := openTimerTest(t, timerConfig(store.Own(t)), faultschedule.NewClock(timerTestStart))
		c.timerSizes = timerSizes{page, timerLaneRows / 10, timerLanesFew}
		onClock := c.db.(*workflowTestStorage)
		for _, instances := range []int{1, 1 << 30} {
			for _, timers := range []int{20 * page, 80 * page} {
				t.Run(fmt.Sprintf("%s/%d", map[bool]string{true: "one instance", false: "many instances"}[instances == 1], timers), func(t *testing.T) {
					onClock.db = onClock.store
					execResource(t, c, `DELETE FROM loom_timers`)
					timerBacklogOf(t, c, timers, instances, timerTestStart.Add(-time.Hour))
					reads := &timerReads{Storage: onClock.store}
					onClock.db = reads
					r := timersOf(t, c, 4)
					for range polls {
						r.step()
						for range each {
							r.ends()
						}
					}
					_, rows := reads.counted()
					// In each backlog a look back, the end of the sweep, and what is
					// saved up for the next one.
					again := polls * (2 + timerPollPages) * (page + 1)
					most := len(r.backlogs) * (timers + timers/page + again)
					t.Logf("%d due: read %d rows for %d timers and %d polls, and %d are allowed", timers, rows, polls*each, polls, most)
					if rows > most {
						t.Errorf("read %d rows, want %d at most", rows, most)
					}
				})
			}
		}
	})
}

// timerModel is a table of timers in memory, which a runner and another
// process fire from, one step at a time in any order.
type timerModel struct {
	t    *testing.T
	rand *rand.Rand
	r    *timerRunner
	now  time.Time

	due       []timerRow            // in due order
	lanes     map[string][]timerRow // the same, by lane
	of        []timerRow            // see lane
	claimed   map[string]string     // the lanes that fire, and the key
	elsewhere []timerRow            // what the other process fires
	page      *timerRead            // the read under way, and whether the store has answered
	answered  bool
	fired     int
	pages     int
}

func (m *timerModel) before(a, b timerRow) int {
	if c := a.at.Compare(b.at); c != 0 {
		return c
	}
	return strings.Compare(a.key, b.key)
}

func (m *timerModel) add(row timerRow) {
	for _, in := range []*[]timerRow{&m.due, m.lane(row.lane)} {
		i, _ := slices.BinarySearchFunc(*in, row, m.before)
		*in = slices.Insert(*in, i, row)
	}
	m.lanes[row.lane] = m.of
}

// lane is a place for the rows of a lane while they change.
func (m *timerModel) lane(lane string) *[]timerRow {
	m.of = m.lanes[lane]
	return &m.of
}

func (m *timerModel) take(row timerRow) bool {
	due := false
	for _, in := range []*[]timerRow{&m.due, m.lane(row.lane)} {
		var i int
		if i, due = slices.BinarySearchFunc(*in, row, m.before); due {
			*in = slices.Delete(*in, i, i+1)
		}
	}
	m.lanes[row.lane] = m.of
	return due
}

// start is one that the runner starts. It is the first of its lane, and alone.
func (m *timerModel) start() bool {
	if len(m.r.firing) >= m.r.limit {
		return false
	}
	row, ok := m.r.next()
	if !ok {
		return false
	}
	m.r.begins(row)
	if !m.take(row) {
		m.r.finished(timerFired{row: row, lost: true})
		return true
	}
	if key := m.claimed[row.lane]; key != "" {
		m.t.Fatalf("%s starts beside %s", row.key, key)
	}
	if behind := m.lanes[row.lane]; len(behind) > 0 && m.before(behind[0], row) < 0 {
		m.t.Fatalf("%s starts before %s", row.key, behind[0].key)
	}
	m.claimed[row.lane] = row.key
	return true
}

func (m *timerModel) end(hung string, fail bool) bool {
	keys := slices.Sorted(maps.Keys(m.r.firing)) // so a seed says what happens
	m.rand.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	for _, key := range keys {
		row := m.r.firing[key]
		if row.lane == hung {
			continue
		}
		delete(m.claimed, row.lane)
		f := timerFired{row: row}
		if fail {
			f.err = fmt.Errorf("scripted")
			m.add(row)
		} else {
			m.fired++
		}
		m.r.finished(f)
		return true
	}
	return false
}

// another is a step of the other process. It takes the first row of some lane.
func (m *timerModel) another() {
	if n := len(m.elsewhere); n > 0 && m.rand.IntN(2) == 0 {
		row := m.elsewhere[n-1]
		m.elsewhere = m.elsewhere[:n-1]
		delete(m.claimed, row.lane)
		if m.rand.IntN(4) == 0 {
			m.add(row)
		} else {
			m.fired++
		}
		return
	}
	if len(m.due) == 0 || len(m.elsewhere) > 3 {
		return
	}
	lane := m.due[m.rand.IntN(len(m.due))].lane
	if m.claimed[lane] != "" {
		return
	}
	row := m.lanes[lane][0]
	m.take(row)
	m.claimed[lane] = row.key
	m.elsewhere = append(m.elsewhere, row)
}

// read is a step of a read: it is asked for, the store answers, it is taken in.
func (m *timerModel) read() bool {
	switch {
	case m.page == nil:
		m.page, m.answered = m.r.wants(), false
		return m.page != nil
	case !m.answered:
		p := m.page
		i, _ := slices.BinarySearchFunc(m.due, timerRow{at: p.from.at, key: p.from.key}, m.before)
		end := len(m.due)
		if p.before != nil {
			end, _ = slices.BinarySearchFunc(m.due, timerRow{at: p.before.at, key: p.before.key}, m.before)
		}
		p.rows = slices.Clone(m.due[i:max(i, min(end, i+timerPage+1))])
		if p.heads != nil {
			p.rows = slices.DeleteFunc(slices.Clone(m.due), func(row timerRow) bool { return !slices.Contains(p.heads, row.key) })
		}
		if len(p.rows) > timerPage {
			next := p.rows[timerPage].pos()
			p.next, p.rows = &next, p.rows[:timerPage]
		}
		p.claimed = slices.Clone(m.elsewhere)
		for _, key := range slices.Sorted(maps.Keys(m.r.firing)) {
			p.claimed = append(p.claimed, m.r.firing[key])
		}
		m.pages++
		m.answered = true
	default:
		p := m.page
		m.page = nil
		if err := m.r.took(p); err != nil {
			m.t.Fatal(err)
		}
	}
	return true
}

func newTimerModel(t *testing.T, seed uint64, postgres bool, limit int) *timerModel {
	c := &Client{reg: &Registry{Service: "s"}}
	if postgres {
		c.pool = &pgxpool.Pool{}
	}
	return &timerModel{t: t, rand: rand.New(rand.NewPCG(seed, 0)), r: c.newTimerRunner(limit), now: timerTestStart, claimed: map[string]string{}, lanes: map[string][]timerRow{}}
}

func timerModelLane(n int) string {
	return timerLane("command", ownerAggregate, "Lease", "ns", fmt.Sprint(n))
}

// TestTimerBacklogKeepsTheOrder interleaves the steps of the runner, of its reads and of
// another process at random. The rows of a lane start in due order and one at a
// time, and all of them do.
func TestTimerBacklogKeepsTheOrder(t *testing.T) {
	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			m := newTimerModel(t, seed, seed%2 == 0, 1+int(seed%7))
			timers := 0
			for lane, n := range []int{1600, 1200, 700, 30, 1, 1, 0} {
				if lane == 6 {
					n = []int{0, 1500}[seed%4/2] // lanes of one row
				}
				for i := range n {
					row := timerRow{key: fmt.Sprintf("%d-%d-%d", m.rand.IntN(1000), lane, i), lane: timerModelLane(lane), writes: true,
						at: m.now.Add(-time.Duration(m.rand.IntN(400)) * time.Second)} // many are due at once
					if lane == 6 {
						row.lane = timerModelLane(100 + i)
					}
					if seed%2 == 1 && m.rand.IntN(5) == 0 {
						row.lane, row.writes = timerLane("retry", row.lane), false
					}
					m.add(row)
					timers++
				}
			}
			for step := 0; m.fired < timers; step++ {
				if step > 400*timers {
					t.Fatalf("%d of %d fired", m.fired, timers)
				}
				switch n := m.rand.IntN(100); {
				case n < 40:
					m.start()
				case n < 70:
					m.end("", m.rand.IntN(50) == 0)
				case n < 92:
					m.read()
				case n < 98:
					m.another()
				case n == 99 && m.rand.IntN(5) == 0:
					m.r.poll()
				}
			}
			for m.start() { // what the other process fired and this one still remembers is lost
			}
			for _, b := range m.r.backlogs {
				b.poll()
				if len(b.turns) > 0 {
					t.Errorf("%d lanes have a row", len(b.turns))
				}
			}
		})
	}
}

// A sweep may pass the first rows of a lane while it is not known what others fire,
// and come to a later one when a refill has read them. They still go first.
func TestTimerSweepKeepsWhatIsDueBefore(t *testing.T) {
	row := func(n int) timerRow {
		return timerRow{key: fmt.Sprint(n), lane: timerModelLane(1), writes: true, at: timerTestStart.Add(time.Duration(n) * time.Second)}
	}
	for _, is := range []struct{ known, found, want []int }{
		{[]int{1, 2, 3, 4}, []int{3, 4, 5}, []int{1, 2, 3, 4, 5}},
		{[]int{1, 2, 3}, []int{1, 2, 3}, []int{1, 2, 3}},
		{[]int{2, 3}, []int{1, 2, 3}, []int{1, 2, 3}},
		{[]int{1, 2, 4}, []int{3, 4}, []int{1, 2}}, // and a refill from 3 on
	} {
		b := newTimerBacklog(func(bool) bool { return true }, 1, timerSizes{timerPage, timerLaneRows, timerLanesFew})
		q := b.queue(timerModelLane(1))
		for _, n := range is.known {
			b.refill(q, row(n))
		}
		q.closed = true
		b.settle(q)
		b.begin()
		for _, n := range is.found {
			b.found(row(n))
		}
		var got []int
		for _, r := range q.rows {
			got = append(got, int(r.at.Sub(timerTestStart)/time.Second))
		}
		if rest := len(got) < 3; !slices.Equal(got, is.want) || q.more != rest || rest && q.from != row(3).pos() {
			t.Errorf("knew %d and found %d: %d go next, and more: %t from %s", is.known, is.found, got, q.more, q.from.key)
		}
	}
}

// TestTimerBacklogHidesNoInstance has an instance whose timer hangs, with all others due behind
// its backlog, and instances with more due than ever ends. Each of the others
// gets its turn.
func TestTimerBacklogHidesNoInstance(t *testing.T) {
	const hung, busy, each, single = 10_000, 60, 100, 100
	for _, postgres := range []bool{true, false} {
		t.Run(map[bool]string{true: "postgres", false: "sqlite"}[postgres], func(t *testing.T) {
			m := newTimerModel(t, 1, postgres, 8)
			for _, b := range m.r.backlogs {
				b.few = 8 // so that more is due than may be remembered
			}
			at := m.now.Add(-24 * time.Hour)
			add := func(lane, n int, writes bool) {
				at = at.Add(time.Millisecond)
				m.add(timerRow{key: fmt.Sprintf("%d-%d", lane, n), lane: timerModelLane(lane), at: at, writes: writes})
			}
			// On SQLite a command that hangs holds up the others, so there it is a reaction.
			for n := range hung {
				add(0, n, postgres)
			}
			for n := range each {
				for lane := range busy {
					add(1+lane, n, true)
				}
			}
			for lane := range single {
				add(1+busy+lane, 0, true)
			}
			left := func() (n int) {
				for i := len(m.due) - single; i < len(m.due); i++ {
					if i >= 0 && strings.HasSuffix(m.due[i].key, "-0") {
						n++
					}
				}
				return n
			}
			for m.fired < busy*each+single {
				worked := false
				for m.start() {
					worked = true
				}
				for range 3 {
					worked = m.read() || worked
				}
				worked = m.end(timerModelLane(0), false) || worked
				if m.fired == busy*each/2 {
					if n := left(); n > 0 {
						t.Fatalf("%d instances had no turn while others had %d", n, m.fired)
					}
				}
				for _, b := range m.r.backlogs {
					if most := b.few*timerLaneRows + timerPage; b.rows > most {
						t.Fatalf("remembers %d rows, want %d at most", b.rows, most)
					}
				}
				if !worked {
					m.r.poll()
				}
			}
			t.Logf("%d pages for %d timers", m.pages, m.fired)
			if most := (len(m.due) + m.fired) / timerPage * 4 * len(m.r.backlogs); m.pages > most+m.fired/timerSweepEvery {
				t.Errorf("read %d pages for %d timers, want %d at most", m.pages, m.fired, most)
			}
		})
	}
}
