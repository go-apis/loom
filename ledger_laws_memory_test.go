package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
)

// lawMemory is the ledger in memory, of loomtest. It has one caller and no lists, and what it is not asked is not compared.
type lawMemory struct {
	t     *testing.T
	m     *memoryLedgers
	rules *ledgerlaws.Rules
	last  *ledgerlaws.State
}

// lawInMemory gives check a ledger in memory. It goes by the real clock, so the case has one of its own.
func lawInMemory(t *testing.T, rules *ledgerlaws.Rules, check func(ledgerlaws.Store)) {
	synctest.Test(t, func(t *testing.T) {
		check(&lawMemory{t: t, m: &memoryLedgers{c: &Client{reg: lawRegistry("laws", rules)}}, rules: rules})
	})
}

func (s *lawMemory) Do(m ledgerlaws.Move) []ledgerlaws.Result {
	time.Sleep(time.Until(m.Now)) // real time: no, only called in the synctest bubble of lawInMemory
	call := m.Calls[0]
	if call.Read != nil {
		says := lawAnswer(context.Background(), s.m, call.Read, s.last, false)
		if says == nil {
			return []ledgerlaws.Result{{Says: func(func(int64) int) string { return "" }, Unasked: true}}
		}
		return []ledgerlaws.Result{{Says: says}}
	}
	var cmds []Command
	for _, cmd := range call.Do {
		cmds = append(cmds, lawCommand(cmd))
	}
	_, err := s.m.Dispatch(cmds...)
	return []ledgerlaws.Result{{Says: func(func(int64) int) string { return lawRefusal(err) }}}
}

func (s *lawMemory) State() *ledgerlaws.State {
	s.t.Helper()
	out := &ledgerlaws.State{Sums: map[string][4]int64{}, Totals: map[string][2]int64{}}
	posted := map[string]*ledgerlaws.Step{}
	for _, evt := range s.m.steps {
		e := &lawLogged{seq: evt.GlobalSeq, ns: evt.Namespace, ledger: evt.AggregateType, event: evt.Type, id: evt.AggregateID, version: evt.Version}
		data, err := json.Marshal(evt.Data)
		if err != nil {
			s.t.Fatal(err)
		}
		step, err := e.step(data, posted)
		if err != nil {
			s.t.Fatal(err)
		}
		out.Steps, out.Positions = append(out.Steps, step), append(out.Positions, evt.GlobalSeq)
		out.Rows = append(out.Rows, fmt.Sprintf("event %d %v %s %s", evt.GlobalSeq, evt.At, evt.raw, data))
	}
	for _, e := range s.m.entries {
		out.Entries = append(out.Entries, e.evt.GlobalSeq)
		out.Rows = append(out.Rows, fmt.Sprintf("entry %d %s %v %v %v %s %v", e.evt.GlobalSeq, e.account, e.by, e.at, e.countsFrom, e.step, e.replaces))
		name := lawAccountName(e.account.Name, e.account.ID)
		key := ledgerlaws.AccountKey(e.evt.Namespace, e.account.Ledger, name, e.unit)
		sum, by := out.Sums[key], e.by.list()
		for i := range sum {
			sum[i] += by[i]
		}
		out.Sums[key] = sum
		for _, t := range s.rules.Totals {
			if t.Ledger != e.account.Ledger || t.On != e.account.Name {
				continue
			}
			for year := e.countsFrom.UTC().Year() - 1; year <= e.countsFrom.UTC().Year()+1; year++ { // no zone is more than a day from UTC
				of := ledgerlaws.TotalKey(e.evt.Namespace, t.Ledger, t.Name, name, e.unit, year)
				if _, done := out.Totals[of]; done {
					continue
				}
				n, err := s.m.Total(context.Background(), TotalQuery{Namespace: e.evt.Namespace, Account: e.account, Total: t.Name, Unit: e.unit, Year: year})
				if err != nil { // it does not fit
					out.Unread = append(out.Unread, t.Ledger+" "+t.Name)
					continue
				}
				out.Totals[of] = [2]int64{n.Counted, n.TakenOff}
			}
		}
	}
	out.Balances = out.Sums // it keeps no other
	s.last = out
	return out
}
