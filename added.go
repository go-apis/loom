package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// AddedRow is an aggregate in the order it was created: its row as it
// stands, and the log position of its first event.
type AddedRow struct {
	Row
	Seq int64 `json:"seq"`
}

// AddedPage is one page of QueryAdded.
type AddedPage struct {
	Rows []AddedRow
	// Next is the position to read the following page after. It can be past
	// the last row: it also covers what the filters left out.
	Next int64
	// More reports that the log may hold more at the time of the read. A
	// page can have no rows and still have more after it.
	More bool
}

// QueryAdded reads the rows of a @table aggregate in the order the
// aggregates were created, after a log position (0 reads from the start).
// Log positions commit in order, so a caller that keeps reading from Next is
// given each aggregate once: none is skipped by a slow writer, and an update
// to one already read does not bring it back. That is what no order over a
// row's own columns can promise.
//
// Filters are tested when an aggregate is reached. One that comes to match
// later is not returned. Limit bounds how many aggregates a page looks at.
// OrderBy and After do not apply.
func (c *Client) QueryAdded(ctx context.Context, aggregate string, q Query, after int64) (AddedPage, error) {
	table := c.tables[aggregate]
	if table == nil || table.agg == nil {
		return AddedPage{}, fmt.Errorf("loom: %s is not a @table aggregate", aggregate)
	}
	if q.OrderBy != "" || q.After != nil {
		return AddedPage{}, errors.New("loom: QueryAdded reads in log order: OrderBy and After do not apply")
	}
	if q.Namespace == "" && !q.AllNamespaces {
		return AddedPage{}, errors.New("loom: query needs a namespace")
	}
	q.Limit = clampLimit(q.Limit)

	// The head comes first: every event up to it is committed.
	head, err := c.Head(ctx)
	if err != nil {
		return AddedPage{}, err
	}
	page := AddedPage{Next: max(after, head)}
	type key struct{ ns, id string }
	var order []key
	seqs := map[key]int64{}
	byNamespace := map[string][]string{}

	var b strings.Builder
	b.WriteString(`SELECT global_seq, namespace, aggregate_id FROM loom_events
		WHERE service=$1 AND aggregate_type=$2 AND version=1 AND global_seq > $3 AND global_seq <= $4`)
	args := []any{c.reg.Service, aggregate, after, head}
	if !q.AllNamespaces {
		args = append(args, q.Namespace)
		b.WriteString(" AND namespace=$5")
	}
	fmt.Fprintf(&b, " ORDER BY global_seq LIMIT %d", q.Limit)
	rows, err := c.db.Query(ctx, b.String(), args...)
	if err != nil {
		return AddedPage{}, err
	}
	defer rows.Close()
	var last int64
	for rows.Next() {
		var k key
		if err := rows.Scan(&last, &k.ns, &k.id); err != nil {
			return AddedPage{}, err
		}
		order = append(order, k)
		seqs[k] = last
		byNamespace[k.ns] = append(byNamespace[k.ns], k.id)
	}
	if err := rows.Err(); err != nil {
		return AddedPage{}, err
	}
	rows.Close()
	if len(order) == q.Limit {
		page.Next, page.More = last, true
	}

	// An aggregate's row is written in the transaction of its events. Two
	// namespaces can hold the same id, so each is read apart.
	found := map[key]Row{}
	for ns, ids := range byNamespace {
		q.Namespace, q.AllNamespaces, q.ids = ns, false, ids
		got, err := c.queryTable(ctx, table, q)
		if err != nil {
			return AddedPage{}, err
		}
		for _, r := range got {
			found[key{ns, r.ID}] = r
		}
	}
	for _, k := range order {
		if r, ok := found[k]; ok {
			page.Rows = append(page.Rows, AddedRow{Row: r, Seq: seqs[k]})
		}
	}
	return page, nil
}
