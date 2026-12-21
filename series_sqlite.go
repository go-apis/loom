package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/migrationmode"
)

// Series on SQLite (Config.SQLitePath). The declaration, append and
// retract SQL are shared with Postgres; what differs is everything that
// leans on the Postgres catalog or its functions:
//
//   - migrate runs the plain (never the partitioned) DDL, adds a time
//     index, and diffs columns through PRAGMA table_info — additive only,
//     incompatible drift reported, exactly like Postgres;
//   - @retain is a DELETE of rows older than the retention day cutoff,
//     at Migrate and at every MaintainSeries tick (no partitions);
//   - range and bucket reads select the real columns and assemble docs
//     and aggregates in Go: SQLite has no to_jsonb, date_trunc,
//     array_agg ORDER BY or percentile_cont.
//
// Times are stored as unix microseconds (openSQLite's DSN), so the time
// column compares and orders as an integer.

// sqliteSeriesMigrate is migrateSeries for SQLite.
func (c *Client) sqliteSeriesMigrate(ctx context.Context) error {
	var drift []string
	for _, ss := range sortedSeries(c.series) {
		def := ss.def
		if _, err := c.db.Exec(ctx, def.DDL); err != nil {
			return fmt.Errorf("loom: create %s: %w", def.Table, err)
		}
		if _, err := c.db.Exec(ctx, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_time ON %s (%s)`,
			def.Table, def.Table, quoteIdent(def.Time))); err != nil {
			return fmt.Errorf("loom: index %s: %w", def.Table, err)
		}
		live, err := c.sqliteSeriesLiveColumns(ctx, def.Table)
		if err != nil {
			return err
		}
		for _, col := range def.Columns {
			liveType, ok := live[col.Name]
			if !ok {
				// SQLite has no ADD COLUMN IF NOT EXISTS; the PRAGMA above
				// is the existence check.
				if _, err := c.db.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`,
					def.Table, quoteIdent(col.Name), col.Type)); err != nil {
					return fmt.Errorf("loom: add %s.%s: %w", def.Table, col.Name, err)
				}
				continue
			}
			if !strings.EqualFold(liveType, col.Type) {
				drift = append(drift, fmt.Sprintf(
					"%s.%s is %s, schema wants %s", def.Table, col.Name, liveType, col.Type))
			}
		}
	}
	if len(drift) > 0 {
		return fmt.Errorf(
			"loom: incompatible series drift (series data is NOT rebuildable — migrate the column by hand):\n  - %s",
			strings.Join(drift, "\n  - "))
	}
	if migrationmode.PreservingExisting(ctx) {
		return nil
	}
	return c.sqliteSeriesExpire(ctx)
}

// sqliteSeriesLiveColumns maps each live column to its declared type.
func (c *Client) sqliteSeriesLiveColumns(ctx context.Context, table string) (map[string]string, error) {
	rows, err := c.db.Query(ctx, `SELECT name, type FROM pragma_table_info(?1)`, table)
	if err != nil {
		return nil, fmt.Errorf("loom: columns of %s: %w", table, err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return nil, err
		}
		out[name] = typ
	}
	return out, rows.Err()
}

// sqliteSeriesExpire deletes this service's rows of every @retain series
// older than the retention cutoff — the same day boundary the Postgres
// partition drop uses (UTC midnight, RetainDays back).
func (c *Client) sqliteSeriesExpire(ctx context.Context) error {
	today := time.Now().UTC().Truncate(24 * time.Hour)
	for _, ss := range sortedSeries(c.series) {
		if ss.def.RetainDays <= 0 {
			continue
		}
		cutoff := today.AddDate(0, 0, -ss.def.RetainDays)
		if _, err := c.db.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE service=?1 AND %s < ?2`,
			ss.def.Table, quoteIdent(ss.def.Time)), c.reg.Service, cutoff); err != nil {
			return fmt.Errorf("loom: expire %s: %w", ss.def.Table, err)
		}
	}
	return nil
}

// sqliteSeriesWhere renders the shared WHERE clause of both reads:
// service, namespace, filters, time range. SQLite placeholders (?N)
// pass through sqlitedialect.Translate untouched.
func (c *Client) sqliteSeriesWhere(b *strings.Builder, ss *seriesSQL, namespace string, all bool, filters []Filter, since, until time.Time) ([]any, error) {
	args := []any{c.reg.Service}
	b.WriteString(" WHERE service=?1")
	if !all {
		args = append(args, namespace)
		b.WriteString(" AND namespace=?2")
	}
	for _, f := range filters {
		typ, ok := ss.colType[f.Field]
		if !ok {
			return nil, fmt.Errorf("loom: bad filter field %q", f.Field)
		}
		if typ == "jsonb" {
			return nil, fmt.Errorf("loom: field %q is not a scalar column and cannot be filtered", f.Field)
		}
		col := quoteIdent(f.Field)
		if f.Op == "like" {
			if typ != "text" {
				return nil, fmt.Errorf("loom: like filter needs a string field, %q is %s", f.Field, typ)
			}
			args = append(args, "%"+f.Value+"%")
			fmt.Fprintf(b, ` AND loom_lower(%s) LIKE loom_lower(?%d) ESCAPE '\'`, col, len(args))
			continue
		}
		op, ok := map[string]string{
			"": "=", "eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=",
		}[f.Op]
		if !ok {
			return nil, fmt.Errorf("loom: bad filter op %q", f.Op)
		}
		v, err := sqliteSeriesFilterValue(typ, f)
		if err != nil {
			return nil, err
		}
		args = append(args, v)
		fmt.Fprintf(b, " AND %s %s ?%d", col, op, len(args))
	}
	tcol := quoteIdent(ss.def.Time)
	if !since.IsZero() {
		args = append(args, since)
		fmt.Fprintf(b, " AND %s >= ?%d", tcol, len(args))
	}
	if !until.IsZero() {
		args = append(args, until)
		fmt.Fprintf(b, " AND %s < ?%d", tcol, len(args))
	}
	return args, nil
}

// sqliteSeriesFilterValue parses a filter's string value into the
// column's stored form. Postgres casts the bound text to the column type
// itself; SQLite would compare text against an integer and match
// nothing, so the cast happens here, with the same failure on bad input.
func sqliteSeriesFilterValue(typ string, f Filter) (any, error) {
	var (
		v   any
		err error
	)
	switch typ {
	case "timestamptz":
		v, err = time.Parse(time.RFC3339Nano, f.Value)
	case "bigint":
		v, err = strconv.ParseInt(f.Value, 10, 64)
	case "double precision":
		v, err = strconv.ParseFloat(f.Value, 64)
	case "boolean":
		v, err = strconv.ParseBool(f.Value)
	default:
		v = f.Value
	}
	if err != nil {
		return nil, fmt.Errorf("loom: filter %s: %q is not a valid %s", f.Field, f.Value, typ)
	}
	return v, nil
}

// sqliteSeriesQuery is QuerySeries for SQLite; q is already validated
// and its limit clamped.
func (c *Client) sqliteSeriesQuery(ctx context.Context, ss *seriesSQL, q SeriesQuery) ([]SeriesPoint, error) {
	cols := make([]string, len(ss.def.Columns))
	for i, col := range ss.def.Columns {
		cols[i] = quoteIdent(col.Name)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT namespace, %s FROM %s", strings.Join(cols, ", "), ss.def.Table)
	args, err := c.sqliteSeriesWhere(&b, ss, q.Namespace, q.AllNamespaces, q.Filters, q.Since, q.Until)
	if err != nil {
		return nil, err
	}
	dir := "DESC"
	if q.Ascending {
		dir = "ASC"
	}
	fmt.Fprintf(&b, " ORDER BY %s %s LIMIT %d OFFSET %d", quoteIdent(ss.def.Time), dir, q.Limit, q.Offset)
	rows, err := c.db.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SeriesPoint
	for rows.Next() {
		var p SeriesPoint
		vals := make([]any, len(cols))
		dest := []any{&p.Namespace}
		for i := range vals {
			dest = append(dest, &vals[i])
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		doc := make(map[string]any, len(vals))
		for i, col := range ss.def.Columns {
			doc[col.Name] = sqliteSeriesDocValue(col.Type, vals[i])
		}
		if p.Data, err = json.Marshal(doc); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// sqliteSeriesDocValue renders one stored value as to_jsonb would on
// Postgres: times as RFC 3339, json columns inline, booleans as booleans.
func sqliteSeriesDocValue(typ string, v any) any {
	if v == nil {
		return nil
	}
	switch typ {
	case "timestamptz":
		if t, ok := sqliteSeriesTime(v); ok {
			return t
		}
	case "jsonb":
		var raw []byte
		switch x := v.(type) {
		case []byte:
			raw = x
		case string:
			raw = []byte(x)
		}
		if raw != nil && json.Valid(raw) {
			return json.RawMessage(raw)
		}
	case "boolean":
		if n, ok := v.(int64); ok {
			return n != 0
		}
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return v
}

func sqliteSeriesTime(v any) (time.Time, bool) {
	switch x := v.(type) {
	case int64:
		return time.UnixMicro(x).UTC(), true
	case float64:
		return time.UnixMicro(int64(x)).UTC(), true
	case time.Time:
		return x.UTC(), true
	}
	return time.Time{}, false
}

func sqliteSeriesFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

func sqliteSeriesText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(v)
}

// sqliteSeriesBucketExpr is date_trunc(unit, time) as unix microseconds,
// in UTC; a week starts on Monday, as on Postgres.
func sqliteSeriesBucketExpr(unit, tcol string) string {
	// SQLite integer division truncates toward zero. Floor negative fractions.
	secs := fmt.Sprintf("(%[1]s/1000000 - (%[1]s%%1000000 < 0)), 'unixepoch'", tcol)
	var trunc string
	switch unit {
	case "hour":
		trunc = "strftime('%Y-%m-%d %H:00:00', " + secs + ")"
	case "day":
		trunc = "date(" + secs + ")"
	case "week":
		trunc = "date(" + secs + ", '-6 days', 'weekday 1')"
	case "month":
		trunc = "date(" + secs + ", 'start of month')"
	case "year":
		trunc = "date(" + secs + ", 'start of year')"
	default: // "all": the bucket time is the group's first row, in Go
		return "0"
	}
	return "CAST(strftime('%s', " + trunc + ") AS INTEGER) * 1000000"
}

type sqliteSeriesAgg struct {
	bucket SeriesBucket
	keys   []string
	sum    float64
	n      int64
	vals   []float64
}

func (a *sqliteSeriesAgg) add(v any, keepVals bool) {
	a.bucket.Count++
	x, ok := sqliteSeriesFloat(v)
	if !ok {
		a.bucket.Last = nil
		return
	}
	a.n++
	a.sum += x
	if a.bucket.Min == nil || x < *a.bucket.Min {
		a.bucket.Min = &x
	}
	if a.bucket.Max == nil || x > *a.bucket.Max {
		a.bucket.Max = &x
	}
	last := x
	a.bucket.Last = &last
	if keepVals {
		a.vals = append(a.vals, x)
	}
}

func (a *sqliteSeriesAgg) finish(percentiles []float64) SeriesBucket {
	if a.n > 0 {
		avg := a.sum / float64(a.n)
		a.bucket.Avg = &avg
	}
	if len(percentiles) > 0 {
		a.bucket.Percentiles = map[string]float64{}
		if len(a.vals) > 0 {
			sort.Float64s(a.vals)
			for _, p := range percentiles {
				a.bucket.Percentiles[PercentileKey(p)] = sqliteSeriesPercentile(a.vals, p/100)
			}
		}
	}
	return a.bucket
}

// sqliteSeriesPercentile is percentile_cont: linear interpolation
// between the closest ranks of the sorted values.
func sqliteSeriesPercentile(sorted []float64, f float64) float64 {
	pos := f * float64(len(sorted)-1)
	lo, hi := math.Floor(pos), math.Ceil(pos)
	return sorted[int(lo)] + (sorted[int(hi)]-sorted[int(lo)])*(pos-lo)
}

// sqliteSeriesBuckets is QuerySeriesBuckets for SQLite; q is already
// validated and its limit clamped. Rows stream ordered by bucket, group
// and time, so each bucket is folded as it passes and only percentile
// requests hold a bucket's values in memory.
func (c *Client) sqliteSeriesBuckets(ctx context.Context, ss *seriesSQL, q SeriesBucketQuery) ([]SeriesBucket, error) {
	val, tcol := quoteIdent(q.Value), quoteIdent(ss.def.Time)
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT %s AS bt", sqliteSeriesBucketExpr(q.Bucket, tcol))
	order := []string{"bt"}
	for _, by := range q.By {
		fmt.Fprintf(&b, ", %s", quoteIdent(by))
		order = append(order, quoteIdent(by))
	}
	fmt.Fprintf(&b, ", %s, %s FROM %s", val, tcol, ss.def.Table)
	args, err := c.sqliteSeriesWhere(&b, ss, q.Namespace, q.AllNamespaces, q.Filters, q.Since, q.Until)
	if err != nil {
		return nil, err
	}
	order = append(order, tcol)
	// The fold overwrites Last: visit the winning dim tuple last.
	for _, d := range ss.def.Dims {
		order = append(order, quoteIdent(d)+" DESC")
	}
	order = append(order, "namespace DESC")
	b.WriteString(" ORDER BY " + strings.Join(order, ", "))
	rows, err := c.db.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	all := q.Bucket == "all"
	keepVals := len(q.Percentiles) > 0
	var out []SeriesBucket
	var cur *sqliteSeriesAgg
	flush := func() {
		if cur != nil {
			out = append(out, cur.finish(q.Percentiles))
			cur = nil
		}
	}
	for rows.Next() {
		var bt int64
		var v, at any
		byVals := make([]any, len(q.By))
		dest := []any{&bt}
		for i := range byVals {
			dest = append(dest, &byVals[i])
		}
		dest = append(dest, &v, &at)
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		keys := make([]string, len(byVals))
		for i, bv := range byVals {
			keys[i] = sqliteSeriesText(bv)
		}
		if cur == nil || (!all && !cur.bucket.T.Equal(time.UnixMicro(bt).UTC())) || !sqliteSeriesSameKeys(cur.keys, keys) {
			flush()
			if !all && len(out) >= q.Limit {
				break
			}
			cur = &sqliteSeriesAgg{keys: keys}
			if all {
				cur.bucket.T, _ = sqliteSeriesTime(at) // first row: ordered by time
			} else {
				cur.bucket.T = time.UnixMicro(bt).UTC()
			}
			if len(q.By) > 0 {
				cur.bucket.Group = map[string]string{}
				for i, by := range q.By {
					cur.bucket.Group[by] = keys[i]
				}
			}
		}
		cur.add(v, keepVals)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if all || len(out) < q.Limit {
		flush()
	}
	if all {
		// Postgres orders the one-bucket-per-group summary by its
		// earliest time, then by group.
		sort.SliceStable(out, func(i, j int) bool {
			if !out[i].T.Equal(out[j].T) {
				return out[i].T.Before(out[j].T)
			}
			for _, by := range q.By {
				if out[i].Group[by] != out[j].Group[by] {
					return out[i].Group[by] < out[j].Group[by]
				}
			}
			return false
		})
	}
	if len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

func sqliteSeriesSameKeys(a, b []string) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
