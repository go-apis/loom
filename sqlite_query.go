package loom

import "fmt"

// sqliteDocText mirrors PostgreSQL's ->> for scalar document values.
// SQLite ->> instead returns native numbers/booleans: comparing those to a
// string cursor is a storage-class comparison, not a value comparison.
// The caller has already validated field with fieldRe.
func sqliteDocText(field string) string { return sqliteDocTextOf("data", field) }

func sqliteDocTextOf(doc, field string) string {
	// Keep numeric JSON tokens verbatim: converting through SQLite INTEGER
	// or REAL loses decimal scale, exponent spelling, and large integers,
	// so the comparison no longer agrees with Row.Cursor's value.
	return fmt.Sprintf(`CASE json_type(%[1]s, '$.%[2]s') WHEN 'text' THEN %[1]s->>'%[2]s' WHEN 'null' THEN NULL ELSE %[1]s->'%[2]s' END`, doc, field)
}
