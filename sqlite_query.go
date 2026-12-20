package loom

import (
	"fmt"
	"strings"
)

// sqliteDocText mirrors PostgreSQL's ->> for scalar document values.
// SQLite ->> instead returns native numbers/booleans: comparing those to a
// string cursor is a storage-class comparison, not a value comparison.
// The caller has already validated field with fieldRe.
func sqliteDocText(field string) string {
	// Keep numeric JSON tokens verbatim: converting through SQLite INTEGER
	// or REAL loses decimal scale, exponent spelling, and large integers,
	// so the comparison no longer agrees with Row.Cursor's value.
	return fmt.Sprintf(`CASE json_type(data, '$.%s') WHEN 'text' THEN data->>'%s' WHEN 'null' THEN NULL ELSE data->'%s' END`, field, field, field)
}

// sqliteObjectSQL takes the same validated "'key', expression" pairs as
// buildObjectSQL. JSON_SET preserves JSON subtypes from ->, explicit null
// keys, and arrays/objects, even across chunks. JSON_PATCH would remove
// null keys and recursively merge objects; || would concatenate TEXT.
func sqliteObjectSQL(pairs []string) string {
	doc := "'{}'"
	for len(pairs) > 0 {
		n := min(len(pairs), 50)
		paths := make([]string, n)
		for i, pair := range pairs[:n] {
			paths[i] = strings.Replace(pair, "'", "'$.", 1)
		}
		doc = "json_set(" + doc + ", " + strings.Join(paths, ", ") + ")"
		pairs = pairs[n:]
	}
	return doc
}
