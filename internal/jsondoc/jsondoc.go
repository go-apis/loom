// Package jsondoc reads stored documents without rounding their whole
// numbers.
package jsondoc

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// exact is where whole numbers begin that a float64 cannot tell from the
// next: 2^53.
const exact = 1 << 53

// Decode is json.Unmarshal into a map, except that a whole number a float64
// may have rounded is an int64. Every other number is a float64. A document
// that is null is an empty map.
func Decode(raw []byte) (map[string]any, error) {
	doc := map[string]any{}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if doc == nil {
		return map[string]any{}, nil
	}
	if !rounded(doc) { // as nearly every document
		return doc, nil
	}
	clear(doc)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	for k, v := range doc {
		doc[k] = number(v)
	}
	return doc, nil
}

// Rounded reports a number of a decoded document that may not be the one
// that was written.
func Rounded(v any) bool {
	f, ok := v.(float64)
	return ok && (f >= exact || f <= -exact)
}

// rounded is Rounded of anything within v.
func rounded(v any) bool {
	switch v := v.(type) {
	case map[string]any:
		for _, in := range v {
			if rounded(in) {
				return true
			}
		}
	case []any:
		for _, in := range v {
			if rounded(in) {
				return true
			}
		}
	}
	return Rounded(v)
}

// number replaces each json.Number within v.
func number(v any) any {
	switch v := v.(type) {
	case map[string]any:
		for k, in := range v {
			v[k] = number(in)
		}
	case []any:
		for i, in := range v {
			v[i] = number(in)
		}
	case json.Number:
		f, _ := v.Float64() // it was decoded as one before
		if Rounded(f) {
			if n, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
				return n
			}
		}
		return f
	}
	return v
}
