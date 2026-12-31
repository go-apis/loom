// Package jsondoc reads stored documents without rounding their whole
// numbers.
package jsondoc

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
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

// DecodeExact is Decode for a document that goes back out as it came in: a
// number that neither an int64 nor a float64 holds is kept as the json.Number
// that was written.
func DecodeExact(raw []byte) (map[string]any, error) {
	if !mayRound(raw) { // as nearly every document
		return Decode(raw)
	}
	var doc map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	if doc == nil {
		return map[string]any{}, nil
	}
	return Numbers(doc).(map[string]any), nil
}

// mayRound reports a run of digits longer than every float64 keeps, or an
// exponent, which can put a number out of a float64's range. A string can
// have either too, which costs a slower decode.
func mayRound(raw []byte) bool {
	digits := 0
	for i, c := range raw {
		switch {
		case c >= '0' && c <= '9':
			if digits++; digits > 15 {
				return true
			}
		case c == '.':
		case (c == 'e' || c == 'E') && digits > 0 && i+1 < len(raw):
			if next := raw[i+1]; next == '-' || next == '+' || next >= '0' && next <= '9' {
				return true
			}
			digits = 0
		default:
			digits = 0
		}
	}
	return false
}

// Numbers replaces each json.Number within v, in place, by the Go number it
// is: a float64, or an int64 for a whole number a float64 may round. One that
// neither holds stays a json.Number.
func Numbers(v any) any {
	switch v := v.(type) {
	case map[string]any:
		for k, in := range v {
			v[k] = Numbers(in)
		}
	case []any:
		for i, in := range v {
			v[i] = Numbers(in)
		}
	case json.Number:
		if f, ok := Float(v); ok && !Rounded(f) {
			return f
		}
		if n, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
			return n
		}
		if f, ok := Float(v); ok {
			return f
		}
	}
	return v
}

// Float is the float64 that n is: false when the nearest one, written out
// again, would be another number.
func Float(n json.Number) (float64, bool) {
	f, err := n.Float64()
	if err != nil {
		return 0, false
	}
	digits, exp, ok := decimal(n.String())
	if !ok {
		return 0, false
	}
	same, sameExp, _ := decimal(strconv.FormatFloat(f, 'e', -1, 64))
	return f, digits == same && exp == sameExp
}

// Int is the int64 that n is, however it is written: false for a fraction, and
// for a number out of range. It never goes by a float64, which would round.
func Int(n json.Number) (int64, bool) {
	digits, exp, ok := decimal(n.String())
	if !ok || exp < 0 || exp > 18 { // an int64 has 19 digits
		return 0, false
	}
	i, err := strconv.ParseInt(digits+strings.Repeat("0", exp), 10, 64)
	return i, err == nil
}

// Digits is how many digits n has before its point and after it once its
// exponent is written out. False is an exponent no int holds.
func Digits(n json.Number) (whole, fraction, exp int, ok bool) {
	text, power := strings.TrimPrefix(n.String(), "-"), ""
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		text, power = text[:i], text[i+1:]
		var err error
		if exp, err = strconv.Atoi(power); err != nil || exp > math.MaxInt32 || exp < math.MinInt32 {
			return 0, 0, 0, false
		}
	}
	before, after, _ := strings.Cut(text, ".")
	return max(len(before)+exp, 1), max(len(after)-exp, 0), exp, true
}

// decimal is a JSON number as its significant digits, with the sign, and the
// power of ten they are multiplied by.
func decimal(text string) (digits string, exp int, ok bool) {
	text, negative := strings.CutPrefix(text, "-")
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		var err error
		if exp, err = strconv.Atoi(text[i+1:]); err != nil {
			return "", 0, false
		}
		text = text[:i]
	}
	whole, fraction, _ := strings.Cut(text, ".")
	exp -= len(fraction)
	digits = strings.TrimLeft(whole+fraction, "0")
	short := strings.TrimRight(digits, "0")
	exp += len(digits) - len(short)
	if short == "" {
		return "0", 0, true
	}
	if negative {
		short = "-" + short
	}
	return short, exp, true
}

// Unmarshal is json.Unmarshal, except that a number of an untyped value is the
// json.Number that was written.
func Unmarshal(raw []byte, into any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(into); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("more than one JSON value")
	}
	return nil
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
