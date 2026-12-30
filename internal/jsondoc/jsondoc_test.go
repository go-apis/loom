package jsondoc

import (
	"math"
	"reflect"
	"testing"
)

func TestDecode(t *testing.T) {
	const edge = 1 << 53
	for raw, want := range map[string]map[string]any{
		`null`:                   {},
		`{"n":1,"s":"x"}`:        {"n": float64(1), "s": "x"},
		`{"n":9007199254740991}`: {"n": float64(edge - 1)},
		`{"n":9007199254740992,"m":9007199254740993,"i":2}`:                {"n": int64(edge), "m": int64(edge + 1), "i": float64(2)},
		`{"n":-9223372036854775808,"m":9223372036854775807}`:               {"n": int64(math.MinInt64), "m": int64(math.MaxInt64)},
		`{"in":{"l":[1,-9007199254740993,null,1.5,true]}}`:                 {"in": map[string]any{"l": []any{float64(1), int64(-edge - 1), nil, 1.5, true}}},
		`{"over":9223372036854775808,"e":1e300,"frac":9007199254740993.5}`: {"over": float64(1 << 63), "e": 1e300, "frac": float64(edge + 2)},
	} {
		got, err := Decode([]byte(raw))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %#v, %v", raw, got, err)
		}
	}
	for _, raw := range []string{`{"n":`, `[1]`, `{"n":1e999}`} {
		if got, err := Decode([]byte(raw)); err == nil {
			t.Errorf("%s: %v", raw, got)
		}
	}
}
