package jsondoc

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestDecodeExact(t *testing.T) {
	for raw, want := range map[string]any{
		"1":                      1.0,
		"1.10":                   1.1,
		"-0.25":                  -0.25,
		"1e2":                    100.0,
		"100000000000000000000":  1e20,
		"9007199254740993":       int64(9007199254740993),
		"-9223372036854775808":   int64(-9223372036854775808),
		"9223372036854775808":    json.Number("9223372036854775808"),
		"0.12345678901234567890": json.Number("0.12345678901234567890"),
		"9007199254740993.5":     json.Number("9007199254740993.5"),
		"1e999":                  json.Number("1e999"),
		"1e-999":                 json.Number("1e-999"),
		strings.Repeat("9", 400): json.Number(strings.Repeat("9", 400)),
		"0e999":                  0.0,
	} {
		doc, err := DecodeExact([]byte(`{"n":` + raw + `,"in":[{"n":` + raw + `}]}`))
		if err != nil {
			t.Errorf("%s: %v", raw, err)
			continue
		}
		if in := doc["in"].([]any)[0].(map[string]any)["n"]; !reflect.DeepEqual(doc["n"], want) || !reflect.DeepEqual(in, want) {
			t.Errorf("%s decodes as %T %v and %T %v, want %T %v", raw, doc["n"], doc["n"], in, in, want, want)
		}
	}
	if doc, err := DecodeExact([]byte("null")); err != nil || doc == nil {
		t.Errorf("null decodes as %v, %v", doc, err)
	}
	if _, err := DecodeExact([]byte(`{"n":12345678901234567890`)); err == nil {
		t.Error("half a document decodes")
	}
}
