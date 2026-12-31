package graphql

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"

	"github.com/go-apis/loom"
)

func TestNullLiterals(t *testing.T) {
	for query, want := range map[string]string{
		`{ a(b: null) }`:                                       `{ a(b: @) }`,
		`{ null(null: null) { null } }`:                        `{ null(null: @) { null } }`,
		`{ a(b: {null: 1, c: [null,null]}) }`:                  `{ a(b: {null: 1, c: [@,@]}) }`,
		`query($null: Int = null) { a(b: $null) }`:             `query($null: Int = @) { a(b: $null) }`,
		`{ a(b: "null \" null", c: null) }`:                    `{ a(b: "null \" null", c: @) }`,
		`{ a(b: """null " \""" null""", c: null) }`:            `{ a(b: """null " \""" null""", c: @) }`,
		"{ a(b: 1 # null ) \"\n c: null, nullable: nullish) }": "{ a(b: 1 # null ) \"\n c: @, nullable: nullish) }",
		`{ a(b: "\\", c: null) }`:                              `{ a(b: "\\", c: @) }`,
		`{ a(b: "null`:                                         `{ a(b: "null`,
		`{ a(b: null`:                                          `{ a(b: @`,
	} {
		got := query
		nulls, _ := misread(query)
		for _, at := range slices.Backward(slices.Sorted(maps.Keys(nulls))) {
			got = got[:at] + "@" + got[at+4:]
		}
		if got != want {
			t.Errorf("%s\nhas nulls at %s", query, got)
		}
	}
}

// What measures a query before it runs has to read one with a null too.
func TestParseQueryReadsNull(t *testing.T) {
	doc := parseQuery(`{ _nul: a(b: null, c: _nul) }`)
	if doc == nil {
		t.Fatal("a query with a null does not parse")
	}
	args := doc.Definitions[0].(*ast.OperationDefinition).SelectionSet.Selections[0].(*ast.Field).Arguments
	if !isNull(args[0].Value) || isNull(args[1].Value) {
		t.Errorf("arguments read as %v and %v", args[0].Value.GetValue(), args[1].Value.GetValue())
	}
	if parseQuery(strings.Repeat("{ a(b: null) ", 2)) != nil {
		t.Error("half a query parses")
	}
}

type mapHolder struct {
	Meta  map[string]any   `json:"meta_data"`
	Metas []map[string]any `json:"metas"`
	Free  any              `json:"free"`
	In    *mapHeld         `json:"in"`
}

type mapHeld struct {
	Meta map[string]any `json:"meta"`
}

// Schema `any` and `map` are both a Map to a client, and only a map has to be
// an object.
func TestMapsOnlyWithinInputs(t *testing.T) {
	b := &builder{inputs: map[string]gql.Input{}}
	in, _, err := b.nestedInput(reflect.TypeOf(mapHolder{}))
	if err != nil {
		t.Fatal(err)
	}
	object, list := map[string]any{"a": 1}, []any{1}
	for _, c := range []struct {
		field string
		v     any
		ok    bool
	}{
		{"metaData", object, true}, {"metaData", nil, true}, {"metaData", list, false}, {"metaData", "text", false},
		{"metas", []any{object, nil}, true}, {"metas", []any{object, 5}, false},
		{"free", object, true}, {"free", list, true}, {"free", "text", true},
		{"in", map[string]any{"meta": object}, true}, {"in", map[string]any{"meta": list}, false},
	} {
		if err := b.validInput(gql.NewList(in), []any{map[string]any{c.field: c.v}}); (err == nil) != c.ok {
			t.Errorf("%s of %v: %v", c.field, c.v, err)
		}
	}
}

type enumTone string

type enumHolder struct {
	Tone  enumTone  `json:"tone"`
	Spare *enumTone `json:"spare"`
	Other enumTone  `json:"other"`
}

type enumCmd struct {
	loom.CommandBase
	Tone   enumTone     `json:"tone"`
	Server enumTone     `json:"server"`
	Held   enumHolder   `json:"held"`
	List   []enumHolder `json:"list"`
}

func (*enumCmd) LoomCommand() string { return "Sing" }

// An enum the schema requires is nullable in the served type, and refused
// when it is left out all the same.
func TestValidInputRequiresEnums(t *testing.T) {
	b := &builder{inputs: map[string]gql.Input{}, typeRequired: map[string]map[string]bool{"enumHolder": {"tone": true}},
		enums: map[string]*gql.Enum{"enumTone": gql.NewEnum(gql.EnumConfig{Name: "enumTone", Values: gql.EnumValueConfigMap{"low": {Value: "low"}}})}}
	in, _, err := b.commandInput("Sing", &enumCmd{}, []string{"tone", "server"}, gate{}, "server")
	if err != nil {
		t.Fatal(err)
	}
	low, whole := "low", map[string]any{"tone": "low"}
	for want, given := range map[string]map[string]any{
		"":                     {"tone": low, "held": whole, "list": []any{whole}},
		`in field "tone": a `:  {"held": whole},
		`in field "held": in `: {"tone": low, "held": map[string]any{}},
		`in field "list": in `: {"tone": low, "list": []any{whole, map[string]any{"other": low}}},
		`in field "tone": a e`: {"tone": nil},
	} {
		if err := b.validInput(gql.NewNonNull(in), given); (err == nil) != (want == "") || err != nil && !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%v: %v; want %q", given, err, want)
		}
	}
	if err := b.validInput(in, map[string]any{"tone": low}); err != nil {
		t.Errorf("an object left out: %v", err)
	}
}
