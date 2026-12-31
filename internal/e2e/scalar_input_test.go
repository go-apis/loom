package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/purchases"
	purchasesgen "github.com/go-apis/loom/internal/e2e/purchases/loomgen"
)

// TestProductGapG70 gives a hand-written mutation the same arguments written
// in the query and as variables: a Map is the same Go value, and an Int or a
// Long that does not fit is refused by the argument's name.
func TestProductGapG70(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := openScalars(t, store)
		t.Run("Map", f.maps)
		t.Run("MapRefused", f.mapRefused)
		t.Run("Whole", f.whole)
		t.Run("WholeRefused", f.wholeRefused)
		t.Run("Defaults", f.defaults)
	})
}

type scalarsFixture struct {
	gateway http.Handler
	given   []map[string]any // to the resolver, for each time it ran
}

func openScalars(t *testing.T, store e2e.ResourceStore) *scalarsFixture {
	t.Helper()
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: purchases.NewRegistry(purchases.Hooks{}), Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	f := &scalarsFixture{}
	resolve := func(_ context.Context, args map[string]any) (any, error) {
		f.given = append(f.given, maps.Clone(args))
		return "ok", nil
	}
	args := map[string]string{"state": "Map", "states": "[Map!]", "amount": "Long", "amounts": "[Long!]", "count": "Int", "counts": "[Int!]", "line": "PurchaseLineInput"}
	supplied := func(context.Context, *loomgql.Write) error { return nil }
	f.gateway, err = loomgql.New(loomgql.Config{
		Services:  []*loom.Client{cli},
		Mutations: []loomgql.Mutation{{Command: "PlacePurchase", Prepare: supplied}, {Command: "ReassignPurchase", Prepare: supplied}},
		Inputs:    []any{purchasesgen.PurchaseLine{}},
		Fields: []loomgql.Field{
			{On: "Mutation", Name: "keep", Returns: "String", Args: args, Resolve: resolve},
			{On: "Query", Name: "kept", Returns: "String", Args: args, Resolve: resolve},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// ask answers the errors' messages, and what the resolver was given: nil when
// it did not run.
func (f *scalarsFixture) ask(t *testing.T, query, vars string) (string, map[string]any) {
	t.Helper()
	q, _ := json.Marshal(query)
	return f.send(t, httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(fmt.Sprintf(`{"query":%s,"variables":%s}`, q, vars))))
}

func (f *scalarsFixture) send(t *testing.T, r *http.Request) (string, map[string]any) {
	t.Helper()
	f.given = nil
	w := httptest.NewRecorder()
	f.gateway.ServeHTTP(w, r)
	raw, _ := io.ReadAll(w.Body)
	var res struct{ Errors []struct{ Message string } }
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("%s: %v", raw, err)
	}
	var messages []string
	for _, e := range res.Errors {
		messages = append(messages, e.Message)
	}
	if len(f.given) == 0 {
		return strings.Join(messages, "\n"), nil
	}
	return strings.Join(messages, "\n"), f.given[0]
}

// forms is one argument in each form it can be sent in.
func (f *scalarsFixture) forms(t *testing.T, typ, arg, literal, variable string, check func(how, refused string, given map[string]any)) {
	t.Helper()
	refused, given := f.ask(t, fmt.Sprintf(`mutation { keep(%s: %s) }`, arg, literal), `{}`)
	check("a literal", refused, given)
	refused, given = f.ask(t, fmt.Sprintf(`mutation($v: %s) { keep(%s: $v) }`, typ, arg), `{"v":`+variable+`}`)
	check("a variable", refused, given)
	refused, given = f.send(t, httptest.NewRequest(http.MethodGet, "/graphql?query="+url.QueryEscape(fmt.Sprintf(`query($v: %s) { kept(%s: $v) }`, typ, arg))+"&variables="+url.QueryEscape(`{"v":`+variable+`}`), nil))
	check("a variable in the URL", refused, given)
}

func (f *scalarsFixture) maps(t *testing.T) {
	nested := map[string]any{"name": "x", "on": true, "n": 5.0, "part": 1.5, "big": int64(9007199254740993), "none": nil,
		"in":   map[string]any{"deep": map[string]any{"list": []any{1.0, "a", map[string]any{"k": "v"}, []any{false}}}},
		"list": []any{map[string]any{"a": []any{}}, map[string]any{}, nil}}
	const literal = `{name: "x", on: true, n: 5, part: 1.5, big: 9007199254740993, none: null, in: {deep: {list: [1, "a", {k: "v"}, [false]]}}, list: [{a: []}, {}, null]}`
	const variable = `{"name":"x","on":true,"n":5,"part":1.5,"big":9007199254740993,"none":null,"in":{"deep":{"list":[1,"a",{"k":"v"},[false]]}},"list":[{"a":[]},{},null]}`
	for _, c := range []struct {
		typ, arg, literal, variable string
		want                        any
	}{
		{"Map", "state", `{name: "x"}`, `{"name":"x"}`, map[string]any{"name": "x"}},
		{"Map", "state", `{}`, `{}`, map[string]any{}},
		{"Map", "state", literal, variable, nested},
		{"[Map!]", "states", `[{name: "x"}, ` + literal + `]`, `[{"name":"x"},` + variable + `]`, []any{map[string]any{"name": "x"}, nested}},
	} {
		f.forms(t, c.typ, c.arg, c.literal, c.variable, func(how, refused string, given map[string]any) {
			if refused != "" || !reflect.DeepEqual(given, map[string]any{c.arg: c.want}) {
				t.Errorf("%s %s: the resolver was given %#v (%s); want %#v", how, c.literal, given, refused, c.want)
			}
		})
	}
	// and a variable's default is a literal
	if refused, given := f.ask(t, `mutation($v: Map = `+literal+`) { keep(state: $v) }`, `{}`); !reflect.DeepEqual(given, map[string]any{"state": nested}) {
		t.Errorf("a default: the resolver was given %#v (%s)", given, refused)
	}
}

// What a literal cannot be converted from is refused, not handed on.
func (f *scalarsFixture) mapRefused(t *testing.T) {
	for _, literal := range []string{`{name: $v}`, `{in: [{name: $v}]}`, `{name: word}`} {
		if refused, given := f.ask(t, `mutation($v: String) { keep(state: `+literal+`) }`, `{"v":"x"}`); !strings.Contains(refused, `"state"`) || given != nil {
			t.Errorf("%s: the resolver was given %#v (%s)", literal, given, refused)
		}
	}
}

func (f *scalarsFixture) whole(t *testing.T) {
	for _, c := range []struct {
		typ, arg, value string
		want            any
	}{
		{"Long", "amount", `900`, int64(900)}, {"Long", "amount", `-9223372036854775808`, int64(-9223372036854775808)},
		{"Long", "amount", `9223372036854775807`, int64(9223372036854775807)}, {"Long", "amount", `0`, int64(0)},
		{"Long", "amount", `900.0`, int64(900)}, {"Long", "amount", `9e2`, int64(900)}, {"Long", "amount", `"900"`, int64(900)},
		// a float64 would make another number of these
		{"Long", "amount", `1152921504606847000.0`, int64(1152921504606847000)}, {"Long", "amount", `9007199254740993.0`, int64(9007199254740993)},
		{"Long", "amount", `-9223372036854775808.0`, int64(-9223372036854775808)}, {"Long", "amount", `1.152921504606847e18`, int64(1152921504606847000)},
		{"[Long!]", "amounts", `[1, 2]`, []any{int64(1), int64(2)}},
		{"Int", "count", `2147483647`, 2147483647}, {"Int", "count", `-2147483648`, -2147483648},
	} {
		f.forms(t, c.typ, c.arg, c.value, c.value, func(how, refused string, given map[string]any) {
			if refused != "" || !reflect.DeepEqual(given, map[string]any{c.arg: c.want}) {
				t.Errorf("%s %s %s: the resolver was given %#v (%s); want %#v", c.typ, how, c.value, given, refused, c.want)
			}
		})
	}
}

func (f *scalarsFixture) wholeRefused(t *testing.T) {
	for _, c := range []struct {
		typ, arg string
		values   []string
	}{
		// the third is 1 to a float64
		{"Long", "amount", []string{`900.5`, `-0.5`, `1.00000000000000000001`, `1e-1`, `9223372036854775808`, `-9223372036854775809`, `1e19`, `1e400`, `-9223372036854776000`, `9223372036854776000`, `-9.223372036854776e18`, `9223372036854775808.0`, `"900.5"`}},
		{"[Long!]", "amounts", []string{`[1, 900.5]`, `[9223372036854775808]`, `900.5`}},
		{"Int", "count", []string{`900.5`, `-0.5`, `1.00000000000000000001`, `1e-1`, `2147483648`, `-2147483649`, `9223372036854775808`, `1e10`}},
		{"[Int!]", "counts", []string{`[1, 900.5]`, `[1, 2147483648]`, `2147483648`}},
	} {
		for _, value := range c.values {
			f.forms(t, c.typ, c.arg, value, value, func(how, refused string, given map[string]any) {
				if !strings.Contains(strings.ToLower(refused), fmt.Sprintf("argument %q", c.arg)) || given != nil {
					t.Errorf("%s %s %s: the resolver was given %#v; the error is %q", c.typ, how, value, given, refused)
				}
			})
		}
	}
	// a field of an input object, with the object and alone as the variable
	for _, value := range []string{`900.5`, `9223372036854775808`} {
		f.forms(t, "PurchaseLineInput", "line", `{sku: "a", quantity: `+value+`}`, `{"sku":"a","quantity":`+value+`}`, func(how, refused string, given map[string]any) {
			if !strings.Contains(strings.ToLower(refused), `argument "line"`) || !strings.Contains(refused, `"quantity"`) || given != nil {
				t.Errorf("%s: the resolver was given %#v; the error is %q", how, given, refused)
			}
		})
		if refused, given := f.ask(t, `mutation($v: Long!) { keep(line: {sku: "a", quantity: $v}) }`, `{"v":`+value+`}`); !strings.Contains(refused, `for argument "line.quantity"`) || given != nil {
			t.Errorf("the resolver was given %#v; the error is %q", given, refused)
		}
	}
	// every argument the variable is for, in fragments too, and in this operation only
	const query = `mutation A($v: Long) { ...F ...F } mutation B($v: Long) { keep(amounts: [$v]) } fragment F on Mutation { keep(amount: $v) two: keep(amount: $v, amounts: [$v]) }`
	q, _ := json.Marshal(query)
	r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(fmt.Sprintf(`{"query":%s,"operationName":"A","variables":{"v":0.5}}`, q)))
	if refused, given := f.send(t, r); !strings.Contains(refused, `Variable "$v" got invalid value 0.5 for arguments "amount", "amounts".`) || given != nil {
		t.Errorf("the resolver was given %#v; the error is %q", given, refused)
	}
}

func (f *scalarsFixture) defaults(t *testing.T) {
	for _, c := range []struct{ typ, arg, value string }{
		{"Long", "amount", `900.5`}, {"Long", "amount", `9223372036854775808`}, {"[Long!]", "amounts", `[900.5]`},
		{"Int", "count", `900.5`}, {"Int", "count", `2147483648`}, {"Int", "count", `9223372036854775808`},
	} {
		refused, given := f.ask(t, fmt.Sprintf(`mutation($v: %s = %s) { keep(%s: $v) }`, c.typ, c.value, c.arg), `{}`)
		if !strings.Contains(refused, fmt.Sprintf("for argument %q", c.arg)) || !strings.Contains(refused, `"$v"`) || given != nil {
			t.Errorf("%s = %s: the resolver was given %#v; the error is %q", c.typ, c.value, given, refused)
		}
	}
}
