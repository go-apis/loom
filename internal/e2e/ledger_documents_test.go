package e2e_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"

	"github.com/go-apis/loom/contract"
	"github.com/go-apis/loom/gen"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

func booksSchema(t *testing.T) *schema.Schema {
	t.Helper()
	s, err := sdl.ParseDir("books/schema")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// testGatewayGraphQLDocument: what `loom graphql` writes of a ledger is what the gateway serves.
func testGatewayGraphQLDocument(t *testing.T, o *outside) {
	s := booksSchema(t)
	raw, err := gen.GraphQL(s)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parser.Parse(parser.ParseParams{Source: string(raw)})
	if err != nil {
		t.Fatal(err)
	}
	var typeOf func(ast.Type) string
	typeOf = func(t ast.Type) string {
		switch t := t.(type) {
		case *ast.NonNull:
			return typeOf(t.Type) + "!"
		case *ast.List:
			return "[" + typeOf(t.Type) + "]"
		default:
			return t.(*ast.Named).Name.Value
		}
	}
	ours := func(name string) bool {
		for _, l := range s.Ledgers {
			if strings.HasPrefix(name, strings.ToLower(l.Name[:1])+l.Name[1:]) || slices.ContainsFunc(l.Commands(), func(c *schema.Command) bool {
				return strings.EqualFold(c.Name, name) || strings.EqualFold(c.Name+"Input", name)
			}) {
				return true
			}
		}
		return strings.HasPrefix(name, "Ledger")
	}
	written, served := map[string]string{}, map[string]string{}
	line := func(into map[string]string, parent, name, out string, args []string) {
		if ours(parent) || ours(name) {
			slices.Sort(args)
			into[parent+"."+name] = "(" + strings.Join(args, ", ") + "): " + out
		}
	}
	for _, def := range doc.Definitions {
		switch def := def.(type) {
		case *ast.ObjectDefinition:
			for _, f := range def.Fields {
				var args []string
				for _, a := range f.Arguments {
					args = append(args, a.Name.Value+": "+typeOf(a.Type))
				}
				line(written, def.Name.Value, f.Name.Value, typeOf(f.Type), args)
			}
		case *ast.InputObjectDefinition:
			for _, f := range def.Fields {
				line(written, def.Name.Value, f.Name.Value, typeOf(f.Type), nil)
			}
		case *ast.ScalarDefinition:
			line(written, "scalar", def.Name.Value, "", nil)
		}
	}
	const ref = `type{kind name ofType{kind name ofType{kind name ofType{kind name}}}}`
	var answer struct {
		Data struct {
			Schema struct {
				Types []struct {
					Kind, Name string
					Fields     []struct {
						Name string
						Type map[string]any
						Args []struct {
							Name string
							Type map[string]any
						}
					}
					InputFields []struct {
						Name string
						Type map[string]any
					}
				}
			} `json:"__schema"`
		}
	}
	text := o.query("operator", `{__schema{types{kind name fields{name `+ref+` args{name `+ref+`}} inputFields{name `+ref+`}}}}`)
	if err := json.Unmarshal([]byte(text), &answer); err != nil {
		t.Fatal(err, text)
	}
	for _, def := range answer.Data.Schema.Types {
		if def.Kind == "SCALAR" {
			line(served, "scalar", def.Name, "", nil)
		}
		for _, f := range def.Fields {
			var args []string
			for _, a := range f.Args {
				args = append(args, a.Name+": "+sdlTypeRef(a.Type))
			}
			line(served, def.Name, f.Name, sdlTypeRef(f.Type), args)
		}
		for _, f := range def.InputFields {
			line(served, def.Name, f.Name, sdlTypeRef(f.Type), nil)
		}
	}
	for name := range maps.Keys(written) {
		if served[name] == "" {
			t.Errorf("%s%s is written and not served", name, written[name])
		}
	}
	for name, is := range served {
		if written[name] != is {
			t.Errorf("%s is served as %s and written as %s", name, is, written[name])
		}
	}
	for name, want := range map[string]string{
		"Query.payoutsPayeeBalance":  "(id: UUID!, namespace: Namespace!, unit: String!): LedgerBalance!",
		"Query.creditsSalesBalance":  "(namespace: Namespace!, unit: String): LedgerBalance!",
		"Mutation.returnPayouts":     "(input: ReturnPayoutsInput!): DispatchResult!",
		"ReturnPayoutsInput.amount":  "(): LedgerAmount!",
		"PostReceiveInput.line":      "(): LedgerInteger",
		"Query.wagesWorkerPaidTotal": "(id: UUID!, namespace: Namespace!, unit: String!, year: Int!): LedgerTotal!",
	} {
		if written[name] != want {
			t.Errorf("%s is written as %q, want %q", name, written[name], want)
		}
	}
	for _, closed := range []string{"Mutation.postFee", "Mutation.failPayouts", "PostFeeInput.amount"} {
		if written[closed] != "" {
			t.Errorf("%s is written, and nobody may give that command", closed)
		}
	}
}

// testGatewayHTTPDocument: what `loom openapi` writes of a ledger is what the HTTP API answers.
func testGatewayHTTPDocument(t *testing.T, o *outside) {
	raw, err := gen.OpenAPI(booksSchema(t))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths map[string]map[string]struct {
			Parameters []struct {
				Name     string
				In       string
				Required bool
			}
			Responses map[string]struct {
				Content map[string]struct{ Schema map[string]any }
			}
		}
		Components struct{ Schemas map[string]map[string]any }
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	// fits is the part of JSON Schema that the document uses
	var fits func(at string, s map[string]any, v any)
	fits = func(at string, s map[string]any, v any) {
		if ref, ok := s["$ref"].(string); ok {
			s = doc.Components.Schemas[strings.TrimPrefix(ref, "#/components/schemas/")]
			if s == nil {
				t.Fatalf("%s: there is no %s", at, ref)
			}
		}
		kind := map[string]reflect.Kind{"object": reflect.Map, "array": reflect.Slice, "string": reflect.String, "integer": reflect.Float64}[fmt.Sprint(s["type"])]
		if kind != reflect.ValueOf(v).Kind() {
			t.Errorf("%s is %v, and the document has %v", at, v, s)
			return
		}
		switch v := v.(type) {
		case []any:
			for i, item := range v {
				fits(fmt.Sprintf("%s[%d]", at, i), s["items"].(map[string]any), item)
			}
		case map[string]any:
			props, _ := s["properties"].(map[string]any)
			required, _ := s["required"].([]any)
			for _, name := range required {
				if _, has := v[name.(string)]; !has {
					t.Errorf("%s has no %s: %v", at, name, v)
				}
			}
			for name, item := range v {
				if of, ok := props[name].(map[string]any); ok {
					fits(at+"."+name, of, item)
				} else if props != nil {
					t.Errorf("%s has %s, which is not in the document", at, name)
				}
			}
		}
	}

	pending, back, worker := pay(o.org, o.payee, 5), pay(o.org, o.payee, 7), uuid.New()
	o.must(pending, back, purchase(o.buyer, 9))
	o.must(settle(back.TransferID))
	o.must(giveBack(back.TransferID, 1))
	o.exec(`UPDATE loom_ledger_accounts SET minimum=100 WHERE ledger='Credits' AND account='customer'`)
	ids := map[string]uuid.UUID{"org": o.org, "payee": o.payee, "customer": o.buyer, "worker": worker}
	read := 0
	for path, methods := range doc.Paths {
		get, ok := methods["get"]
		if !ok || !strings.HasPrefix(path, "/ledgers/") {
			continue
		}
		read++
		parts := strings.Split(path, "/")
		query := []string{}
		for _, p := range get.Parameters {
			if !p.Required || p.In != "query" {
				continue
			}
			value := map[string]string{"namespace": "eu", "unit": "USD", "year": "2025"}[p.Name]
			if p.Name == "id" {
				id, known := ids[parts[4]]
				if !known {
					id = uuid.New()
				}
				value = id.String()
			}
			if value == "" {
				t.Fatalf("%s wants %s, which this test does not know", path, p.Name)
			}
			query = append(query, p.Name+"="+value)
		}
		url := strings.Replace(path, "{id}", back.TransferID.String(), 1) + "?" + strings.Join(query, "&")
		status, body := o.http(o.rest, "operator", http.MethodGet, url, "")
		answer, documented := get.Responses[fmt.Sprint(status)]
		if want := map[bool]int{true: 200, false: 404}[!strings.Contains(path, "/transfers/") || parts[2] == "Payouts"]; !documented || status != want {
			t.Errorf("%s: got %d %s", url, status, body)
			continue
		}
		var v any
		if err := json.Unmarshal([]byte(body), &v); err != nil {
			t.Fatal(err)
		}
		if items, is := v.(map[string]any)["items"].([]any); is && len(items) == 0 && (parts[2] == "Payouts" && (parts[4] == "org" || parts[4] == "payee") || len(parts) == 3) {
			t.Errorf("%s: nothing to compare", url)
		}
		fits(path, answer.Content["application/json"].Schema, v)
	}
	if read < 30 {
		t.Errorf("only %d reads are in the document", read)
	}

	// a command has the fields that the document asks for, and answers what it says
	post := doc.Paths["/commands/PostPay"]["post"]
	var body map[string]any
	if err := json.Unmarshal([]byte(o.payBody(pending.TransferID, `"6"`)), &body); err != nil {
		t.Fatal(err)
	}
	fits("PostPay", doc.Components.Schemas["PostPayCommand"], body)
	status, text := o.http(o.rest, "finance", http.MethodPost, "/commands/PostPay", o.payBody(pending.TransferID, `"6"`))
	var refusal any
	if err := json.Unmarshal([]byte(text), &refusal); err != nil || status != http.StatusConflict {
		t.Fatal(status, text, err)
	}
	fits("a refusal", post.Responses["409"].Content["application/json"].Schema, refusal)
	if doc.Paths["/commands/PostFee"] != nil {
		t.Error("PostFee is in the document, and nobody outside may give it")
	}
}

// testGatewayAccess: the access document and the contract of a gateway tell what a ledger asks.
func testGatewayAccess(t *testing.T, o *outside) {
	raw, err := gen.Access(booksSchema(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"payoutsOrgBalance", "payoutsPayeeStatement", "wagesWorkerPaidTotal", "creditsTransfer", "postPay", "returnPayouts",
		"These commands of a ledger are for the service itself, and the gateway does not have them: `FailCredits`,", "`PostFee`"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("the access document does not have %q:\n%s", want, raw)
		}
	}
	o.must(purchase(o.buyer, 5))
	suite := contract.Suite{Gateway: o.gateway, Namespaces: []string{"eu"}}
	for _, who := range []string{"finance", "clerk", "payee"} {
		suite.Principals = append(suite.Principals, contract.Principal{Name: who, Access: o.who[who]})
	}
	got, err := suite.Observe(loomgql.WithAccess(t.Context(), loomgql.Access{}))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"payoutsOrgBalance": "finance", "payoutsPayeeBalance": "finance payee", "creditsSalesBalance": "finance clerk payee", "postPay": "finance clerk", "returnPayouts": "finance",
	} {
		var may []string
		for _, p := range suite.Principals {
			if op := got.Operations[name]; op != nil && op.Allowed[p.Name] {
				may = append(may, p.Name)
			}
		}
		if strings.Join(may, " ") != want {
			t.Errorf("%s is for %v, want %s", name, may, want)
		}
	}
}
