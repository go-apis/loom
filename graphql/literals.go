package graphql

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/graphql-go/graphql/language/source"
	"github.com/graphql-go/graphql/language/visitor"
)

// graphql-go v0.8.1 misreads three literals that are right in a variable. null
// is a syntax error to it, a character escaped as a surrogate pair
// (\ud83d\ude00) is two broken ones, and an Int may be past 32 bits. So a
// request is parsed and validated here. The first two are put right in the
// tree, found by where they stand in the query: a null is parsed as another
// name of its length, which leaves every location as it was, and is then an
// ast.EnumValue called "null", which the parser itself never answers. The last
// is refused.

// nullName is what a null is parsed as. A query may have the name as well:
// that one stands elsewhere.
const nullName = "_nul"

// parseLiterals parses a request.
func parseLiterals(query string) (*ast.Document, error) {
	nulls, pairs := misread(query)
	if len(nulls) > 0 {
		text := []byte(query)
		for at := range nulls {
			copy(text[at:], nullName)
		}
		query = string(text)
	}
	doc, err := parser.Parse(parser.ParseParams{
		Source: source.NewSource(&source.Source{Body: []byte(query), Name: "GraphQL request"}),
	})
	if err != nil || len(nulls)+len(pairs) == 0 {
		return doc, err
	}
	visitor.Visit(doc, &visitor.VisitorOptions{Enter: func(p visitor.VisitFuncParams) (string, any) {
		switch v := p.Node.(type) {
		case *ast.EnumValue:
			if nulls[v.Loc.Start] {
				v.Value = "null"
			}
		case *ast.StringValue:
			if text, ok := pairs[v.Loc.Start]; ok {
				v.Value = text
			}
		}
		return visitor.ActionNoChange, nil
	}}, nil)
	return doc, nil
}

func isNull(v ast.Value) bool {
	e, ok := v.(*ast.EnumValue)
	return ok && e.Value == "null"
}

// misread is where query writes null as a value, and where a string with a
// surrogate escape begins, with the text it is. Values stand in parentheses
// only, and there a null before a colon, or after a $ or an @, is a name.
func misread(query string) (nulls map[int]bool, pairs map[int]string) {
	if !strings.Contains(query, "null") && !hasSurrogate(query) {
		return nil, nil
	}
	nulls, pairs = map[int]bool{}, map[int]string{}
	depth, before := 0, byte(0)
	for i := skipIgnored(query, 0); i < len(query); i = skipIgnored(query, i) {
		c := query[i]
		switch {
		case c == '"':
			start := i
			i = skipString(query, i)
			if text := query[start:i]; hasSurrogate(text) && !strings.HasPrefix(text, `"""`) {
				// JSON has the same escapes, but no tab as it is
				var read string
				if json.Unmarshal([]byte(strings.ReplaceAll(text, "\t", `\t`)), &read) == nil {
					pairs[start] = read
				}
			}
		case isNameByte(c):
			start := i
			for i < len(query) && isNameByte(query[i]) {
				i++
			}
			if query[start:i] == "null" && depth > 0 && before != '$' && before != '@' {
				if next := skipIgnored(query, i); next == len(query) || query[next] != ':' {
					nulls[start] = true
				}
			}
		default:
			if c == '(' {
				depth++
			} else if c == ')' {
				depth--
			}
			i++
		}
		before = c
	}
	return nulls, pairs
}

func hasSurrogate(text string) bool {
	return strings.Contains(text, `\ud`) || strings.Contains(text, `\uD`)
}

func isNameByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// skipIgnored is the first byte from i on that is no space, comma or comment.
func skipIgnored(query string, i int) int {
	for ; i < len(query); i++ {
		switch query[i] {
		case ' ', '\t', '\n', '\r', ',':
		case '#':
			for i+1 < len(query) && query[i+1] != '\n' && query[i+1] != '\r' {
				i++
			}
		default:
			return i
		}
	}
	return i
}

// skipString is the byte after the string that opens at i.
func skipString(query string, i int) int {
	quote := `"`
	if strings.HasPrefix(query[i:], `"""`) {
		quote = `"""`
	}
	for i += len(quote); i < len(query); i++ {
		if strings.HasPrefix(query[i:], quote) {
			return i + len(quote)
		}
		if query[i] == '\\' {
			if quote == `"` {
				i++
			} else if strings.HasPrefix(query[i+1:], quote) {
				i += len(quote)
			}
		}
	}
	return len(query)
}

// do is gql.Do, with the literals of the query put right.
func do(p gql.Params) *gql.Result {
	doc, err := parseLiterals(p.RequestString)
	if errs := validLiterals(&p.Schema, doc, err); len(errs) > 0 {
		return &gql.Result{Errors: errs}
	}
	return gql.Execute(gql.ExecuteParams{Schema: p.Schema, Root: p.RootObject, AST: doc,
		OperationName: p.OperationName, Args: p.VariableValues, Context: p.Context})
}

// subscribe is gql.Subscribe for the same.
func subscribe(p gql.Params) chan *gql.Result {
	doc, err := parseLiterals(p.RequestString)
	if errs := validLiterals(&p.Schema, doc, err); len(errs) > 0 {
		refused := make(chan *gql.Result, 1)
		refused <- &gql.Result{Errors: errs}
		close(refused)
		return refused
	}
	return gql.ExecuteSubscription(gql.ExecuteParams{Schema: p.Schema, Root: p.RootObject, AST: doc,
		OperationName: p.OperationName, Args: p.VariableValues, Context: p.Context})
}

// validLiterals validates a parsed request, and leaves it as graphql-go has to
// execute it. A null for something nullable is what a variable's is: not
// given. One within a Map or JSON literal is that scalar's to read, and any
// other is of the wrong type.
func validLiterals(schema *gql.Schema, doc *ast.Document, err error) []gqlerrors.FormattedError {
	if err != nil {
		errs := gqlerrors.FormatErrors(err)
		for i := range errs { // it quotes the query
			errs[i].Message = strings.ReplaceAll(errs[i].Message, nullName, "null")
		}
		return errs
	}
	// graphql-go has no word for a null item either, but executes one
	long, restore := dropNulls(schema, doc)
	defer restore()
	errs := gql.ValidateDocument(schema, doc, nil).Errors
	nameDefaults(doc, errs)
	return append(errs, gqlerrors.FormatErrors(long...)...)
}

// nameDefaults adds to each error about a variable's default what it leaves
// out: the argument the variable is for.
func nameDefaults(doc *ast.Document, errs []gqlerrors.FormattedError) {
	if len(errs) == 0 {
		return
	}
	places := map[ast.Node]string{}
	for _, op := range operations(doc, "") {
		used := usedFor(doc, op)
		for _, def := range op.VariableDefinitions {
			if def.DefaultValue != nil {
				places[def.DefaultValue] = used[def.Variable.Name.Value]
			}
		}
	}
	for i := range errs {
		raised, ok := errs[i].OriginalError().(*gqlerrors.Error)
		if !ok || len(raised.Nodes) != 1 {
			continue
		}
		if place := places[raised.Nodes[0]]; place != "" {
			errs[i].Message += "\nThe variable is" + place + "."
		}
	}
}

// dropNulls takes the nulls out of doc that stand for something nullable, and
// answers what puts those of lists back. On the way it finds each Int past the
// 32 bits it has.
func dropNulls(schema *gql.Schema, doc *ast.Document) (long []error, restore func()) {
	info := gql.NewTypeInfo(&gql.TypeInfoConfig{Schema: schema})
	nullable := func() bool {
		t := info.InputType()
		_, required := t.(*gql.NonNull)
		return t != nil && !required
	}
	dropped := map[ast.Node]bool{}
	var drop, undo []func()
	var op *ast.OperationDefinition
	var used map[string]string // of op, once it is asked for
	// what the value being visited is for: an argument, or else a variable
	argument, variable := "", ""
	place := func() string {
		if variable == "" {
			return fmt.Sprintf(" for argument %q", argument)
		}
		if used == nil {
			used = usedFor(doc, op)
		}
		return fmt.Sprintf(" for variable \"$%s\"%s", variable, used[variable])
	}
	args := func(of *[]*ast.Argument) {
		drop = append(drop, func() { *of = without(*of, func(a *ast.Argument) bool { return dropped[a] }) })
	}
	visitor.Visit(doc, visitor.VisitWithTypeInfo(info, &visitor.VisitorOptions{Enter: func(p visitor.VisitFuncParams) (string, any) {
		switch node := p.Node.(type) {
		case *ast.OperationDefinition:
			op, used = node, nil
		case *ast.Field:
			args(&node.Arguments)
		case *ast.Directive:
			args(&node.Arguments)
		case *ast.Argument:
			argument, variable = node.Name.Value, ""
			dropped[node] = isNull(node.Value) && nullable()
		case *ast.IntValue:
			if gql.GetNamed(info.InputType()) == gql.Named(gql.Int) {
				if _, err := strconv.ParseInt(node.Value, 10, 32); err != nil {
					long = append(long, gqlerrors.NewError(fmt.Sprintf("Expected type %q%s, found %s, which is past its 32 bits.", "Int", place(), node.Value),
						[]ast.Node{node}, "", nil, []int{}, nil))
				}
			}
		case *ast.ObjectValue:
			drop = append(drop, func() {
				node.Fields = without(node.Fields, func(f *ast.ObjectField) bool { return dropped[f] })
			})
		case *ast.ObjectField:
			dropped[node] = isNull(node.Value) && nullable()
		case *ast.VariableDefinition:
			variable = node.Variable.Name.Value
			if isNull(node.DefaultValue) && nullable() {
				drop = append(drop, func() { node.DefaultValue = nil })
			}
		case *ast.ListValue:
			// a list in a list would be executed as a list of one null
			if _, nested := info.InputType().(*gql.List); nullable() && !nested {
				items := node.Values
				drop = append(drop, func() { node.Values = without(items, isNull) })
				undo = append(undo, func() { node.Values = items })
			}
		}
		return visitor.ActionNoChange, nil
	}}), nil)
	for _, f := range drop {
		f()
	}
	return long, func() {
		for _, f := range undo {
			f()
		}
	}
}

// without is a copy of from that leaves out what gone says.
func without[T any](from []T, gone func(T) bool) []T {
	var kept []T
	for _, v := range from {
		if !gone(v) {
			kept = append(kept, v)
		}
	}
	return kept
}
