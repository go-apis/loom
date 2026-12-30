package graphql

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	gql "github.com/graphql-go/graphql"
)

// SDL is the composed schema of a handler New returned, in GraphQL's own
// schema language: every service's part, the joins between them and the
// hand-written Config.Fields, with their descriptions. It is what a client
// generator, a linter or a check for breaking changes reads, with no server
// to introspect:
//
//	sdl, err := graphql.SDL(gateway)
//	os.WriteFile("schema.graphql", sdl, 0o644)
//
// The same gateway gives the same bytes. Who may run what is not in it:
// OpenAPI says so for the operations REST serves. `loom graphql` writes one
// service's own fragment, which has no runtime field in it.
func SDL(gatewayHandler http.Handler) ([]byte, error) {
	h, ok := gatewayHandler.(*handler)
	if !ok {
		return nil, fmt.Errorf("graphql: SDL takes the handler New returned")
	}
	var b strings.Builder
	types := h.schema.TypeMap()
	for _, name := range sortedNames(types) {
		if strings.HasPrefix(name, "__") {
			continue
		}
		switch t := types[name].(type) {
		case *gql.Scalar:
			switch name {
			case "String", "Int", "Float", "Boolean", "ID":
				continue
			}
			sdlDoc(&b, "", t.Description())
			fmt.Fprintf(&b, "scalar %s\n\n", name)
		case *gql.Enum:
			sdlDoc(&b, "", t.Description())
			fmt.Fprintf(&b, "enum %s {\n", name)
			values := map[string]string{}
			for _, v := range t.Values() {
				values[v.Name] = v.Description
			}
			for _, v := range sortedNames(values) {
				sdlDoc(&b, "  ", values[v])
				fmt.Fprintf(&b, "  %s\n", v)
			}
			b.WriteString("}\n\n")
		case *gql.InputObject:
			sdlDoc(&b, "", t.Description())
			fmt.Fprintf(&b, "input %s {\n", name)
			fields := t.Fields()
			for _, f := range sortedNames(fields) {
				in := fields[f]
				sdlDoc(&b, "  ", in.Description())
				fmt.Fprintf(&b, "  %s: %s%s\n", f, in.Type, sdlDefault(in.DefaultValue))
			}
			b.WriteString("}\n\n")
		case *gql.Object:
			sdlDoc(&b, "", t.Description())
			fmt.Fprintf(&b, "type %s {\n", name)
			fields := t.Fields()
			for _, f := range sortedNames(fields) {
				sdlDoc(&b, "  ", fields[f].Description)
				fmt.Fprintf(&b, "  %s%s: %s\n", f, sdlArgs(fields[f].Args), fields[f].Type)
			}
			b.WriteString("}\n\n")
		default:
			return nil, fmt.Errorf("graphql: SDL: %s is a %T", name, t)
		}
	}
	return []byte(strings.TrimSuffix(b.String(), "\n")), nil
}

// sdlArgs is a field's arguments: on its line, or one to a line when any has
// a description.
func sdlArgs(args []*gql.Argument) string {
	if len(args) == 0 {
		return ""
	}
	byName, said := map[string]*gql.Argument{}, false
	for _, a := range args {
		byName[a.Name()] = a
		said = said || a.Description() != ""
	}
	var b strings.Builder
	b.WriteString("(")
	for i, name := range sortedNames(byName) {
		a := byName[name]
		if said {
			b.WriteString("\n")
			sdlDoc(&b, "    ", a.Description())
			b.WriteString("    ")
		} else if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%s: %s%s", name, a.Type, sdlDefault(a.DefaultValue))
	}
	if said {
		b.WriteString("\n  ")
	}
	b.WriteString(")")
	return b.String()
}

func sdlDefault(v any) string {
	if v == nil {
		return ""
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return " = " + string(raw)
}

// sdlDoc writes a description above what it describes.
func sdlDoc(b *strings.Builder, indent, doc string) {
	doc = strings.TrimSpace(doc)
	if doc == "" {
		return
	}
	fmt.Fprintf(b, "%s\"\"\"\n", indent)
	for _, line := range strings.Split(strings.ReplaceAll(doc, `"""`, `\"""`), "\n") {
		b.WriteString(strings.TrimRight(indent+line, " \t\r") + "\n")
	}
	fmt.Fprintf(b, "%s\"\"\"\n", indent)
}
