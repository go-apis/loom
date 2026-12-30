package gen

import (
	"fmt"
	"strings"

	"github.com/go-apis/loom/schema"
)

// --- declared reads in the SDL ---

// readOutputs is the types a declared read answers, with every type nested in
// them, and which of them are the rows of a page.
func readOutputs(s *schema.Schema) (all, pages map[string]bool) {
	all, pages = map[string]bool{}, map[string]bool{}
	var walk func(pl *schema.Payload)
	reach := func(name string) {
		if t := s.FindType(name); t != nil && !all[name] {
			all[name] = true
			walk(t.Payload)
		}
	}
	walk = func(pl *schema.Payload) {
		if pl == nil {
			return
		}
		reach(pl.Ref)
		walk(pl.Items)
		for _, f := range pl.Properties {
			walk(f)
		}
	}
	for _, r := range s.Reads {
		reach(r.Output)
		if r.Page {
			pages[r.Output] = true
		}
	}
	return all, pages
}

// gqlReadInputs writes what a page takes in anyOf, once a read is a page.
func gqlReadInputs(b *strings.Builder, s *schema.Schema) {
	if _, pages := readOutputs(s); len(pages) == 0 {
		return
	}
	b.WriteString(`enum ReadOp {
  EQ
  IN
  HAS
}

input ReadCondition {
  field: String!
  op: ReadOp!
  values: [String!]!
  not: Boolean
}

input ReadGroup {
  all: [ReadCondition!]!
}

`)
}

// gqlReadType writes the type a read answers, with what the schema says of it.
func gqlReadType(b *strings.Builder, t *schema.NamedType, page bool, enums map[string]bool) {
	gqlDoc(b, "", t.Doc)
	fmt.Fprintf(b, "type %s {\n", t.Name)
	for _, field := range sortedFieldNames(t.Payload) {
		pl := t.Payload.Properties[field]
		gqlDoc(b, "  ", pl.Doc)
		fmt.Fprintf(b, "  %s: %s\n", gqlFieldName(field), gqlFieldType(pl, t.Payload, field, "", enums))
	}
	if page {
		b.WriteString("  cursor: String\n")
	}
	b.WriteString("}\n\n")
}

// gqlReads is the root field of each read and of each of its aliases.
func gqlReads(s *schema.Schema, enums map[string]bool) []string {
	var out []string
	for _, r := range s.Reads {
		args := []string{"namespace: Namespace!"}
		answer := r.Output
		switch {
		case r.Page:
			args = append(args, "where: [FilterInput!]", "anyOf: [ReadGroup!]")
			if r.Retain == "" {
				args = append(args, "order: String")
			}
			args = append(args, "limit: Int", "after: String")
			answer = "[" + r.Output + "!]!"
		default:
			args = append(args, gqlIdentity(r.Of, readKey(s, r.Of)))
		}
		for _, field := range sortedFieldNames(r.Args) {
			args = append(args, fmt.Sprintf("%s: %s", gqlFieldName(field), gqlFieldType(r.Args.Properties[field], r.Args, field, "Input", enums)))
		}
		for i, name := range append([]string{r.Name}, r.Aliases...) {
			doc := r.Doc
			if i > 0 {
				doc = strings.TrimSpace("Another name of " + r.Name + ". " + doc)
			}
			var b strings.Builder
			gqlDoc(&b, "  ", doc)
			fmt.Fprintf(&b, "  %s(%s): %s%s", name, strings.Join(args, ", "), answer, rolesDirective(r.Roles))
			out = append(out, b.String())
		}
	}
	return out
}

// readKey is the natural key of what a read starts at.
func readKey(s *schema.Schema, of string) []string {
	for _, a := range s.Aggregates {
		if a.Name == of {
			return a.Key
		}
	}
	for _, r := range s.Records {
		if r.Name == of {
			return r.Key
		}
	}
	return nil
}

// gqlDoc writes a description above what it describes, nothing for none.
func gqlDoc(b *strings.Builder, indent, doc string) {
	if doc == "" {
		return
	}
	doc = strings.ReplaceAll(doc, `"""`, `\"""`)
	fmt.Fprintf(b, "%s\"\"\"\n", indent)
	for _, line := range strings.Split(doc, "\n") {
		fmt.Fprintf(b, "%s\n", strings.TrimRight(indent+line, " "))
	}
	fmt.Fprintf(b, "%s\"\"\"\n", indent)
}
