package gen

import (
	"fmt"
	"strings"

	"github.com/go-apis/loom/schema"
)

// --- one file per declared read ---

// declaredRead is a read and the loomgen file it is rendered into.
type declaredRead struct {
	file string
	r    *schema.Read
}

// reads lists the declared reads in schema order, each with its file:
// <snake name>_read_gen.go, numbered when two names snake the same way.
func (g *generator) reads() []declaredRead {
	taken := map[string]bool{}
	var out []declaredRead
	for _, r := range g.s.Reads {
		base := toSnake(r.Name) + "_read"
		file := base
		for n := 2; taken[file]; n++ {
			file = fmt.Sprintf("%s_%d", base, n)
		}
		taken[file] = true
		out = append(out, declaredRead{file: file + "_gen.go", r: r})
	}
	return out
}

// readIface names a read's interface, its binding method on Impl and its
// implementation.
func readIface(r *schema.Read) string { return exported(r.Name) + "Read" }

func readArgs(r *schema.Read) string { return exported(r.Name) + "Args" }

// readMethod is the one method of a read's interface; pkg qualifies the
// generated types where it is written outside their package.
func readMethod(r *schema.Read, pkg string) string {
	if r.Page {
		return fmt.Sprintf("%s(ctx context.Context, rows []loom.ReadRow[%s%s], args *%s%s) ([]*%s%s, error)",
			exported(r.Name), pkg, r.Of, pkg, readArgs(r), pkg, r.Output)
	}
	return fmt.Sprintf("%s(ctx context.Context, row loom.ReadRow[%s%s], args *%s%s) (*%s%s, error)",
		exported(r.Name), pkg, r.Of, pkg, readArgs(r), pkg, r.Output)
}

// readFile renders one read's file: its arguments, the interface its
// implementation satisfies, its binding method on Impl, and an init that adds
// its definition to the registry.
func (g *generator) readFile(x declaredRead) string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	b.WriteString(`import (
	"context"
	"time"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

var (
	_ = time.Time{}
	_ = uuid.UUID{}
)

`)
	r := x.r
	iface, args := readIface(r), readArgs(r)
	fmt.Fprintf(&b, "// %s is what a caller of %s gives besides what loom gives every read.\n", args, r.Name)
	g.structDef(&b, args, r.Args)

	if r.Page {
		fmt.Fprintf(&b, "// %s makes %s's outputs, one for each row in their order.\n", iface, r.Name)
	} else {
		fmt.Fprintf(&b, "// %s makes %s's output of the row the caller named; nil is a row that\n// is not there.\n", iface, r.Name)
	}
	for _, line := range strings.Split(r.Doc, "\n") {
		if line != "" {
			b.WriteString("//\n// " + line + "\n")
		}
	}
	fmt.Fprintf(&b, "type %s interface {\n\t%s\n}\n\n", iface, readMethod(r, ""))
	bindMethod(&b, iface, fmt.Sprintf("the read %s's implementation", r.Name), iface, "read:"+r.Name)

	b.WriteString("func init() {\n")
	fmt.Fprintf(&b, "\tloomRegister(loomOwner{kind: \"read\", name: %q, bind: %q, register: func(impl Impl, h any, r *loom.Registry) {\n", r.Name, iface)
	b.WriteString("\t\tdef := &loom.ReadDef{\n")
	fmt.Fprintf(&b, "\t\t\tName: %q,\n\t\t\tOf: %q,\n", r.Name, r.Of)
	if len(r.Aliases) > 0 {
		fmt.Fprintf(&b, "\t\t\tAliases: %s,\n", stringSlice(r.Aliases))
	}
	if len(r.Roles) > 0 {
		fmt.Fprintf(&b, "\t\t\tRoles: %s,\n", stringSlice(r.Roles))
	}
	writeRules(&b, "\t\t\t", "Allow", r.Allow)
	if r.Page {
		b.WriteString("\t\t\tPage: true,\n")
	}
	if r.Max > 0 {
		fmt.Fprintf(&b, "\t\t\tMaxLimit: %d,\n", r.Max)
	}
	if r.Retain != "" {
		window, _ := r.Window() // Validate has parsed it
		fmt.Fprintf(&b, "\t\t\tRetainField: %q,\n\t\t\tRetain: %d, // %s\n", r.RetainField, int64(window), r.Retain)
	}
	if r.MissingError {
		b.WriteString("\t\t\tMissingError: true,\n")
	}
	if req := requiredFields(r.Args); len(req) > 0 {
		fmt.Fprintf(&b, "\t\t\tRequired: %s,\n", stringSlice(req))
	}
	writeDocs(&b, "\t\t\t", "Doc", r.Doc, "ArgDocs", r.Args)
	fmt.Fprintf(&b, "\t\t\tNewArgs: func() any { return &%s{} },\n\t\t\tNewOutput: func() any { return &%s{} },\n\t\t}\n", args, r.Output)
	run := "ReadOne"
	if r.Page {
		run = "ReadPage"
	}
	// nothing is bound under NewPartialRegistry: the definition has no Run
	fmt.Fprintf(&b, "\t\tif x, ok := h.(%s); ok {\n\t\t\tdef.Run = loom.%s(x.%s)\n\t\t}\n", iface, run, exported(r.Name))
	b.WriteString("\t\tr.Reads = append(r.Reads, def)\n\t}})\n}\n")
	return b.String()
}
