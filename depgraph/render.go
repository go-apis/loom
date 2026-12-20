package depgraph

import (
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
)

func (n Node) label() string {
	label := n.ID
	if n.Published {
		label += " [published]"
	}
	if n.Retired {
		label += " [retired]"
	}
	if n.Unresolved != "" {
		label += " [unresolved: " + n.Unresolved + "]"
	}
	return label
}

// Write renders the graph in human, json or mermaid format.
func (g Graph) Write(out io.Writer, format string) error {
	var b strings.Builder
	switch format {
	case "json":
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(g)
	case "human":
		for _, n := range g.Nodes {
			fmt.Fprintf(&b, "%q\n", n.label())
		}
		for _, e := range g.Edges {
			fmt.Fprintf(&b, "%q -- %q --> %q\n", e.From, e.Kind, e.To)
		}
		for _, group := range g.Cycles {
			fmt.Fprintf(&b, "Dependency cycle: %q\n", group)
		}
		for _, group := range g.ServiceCycles {
			fmt.Fprintf(&b, "Service cycle: %q\n", group)
		}
	case "mermaid":
		b.WriteString("flowchart LR\n")
		ids := map[string]int{}
		cycles := groupNumbers(g.Cycles)
		services := groupNumbers(g.ServiceCycles)
		for i, n := range g.Nodes {
			ids[n.ID] = i
			label := n.label()
			if group := cycles[n.ID]; group != 0 {
				label += fmt.Sprintf(" (dependency cycle %d)", group)
			}
			if group := services[n.Service]; group != 0 {
				label += fmt.Sprintf(" (service cycle %d)", group)
			}
			fmt.Fprintf(&b, "  n%d[\"%s\"]\n", i, mermaidLabel(label))
		}
		for _, e := range g.Edges {
			fmt.Fprintf(&b, "  n%d -->|\"%s\"| n%d\n", ids[e.From], mermaidLabel(e.Kind), ids[e.To])
		}
	default:
		return fmt.Errorf("unknown graph format %q (use human, json or mermaid)", format)
	}
	_, err := io.WriteString(out, b.String())
	return err
}

func groupNumbers(groups [][]string) map[string]int {
	num := map[string]int{}
	for i, group := range groups {
		for _, v := range group {
			num[v] = i + 1
		}
	}
	return num
}

// Use Mermaid decimal entities inside quoted labels. Keep control characters
// printable and never interpolate a schema name into Mermaid syntax or IDs.
func mermaidLabel(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z', r >= '0' && r <= '9', strings.ContainsRune(" ._-", r):
			b.WriteRune(r)
		case !strconv.IsPrint(r):
			fmt.Fprintf(&b, "#92;u%04x", r)
		default:
			fmt.Fprintf(&b, "#%d;", r)
		}
	}
	return b.String()
}
