// Package compat compares the declared data contracts of two offline Loom snapshots.
package compat

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/go-apis/loom/schema"
)

// Severity classifies a change from the baseline to the candidate.
type Severity string

const (
	Breaking      Severity = "breaking"
	Additive      Severity = "additive"
	Documentation Severity = "documentation"
)

// Change identifies a declaration and, for a nested change, its field or array item.
type Change struct {
	Declaration string   `json:"declaration"`
	Path        string   `json:"path,omitempty"`
	Severity    Severity `json:"severity"`
	Rule        string   `json:"rule"`
	Before      string   `json:"before,omitempty"`
	After       string   `json:"after,omitempty"`
	Impact      []string `json:"impact"`
}

// Report contains findings sorted by declaration, path and rule.
type Report struct {
	Breaking bool     `json:"breaking"`
	Changes  []Change `json:"changes"`
}

// Compare compares two nonempty sets of validated schemas (from sdl.Parse,
// sdl.ParseDir or sdl.ParsePaths). Supply each service once per snapshot.
func Compare(old, next []*schema.Schema) (Report, error) {
	a, err := index(old)
	if err != nil {
		return Report{}, fmt.Errorf("baseline: %w", err)
	}
	b, err := index(next)
	if err != nil {
		return Report{}, fmt.Errorf("candidate: %w", err)
	}
	r := Report{Changes: []Change{}}
	emitter := func(id string) finding {
		var impact []string
		return func(path string, level Severity, rule, before, after string) {
			if impact == nil {
				nodes := map[string]bool{}
				a.downstream(id, nodes)
				b.downstream(id, nodes)
				impact = slices.AppendSeq([]string{}, maps.Keys(nodes))
				slices.Sort(impact)
			}
			r.Changes = append(r.Changes, Change{
				Declaration: id, Path: path, Severity: level, Rule: rule,
				Before: before, After: after, Impact: impact,
			})
			if level == Breaking {
				r.Breaking = true
			}
		}
	}
	ids := maps.Clone(a.decls)
	maps.Copy(ids, b.decls)
	for id := range ids {
		emit := emitter(id)
		x, had := a.decls[id]
		y, has := b.decls[id]
		switch {
		case !has:
			emit("", Breaking, "declaration_removed", "", "")
		case !had:
			emit("", Additive, "declaration_added", "", "")
		default:
			compareDeclaration(x, y, emit)
		}
	}
	workflows := maps.Clone(a.workflows)
	maps.Copy(workflows, b.workflows)
	for id := range workflows {
		x, had := a.workflows[id]
		y, has := b.workflows[id]
		compareWorkflow(x, y, had, has, emitter(id))
	}
	slices.SortFunc(r.Changes, func(x, y Change) int {
		return cmp.Or(
			cmp.Compare(x.Declaration, y.Declaration), cmp.Compare(x.Path, y.Path),
			cmp.Compare(x.Rule, y.Rule), cmp.Compare(x.Before, y.Before), cmp.Compare(x.After, y.After),
		)
	})
	return r, nil
}

type finding func(path string, level Severity, rule, before, after string)

func compareDeclaration(x, y declaration, emit finding) {
	if x.doc != y.doc {
		emit("", Documentation, "doc_changed", "", "")
	}
	if x.published != y.published {
		if y.published {
			emit("", Additive, "event_published", "", "")
		} else {
			emit("", Breaking, "event_unpublished", "", "")
		}
	}
	if x.retired != y.retired {
		if y.retired {
			emit("", Breaking, "event_retired", "", "")
		} else {
			emit("", Additive, "event_reactivated", "", "")
		}
	}
	diffSet(x.values, y.values, "enum_value", emit)
	diffSet(x.emits, y.emits, "emission", emit)
	// A missing payload block and an empty block declare the same fields.
	fields("", x.payload, y.payload, emit)
}

func diffSet(old, next []string, rule string, emit finding) {
	for _, v := range old {
		if !slices.Contains(next, v) {
			emit("", Breaking, rule+"_removed", v, "")
		}
	}
	for _, v := range next {
		if !slices.Contains(old, v) {
			emit("", Additive, rule+"_added", "", v)
		}
	}
}

func fields(prefix string, old, next *schema.Payload, emit finding) {
	if old == nil {
		old = &schema.Payload{}
	}
	if next == nil {
		next = &schema.Payload{}
	}
	for name, x := range old.Properties {
		path := prefix + name
		y, ok := next.Properties[name]
		if !ok {
			emit(path, Breaking, "field_removed", shape(x), "")
			continue
		}
		was, now := slices.Contains(old.Required, name), slices.Contains(next.Required, name)
		if was != now {
			if now {
				emit(path, Breaking, "field_required", "", "")
			} else {
				emit(path, Additive, "field_optional", "", "")
			}
		}
		compareField(path, x, y, emit)
	}
	for name, y := range next.Properties {
		if _, ok := old.Properties[name]; ok {
			continue
		}
		if slices.Contains(next.Required, name) {
			emit(prefix+name, Breaking, "required_field_added", "", shape(y))
		} else {
			emit(prefix+name, Additive, "optional_field_added", "", shape(y))
		}
	}
}

func shape(p *schema.Payload) string {
	switch {
	case p.Ref != "":
		return p.Ref
	case p.Format != "":
		return p.Type + "(" + p.Format + ")"
	case p.Properties != nil:
		return "object"
	case p.Type == "object":
		return "map"
	case p.Type == "":
		return "any"
	default:
		return p.Type
	}
}

func compareField(path string, x, y *schema.Payload, emit finding) {
	if x.Doc != y.Doc {
		emit(path, Documentation, "doc_changed", "", "")
	}
	if x.Server != y.Server {
		if y.Server {
			emit(path, Breaking, "server_only", "", "")
		} else {
			emit(path, Additive, "client_allowed", "", "")
		}
	}
	if x.Nullable != y.Nullable {
		if y.Nullable {
			emit(path, Additive, "nullable_allowed", "", "")
		} else {
			emit(path, Breaking, "null_disallowed", "", "")
		}
	}
	if x.Type != y.Type || x.Ref != y.Ref || x.Format != y.Format || (x.Properties == nil) != (y.Properties == nil) {
		emit(path, Breaking, "type_changed", shape(x), shape(y))
		return
	}
	if x.Items != nil {
		compareField(path+"[]", x.Items, y.Items, emit)
	}
	fields(path+".", x, y, emit)
}
