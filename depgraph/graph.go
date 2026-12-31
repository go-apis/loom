// Package depgraph describes event dependencies declared in Loom schemas.
package depgraph

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/go-apis/loom/schema"
)

// Node IDs include the declaration kind and service-qualified name. Each
// reaction subscription has its own ID because its allowed dispatches differ.
type Node struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Service    string `json:"service"`
	Published  bool   `json:"published,omitempty"`
	Retired    bool   `json:"retired,omitempty"`
	Unresolved string `json:"unresolved,omitempty"`
}

type Edge struct {
	From string `json:"from"`
	Kind string `json:"kind"`
	To   string `json:"to"`
}

// Graph is sorted for reproducible output. Cycles and ServiceCycles contain
// strongly connected components, each represented by its sorted members.
type Graph struct {
	Nodes         []Node     `json:"nodes"`
	Edges         []Edge     `json:"edges"`
	Cycles        [][]string `json:"cycles"`
	ServiceCycles [][]string `json:"service_cycles"`
}

type builder struct {
	nodes map[string]Node
	edges map[Edge]bool
}

func (b *builder) node(kind, service, name string) string {
	id := kind + " " + service
	if name != "" {
		id += "." + name
	}
	if _, ok := b.nodes[id]; !ok {
		b.nodes[id] = Node{ID: id, Kind: kind, Service: service}
	}
	return id
}

func (b *builder) edge(from, kind, to string) {
	b.edges[Edge{From: from, Kind: kind, To: to}] = true
}

// Build combines validated schemas, as returned by sdl.Parse or sdl.ParseDir.
// Pass each service once. A missing foreign publisher is a graph finding.
func Build(schemas ...*schema.Schema) (Graph, error) {
	b := builder{nodes: map[string]Node{}, edges: map[Edge]bool{}}
	services := map[string]bool{}
	if len(schemas) == 0 {
		return Graph{}, fmt.Errorf("graph needs at least one service")
	}
	for _, s := range schemas {
		if s == nil || s.Service == "" {
			return Graph{}, fmt.Errorf("graph needs a named service")
		}
		if services[s.Service] {
			return Graph{}, fmt.Errorf("duplicate service %q", s.Service)
		}
		services[s.Service] = true
		b.node("service", s.Service, "")
		for _, e := range s.Events {
			if e.Service != "" {
				continue
			}
			id := b.node("event", s.Service, e.Name)
			n := b.nodes[id]
			n.Published = e.Publish
			n.Retired = e.Retired
			b.nodes[id] = n
		}
	}
	for _, s := range schemas {
		if err := b.dependencies(s, services); err != nil {
			return Graph{}, err
		}
	}
	g := Graph{Edges: []Edge{}}
	for edge := range b.edges {
		g.Edges = append(g.Edges, edge)
	}
	slices.SortFunc(g.Edges, func(a, b Edge) int {
		return cmp.Or(cmp.Compare(a.From, b.From), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.To, b.To))
	})
	for _, id := range slices.Sorted(maps.Keys(b.nodes)) {
		g.Nodes = append(g.Nodes, b.nodes[id])
	}
	g.findCycles()
	return g, nil
}

func (b *builder) dependencies(s *schema.Schema, services map[string]bool) error {
	events := map[string]string{}
	for _, e := range s.Events {
		owner := s.Service
		if e.Service != "" {
			owner = e.Service
		}
		id := "event " + owner + "." + e.Name
		events[e.Name] = id
		if e.Service == "" {
			continue
		}
		n, exists := b.nodes[id]
		if !exists {
			n = Node{ID: id, Kind: "event", Service: owner}
		}
		switch {
		case !services[owner]:
			n.Unresolved = "missing service"
		case !exists:
			n.Unresolved = "missing event"
		case n.Retired:
			n.Unresolved = "retired event"
		case !n.Published && n.Unresolved == "":
			n.Unresolved = "unpublished event"
		}
		b.nodes[id] = n
		b.edge(id, "imported by", b.node("service", s.Service, ""))
	}
	commands := map[string]string{}
	addCommands := func(owner string, cmds []*schema.Command, aggregate string) error {
		for _, c := range cmds {
			if _, ok := commands[c.Name]; ok {
				return fmt.Errorf("ambiguous command %s.%s", s.Service, c.Name)
			}
			id := b.node("command", s.Service, owner+"."+c.Name)
			commands[c.Name] = id
			for _, e := range c.Emits {
				b.edge(id, "emits", events[e])
				if aggregate != "" {
					b.edge(events[e], "folds into", aggregate)
				}
			}
		}
		return nil
	}
	for _, a := range s.Aggregates {
		id := b.node("aggregate", s.Service, a.Name)
		if err := addCommands(a.Name, a.Commands, id); err != nil {
			return err
		}
		for _, name := range a.Events {
			if !b.nodes[events[name]].Retired {
				b.edge(events[name], "folds into", id)
			}
		}
	}
	for _, r := range s.Records {
		if err := addCommands(r.Name, r.Commands, ""); err != nil {
			return err
		}
	}
	for _, l := range s.Ledgers {
		if err := addCommands(l.Name, l.Commands(), b.node("ledger", s.Service, l.Name)); err != nil {
			return err
		}
		accounts := map[string]string{}
		for _, a := range l.Accounts {
			accounts[a.Name] = b.node("account", s.Service, l.Name+"."+a.Name)
		}
		for _, t := range l.Transfers {
			b.edge(commands[t.Command()], "takes from", accounts[t.From])
			b.edge(commands[t.Command()], "pays into", accounts[t.To])
		}
		for _, t := range l.Totals {
			id := b.node("total", s.Service, l.Name+"."+t.Name)
			for _, name := range t.Transfers {
				b.edge(commands[l.Transfer(name).Command()], "counts in", id)
			}
		}
	}
	reactors := func(kind string, rs []*schema.Reactor) {
		for _, r := range rs {
			if len(r.Subscriptions) == 0 {
				b.node(kind, s.Service, r.Name)
			}
			// a version that a process carries still dispatches, so its edges
			// join those of the current one
			subs := slices.Clone(r.Subscriptions)
			for _, c := range r.Carried {
				subs = append(subs, c.Subscriptions...)
			}
			for _, sub := range subs {
				event := b.nodes[events[sub.Event]]
				id := b.node(kind, s.Service, r.Name+" on "+event.Service+"."+sub.Event)
				b.edge(event.ID, "triggers", id)
				for _, c := range sub.Dispatches {
					b.edge(id, "dispatches", commands[c])
				}
			}
		}
	}
	reactors("process", s.Processes)
	reactors("policy", s.Policies)
	for _, p := range s.Projections {
		id := b.node("projection", s.Service, p.Name)
		b.edge(id, "updates", b.node("entity", s.Service, p.Entity))
		for _, sub := range p.Subscriptions {
			b.edge(events[sub.Event], "feeds", id)
		}
	}
	return nil
}

// Impact returns the event and all declarations reachable along outgoing
// edges, including declared dependencies with unresolved contracts.
func (g Graph) Impact(qualifiedEvent string) (Graph, error) {
	start := "event " + qualifiedEvent
	if !slices.ContainsFunc(g.Nodes, func(n Node) bool { return n.ID == start }) {
		return Graph{}, fmt.Errorf("unknown event %q (use service.Event)", qualifiedEvent)
	}
	next := map[string][]string{}
	for _, e := range g.Edges {
		next[e.From] = append(next[e.From], e.To)
	}
	seen := map[string]bool{}
	walk(start, next, seen, func(string) {})
	result := Graph{Edges: []Edge{}}
	for _, n := range g.Nodes {
		if seen[n.ID] {
			result.Nodes = append(result.Nodes, n)
		}
	}
	for _, e := range g.Edges {
		if seen[e.From] {
			result.Edges = append(result.Edges, e)
		}
	}
	result.findCycles()
	return result, nil
}
