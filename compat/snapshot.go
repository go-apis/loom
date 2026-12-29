package compat

import (
	"strings"

	"github.com/go-apis/loom/depgraph"
	"github.com/go-apis/loom/schema"
)

type declaration struct {
	payload            *schema.Payload
	doc                string
	values             []string
	emits              []string
	published, retired bool
	ledger             *schema.Ledger
}

type snapshot struct {
	decls map[string]declaration
	// @loop aggregates and processes, by declaration ID
	workflows map[string]workflow
	// Outgoing service graph edges plus definition-to-use edges for named references.
	next map[string][]string
}

func index(services []*schema.Schema) (snapshot, error) {
	g, err := depgraph.Build(services...)
	if err != nil {
		return snapshot{}, err
	}
	idx := snapshot{decls: map[string]declaration{}, workflows: map[string]workflow{}, next: map[string][]string{}}
	for _, e := range g.Edges {
		idx.next[e.From] = append(idx.next[e.From], e.To)
	}
	for _, s := range services {
		refs := map[string]string{}
		for _, e := range s.Enums {
			id := "enum " + s.Service + "." + e.Name
			refs[e.Name] = id
			idx.decls[id] = declaration{doc: e.Doc, values: e.Values}
		}
		for _, t := range s.Types {
			refs[t.Name] = "type " + s.Service + "." + t.Name
		}
		add := func(kind, name string, d declaration) {
			id := kind + " " + s.Service + "." + name
			idx.decls[id] = d
			idx.linkReferences(id, d.payload, refs)
		}
		for _, t := range s.Types {
			add("type", t.Name, declaration{doc: t.Doc, payload: t.Payload})
		}
		for _, e := range s.Events {
			if e.Service == "" {
				add("event", e.Name, declaration{payload: e.Payload, published: e.Publish, retired: e.Retired})
			}
		}
		commands := func(owner string, cs []*schema.Command) {
			for _, c := range cs {
				add("command", owner+"."+c.Name, declaration{payload: c.Payload, doc: c.Doc, emits: c.Emits})
			}
		}
		for _, a := range s.Aggregates {
			add("aggregate", a.Name, declaration{doc: a.Doc, payload: a.State})
			commands(a.Name, a.Commands)
			if a.Loop {
				idx.workflows["aggregate "+s.Service+"."+a.Name] = loopWorkflow(a)
			}
		}
		for _, p := range s.Processes {
			id := "process " + s.Service + "." + p.Name
			idx.workflows[id] = processWorkflow(p)
			// the graph has a node for each event of a process
			for _, n := range g.Nodes {
				if strings.HasPrefix(n.ID, id+" on ") {
					idx.next[id] = append(idx.next[id], n.ID)
				}
			}
		}
		for _, r := range s.Records {
			add("record", r.Name, declaration{doc: r.Doc, payload: r.State})
			commands(r.Name, r.Commands)
		}
		for _, l := range s.Ledgers {
			add("ledger", l.Name, declaration{doc: l.Doc, ledger: l})
			commands(l.Name, l.Commands())
		}
		for _, e := range s.Entities {
			add("entity", e.Name, declaration{doc: e.Doc, payload: e.State})
		}
		for _, sr := range s.Series {
			add("series", sr.Name, declaration{payload: sr.State})
		}
	}
	return idx, nil
}

func (s snapshot) linkReferences(user string, p *schema.Payload, refs map[string]string) {
	if p == nil {
		return
	}
	if id, ok := refs[p.Ref]; ok {
		s.next[id] = append(s.next[id], user)
	}
	s.linkReferences(user, p.Items, refs)
	for _, child := range p.Properties {
		s.linkReferences(user, child, refs)
	}
}

func (s snapshot) downstream(id string, union map[string]bool) {
	seen := map[string]bool{id: true}
	stack := []string{id}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, to := range s.next[n] {
			if !seen[to] {
				seen[to] = true
				union[to] = true
				stack = append(stack, to)
			}
		}
	}
}
