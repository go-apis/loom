package depgraph

import (
	"slices"
)

func (g *Graph) findCycles() {
	nodes := map[string][]string{}
	services := map[string][]string{}
	owner := map[string]string{}
	for _, n := range g.Nodes {
		owner[n.ID] = n.Service
	}
	for _, e := range g.Edges {
		nodes[e.From] = append(nodes[e.From], e.To)
		from, to := owner[e.From], owner[e.To]
		if from != to {
			services[from] = append(services[from], to)
		}
	}
	g.Cycles = components(nodes)
	g.ServiceCycles = components(services)
}

// walk visits reachable vertices and calls finished in DFS postorder.
func walk(n string, edges map[string][]string, seen map[string]bool, finished func(string)) {
	if seen[n] {
		return
	}
	seen[n] = true
	for _, to := range edges[n] {
		walk(to, edges, seen, finished)
	}
	finished(n)
}

// Kosaraju's two passes group mutually reachable vertices without enumerating
// exponentially many paths. Omit singletons unless they have a self-edge.
func components(edges map[string][]string) [][]string {
	rev := map[string][]string{}
	var order []string
	seen := map[string]bool{}
	for n, tos := range edges {
		for _, to := range tos {
			rev[to] = append(rev[to], n)
		}
		walk(n, edges, seen, func(v string) { order = append(order, v) })
	}
	clear(seen)
	groups := [][]string{}
	for _, n := range slices.Backward(order) {
		if seen[n] {
			continue
		}
		var group []string
		walk(n, rev, seen, func(v string) { group = append(group, v) })
		if len(group) > 1 || slices.Contains(edges[n], n) {
			slices.Sort(group)
			groups = append(groups, group)
		}
	}
	slices.SortFunc(groups, slices.Compare[[]string])
	return groups
}
