package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/depgraph"
)

func TestRoadmapGraphImpact(t *testing.T) {
	var out bytes.Buffer
	err := runGraph([]string{"--format", "json", "--impact", "shipping.Logged", "testdata/graph/shipping", "testdata/graph/sales"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Nodes  []struct{ ID string }
		Edges  []struct{ From, To, Kind string }
		Cycles [][]string
	}
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"event shipping.Logged": true, "command shipping.Shipment.Audit": true, "process shipping.route on shipping.Logged": true}
	if len(report.Nodes) != len(want) || len(report.Edges) != 3 || len(report.Cycles) != 1 {
		t.Fatalf("unexpected impact: %s", out.String())
	}
	for _, n := range report.Nodes {
		if !want[n.ID] {
			t.Errorf("unexpected node %q", n.ID)
		}
	}
	if strings.Contains(out.String(), "private_marker") {
		t.Fatal("payload leaked")
	}
}

const (
	salesFixture    = "testdata/graph/sales"
	shippingFixture = "testdata/graph/shipping"
)

func graphOutput(t *testing.T, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	if err := runGraph(args, &out); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestRoadmapGraphContracts(t *testing.T) {
	data := graphOutput(t, "--format", "json", salesFixture, shippingFixture)
	var g depgraph.Graph
	if err := json.Unmarshal([]byte(data), &g); err != nil {
		t.Fatal(err)
	}
	nodes := map[string]depgraph.Node{}
	for _, n := range g.Nodes {
		nodes[n.ID] = n
	}
	for id, reason := range map[string]string{"sales.Internal": "unpublished event", "sales.Absent": "missing event", "outside.Missing": "missing service", "sales.Legacy": "retired event", "sales.Shared": "", "shipping.Shared": ""} {
		n, ok := nodes["event "+id]
		if !ok || n.Unresolved != reason || n.Published {
			t.Errorf("%s: got %+v, want reason %q", id, n, reason)
		}
	}
	for _, id := range []string{"event sales.Placed", "event shipping.Sent"} {
		if n := nodes[id]; !n.Published || n.Unresolved != "" {
			t.Errorf("publisher %q: %+v", id, n)
		}
	}
	for _, e := range []depgraph.Edge{
		{From: "command sales.Order.Place", Kind: "emits", To: "event sales.Placed"},
		{From: "event sales.Placed", Kind: "folds into", To: "aggregate sales.Order"},
		{From: "event sales.Placed", Kind: "imported by", To: "service shipping"},
		{From: "event sales.Placed", Kind: "feeds", To: "projection shipping.summary"},
		{From: "projection shipping.summary", Kind: "updates", To: "entity shipping.Summary"},
		{From: "event shipping.Sent", Kind: "triggers", To: "policy shipping.audit on shipping.Sent"},
		{From: "policy shipping.audit on shipping.Sent", Kind: "dispatches", To: "command shipping.Shipment.Audit"},
	} {
		if !slices.Contains(g.Edges, e) {
			t.Errorf("missing edge %+v", e)
		}
	}
	want := [][]string{{"command sales.Order.Place", "command shipping.Shipment.Send", "event sales.Placed", "event shipping.Sent", "process sales.renew on shipping.Sent", "process shipping.route on sales.Placed"}, {"command shipping.Shipment.Audit", "event shipping.Logged", "process shipping.route on shipping.Logged"}}
	slices.SortFunc(want, slices.Compare[[]string])
	if !reflect.DeepEqual(g.Cycles, want) || !reflect.DeepEqual(g.ServiceCycles, [][]string{{"sales", "shipping"}}) {
		t.Fatalf("cycles: %v, services: %v", g.Cycles, g.ServiceCycles)
	}
}

func TestRoadmapGraphFormats(t *testing.T) {
	for _, tc := range []struct {
		format  string
		samples []string
	}{
		{"json", []string{`"published": true`, `"unresolved": "missing service"`}},
		{"human", []string{`"event sales.Placed [published]"`, `Service cycle: ["sales" "shipping"]`}},
		{"mermaid", []string{"flowchart LR\n", ` -->|"emits"| n`, "service cycle 1", "outside.Missing"}},
	} {
		t.Run(tc.format, func(t *testing.T) {
			first := graphOutput(t, "--format", tc.format, salesFixture, shippingFixture)
			second := graphOutput(t, "--format", tc.format, shippingFixture, salesFixture+"/sales.loom")
			if first != second {
				t.Fatal("output changed with input order or file input")
			}
			if strings.Contains(first, "private_marker") {
				t.Error("payload leaked")
			}
			for _, s := range tc.samples {
				if !strings.Contains(first, s) {
					t.Errorf("missing %q", s)
				}
			}
		})
	}
}

func TestRoadmapGraphProject(t *testing.T) {
	// The existing services import each other's events but have no reaction feedback loop.
	var g depgraph.Graph
	data := graphOutput(t, "--format", "json", "../../internal/e2e/orders", "../../internal/e2e/billing")
	if err := json.Unmarshal([]byte(data), &g); err != nil {
		t.Fatal(err)
	}
	if len(g.Cycles) != 0 || !reflect.DeepEqual(g.ServiceCycles, [][]string{{"billing", "orders"}}) {
		t.Fatal(g.Cycles, g.ServiceCycles)
	}
	impact := graphOutput(t, "--impact", "orders.OrderPlaced", "../../internal/e2e/orders", "../../internal/e2e/billing")
	if !strings.Contains(impact, "entity billing.InvoiceSummary") || strings.Contains(impact, "event billing.InvoicePaid") {
		t.Fatal(impact)
	}
}

func TestRoadmapGraphInvalid(t *testing.T) {
	for _, tc := range []struct {
		args []string
		msg  string
	}{
		{[]string{salesFixture, salesFixture}, "duplicate service"},
		{[]string{"--impact", "Placed", salesFixture}, "unknown event"},
		{[]string{"--impact", "sales.Nope", salesFixture}, "unknown event"},
		{[]string{"--format", "dot", salesFixture}, "unknown graph format"},
		{[]string{"testdata/graph/bad-path"}, "bad-path"},
		{[]string{"testdata/graph"}, "service"},
	} {
		var out bytes.Buffer
		if err := runGraph(tc.args, &out); err == nil || !strings.Contains(err.Error(), tc.msg) || out.Len() != 0 {
			t.Errorf("%v: err=%v output=%s", tc.args, err, &out)
		}
	}
}

func TestRoadmapGraphIsolatedEvent(t *testing.T) {
	data := graphOutput(t, "--format", "json", "--impact", "sales.Shared", salesFixture, shippingFixture)
	var g depgraph.Graph
	if err := json.Unmarshal([]byte(data), &g); err != nil {
		t.Fatal(err)
	}
	if len(g.Nodes) != 1 || g.Nodes[0].ID != "event sales.Shared" || len(g.Edges) != 0 || len(g.Cycles) != 0 || len(g.ServiceCycles) != 0 {
		t.Fatal(data)
	}
}
