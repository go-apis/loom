package gen

import (
	"strings"
	"testing"

	"github.com/go-apis/loom/sdl"
)

// TestAccessSaysWhoMayRunWhat: every command and generated read is a
// row under the name the gateway serves, with its roles, its rules read
// aloud, and whether it is planned first — in a fixed order, so the
// document changes only when the access does.
func TestAccessSaysWhoMayRunWhat(t *testing.T) {
	const src = `service shop
aggregate Parcel @table @allow(kind: admin) @allow(kind: courier, depot_id: caller.depot) {
  state { depot_id: uuid  value: int @allow(kind: admin) @allow(kind: auditor) }
  command Zap @plan @role(owner) @allow(tier: gold, kind: courier, depot_id: caller.depot) -> Zapped
  command Add -> Zapped
  event Zapped
}
entity Row @role(owner, auditor) { n: int }
record Tally { state { n: int } }
`
	s, err := sdl.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	s.Sort()
	out, err := Access(s)
	if err != nil {
		t.Fatal(err)
	}
	doc := string(out)
	for _, want := range []string{
		"# Who may run what: shop\n",
		"| `add` | Parcel | *any* | *any caller* | at once |\n| `zap` | Parcel | owner | `kind` is `courier` and `tier` is `gold` and its `depot_id` is the caller's `depot` | planned first |\n",
		"| `parcel` | Parcel | *any* | `kind` is `admin`; **or** `kind` is `courier` and its `depot_id` is the caller's `depot` |\n| `parcels` | Parcel |",
		"| `row` | Row | owner, auditor | *any caller* |\n| `rows` | Row | owner, auditor | *any caller* |\n",
		"| `tally` | Tally | *any* | *any caller* |\n| `tallys` | Tally |",
		"## Fields shown to some callers\n",
		"| Parcel | `value` | `kind` is `admin`; **or** `kind` is `auditor` |\n",
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("the access table lacks %q:\n%s", want, doc)
		}
	}
	again, _ := Access(s)
	if string(again) != doc {
		t.Error("the access table is not the same twice")
	}
}

// TestAccessReadsRowRules: a rule about the row is read aloud whole, with
// the scope it uses written out.
func TestAccessReadsRowRules(t *testing.T) {
	s, err := sdl.Parse(`service shop
scope live(this.closed_at blank, this.status in [open, moving])
aggregate Parcel @table @allow(kind in [agent, lead], use live, this.region in caller.regions, not exists Hold(parcel_id: this.id, by contains caller.user)) {
  state { region: string  status: string  closed_at: timestamp?  cents: int @allow(this.status: open) }
}
entity Hold { parcel_id: uuid by: string }
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	out, err := Access(s)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"`kind` is one of `agent`, `lead` and its `region` is one of the caller's `regions` in that namespace and there is no Hold whose `parcel_id` is its `id` and whose `by` contains the caller's `user` and its `closed_at` is blank and its `status` is one of `open`, `moving` |\n",
		"| Parcel | `cents` | its `status` is `open` |\n",
	} {
		if !strings.Contains(string(out), want) {
			t.Errorf("the access table lacks %q:\n%s", want, out)
		}
	}
}
