package sdl_test

import (
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// workflowVersionSchema is the example of ADR 0022, filled in.
const workflowVersionSchema = `service shop

aggregate Item @loop @v(2) {
  look @v(3)
  look @v(1)
  migrate @from(2) @to(1)
  migrate @from(1) @to(2)
  deadline stale after 1d while phase in ("review") @in(2)
  deadline lost after 7d while phase in ("sent")
  agent triage { kind: "triage", deadline: 30m } @in(1, 2)
  resource box { driver: "proc" } @in(3)
  state { phase: string }
  command Open -> Opened
  command RecordNotified -> Notified
  command RecordCaptured -> Notified
  event Opened { phase: string! }
  event Notified { phase: string! }
}

event Paid { phase: string! }

process notify @v(2) @retry(5, 1s..1m) {
  on Paid -> RecordNotified
  effect capture
  react @v(1) {
    on Paid -> RecordNotified, RecordCaptured
    on Opened
    effect charge
    effect audit @idempotent
  }
}
`

func TestWorkflowVersionSchema(t *testing.T) {
	s, err := sdl.Parse(workflowVersionSchema)
	if err != nil {
		t.Fatal(err)
	}
	item, notify := s.Aggregates[0], s.Processes[0]
	if item.Version != 2 || !reflect.DeepEqual(item.Looks, []int{1, 3}) || !reflect.DeepEqual(item.Versions(), []int{1, 2, 3}) {
		t.Errorf("Item is at %d and carries %v, %v in all", item.Version, item.Looks, item.Versions())
	}
	if want := []schema.Migration{{From: 1, To: 2}, {From: 2, To: 1}}; !reflect.DeepEqual(item.Migrations, want) {
		t.Errorf("migrations %v, want %v", item.Migrations, want)
	}
	in := map[string][]int{item.Agents[0].Name: item.Agents[0].In, item.Resources[0].Name: item.Resources[0].In}
	for _, d := range item.Deadlines {
		in[d.Name] = d.In
	}
	if want := map[string][]int{"stale": {2}, "lost": nil, "triage": {1, 2}, "box": {3}}; !reflect.DeepEqual(in, want) {
		t.Errorf("@in %v, want %v", in, want)
	}
	if notify.Version != 2 || notify.Retry == nil || !reflect.DeepEqual(notify.Effects, []string{"capture"}) || len(notify.Subscriptions) != 1 {
		t.Errorf("notify at 2 misread: %+v", notify)
	}
	want := []*schema.Reaction{{
		Version: 1,
		Subscriptions: []*schema.Subscription{
			{Event: "Opened"},
			{Event: "Paid", Dispatches: []string{"RecordNotified", "RecordCaptured"}},
		},
		Effects: []string{"audit", "charge"}, Idempotent: []string{"audit"},
	}}
	if !reflect.DeepEqual(notify.Carried, want) {
		t.Errorf("carried reactions %+v, want %+v", notify.Carried[0], want[0])
	}

	t.Run("without @v the version is 1", func(t *testing.T) {
		const body = ` state { phase: string } command Open -> Opened event Opened { phase: string! } }
process notify { on Opened REACT }`
		parse := func(look, react string) (*schema.Aggregate, *schema.Reactor) {
			t.Helper()
			s, err := sdl.Parse("service shop\naggregate Item @loop { " + look + strings.Replace(body, "REACT", react, 1))
			if err != nil {
				t.Fatal(err)
			}
			return s.Aggregates[0], s.Processes[0]
		}
		// nothing declared: version 1, and nothing in the schema that says so
		a, p := parse("", "")
		if a.Version != 0 || p.Version != 0 || !reflect.DeepEqual(a.Versions(), []int{1}) || !reflect.DeepEqual(p.Versions(), []int{1}) {
			t.Errorf("undeclared: %d %v, %d %v", a.Version, a.Versions(), p.Version, p.Versions())
		}
		// the first deploy of a safe rollout carries a version above the current one
		a, p = parse("look @v(2)", "react @v(2) { on Opened }")
		if a.Version != 1 || p.Version != 1 || !reflect.DeepEqual(a.Versions(), []int{1, 2}) || !reflect.DeepEqual(p.Versions(), []int{1, 2}) {
			t.Errorf("carrying 2: %d %v, %d %v", a.Version, a.Versions(), p.Version, p.Versions())
		}
		if a, _ = parse(`deadline stale after 1d while phase in ("review") @in(1)`, ""); a.Version != 1 {
			t.Errorf("@in alone leaves version %d", a.Version)
		}
	})

	// a carried reaction gets no new events, so one that is retired is still
	// needed for the deliveries that are not finished
	t.Run("a carried reaction to a retired event", func(t *testing.T) {
		src := strings.Replace(workflowVersionSchema, "event Paid {", "event Settled @retired { phase: string! }\nevent Paid {", 1)
		if _, err := sdl.Parse(strings.Replace(src, "    on Opened\n", "    on Settled\n", 1)); err != nil {
			t.Errorf("carried: %v", err)
		}
		if _, err := sdl.Parse(strings.Replace(src, "  effect capture\n", "  effect capture\n  on Settled\n", 1)); err == nil {
			t.Error("the current version subscribes to a retired event")
		}
	})

	// each replaces the text of one line of the schema, and is refused there
	for _, tc := range []struct{ name, line, with, want string }{
		{"zero", "aggregate Item @loop @v(2) {", "aggregate Item @loop @v(0) {", `@v: "0" is not a version`},
		{"no number", "aggregate Item @loop @v(2) {", "aggregate Item @loop @v {", "@v wants one version"},
		{"too large", "aggregate Item @loop @v(2) {", "aggregate Item @loop @v(2147483648) {", "is not a version"},
		{"given twice", "aggregate Item @loop @v(2) {", "aggregate Item @loop @v(1) @v(2) {", "@v is given twice"},
		{"look without a version", "  look @v(3)", "  look", "@v wants one version"},
		{"look with two", "  look @v(3)", "  look @v(3) @v(4)", "@v is given twice"},
		{"look at the current one", "  look @v(3)", "  look @v(2)", "look @v(2) is the current version"},
		{"look twice", "  look @v(1)", "  look @v(3)", "look @v(3) is declared twice"},
		{"look with another directive", "  look @v(3)", "  look @from(3)", "unknown directive @from"},
		{"migrate from nowhere", "  migrate @from(1) @to(2)", "  migrate @to(2)", "@from wants one version"},
		{"migrate to nowhere", "  migrate @from(1) @to(2)", "  migrate @from(1)", "@to wants one version"},
		{"migrate to itself", "  migrate @from(1) @to(2)", "  migrate @from(1) @to(1)", "changes nothing"},
		{"migrate to a version not carried", "  migrate @from(1) @to(2)", "  migrate @from(1) @to(9)", "no look carries version 9"},
		{"migrate twice", "  migrate @from(1) @to(2)", "  migrate @from(2) @to(1)", "is declared twice"},
		{"in a version not carried", `while phase in ("review") @in(2)`, `while phase in ("review") @in(4)`, "no look carries version 4"},
		{"in nothing", `while phase in ("review") @in(2)`, `while phase in ("review") @in`, "@in wants the versions"},
		{"in one twice", "@in(1, 2)", "@in(1, 1)", "names version 1 twice"},
		{"in given twice", "@in(1, 2)", "@in(1) @in(2)", "@in is given twice"},
		{"agent in a version not carried", "@in(1, 2)", "@in(1, 5)", "agent triage: @in(5)"},
		{"resource in a version not carried", "@in(3)", "@in(5)", "resource box: @in(5)"},
		{"one deadline name for two", "  deadline lost after 7d", "  deadline stale after 7d", "deadline stale is declared twice"},
		{"process at zero", "process notify @v(2) @retry", "process notify @v(0) @retry", "is not a version"},
		{"react without a version", "  react @v(1) {", "  react {", "@v wants one version"},
		{"react at the current one", "  react @v(1) {", "  react @v(2) {", "react @v(2) is the current version"},
		{"react to nothing", "  react @v(1) {", "  react @v(3) { } react @v(1) {", "names no event"},
		{"react twice", "  react @v(1) {", "  react @v(1) { on Paid } react @v(1) {", "react @v(1) is declared twice"},
		{"react in react", "    on Opened", "    react @v(3) { on Paid }", `expected "on", got "react"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strings.Count(workflowVersionSchema, tc.line) != 1 {
				t.Fatalf("%q is not in the schema once", tc.line)
			}
			before, _, _ := strings.Cut(workflowVersionSchema, tc.line)
			at := pos("schema/shop.loom", 1+strings.Count(before, "\n"))
			_, err := sdl.ParseFiles([]sdl.File{{Path: "schema/shop.loom", Src: strings.Replace(workflowVersionSchema, tc.line, tc.with, 1)}})
			if err == nil || !strings.HasPrefix(err.Error(), at) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %s … %s", err, at, tc.want)
			}
		})
	}
	// what has no versions
	for _, tc := range []struct{ name, src, want string }{
		{"aggregate without @loop", "aggregate Item @v(1) { }", "@v belongs to a @loop aggregate"},
		{"look without @loop", "aggregate Item { look @v(1) }", "look belongs to a @loop aggregate"},
		{"migrate without @loop", "aggregate Item { migrate @from(1) @to(2) }", "migrate belongs to a @loop aggregate"},
		{"record", "record Item @v(1) { }", "unknown directive @v"},
		{"policy", "policy notify @v(1) { }", "cannot declare @v"},
		{"react in a policy", "policy notify { react @v(1) { } }", "cannot declare react"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdl.ParseFiles([]sdl.File{{Path: "schema/shop.loom", Src: "service shop\n\n" + tc.src}})
			if err == nil || !strings.HasPrefix(err.Error(), pos("schema/shop.loom", 3)) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %s", err, tc.want)
			}
		})
	}
}

func pos(file string, line int) string { return file + ":" + strconv.Itoa(line) + ":" }

// A reaction has one method for each event, so an event that it names twice has
// nothing to generate. A projection that Loom folds itself has no methods, and
// may name one again, with one key at most to route by.
func TestAReactionNamesAnEventOnce(t *testing.T) {
	const base = `service shop
aggregate Item {
  state { phase: string }
  command Open { owner: uuid! } -> Opened
  event Opened { owner: uuid! }
}
entity Board { phase: string }
`
	for decl, want := range map[string]string{
		"process p {\n on Opened -> Open\n on Opened\n}":                               "process p subscribes to event Opened twice",
		"process p @v(2) {\n on Opened\n react @v(1) {\n on Opened\n on Opened\n }\n}": "process p react @v(1) subscribes to event Opened twice",
		"process p @v(2) {\n on Opened\n react @v(1) { on Opened }\n}":                 "",
		"policy p {\n on Opened -> Open\n on Opened -> Open\n}":                        "policy p subscribes to event Opened twice",
		"projection p -> Board @fold {\n on Opened\n on Opened\n}":                     "projection p subscribes to event Opened twice",
		"projection p -> Board {\n on Opened key(owner)\n on Opened key(owner)\n}":     "projection p subscribes to event Opened twice",
		"projection p -> Board {\n on Opened key(owner)\n on Opened\n}":                "",
		"projection p -> Board {\n on Opened\n on Opened\n}":                           "",
	} {
		_, err := sdl.Parse(base + decl)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s\ngot %v, want %q", decl, err, want)
		}
	}
}

// All looks are methods of one Look, so two loops cannot make one name.
func TestTwoLoopsCannotShareALook(t *testing.T) {
	loop := func(name, versions string) string {
		return "aggregate " + name + " @loop" + versions + " state { x: string } command Go" + name + " -> Gone" + name + " event Gone" + name + " { x: string } }\n"
	}
	for decl, want := range map[string]string{
		loop("Item", " @v(2) {") + loop("ItemV2", " {"):            "aggregates Item and ItemV2 both generate the method LookItemV2",
		loop("Item", " @v(2) { look @v(1)") + loop("ItemV1", " {"): "aggregates Item and ItemV1 both generate the method LookItemV1",
		loop("Item", " @v(2) {") + loop("ItemV2", " @v(1) {"):      "",
		loop("Item", " @v(2) {") + loop("ItemV3", " {"):            "",
		loop("Item", " {") + loop("ItemV2", " {"):                  "",
	} {
		_, err := sdl.Parse("service shop\n" + decl)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s\ngot %v, want %q", decl, err, want)
		}
	}
}
