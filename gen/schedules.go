package gen

import (
	"fmt"
	"strings"

	"github.com/go-apis/loom/schema"
)

// --- one file per schedule ---

// scheduled is a schedule and the loomgen file it is rendered into.
type scheduled struct {
	file string
	sc   *schema.Schedule
}

// schedules lists the schedules in schema order, each with its file:
// <snake name>_schedule_gen.go, numbered when two names snake the same
// way.
func (g *generator) schedules() []scheduled {
	taken := map[string]bool{}
	var out []scheduled
	for _, sc := range g.s.Schedules {
		base := toSnake(sc.Name) + "_schedule"
		file := base
		for n := 2; taken[file]; n++ {
			file = fmt.Sprintf("%s_%d", base, n)
		}
		taken[file] = true
		out = append(out, scheduled{file: file + "_gen.go", sc: sc})
	}
	return out
}

// scheduleFile renders one schedule's file: an init that adds its
// definition to the registry.
func (g *generator) scheduleFile(x scheduled) string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\nimport \"github.com/go-apis/loom\"\n\n", g.genPkg)
	sc := x.sc
	every, _ := sc.Interval() // Validate has parsed it
	b.WriteString("func init() {\n\tloomStatic(func(impl Impl, r *loom.Registry) {\n\t\tr.Schedules = append(r.Schedules, &loom.ScheduleDef{\n")
	fmt.Fprintf(&b, "\t\t\tName: %q,\n\t\t\tEvery: %d, // every %s\n", sc.Name, every, sc.Every)
	if at, daily, _ := sc.TimeOfDay(); daily {
		fmt.Fprintf(&b, "\t\t\tDaily: true,\n\t\t\tAt: %d, // at %s UTC\n", at, sc.At)
	}
	fmt.Fprintf(&b, "\t\t\tCommand: %q,\n", sc.Command)
	if sc.Doc != "" {
		fmt.Fprintf(&b, "\t\t\tDoc: %q,\n", sc.Doc)
	}
	fmt.Fprintf(&b, "\t\t\tNew: func() loom.Command {\n\t\t\t\treturn &%s{CommandBase: loom.ScheduleTarget(%q, %q, %q, %q)}\n\t\t\t},\n",
		sc.Command, g.s.Service, sc.Name, sc.Namespace, sc.ID)
	b.WriteString("\t\t})\n\t})\n}\n")
	return b.String()
}
