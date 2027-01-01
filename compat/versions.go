package compat

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-apis/loom/schema"
)

// workflow is what a @loop aggregate or a process says about its versions.
type workflow struct {
	declared bool // it has @v; without it, it is at version 1
	current  int
	uses     map[int]map[string]use // by carried version, the current one too
}

// use is one declaration that a version relies on.
type use struct {
	text string // what it says, in one form for one meaning
	idle bool   // to add it changes nothing for work that has begun
}

func (w workflow) versions() []int {
	var out []int
	for v := range w.uses {
		out = append(out, v)
	}
	slices.Sort(out)
	return out
}

func loopWorkflow(a *schema.Aggregate) workflow {
	w := workflow{declared: a.Version > 0, current: max(a.Version, 1), uses: map[int]map[string]use{}}
	for _, v := range a.Versions() {
		uses := map[string]use{}
		for _, d := range a.Deadlines {
			if schema.InVersion(d.In, v) {
				after, err := d.Duration()
				values := slices.Sorted(slices.Values(d.Values))
				uses["deadline "+d.Name] = use{text: fmt.Sprintf("after %s while %s in (%s)", span(after, err, d.After), d.Field, strings.Join(values, ", "))}
			}
		}
		for _, g := range a.Agents {
			if schema.InVersion(g.In, v) {
				deadline, err := g.Duration()
				uses["agent "+g.Name] = use{text: fmt.Sprintf("kind %s, deadline %s", g.Kind, span(deadline, err, g.Deadline)), idle: true}
			}
		}
		for _, r := range a.Resources {
			if schema.InVersion(r.In, v) {
				start, stop, err := r.Timeouts()
				uses["resource "+r.Name] = use{text: fmt.Sprintf("driver %s, start_timeout %s, stop_timeout %s", r.Driver, span(start, err, r.StartTimeout), span(stop, err, r.StopTimeout)), idle: true}
			}
		}
		w.uses[v] = uses
	}
	return w
}

func processWorkflow(p *schema.Reactor) workflow {
	w := workflow{declared: p.Version > 0, current: max(p.Version, 1), uses: map[int]map[string]use{}}
	add := func(v int, subs []*schema.Subscription, effects, idempotent []string) {
		uses := map[string]use{}
		for _, sub := range subs {
			uses["on "+sub.Event] = use{text: "handled", idle: true}
			for _, c := range sub.Dispatches {
				uses["on "+sub.Event+" -> "+c] = use{text: "allowed", idle: true}
			}
		}
		for _, e := range effects {
			text := "once"
			if slices.Contains(idempotent, e) {
				text = "@idempotent"
			}
			uses["effect "+e] = use{text: text, idle: true}
		}
		if p.Retry != nil {
			lo, hi, err := p.Retry.Durations()
			uses["@retry"] = use{text: fmt.Sprintf("%d, %s..%s", p.Retry.Max, span(lo, err, p.Retry.Min), span(hi, err, p.Retry.MaxBackoff))}
		}
		w.uses[v] = uses
	}
	add(w.current, p.Subscriptions, p.Effects, p.Idempotent)
	for _, c := range p.Carried {
		add(c.Version, c.Subscriptions, c.Effects, c.Idempotent)
	}
	return w
}

// span writes a duration in one way: 24h and 1d are the same.
func span(d time.Duration, err error, text string) string {
	if err != nil {
		return text
	}
	return d.String()
}

// compareWorkflow reports what stops or changes work that has begun. It is
// silent for one that declares no version on either side. A change of the
// version that is current in the candidate is not reported: to keep a version
// is to say that the change is compatible.
func compareWorkflow(x, y workflow, had, has bool, emit finding) {
	if !x.declared && !y.declared {
		return
	}
	if y.declared && !x.declared && y.current > 1 {
		// work from before the first @v is at version 1, or leaves no trace of
		// its version. Nothing has begun if the workflow is new.
		level := Additive
		if had {
			level = Breaking
		}
		emit("", level, "first_version_above_one", "", strconv.Itoa(y.current))
	}
	if !had {
		return
	}
	for _, v := range x.versions() {
		path := fmt.Sprintf("@v(%d)", v)
		now, kept := y.uses[v]
		if !has || !kept {
			emit(path, Breaking, "workflow_version_removed", "", "")
			continue
		}
		if v == y.current {
			continue
		}
		was := x.uses[v]
		for name, old := range was {
			next, ok := now[name]
			switch {
			case !ok:
				emit(path+" "+name, Breaking, "carried_version_changed", old.text, "")
			case next.text != old.text:
				emit(path+" "+name, Breaking, "carried_version_changed", old.text, next.text)
			}
		}
		for name, next := range now {
			if _, ok := was[name]; ok {
				continue
			}
			level := Breaking
			if next.idle {
				level = Additive
			}
			emit(path+" "+name, level, "carried_version_changed", "", next.text)
		}
	}
}
