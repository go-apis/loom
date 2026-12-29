package schema

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Migration is a registered move of a loop's instances from one version to
// another (`migrate @from(1) @to(2)`). An operator runs it.
type Migration struct {
	From int `yaml:"from" json:"from"`
	To   int `yaml:"to" json:"to"`
}

// Reaction is what a process does with its events at an earlier or a later
// version than its current one (`react @v(n) { ... }`).
type Reaction struct {
	Version       int             `yaml:"version" json:"version"`
	Subscriptions []*Subscription `yaml:"on" json:"on"`
	Effects       []string        `yaml:"effects,omitempty" json:"effects,omitempty"`
	Idempotent    []string        `yaml:"idempotent,omitempty" json:"idempotent,omitempty"`
}

// ParseVersion reads a workflow's version: a whole number from 1, small enough
// for a 32-bit column.
func ParseVersion(text string) (int, error) {
	v, err := strconv.ParseInt(text, 10, 32)
	if err != nil || v < 1 {
		return 0, fmt.Errorf("%q is not a version (a whole number from 1)", text)
	}
	return int(v), nil
}

func checkVersion(v int) error {
	if v < 1 || v > math.MaxInt32 {
		return fmt.Errorf("%d is not a version (a whole number from 1)", v)
	}
	return nil
}

// GoName is the exported Go name that the generated code gives a declaration.
func GoName(name string) string {
	parts := strings.Split(name, "_")
	var b strings.Builder
	for _, p := range parts {
		if p == "" {
			continue
		}
		if p == "id" {
			b.WriteString("Id")
			continue
		}
		b.WriteString(strings.ToUpper(p[:1]) + p[1:])
	}
	return b.String()
}

// VersionedName is the name of a method for one version of a loop or a process,
// and the plain name if it declares none (0).
func VersionedName(name string, version int) string {
	if version == 0 {
		return name
	}
	return fmt.Sprintf("%sV%d", name, version)
}

// LookMethod is the method of Look for one version of the loop, or for the one
// that declares no version (0).
func (a *Aggregate) LookMethod(version int) string {
	return VersionedName("Look"+GoName(a.Name), version)
}

// Versions are the versions of the loop that a build carries, in order. A loop
// that declares none has version 1 alone, and no loop has none.
func (a *Aggregate) Versions() []int {
	if !a.Loop {
		return nil
	}
	return carried(a.Version, a.Looks)
}

// Versions are the versions of the process that a build carries, in order. One
// that declares none has version 1 alone.
func (r *Reactor) Versions() []int {
	var others []int
	for _, c := range r.Carried {
		others = append(others, c.Version)
	}
	return carried(r.Version, others)
}

func carried(current int, others []int) []int {
	out := append([]int{max(current, 1)}, others...)
	slices.Sort(out)
	return out
}

// InVersion reports that a declaration with these @in versions belongs to v.
// One without @in belongs to every version.
func InVersion(in []int, v int) bool { return len(in) == 0 || slices.Contains(in, v) }

// CheckLook checks the i-th carried look.
func (a *Aggregate) CheckLook(i int) error {
	v := a.Looks[i]
	if err := checkVersion(v); err != nil {
		return fmt.Errorf("look: %w", err)
	}
	if v == a.Version {
		return fmt.Errorf("look @v(%d) is the current version, which has a look already", v)
	}
	if slices.Contains(a.Looks[:i], v) {
		return fmt.Errorf("look @v(%d) is declared twice", v)
	}
	return nil
}

// CheckMigration checks the i-th migration. Its @from need not be carried: an
// instance that is held because its look is gone can still be migrated.
func (a *Aggregate) CheckMigration(i int) error {
	m := a.Migrations[i]
	for _, v := range []int{m.From, m.To} {
		if err := checkVersion(v); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}
	name := fmt.Sprintf("migrate @from(%d) @to(%d)", m.From, m.To)
	if m.From == m.To {
		return fmt.Errorf("%s changes nothing", name)
	}
	if !slices.Contains(a.Versions(), m.To) {
		return fmt.Errorf("%s: no look carries version %d", name, m.To)
	}
	if slices.Contains(a.Migrations[:i], m) {
		return fmt.Errorf("%s is declared twice", name)
	}
	return nil
}

// CheckIn checks the @in versions of what names.
func (a *Aggregate) CheckIn(what string, in []int) error {
	for i, v := range in {
		if !slices.Contains(a.Versions(), v) {
			return fmt.Errorf("%s: @in(%d), but no look carries version %d", what, v, v)
		}
		if slices.Contains(in[:i], v) {
			return fmt.Errorf("%s: @in names version %d twice", what, v)
		}
	}
	return nil
}

// CheckDeadline checks the i-th deadline of a loop with versions: a wait is
// kept by its name, so one name cannot stand for two deadlines.
func (a *Aggregate) CheckDeadline(i int) error {
	d := a.Deadlines[i]
	if a.Version > 0 && slices.ContainsFunc(a.Deadlines[:i], func(o *Deadline) bool { return o.Name == d.Name }) {
		return fmt.Errorf("deadline %s is declared twice; one that differs between versions needs another name", d.Name)
	}
	return a.CheckIn("deadline "+d.Name, d.In)
}

func (a *Aggregate) validateVersions() error {
	used := len(a.Looks) > 0 || len(a.Migrations) > 0
	for _, d := range a.Deadlines {
		used = used || len(d.In) > 0
	}
	for _, g := range a.Agents {
		used = used || len(g.In) > 0
	}
	for _, r := range a.Resources {
		used = used || len(r.In) > 0
	}
	if a.Version == 0 {
		if used {
			return fmt.Errorf("it carries other versions, but has none of its own")
		}
		return nil
	}
	if !a.Loop {
		return fmt.Errorf("a version belongs to a @loop aggregate")
	}
	if err := checkVersion(a.Version); err != nil {
		return err
	}
	for i := range a.Looks {
		if err := a.CheckLook(i); err != nil {
			return err
		}
	}
	for i := range a.Migrations {
		if err := a.CheckMigration(i); err != nil {
			return err
		}
	}
	for i := range a.Deadlines {
		if err := a.CheckDeadline(i); err != nil {
			return err
		}
	}
	for _, g := range a.Agents {
		if err := a.CheckIn("agent "+g.Name, g.In); err != nil {
			return err
		}
	}
	for _, r := range a.Resources {
		if err := a.CheckIn("resource "+r.Name, r.In); err != nil {
			return err
		}
	}
	return nil
}

// CheckReact checks the version of the i-th carried reaction.
func (r *Reactor) CheckReact(i int) error {
	v := r.Carried[i].Version
	if err := checkVersion(v); err != nil {
		return fmt.Errorf("react: %w", err)
	}
	if v == r.Version {
		return fmt.Errorf("react @v(%d) is the current version, which the process itself declares", v)
	}
	if slices.ContainsFunc(r.Carried[:i], func(o *Reaction) bool { return o.Version == v }) {
		return fmt.Errorf("react @v(%d) is declared twice", v)
	}
	if len(r.Carried[i].Subscriptions) == 0 {
		return fmt.Errorf("react @v(%d) names no event", v)
	}
	return nil
}

func (r *Reactor) validateVersions() error {
	if r.Version == 0 {
		if len(r.Carried) > 0 {
			return fmt.Errorf("it carries other versions, but has none of its own")
		}
		return nil
	}
	if err := checkVersion(r.Version); err != nil {
		return err
	}
	for i := range r.Carried {
		if err := r.CheckReact(i); err != nil {
			return err
		}
	}
	return nil
}
