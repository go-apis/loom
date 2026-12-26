package gen

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/go-apis/loom/schema"
)

// versioned names a method after its version. A loop or process that declares
// no version (0) keeps the plain name; one that does has no plain name, so a
// change of the current version cannot put old code behind the new number: it
// does not compile (ADR 0022).
func versioned(name string, version int) string {
	if version == 0 {
		return name
	}
	return fmt.Sprintf("%sV%d", name, version)
}

func lookMethod(a *schema.Aggregate, version int) string {
	return versioned("Look"+exported(a.Name), version)
}

func migrateMethod(a *schema.Aggregate, m schema.Migration) string {
	return fmt.Sprintf("Migrate%sV%dToV%d", exported(a.Name), m.From, m.To)
}

func reactMethod(event string, version int) string { return versioned("On"+event, version) }

// loopMethod is one method that a @loop aggregate adds to Look.
type loopMethod struct{ name, doc string }

// lookMethods are the methods a @loop aggregate adds to Look: a look for each
// version it carries, then its migrations.
func lookMethods(a *schema.Aggregate) []loopMethod {
	if a.Version == 0 {
		return []loopMethod{{name: lookMethod(a, 0)}}
	}
	var out []loopMethod
	for _, v := range a.Versions() {
		m := loopMethod{name: lookMethod(a, v)}
		m.doc = fmt.Sprintf("%s looks at the instances that are at version %d.", m.name, v)
		if v == a.Version {
			m.doc = fmt.Sprintf("%s looks at the instances that are at version %d, where new ones begin.", m.name, v)
		}
		out = append(out, m)
	}
	for _, mig := range a.Migrations {
		name := migrateMethod(a, mig)
		out = append(out, loopMethod{name, fmt.Sprintf("%s moves one instance from version %d to %d, when an operator asks for it.", name, mig.From, mig.To)})
	}
	return out
}

// checkLookMethods refuses two loops that would add one method to Look: Item at
// @v(2) and an aggregate ItemV2 without a version are both LookItemV2.
func (g *generator) checkLookMethods() error {
	from := map[string]string{}
	for _, a := range g.loopingAggregates() {
		for _, m := range lookMethods(a) {
			if other, ok := from[m.name]; ok {
				return fmt.Errorf("aggregates %s and %s both generate the method %s of Look: rename one, or declare @v on both", other, a.Name, m.name)
			}
			from[m.name] = a.Name
		}
	}
	return nil
}

// reactionsOf are a reactor's versions, the current one first.
func reactionsOf(r *schema.Reactor) []*schema.Reaction {
	current := &schema.Reaction{Version: r.Version, Subscriptions: r.Subscriptions, Effects: r.Effects, Idempotent: r.Idempotent}
	return append([]*schema.Reaction{current}, r.Carried...)
}

// loopVersions renders what a loop's versions add to its definition.
func loopVersions(b *strings.Builder, a *schema.Aggregate) {
	if a.Version == 0 {
		return
	}
	fmt.Fprintf(b, "\t\tdef.Version = %d\n\t\tdef.Looks = map[int]loom.LookFunc{\n", a.Version)
	for _, v := range a.Versions() {
		fmt.Fprintf(b, "\t\t\t%d: impl.Look.%s,\n", v, lookMethod(a, v))
	}
	b.WriteString("\t\t}\n")
	if len(a.Migrations) == 0 {
		return
	}
	b.WriteString("\t\tdef.Migrations = []loom.LoopMigrationDef{\n")
	for _, m := range a.Migrations {
		fmt.Fprintf(b, "\t\t\t{From: %d, To: %d, Migrate: impl.Look.%s},\n", m.From, m.To, migrateMethod(a, m))
	}
	b.WriteString("\t\t}\n")
}

// inVersions renders the Versions field of a declaration with @in.
func inVersions(in []int) string {
	if len(in) == 0 {
		return ""
	}
	in = slices.Sorted(slices.Values(in))
	parts := make([]string, len(in))
	for i, v := range in {
		parts[i] = strconv.Itoa(v)
	}
	return ", Versions: []int{" + strings.Join(parts, ", ") + "}"
}
