package loom

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// snapshotShape is the fingerprint agg's snapshots are written with and must
// have to be loaded. Code generated before AggregateDef.StateShape existed, and
// a def written by hand, have none: the Go type of the state stands in, so that
// their snapshots are checked too.
func snapshotShape(agg *AggregateDef, state AggregateState) string {
	if agg.StateShape != "" {
		return agg.StateShape
	}
	typ := reflect.TypeOf(state)
	written, ok := goShapes.Load(typ)
	if !ok {
		written, _ = goShapes.LoadOrStore(typ, goShape(typ))
	}
	sealed := slices.Clone(agg.StatePII)
	slices.Sort(sealed)
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\nsealed %q", written, sealed))
	return "go1:" + hex.EncodeToString(sum[:16])
}

var goShapes sync.Map // reflect.Type → string

// goShape writes out a state type: names, tags and types of its exported
// fields, and each named type it reaches once. Unexported fields are left
// out, as they are from its JSON.
func goShape(root reflect.Type) string {
	var b strings.Builder
	seen := map[reflect.Type]bool{}
	var walk func(t reflect.Type)
	walk = func(t reflect.Type) {
		if t == nil {
			b.WriteString("nil")
			return
		}
		if t.Name() != "" {
			b.WriteString(t.String())
			if seen[t] || t.PkgPath() == "" {
				return
			}
			seen[t] = true
			b.WriteString("=")
		}
		switch t.Kind() {
		case reflect.Pointer:
			b.WriteString("*")
			walk(t.Elem())
		case reflect.Slice:
			b.WriteString("[]")
			walk(t.Elem())
		case reflect.Array:
			fmt.Fprintf(&b, "[%d]", t.Len())
			walk(t.Elem())
		case reflect.Map:
			b.WriteString("map[")
			walk(t.Key())
			b.WriteString("]")
			walk(t.Elem())
		case reflect.Struct:
			b.WriteString("{")
			for i := range t.NumField() {
				if f := t.Field(i); f.IsExported() || f.Anonymous {
					fmt.Fprintf(&b, "%s %q ", f.Name, f.Tag.Get("json"))
					walk(f.Type)
					b.WriteString(";")
				}
			}
			b.WriteString("}")
		default:
			b.WriteString(t.Kind().String())
		}
	}
	walk(root)
	return b.String()
}
