package schema

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

// StateShape fingerprints the shape an aggregate's state has in a snapshot:
// each field's name, its type with the named types it reaches, whether it can
// be null, and whether it is sealed (@pii, @secret). Two schemas give the same
// fingerprint exactly when these are the same, whatever the order they are
// declared in.
//
// It leaves out what does not change how a saved state reads: docs, access
// rules, `!`, and the values of an enum. The fold's code is not part of it.
//
// The leading 1 is the version of this format. A change to what is hashed
// makes every saved snapshot fold once more, so raise it only for a reason.
func (s *Schema) StateShape(a *Aggregate) string {
	var b strings.Builder
	reached := map[string]bool{}
	var pending []string
	fields := func(pl *Payload) {
		props := payloadProps(pl)
		names := make([]string, 0, len(props))
		for name := range props {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			f := props[name]
			fmt.Fprintf(&b, " %q %s", name, s.typeShape(f, func(ref string) {
				if !reached[ref] {
					reached[ref] = true
					pending = append(pending, ref)
				}
			}))
			if f != nil && (f.PII || f.Secret) {
				b.WriteString(" sealed")
			}
			b.WriteString("\n")
		}
	}
	b.WriteString("state\n")
	fields(a.State)
	// Fields are walked in name order, so the named types are met in the same
	// order each time. One that holds itself is written once.
	for len(pending) > 0 {
		ref := pending[0]
		pending = pending[1:]
		fmt.Fprintf(&b, "type %q\n", ref)
		if t := s.FindType(ref); t != nil {
			fields(t.Payload)
		}
	}
	sum := sha256.Sum256([]byte(b.String()))
	return "1:" + hex.EncodeToString(sum[:16])
}

func (s *Schema) typeShape(pl *Payload, reach func(ref string)) string {
	if pl == nil {
		return "any"
	}
	var shape string
	switch {
	case pl.Ref != "" && s.FindEnum(pl.Ref) != nil:
		shape = fmt.Sprintf("enum %q", pl.Ref)
	case pl.Ref != "":
		reach(pl.Ref)
		shape = fmt.Sprintf("type %q", pl.Ref)
	case pl.Type == "array":
		// a list is a slice whether or not it can be null
		return "[" + s.typeShape(pl.Items, reach) + "]"
	default:
		shape = pl.Type + "/" + pl.Format
	}
	if pl.Nullable {
		shape += "?"
	}
	return shape
}
