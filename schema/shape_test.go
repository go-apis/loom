package schema_test

import (
	"testing"

	"github.com/go-apis/loom/sdl"
)

const shapeState = `
  state {
    status: Status
    total: int
    tin: string @pii
    lines: [Line]
    home: Address?
  }`

func shapeSchema(t *testing.T, state, types string) string {
	t.Helper()
	s, err := sdl.Parse("service shapes\naggregate Order @snapshot(5) {" + state + "\n  command Place -> Placed\n  event Placed { total: int! }\n}\n" + types)
	if err != nil {
		t.Fatal(err)
	}
	return s.StateShape(s.Aggregates[0])
}

const shapeTypes = `
enum Status { open closed }
type Line { sku: string! qty: int }
type Address { city: string parent: Address? }
`

// TestStateShapeIsStable pins the fingerprint. If this fails, every snapshot
// that a release wrote is folded again after the next one: raise the format's
// version on purpose, or do not change what is hashed.
func TestStateShapeIsStable(t *testing.T) {
	const want = "1:0e0317e165a424dde4790c9d8fc8fcdd"
	for range 20 { // fields are held in a map
		if got := shapeSchema(t, shapeState, shapeTypes); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

func TestStateShapeFollowsTheState(t *testing.T) {
	base := shapeSchema(t, shapeState, shapeTypes)
	for name, c := range map[string]struct {
		state, types string
		same         bool
	}{
		"fields in another order": {same: true, types: shapeTypes, state: `
  state {
    home: Address?
    lines: [Line]
    tin: string @pii
    total: int
    status: Status
  }`},
		"docs, required, access and secret": {same: true, types: shapeTypes, state: `
  state {
    /// How far it got.
    status: Status!
    total: int! @allow(kind: admin)
    tin: string @secret
    lines: [Line]!
    home: Address?
  }`},
		"a value added to an enum": {same: true, state: shapeState, types: `
enum Status { open closed lost }
type Line { sku: string! qty: int }
type Address { city: string parent: Address? }
`},
		"a field added": {types: shapeTypes, state: `
  state {
    status: Status
    total: int
    tin: string @pii
    lines: [Line]
    home: Address?
    note: string
  }`},
		"a field removed": {types: shapeTypes, state: `
  state {
    status: Status
    tin: string @pii
    lines: [Line]
    home: Address?
  }`},
		"a field renamed": {types: shapeTypes, state: `
  state {
    status: Status
    total_cents: int
    tin: string @pii
    lines: [Line]
    home: Address?
  }`},
		"a field retyped": {types: shapeTypes, state: `
  state {
    status: Status
    total: float
    tin: string @pii
    lines: [Line]
    home: Address?
  }`},
		"a field that can be null": {types: shapeTypes, state: `
  state {
    status: Status
    total: int?
    tin: string @pii
    lines: [Line]
    home: Address?
  }`},
		"a field no longer sealed": {types: shapeTypes, state: `
  state {
    status: Status
    total: int
    tin: string
    lines: [Line]
    home: Address?
  }`},
		"a field of a type in a list": {state: shapeState, types: `
enum Status { open closed }
type Line { sku: string! qty: int price: int }
type Address { city: string parent: Address? }
`},
		"a field of a type that holds itself": {state: shapeState, types: `
enum Status { open closed }
type Line { sku: string! qty: int }
type Address { city: string street: string parent: Address? }
`},
	} {
		t.Run(name, func(t *testing.T) {
			if got := shapeSchema(t, c.state, c.types); (got == base) != c.same {
				t.Errorf("%s, and %s before; the same: want %t", got, base, c.same)
			}
		})
	}
}
