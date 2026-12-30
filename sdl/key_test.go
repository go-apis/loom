package sdl

import (
	"slices"
	"strings"
	"testing"
)

func TestNaturalKey(t *testing.T) {
	s, err := Parse(`service gates

enum Zone { public staff }

aggregate Door @table @key(site_id, door_number, zone, inside) {
  state { site_id: uuid door_number: int zone: Zone inside: bool }
  command HangDoor { site_id: uuid! } -> DoorHung
  event DoorHung { site_id: uuid! }
}

record Badge @key(code) {
  state { code: string }
  command SaveBadge { code: string! }
}

aggregate TemporaryScaffoldingEntrance @table @key(construction_site_reference, entrance_number) {
  state { construction_site_reference: string entrance_number: int }
  command Raise -> Raised
  event Raised { entrance_number: int }
}

record Plain {
  state { key: string }
  command SavePlain { key: string! }
}
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	door, long := s.Aggregates[0], s.Aggregates[1]
	if want := []string{"site_id", "door_number", "zone", "inside"}; !slices.Equal(door.Key, want) {
		t.Errorf("Door's key is %v; want %v", door.Key, want)
	}
	if got := s.Records[0].Key; !slices.Equal(got, []string{"code"}) {
		t.Errorf("Badge's key is %v", got)
	}
	index := door.KeyIndex()
	var columns []string
	for _, c := range index.Columns {
		columns = append(columns, c.Name)
	}
	if index.Name != "loom_key_door_site_id_door_number_zone_inside" || !slices.Equal(columns, []string{"service", "namespace", "site_id", "door_number", "zone", "inside"}) {
		t.Errorf("Door's index is %s %v", index.Name, columns)
	}
	// PostgreSQL would cut a longer name short, and another key's with it
	name := long.KeyIndex().Name
	long.Key = []string{"construction_site_reference"}
	if other := long.KeyIndex().Name; len(name) > 63 || len(other) > 63 || name == other {
		t.Errorf("two keys' indexes are named %q and %q; want two names of 63 bytes at most", name, other)
	}
}

func TestNaturalKeyRefusals(t *testing.T) {
	for name, tc := range map[string]struct{ decl, want string }{
		"no field":       {`record Badge @key { state { code: string } command Save }`, "@key wants at least one state field"},
		"not a field":    {`record Badge @key(serial) { state { code: string } command Save }`, "@key(serial) is not a state field"},
		"twice":          {`record Badge @key(code, code) { state { code: string } command Save }`, "@key names code twice"},
		"pii":            {`record Badge @key(code) { state { code: string @pii } command Save }`, "cannot be a @pii or @secret field"},
		"hidden field":   {`record Badge @key(code) { state { code: string @allow(kind: admin) } command Save }`, "cannot be a field with its own @allow"},
		"timestamp":      {`record Badge @key(at) { state { at: timestamp } command Save }`, "must be a string, uuid, int, bool, or enum field"},
		"float":          {`record Badge @key(size) { state { size: float } command Save }`, "must be a string, uuid, int, bool, or enum field"},
		"list":           {`record Badge @key(codes) { state { codes: [string] } command Save }`, "must be a string, uuid, int, bool, or enum field"},
		"a command's":    {`record Badge @key(code) { state { code: string } command Save { key: string! } }`, "command Save field key"},
		"no table":       {`aggregate Door @key(code) { state { code: string } command Hang -> Hung event Hung { code: string } }`, "@key needs @table"},
		"on an entity":   {`entity Row @key(code) { code: string }`, "@key"},
		"unknown beside": {`record Badge @key(code) @unique { state { code: string } command Save }`, "unknown directive @unique"},
	} {
		t.Run(name, func(t *testing.T) {
			s, err := Parse("service gates\n" + tc.decl + "\n")
			if err == nil {
				err = s.Validate()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v; want %q", err, tc.want)
			}
		})
	}
}
