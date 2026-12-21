package sdl_test

import (
	"strings"
	"testing"

	"github.com/go-apis/loom/sdl"
)

func TestRoadmapOwnershipConflicts(t *testing.T) {
	for _, tc := range []struct{ name, owner, first, second string }{
		{"imports", "a", "consume a.Created { count: int }", "consume b.Created { count: int }"},
		{"local import", "reader", "event Created", "consume b.Created"},
		{"nested local reference", "reader", "aggregate Box { event Created }", "process watch { on b.Created }"},
		{"projection import", "a", "projection tally -> Counts { on a.Created }", "consume b.Created"},
		{"references", "a", "process watch { on a.Created }", "process audit { on b.Created }"},
		{"qualified upcast", "a", "upcast a.Created @from(1)", "consume b.Created"},
		{"local upcast conflict", "reader", "event Created @v(2)", "upcast b.Created @from(1)"},
	} {
		for _, reverse := range []bool{false, true} {
			name, first, second := tc.name, tc.first, tc.second
			if reverse {
				name, first, second = name+"/reverse", second, first
			}
			t.Run(name, func(t *testing.T) {
				s, err := sdl.ParseFiles([]sdl.File{
					{Path: "first.loom", Src: "service reader\n" + first},
					{Path: "second.loom", Src: "service reader\n\n" + second},
				})
				if s != nil || err == nil {
					t.Fatalf("expected ownership error, got schema %v, error %v", s, err)
				}
				for _, part := range []string{"second.loom:3:", tc.owner + ".Created", "b.Created"} {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("error %q missing %q", err, part)
					}
				}
			})
		}
	}
}

func TestRoadmapOwnershipUniqueImport(t *testing.T) {
	s, err := sdl.ParseFiles([]sdl.File{
		{Path: "handlers.loom", Src: `service reader
entity Counts { count: int }
projection tally -> Counts { on Created }
process watch { on b.Created }`},
		{Path: "imports.loom", Src: "consume b.Created { count: int }\nconsume b.Created"},
	})
	if err != nil {
		t.Fatal(err)
	}
	e := s.FindEvent("Created")
	if len(s.Events) != 1 || e == nil || e.Service != "b" || e.File != "imports.loom" || e.Payload == nil || e.Payload.Properties["count"] == nil || s.Projections[0].Subscriptions[0].Event != "Created" {
		t.Fatalf("unexpected imported event or projection: %+v, %+v", e, s.Projections[0])
	}
}

func TestRoadmapOwnershipSameOwnerUpcast(t *testing.T) {
	for _, src := range []string{
		"event Created @v(2)\nupcast reader.Created @from(1)",
		"upcast reader.Created @from(1)\nevent Created @v(2)",
	} {
		s, err := sdl.Parse("service reader\n" + src)
		if err != nil {
			t.Fatal(err)
		}
		e := s.FindEvent("Created")
		if e == nil || e.Version != 2 || len(e.Upcasts) != 1 || e.Upcasts[0] != 1 {
			t.Fatalf("upcast on reader.Created: %+v", e)
		}
	}
}
