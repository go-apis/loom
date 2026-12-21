package gen

import (
	"slices"
	"testing"

	"github.com/go-apis/loom/sdl"
)

func TestEnumExtensionFilesSourceOrder(t *testing.T) {
	// ParseFiles is explicitly ordered, not necessarily lexical. The generated
	// runtime sorts the part keys to remove any dependence on Go init order.
	s, err := sdl.ParseFiles([]sdl.File{{Path: "z.loom", Src: "service shop\nenum State += { second }"}, {Path: "a.loom", Src: "enum State { first }\nenum State += { third }"}})
	if err != nil {
		t.Fatal(err)
	}
	e := s.Enums[0]
	parts, err := new(generator).enumParts(e)
	if err != nil || len(parts) != 2 || parts[0].key >= parts[1].key {
		t.Fatalf("bad keys: %v %v", parts, err)
	}
	got := slices.Clone(e.Values[:enumHomeSize(e)])
	for _, part := range parts {
		got = append(got, part.values...)
	}
	if !slices.Equal(got, []string{"first", "second", "third"}) {
		t.Fatal(got)
	}
}
