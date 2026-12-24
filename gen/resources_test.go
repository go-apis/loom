package gen_test

import (
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

func TestResourceConstantCollisions(t *testing.T) {
	const head = "service worker\naggregate Lease @loop { state { status: string }\n"
	for _, tc := range []struct {
		name, src, identifier string
	}{
		{"normalized names", head + `resource a_b { driver: "proc" }
resource a__b { driver: "proc" }
}`, "LeaseResourceAB"},
		{"different aggregates", head + `resource pod_resource_main { driver: "proc" } }
aggregate LeaseResourcePod @loop {
  state { status: string }
  resource main { driver: "proc" }
}`, "LeaseResourcePodResourceMain"},
		{"event type", head + `resource pod { driver: "proc" }
  event LeaseResourcePod {}
}`, "LeaseResourcePod"},
		{"enum constant", head + `resource pod { driver: "proc" } }
enum LeaseResource { pod }`, "LeaseResourcePod"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := sdl.Parse(tc.src)
			if err != nil {
				t.Fatal(err)
			}
			for _, split := range []bool{false, true} {
				cfg := gen.Config{Dir: t.TempDir(), Package: "worker", Module: "example.com/worker", SplitGenerated: split}
				_, err := gen.Plan(s, cfg)
				if err == nil || !strings.Contains(err.Error(), "generated Go identifier "+tc.identifier) {
					t.Errorf("split=%t: got %v, want collision at %s", split, err, tc.identifier)
				}
			}
		})
	}
}
