package sdl_test

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

func TestTheSchemaRefusesBadResources(t *testing.T) {
	t.Run("valid declarations", func(t *testing.T) {
		s, err := sdl.Parse(`service worker
aggregate Lease @loop {
  state { status: string }
  resource pod { driver: "podman", start_timeout: 2m, stop_timeout: 30s }
  resource egress { driver: "proc" }
  resource disk_2 { driver: "disk" start_timeout: 1d }
}
aggregate Node @loop {
  state { status: string }
  resource pod { driver: "podman" stop_timeout: 2s }
}`)
		if err != nil {
			t.Fatal(err)
		}
		want := [][]schema.Resource{
			{
				{Name: "disk_2", Driver: "disk", StartTimeout: "1d", StopTimeout: "1m"},
				{Name: "egress", Driver: "proc", StartTimeout: "5m", StopTimeout: "1m"},
				{Name: "pod", Driver: "podman", StartTimeout: "2m", StopTimeout: "30s"},
			},
			{{Name: "pod", Driver: "podman", StartTimeout: "5m", StopTimeout: "2s"}},
		}
		for i, agg := range s.Aggregates {
			if !reflect.DeepEqual(agg.Resources, want[i]) {
				t.Errorf("%s resources = %+v, want %+v", agg.Name, agg.Resources, want[i])
			}
		}
	})
	for _, tc := range []struct {
		name, owner, declarations, want string
		line                            int
	}{
		{"plain aggregate", "aggregate Lease", `resource pod { driver: "proc" }`, "belongs to a @loop aggregate", 3},
		{"record", "record Lease", `resource pod { driver: "proc" }`, "belongs to a @loop aggregate", 3},
		{"duplicate", "aggregate Lease @loop", "resource pod { driver: \"proc\" }\nresource pod { driver: \"proc\" }", "declared twice", 4},
		{"agent first", "aggregate Lease @loop", "agent pod { kind: \"run\", deadline: 1m }\nresource pod { driver: \"proc\" }", "clashes with agent pod", 4},
		{"resource first", "aggregate Lease @loop", "resource pod { driver: \"proc\" }\nagent pod { kind: \"run\", deadline: 1m }", "clashes with resource pod", 4},
		{"missing driver", "aggregate Lease @loop", `resource pod { start_timeout: 1m }`, "requires a driver", 3},
		{"empty driver", "aggregate Lease @loop", `resource pod { driver: "" }`, "driver must be a non-empty string", 3},
		{"bare driver", "aggregate Lease @loop", `resource pod { driver: proc }`, "driver must be a non-empty string", 3},
		{"repeated driver", "aggregate Lease @loop", `resource pod { driver: "proc", driver: "other" }`, `repeated key "driver"`, 3},
		{"repeated start timeout", "aggregate Lease @loop", `resource pod { driver: "proc", start_timeout: 1m, start_timeout: 2m }`, `repeated key "start_timeout"`, 3},
		{"repeated stop timeout", "aggregate Lease @loop", `resource pod { driver: "proc", stop_timeout: 1m, stop_timeout: 2m }`, `repeated key "stop_timeout"`, 3},
		{"zero start timeout", "aggregate Lease @loop", "resource pod { driver: \"proc\"\nstart_timeout: 0s }", "start_timeout wants a positive duration", 4},
		{"zero stop timeout", "aggregate Lease @loop", `resource pod { driver: "proc", stop_timeout: 0m }`, "stop_timeout wants a positive duration", 3},
		{"negative timeout", "aggregate Lease @loop", `resource pod { driver: "proc", stop_timeout: -1s }`, "unexpected character '-'", 3},
		{"bad unit", "aggregate Lease @loop", `resource pod { driver: "proc", stop_timeout: 1z }`, "stop_timeout wants a positive duration", 3},
		{"overflowing days", "aggregate Lease @loop", `resource pod { driver: "proc", start_timeout: 300000d }`, "start_timeout wants a positive duration", 3},
		{"unknown key", "aggregate Lease @loop", "resource pod { driver: \"proc\"\n timeout: 1m }", `unknown key "timeout"`, 4},
		{"uppercase name", "aggregate Lease @loop", `resource Pod { driver: "proc" }`, "must match [a-z][a-z0-9_]*", 3},
		{"leading underscore", "aggregate Lease @loop", `resource _pod { driver: "proc" }`, "must match [a-z][a-z0-9_]*", 3},
		{"leading digit", "aggregate Lease @loop", `resource 1pod { driver: "proc" }`, "must match [a-z][a-z0-9_]*", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdl.ParseFiles([]sdl.File{
				{Path: "service.loom", Src: "service worker"},
				{Path: "loops/lease.loom", Src: tc.owner + " {\nstate { status: string }\n" + tc.declarations + "\n}"},
			})
			pos := fmt.Sprintf("loops/lease.loom:%d: ", tc.line)
			if err == nil || !strings.HasPrefix(err.Error(), pos) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %s with %q", err, pos, tc.want)
			}
		})
	}
}
