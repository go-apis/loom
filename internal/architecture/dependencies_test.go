// Package architecture_test verifies the dependency and navigation rules
// described in docs/architecture/overview.md.
package architecture_test

import (
	"os/exec"
	"strings"
	"testing"
)

const module = "github.com/go-apis/loom"

// Check the runtime's complete non-test dependency tree, not only its
// immediate imports. A bridge through another package must not bypass this.
func runtimeAllows(path string) bool {
	for _, prefix := range []string{
		module + "/cmd",
		module + "/cli",
		module + "/providers",
		module + "/gen",
		module + "/graphql",
		module + "/mcp",
		module + "/internal/gateway",
		"github.com/graphql-go/graphql",
		"github.com/modelcontextprotocol/go-sdk",
		"cloud.google.com/go",
		"google.golang.org/api",
		"github.com/aws/aws-sdk-go",
		"github.com/aws/aws-sdk-go-v2",
	} {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return false
		}
	}
	return true
}

func list(t *testing.T, args ...string) []string {
	t.Helper()
	cmd := exec.Command("go", append([]string{"list"}, args...)...)
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		if e, ok := err.(*exec.ExitError); ok {
			t.Log(string(e.Stderr))
		}
		t.Fatalf("go list %v: %v", args, err)
	}
	return strings.Fields(string(out))
}

func TestArchitectureRuntime(t *testing.T) {
	deps := list(t, "-deps", ".")
	if len(deps) == 0 || deps[len(deps)-1] != module {
		t.Fatal("missing Loom runtime in dependency list")
	}
	for _, path := range deps {
		if !runtimeAllows(path) {
			t.Errorf("root runtime must not depend on %s", path)
		}
	}
}

func TestArchitectureIndependentPackages(t *testing.T) {
	// These implementation packages do not own runtime state or use each
	// other. Keep their imports limited to the standard library.
	for _, name := range []string{"postgres", "sqlite", "retry", "telemetry"} {
		path := module + "/internal/" + name
		deps := list(t, "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", path)
		if len(deps) != 1 || deps[0] != path {
			t.Errorf("%s should be standard library only; non-standard packages: %v", path, deps)
		}
	}
}

func TestArchitectureImportRules(t *testing.T) {
	for _, path := range []string{
		module + "/cli/replay",
		module + "/cmd/loom",
		module + "/providers/gcs",
		module + "/gen",
		module + "/graphql",
		module + "/mcp",
		module + "/internal/gateway",
		"github.com/graphql-go/graphql",
		"github.com/modelcontextprotocol/go-sdk/mcp",
		"cloud.google.com/go/storage",
		"github.com/aws/aws-sdk-go-v2/service/s3",
		"github.com/aws/aws-sdk-go/aws",
		"google.golang.org/api/option",
	} {
		if runtimeAllows(path) {
			t.Errorf("allowed forbidden dependency %s", path)
		}
	}
	for _, path := range []string{
		module,
		module + "/mesh",
		module + "/internal/sqlite",
		module + "/generationx",
		"example.com/cli",
	} {
		if !runtimeAllows(path) {
			t.Errorf("rejected unrelated dependency %s", path)
		}
	}
}
