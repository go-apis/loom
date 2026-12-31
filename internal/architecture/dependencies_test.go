// Package architecture_test verifies the dependency and navigation rules
// described in docs/architecture/overview.md.
package architecture_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
	for _, name := range []string{"postgres", "sqlite", "retry", "telemetry", "resourceid", "jsondoc", "mediatype", "stopsignal", "panics"} {
		path := module + "/internal/" + name
		deps := list(t, "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", path)
		if len(deps) != 1 || deps[0] != path {
			t.Errorf("%s should be standard library only; non-standard packages: %v", path, deps)
		}
	}
}

func TestWorkflowT01ClaimantOpenerBoundary(t *testing.T) {
	const faultPackage = module + "/internal/faultschedule"
	// go list selects the same non-test sources as the runtime dependency
	// check. Inspect only packages that can refer to the internal opener.
	const format = `{{if ne .ImportPath "` + module + `/loomtest"}}{{range .Imports}}{{if eq . "` +
		faultPackage + `"}}{{range $.GoFiles}}{{$.ImportPath}}/{{.}}{{"\n"}}{{end}}{{end}}{{end}}{{end}}`
	for _, path := range list(t, "-f", format, "./...") {
		file := filepath.Join("../..", strings.TrimPrefix(path, module+"/"))
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if path != faultPackage {
				continue
			}
			name := "faultschedule"
			if imp.Name != nil {
				name = imp.Name.Name
			}
			if name == "." {
				t.Errorf("%s uses a dot import for the fixture package", filepath.Base(file))
				continue
			}
			ast.Inspect(f, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "OpenClaimant" {
					if id, ok := sel.X.(*ast.Ident); ok && id.Name == name {
						t.Errorf("%s reaches the fixture opener outside loomtest", filepath.Base(file))
					}
				}
				return true
			})
		}
	}
}

// Only tests may open a client on a simulated clock: no source of any package
// that a service can import names the opener, or the field it sets. A replay
// runs on one, cannot be started, and is opened by loomtest alone.
func TestSimulatedClockStaysInTests(t *testing.T) {
	allowed := map[string]bool{
		module + "/internal/faultschedule/claimant.go": true, // declares it
		module + "/clock.go":                           true, // runnerClock, unexported
		module + "/workflow_test_client.go":            true, // registers it
		module + "/replay_run.go":                      true, // a replay's client
	}
	for _, path := range list(t, "-f", `{{range .GoFiles}}{{$.ImportPath}}/{{.}}{{"\n"}}{{end}}`, "./...") {
		if allowed[path] {
			continue
		}
		source, err := os.ReadFile(filepath.Join("../..", strings.TrimPrefix(path, module+"/")))
		if err != nil {
			t.Fatal(err)
		}
		names := []string{"OpenController", "RegisterControllerOpener", "newSimulatedClient", "runnerClock{", "newReplayClient"}
		if path != module+"/loomtest/replay.go" {
			names = append(names, "replay.Open[", "replay.Open(")
		}
		for _, name := range names {
			if strings.Contains(string(source), name) {
				t.Errorf("%s uses %s outside the tests", path, name)
			}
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
