package e2e_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// resourceAcceptance maps every row of the acceptance table in
// specs/loom-held-resources.md §11 to the packages that test it under the
// row's own name.
var resourceAcceptance = map[string][]string{
	"TestAHeldResourceStartsOnce":              {"internal/e2e"},
	"TestACrashAfterTheTurnStillStarts":        {"internal/e2e"},
	"TestACrashDuringStartDoesNotStartTwice":   {"internal/e2e"},
	"TestANewControllerAdoptsLiveResources":    {"internal/e2e"},
	"TestAnExitReachesTheLook":                 {"internal/e2e"},
	"TestAWatchedExitWakesTheLoop":             {"internal/e2e"},
	"TestRestartStopsThenStartsTheNextAttempt": {"internal/e2e"},
	"TestStartFailuresRetryThenFail":           {"internal/e2e"},
	"TestLookDoneReleasesInReverse":            {".", "internal/e2e"},
	"TestAStopThatFailsComesBackToTheLoop":     {".", "internal/e2e"},
	"TestAParkedLoopKeepsItsResources":         {"internal/e2e"},
	"TestAnOrphanIsStoppedAndAnOwnedOneKept":   {".", "internal/e2e"},
	"TestTheSweepStopsAtItsLimit":              {"."},
	"TestALocalDriverRefusesAnElection":        {"."},
	"TestTheSchemaRefusesBadResources":         {"sdl"},
	"TestASpecIsLimited":                       {"."},
	"TestResourceScope":                        {"."},
	"TestResourceRollback":                     {"."},
	"TestResourceClaimFence":                   {"."},
	"TestResourceUncertainStart":               {"internal/e2e"},
	"TestResourceReleaseDuringStart":           {".", "internal/e2e"},
	"TestResourceRestartStates":                {"."},
	"TestResourceObservationLoss":              {".", "internal/e2e"},
	"TestResourceEndingRecovery":               {".", "internal/e2e"}, // and TestResourceFaultSchedules, resource_faults_test.go
	"TestResourceSweepQuarantine":              {"."},
	"TestResourceParkedRelease":                {".", "internal/e2e"},
	"TestResourceOperator":                     {".", "internal/e2e"},
	"TestResourceBinding":                      {"."},
	"TestResourceRetention":                    {".", "internal/e2e"},
	"TestResourceRedaction":                    {"."},
	"TestResourceSurfaceRedaction":             {".", "internal/e2e"},
}

// TestResourceStore proves the fixture the other tests stand on, and that
// the acceptance table is covered.
func TestResourceStore(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newHeldLease(t, store, time.Minute, false)
		c := h.client(t, false)
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, bound, err := c.ResourceBinding(t.Context()); err != nil || bound {
			t.Fatalf("a new store: bound=%v err=%v", bound, err)
		}
	})

	t.Run("an unreachable server fails and does not skip", func(t *testing.T) {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestResourceStore$/^postgres$", "-test.v")
		cmd.Env = append(os.Environ(), "LOOM_TEST_STORE=", "LOOM_TEST_PG=host=/nonexistent dbname=none sslmode=disable")
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "--- FAIL: TestResourceStore/postgres") || strings.Contains(string(out), "--- SKIP") {
			t.Fatalf("err=%v\n%s", err, out)
		}
	})

	t.Run("every acceptance row has its test", func(t *testing.T) {
		root := filepath.Join("..", "..")
		read := func(name string) string {
			t.Helper()
			text, err := os.ReadFile(filepath.Join(root, "specs", name))
			if err != nil {
				t.Fatal(err)
			}
			return string(text)
		}
		var rows []string
		for _, m := range regexp.MustCompile("(?m)^\\| `(Test\\w+)` \\|").FindAllStringSubmatch(read("loom-held-resources.md"), -1) {
			rows = append(rows, m[1])
		}
		slices.Sort(rows)
		if mapped := slices.Sorted(maps.Keys(resourceAcceptance)); !slices.Equal(rows, mapped) {
			t.Fatalf("§11 lists\n%v\nand the map\n%v", rows, mapped)
		}
		// The queue marks with + what has to run on both stores.
		both := map[string]bool{}
		for _, m := range regexp.MustCompile(`\+(Test\w+)`).FindAllStringSubmatch(read("loom-held-resources.harn.md"), -1) {
			both[m[1]] = true
		}
		found := map[string]string{} // package and test to the test's source
		for _, pkg := range []string{".", "internal/e2e", "sdl"} {
			files, err := filepath.Glob(filepath.Join(root, pkg, "*resource*_test.go"))
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range files {
				text, err := os.ReadFile(name)
				if err != nil {
					t.Fatal(err)
				}
				parsed, err := parser.ParseFile(token.NewFileSet(), name, text, 0)
				if err != nil {
					t.Fatal(err)
				}
				for _, d := range parsed.Decls {
					if f, ok := d.(*ast.FuncDecl); ok && f.Recv == nil {
						found[pkg+" "+f.Name.Name] = string(text[f.Pos()-parsed.FileStart : f.End()-parsed.FileStart])
					}
				}
			}
		}
		for name, pkgs := range resourceAcceptance {
			for _, pkg := range pkgs {
				source, ok := found[pkg+" "+name]
				if !ok {
					t.Errorf("%s has no %s", pkg, name)
				}
				if both[name] && !strings.Contains(source, "ResourceStores(") && !strings.Contains(source, "forIntentTurns(") {
					t.Errorf("%s in %s does not run on both stores", name, pkg)
				}
				if strings.Contains(source, "t.Skip") {
					t.Errorf("%s in %s can skip", name, pkg)
				}
			}
		}
	})
}
