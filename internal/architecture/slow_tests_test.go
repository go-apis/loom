package architecture_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// The two checks of docs/notes/test-suites.md against slow tests: no new sleep
// on the real clock, and no entry for a test that is gone in the list of slow tests.

const (
	sleepList = "internal/architecture/sleeps.txt"
	slowList  = "docs/measurements/release-candidate/slow-tests.txt"
)

type goFile struct {
	fset *token.FileSet
	*ast.File
	lines []string
}

func parseGo(name, source string) (goFile, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, source, parser.ParseComments)
	return goFile{fset, f, strings.Split(source, "\n")}, err
}

func (f goFile) line(p token.Pos) int { return f.fset.Position(p).Line }

// imported are the names that the file has for a package, "." for a dot import.
func (f goFile) imported(pkg string) (names []string) {
	for _, imp := range f.Imports {
		if p, _ := strconv.Unquote(imp.Path.Value); p != pkg {
			continue
		}
		if imp.Name != nil {
			names = append(names, imp.Name.Name)
		} else {
			names = append(names, path.Base(pkg))
		}
	}
	return names
}

// is reports whether n is the member of the package, and not of a variable with its name.
func (f goFile) is(n ast.Node, pkg, member string) bool {
	switch n := n.(type) {
	case *ast.SelectorExpr:
		id, ok := n.X.(*ast.Ident)
		return ok && n.Sel.Name == member && id.Obj == nil && slices.Contains(f.imported(pkg), id.Name)
	case *ast.Ident: // from a dot import: a field, a method or what this file declares is not among the unresolved
		return n.Name == member && slices.Contains(f.Unresolved, n) && slices.Contains(f.imported(pkg), ".")
	}
	return false
}

// body is the function that an argument is: written there, or named and declared in this file.
func body(arg ast.Expr) ast.Node {
	id, ok := arg.(*ast.Ident)
	if !ok || id.Obj == nil {
		return arg
	}
	switch d := id.Obj.Decl.(type) {
	case *ast.FuncDecl:
		return d
	case *ast.AssignStmt:
		for i, left := range d.Lhs {
			if l, ok := left.(*ast.Ident); ok && l.Name == id.Name && len(d.Rhs) == len(d.Lhs) {
				return d.Rhs[i]
			}
		}
	case *ast.ValueSpec:
		for i, left := range d.Names {
			if left.Name == id.Name && len(d.Values) == len(d.Names) {
				return d.Values[i]
			}
		}
	}
	return arg
}

// realTime is a line of a comment that starts with "real time:", and a reason after it.
// Other lines can stand above it, as Go makes one comment of all that follow each other.
var realTime = regexp.MustCompile(`(?m)^[ \t]*real time:\s*\S`)

// sleeps are the lines with a time.Sleep outside a function handed to synctest.Test
// and without a reason: a realTime comment, on the line or just above.
func (f goFile) sleeps() []int {
	if f.File == nil {
		return nil // no such file
	}
	simulated := map[ast.Node]bool{}
	ast.Inspect(f.File, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok && len(call.Args) == 2 && f.is(call.Fun, "testing/synctest", "Test") {
			simulated[body(call.Args[1])] = true
		}
		return true
	})
	reason := map[int]bool{}
	for _, c := range f.Comments {
		if !realTime.MatchString(c.Text()) {
			continue
		}
		first, last := f.line(c.Pos()), f.line(c.End())
		reason[first] = true
		// A comment behind other code is about that line only.
		if strings.HasPrefix(strings.TrimSpace(f.lines[first-1]), "/") {
			reason[last+1] = true
		}
	}
	var found []int
	ast.Inspect(f.File, func(n ast.Node) bool {
		if simulated[n] {
			return false
		}
		if f.is(n, "time", "Sleep") && !reason[f.line(n.Pos())] {
			found = append(found, f.line(n.Pos()))
		}
		return true
	})
	return found
}

// isTest reports whether go test runs the function as a test: TestXxx, where Xxx does
// not begin with a small letter, with one *testing.T and no result.
func (f goFile) isTest(fn *ast.FuncDecl) bool {
	rest, ok := strings.CutPrefix(fn.Name.Name, "Test")
	first, _ := utf8.DecodeRuneInString(rest)
	if !ok || unicode.IsLower(first) || fn.Recv != nil || fn.Type.Results.NumFields() > 0 || fn.Type.Params.NumFields() != 1 {
		return false
	}
	arg, ok := fn.Type.Params.List[0].Type.(*ast.StarExpr)
	return ok && f.is(arg.X, "testing", "T")
}

// products are the packages for services that no other package here uses, only tests.
// To the check they look like helpers of tests, so they are named.
var products = []string{"graphql", "providers/podman", "providers/pubsub"}

// goFiles are all Go files of the repository, by their path from its root.
func goFiles(t *testing.T) map[string]goFile {
	t.Helper()
	const root = "../.."
	files := map[string]goFile{}
	err := filepath.WalkDir(root, func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && file != root && strings.HasPrefix(d.Name(), ".") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(file, ".go") {
			return nil
		}
		source, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		name, _ := filepath.Rel(root, file)
		name = filepath.ToSlash(name)
		files[name], err = parseGo(name, string(source))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// testCode are those of the files that only tests use: the test files, all in a testdata
// directory, the packages that import testing, and those that nothing but such code
// imports. A package that nothing at all imports is for services, unless it is internal.
func testCode(all map[string]goFile) map[string]goFile {
	files, packages, imported := maps.Clone(all), map[string][]string{}, map[string]bool{}
	imports := func(name string) (dirs []string) {
		for _, imp := range files[name].Imports {
			if to, _ := strconv.Unquote(imp.Path.Value); to == module || strings.HasPrefix(to, module+"/") {
				dirs = append(dirs, path.Join(".", strings.TrimPrefix(to, module)))
			}
		}
		return dirs
	}
	for name := range files {
		if !strings.HasSuffix(name, "_test.go") && !strings.Contains("/"+name, "/testdata/") {
			packages[path.Dir(name)] = append(packages[path.Dir(name)], name)
		}
		for _, dir := range imports(name) {
			if dir != path.Dir(name) { // and not by its own tests
				imported[dir] = true
			}
		}
	}
	product := map[string]bool{}
	var reach func(dir string)
	reach = func(dir string) {
		if product[dir] || slices.ContainsFunc(packages[dir], func(name string) bool { return len(files[name].imported("testing")) > 0 }) {
			return
		}
		product[dir] = true
		for _, name := range packages[dir] {
			for _, to := range imports(name) {
				reach(to)
			}
		}
	}
	for dir := range packages {
		if slices.Contains(products, dir) || !imported[dir] && !strings.Contains("/"+dir+"/", "/internal/") {
			reach(dir)
		}
	}
	for dir := range product {
		for _, name := range packages[dir] {
			delete(files, name)
		}
	}
	return files
}

// checkSleeps compares the sleeps in the files with the numbers in the list.
func checkSleeps(files map[string]goFile, listed map[string]int) (wrong []string) {
	for _, name := range slices.Sorted(maps.Keys(files)) {
		found := files[name].sleeps()
		if len(found) <= listed[name] {
			continue
		}
		at := make([]string, len(found))
		for i, line := range found {
			at[i] = fmt.Sprintf("%s:%d", name, line)
		}
		wrong = append(wrong, fmt.Sprintf("%s: time.Sleep on the real clock, %d in this file and %d allowed. "+
			"Wait for a condition, with a limit and a message, or run the test in synctest.Test. If it has to be real, "+
			"give the reason in a comment on its line or the line above: // real time: ...", strings.Join(at, ", "), len(found), listed[name]))
	}
	for _, name := range slices.Sorted(maps.Keys(listed)) {
		if n := len(files[name].sleeps()); n < listed[name] {
			wrong = append(wrong, fmt.Sprintf("%s: the number for %s is %d, and the file has %d. Lower it, or take out the line at 0",
				sleepList, name, listed[name], n))
		}
	}
	return wrong
}

// checkSlow compares the list of slow tests with the tests that there are.
func checkSlow(files map[string]goFile, entries [][]string) (wrong []string) {
	tests := map[string]bool{}
	for name, f := range files {
		for _, d := range f.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && strings.HasSuffix(name, "_test.go") && f.isTest(fn) {
				tests["./"+path.Dir(name)+" "+fn.Name.Name] = true
			}
		}
	}
	seen := map[string]bool{}
	for _, e := range entries {
		if len(e) != 3 {
			wrong = append(wrong, fmt.Sprintf("%s: %q is not a limit, a package and a test", slowList, e))
			continue
		}
		dir, test := e[1], e[2]
		key := dir + " " + test
		if dir == "." {
			key = "./. " + test
		}
		if limit, err := strconv.ParseFloat(e[0], 64); err != nil || limit <= 5 {
			wrong = append(wrong, fmt.Sprintf("%s: the limit of %s is %q, and must be a number over the 5 seconds that every test has", slowList, test, e[0]))
		}
		if !tests[key] {
			wrong = append(wrong, fmt.Sprintf("%s: there is no test %s in %s. Take out its line", slowList, test, dir))
		}
		if seen[key] {
			wrong = append(wrong, fmt.Sprintf("%s: %s in %s has two lines", slowList, test, dir))
		}
		seen[key] = true
	}
	return wrong
}

// entries are the lines of a list, in words, without comments.
func entries(t *testing.T, list string) (lines [][]string) {
	t.Helper()
	source, err := os.ReadFile(filepath.Join("../..", list))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(source)) {
		if words := strings.Fields(line); len(words) > 0 && !strings.HasPrefix(line, "#") {
			lines = append(lines, words)
		}
	}
	return lines
}

func TestNoNewSleepsAndNoStaleSlowTests(t *testing.T) {
	files := testCode(goFiles(t))
	listed := map[string]int{}
	for _, e := range entries(t, sleepList) {
		n := 0
		if len(e) == 2 {
			n, _ = strconv.Atoi(e[0])
		}
		if n < 1 || listed[e[1]] != 0 {
			t.Fatalf("%s: %q is not a number over 0 and a file that has no other line", sleepList, e)
		}
		listed[e[1]] = n
	}
	for _, wrong := range append(checkSleeps(files, listed), checkSlow(files, entries(t, slowList))...) {
		t.Error(wrong)
	}
}

// Each check fails for what it is there for, and for nothing else.
func TestSlowTestChecksCatch(t *testing.T) {
	const head = "package p\nimport (\"testing\"; \"testing/synctest\"; \"time\")\n"
	for _, c := range []struct {
		name, code string
		listed     int
		want       string // of the only message; empty for none
	}{
		{"a new sleep", "func a() {\n\ttime.Sleep(1)\n}", 0, `^p/a_test\.go:4: time\.Sleep on the real clock.*Wait for a condition.*synctest\.Test.*real time:`},
		{"one more than listed", "func a() {\n\ttime.Sleep(1)\n\ttime.Sleep(1)\n}", 1, `^p/a_test\.go:4, p/a_test\.go:5: .*2 in this file and 1 allowed`},
		{"as many as listed", "func a() {\n\ttime.Sleep(1)\n}", 1, ``},
		{"a number that is too high", "func a() {\n\ttime.Sleep(1)\n}", 2, `the number for p/a_test\.go is 2, and the file has 1\. Lower it`},
		{"handed on as a value", "var nap = time.Sleep", 0, `^p/a_test\.go:3: `},
		{"a reason on the line", "func a() {\n\ttime.Sleep(1) // real time: the server's own timeout\n}", 0, ``},
		{"a reason above", "func a() {\n\t// real time: the server's own timeout\n\ttime.Sleep(1)\n}", 0, ``},
		{"a reason below another comment", "func a() {\n\t// Let the claim run out.\n\t// real time: the server's own timeout\n\ttime.Sleep(1)\n}", 0, ``},
		{"a reason of two lines below another comment", "func a() {\n\t// Let the claim run out.\n\t// real time: the server's\n\t// own timeout\n\ttime.Sleep(1)\n}", 0, ``},
		{"the words inside another comment", "func a() {\n\t// Let the claim run out,\n\t// not in real time: no\n\ttime.Sleep(1)\n}", 0, `^p/a_test\.go:6: `},
		{"a reason with nothing in it below another comment", "func a() {\n\t// Let the claim run out.\n\t// real time:\n\ttime.Sleep(1)\n}", 0, `^p/a_test\.go:6: `},
		{"a reason with nothing in it", "func a() {\n\t// real time:\n\ttime.Sleep(1)\n}", 0, `^p/a_test\.go:5: `},
		{"another comment", "func a() {\n\ttime.Sleep(1) // not real time: no\n}", 0, `^p/a_test\.go:4: `},
		{"the reason of the line above", "func a() {\n\ttime.Sleep(1) // real time: the server's\n\ttime.Sleep(1)\n}", 0, `^p/a_test\.go:5: `},
		{"in a bubble", "func a(t *testing.T) {\n\tsynctest.Test(t, func(t *testing.T) { go func() { time.Sleep(1) }() })\n}", 0, ``},
		{"in a named bubble", "func a(t *testing.T) {\n\tsynctest.Test(t, b)\n}\nfunc b(t *testing.T) { time.Sleep(1) }", 0, ``},
		{"in a bubble by := in the test", "func a(t *testing.T) {\n\tb := func(t *testing.T) { time.Sleep(1) }\n\tsynctest.Test(t, b)\n}", 0, ``},
		{"in a bubble by var in the test", "func a(t *testing.T) {\n\tvar b = func(t *testing.T) { time.Sleep(1) }\n\tsynctest.Test(t, b)\n}", 0, ``},
		{"in a bubble by var in the file", "var b func(*testing.T) = func(t *testing.T) { time.Sleep(1) }\nfunc a(t *testing.T) { synctest.Test(t, b) }", 0, ``},
		{"in the other function of a var", "var b, c = func(t *testing.T) {}, func(t *testing.T) {\n\ttime.Sleep(1)\n}\nfunc a(t *testing.T) { synctest.Test(t, b) }", 0, `^p/a_test\.go:4: `},
		{"by a dot import", "import . \"time\"\nfunc a() {\n\tSleep(1)\n}", 0, `^p/a_test\.go:5: `},
		{"by a second name", "import clock \"time\"\nfunc a() {\n\tclock.Sleep(1)\n}", 0, `^p/a_test\.go:5: `},
		{"another Sleep beside a dot import", "import . \"time\"\ntype c struct{ Sleep func(int) }\nfunc (c) nap() {\n\tc{Sleep: nil}.Sleep(1)\n}", 0, ``},
		{"in a bubble by a dot import", "import . \"testing/synctest\"\nfunc a(t *testing.T) {\n\tTest(t, func(t *testing.T) { time.Sleep(1) })\n}", 0, ``},
		{"beside a bubble", "func a(t *testing.T) {\n\tsynctest.Test(t, func(t *testing.T) {})\n\ttime.Sleep(1)\n}", 0, `^p/a_test\.go:5: `},
	} {
		t.Run(c.name, func(t *testing.T) {
			// An import in a raw string is the same import.
			for _, head := range []string{head, strings.ReplaceAll(head, `"`, "`")} {
				f, err := parseGo("a_test.go", head+c.code)
				if err != nil {
					t.Fatal(err)
				}
				files, listed := map[string]goFile{"p/a_test.go": f}, map[string]int{}
				if c.listed > 0 {
					listed["p/a_test.go"] = c.listed
				}
				expect(t, checkSleeps(files, listed), c.want)
			}
		})
	}

	f, err := parseGo("a_test.go", head+`
		func TestThere(t *testing.T) {}
		func TestUnnamed(*testing.T) {}
		func helper(t *testing.T) {}
		func Testable(t *testing.T) {}
		func TestMain(m *testing.M) {}
		func TestWith(t *testing.T, n int) {}
		func TestTwo(t, u *testing.T) {}
		func TestGives(t *testing.T) int { return 0 }
		func TestNothing() {}`)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]goFile{"a_test.go": f, "p/a_test.go": f}
	for _, c := range []struct{ name, entry, want string }{
		{"a slow test that exists", "7 ./p TestThere", ``},
		{"a slow test of the root package", "7 . TestThere", ``},
		{"a slow test that does not name its t", "7 ./p TestUnnamed", ``},
		{"an entry for a helper", "7 ./p helper", `there is no test helper in \./p`},
		{"an entry for a name that go test passes over", "7 ./p Testable", `there is no test Testable in`},
		{"an entry for TestMain", "7 ./p TestMain", `there is no test TestMain in`},
		{"an entry for a function with more than a t", "7 ./p TestWith", `there is no test TestWith in`},
		{"an entry for a function with two t", "7 ./p TestTwo", `there is no test TestTwo in`},
		{"an entry for a function with a result", "7 ./p TestGives", `there is no test TestGives in`},
		{"an entry for a function without a t", "7 ./p TestNothing", `there is no test TestNothing in`},
		{"an entry without a test", "7 ./p TestGone", `there is no test TestGone in \./p\. Take out its line`},
		{"an entry in another package", "7 ./q TestThere", `there is no test TestThere in \./q`},
		{"an entry under the limit of all", "5 ./p TestThere", `the limit of TestThere is "5"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			expect(t, checkSlow(files, [][]string{strings.Fields(c.entry)}), c.want)
		})
	}
}

// The sleeps of a package count if only tests use it, wherever it is.
func TestCodeThatOnlyTestsUse(t *testing.T) {
	use := func(pkgs ...string) string {
		source := "package p\n"
		for _, pkg := range pkgs {
			source += "import _ " + strconv.Quote(pkg) + "\n"
		}
		return source
	}
	files := map[string]goFile{}
	for name, source := range map[string]string{
		"cmd/loom/main.go":        use(module),
		"loom.go":                 use(module+"/internal/store", module+"/mesh"),
		"internal/store/store.go": use(),
		"mesh/mesh.go":            use(), // tests use it too
		"providers/s3/s3.go":      use(), // nothing here does but its own tests
		"providers/s3/s3_test.go": use(module + "/providers/s3"),
		"providers/pubsub/bus.go": use(), // only tests do, and it is in products

		"loom_test.go":                 use(module+"/mesh", module+"/helper", module+"/providers/pubsub"),
		"helper/helper.go":             use(module + "/helper/deep"),
		"helper/deep/deep.go":          use(),
		"kit/kit.go":                   use("testing", module+"/kithelper"),
		"kithelper/kithelper.go":       use(),
		"internal/fixture/f.go":        use(),
		"mesh/testdata/program/run.go": use(),
	} {
		f, err := parseGo(name, source)
		if err != nil {
			t.Fatal(err)
		}
		files[name] = f
	}
	want := []string{"helper/deep/deep.go", "helper/helper.go", "internal/fixture/f.go", "kit/kit.go", "kithelper/kithelper.go",
		"loom_test.go", "mesh/testdata/program/run.go", "providers/s3/s3_test.go"}
	if got := slices.Sorted(maps.Keys(testCode(files))); !slices.Equal(got, want) {
		t.Errorf("only tests use %q, want %q", got, want)
	}
}

// TestTheTimeCheck runs the judging of suite.sh on results that are written here, with
// a go command that answers with them. Nothing in it waits.
func TestTheTimeCheck(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("suite.sh needs jq, and it is not installed")
	}
	// What go test -json says: the second, the action, the subtest, and the time that go test gives it.
	event := func(at, action, sub, elapsed string) string {
		return `{"Time":"2026-01-01T00:00:` + at + `Z","Action":"` + action + `","Package":"` + module + `/p","Test":"TestIt` + sub + `"` + elapsed + "}\n"
	}
	took := func(seconds string) string {
		return event("00", "run", "", "") + event("00", "pass", "", `,"Elapsed":`+seconds)
	}
	// A test that waits in two parallel subtests, 11 s each with a second between their starts.
	// go test says 0 for it. Before that it waited 9 s for a slot itself, which does not count.
	parallel := event("00", "run", "", "") + event("00", "pause", "", "") + event("09", "cont", "", "") +
		event("09", "run", "/a", "") + event("09", "pause", "/a", "") + event("09", "run", "/b", "") + event("09", "pause", "/b", "") +
		event("09", "cont", "/a", "") + event("10", "cont", "/b", "") +
		event("20.0", "pass", "/a", `,"Elapsed":11`) + event("21.0", "pass", "/b", `,"Elapsed":11`) + event("21.0", "pass", "", `,"Elapsed":0`)
	// Seven seconds: a subtest works for four before it calls t.Parallel, and for three after.
	before := event("00", "run", "", "") + event("00", "run", "/a", "") + event("04", "pause", "/a", "") + event("04", "cont", "/a", "") +
		event("07", "pass", "/a", `,"Elapsed":7`) + event("07", "pass", "", `,"Elapsed":4`)
	// Eleven: one in the test, four in a parallel subtest, and six in the cleanup of the test.
	cleanup := event("00", "run", "", "") + event("00", "run", "/a", "") + event("00", "pause", "/a", "") + event("01", "cont", "/a", "") +
		event("05", "pass", "/a", `,"Elapsed":4`) + event("11", "pass", "", `,"Elapsed":7`)
	failed := strings.Replace(took("1"), `"pass"`, `"fail"`, 1)
	skipped := func(seconds string) string { return strings.Replace(took(seconds), `"pass"`, `"skip"`, 1) }

	for _, c := range []struct {
		name, limit, beside string
		alone               string // empty if it is not to run again
		want                string
		fails               bool
	}{
		{"under 5 s", "", took("4.9"), "", `^$`, false},
		{"over it beside the others only", "", took("60"), took("4.9"), `^in time: TestIt in \./p took 60 s beside the others and 4\.9 s on its own; its limit is 5 s\n$`, false},
		{"over it beside the others", "", took("6.05"), "", `^WARNING: TestIt in \./p took 6\.05 s beside the others and was not run again on its own; its limit is 5 s\n$`, false},
		{"at twice the limit beside the others", "", took("10"), "", `^WARNING: TestIt in \./p took 10 s beside the others and was not run again on its own; its limit is 5 s\n$`, false},
		{"over twice the limit beside the others only", "", took("10.01"), took("5.62"), `^WARNING: TestIt in \./p took 10\.01 s beside the others and 5\.62 s on its own; its limit is 5 s\n$`, false},
		{"at twice the limit", "", took("12"), took("10"), `^WARNING: `, false},
		{"over twice the limit", "", took("12"), took("10.01"), `^TOO SLOW: TestIt in \./p took 12 s beside the others and 10\.01 s on its own; its limit is 5 s\n`, true},
		{"waits in parallel subtests", "", parallel, parallel, `^TOO SLOW: TestIt in \./p took 12 s beside the others and 12 s on its own; its limit is 5 s\n`, true},
		{"works before t.Parallel", "", before, "", `^WARNING: TestIt in \./p took 7 s beside the others and was not run again on its own; its limit is 5 s\n$`, false},
		{"works in its cleanup", "", cleanup, cleanup, `^TOO SLOW: TestIt in \./p took 11 s beside the others and 11 s on its own; its limit is 5 s\n`, true},
		{"within a limit of its own", "20", took("19"), "", `^$`, false},
		{"over a limit of its own", "20", took("40"), "", `^WARNING: .* 40 s beside the others and was not run again on its own; its limit is 20 s\n$`, false},
		{"at twice a limit of its own", "20", took("50"), took("40"), `^WARNING: .* 40 s on its own; its limit is 20 s\n$`, false},
		{"over twice a limit of its own", "20", took("50"), took("40.1"), `^TOO SLOW: .* its limit is 20 s\n`, true},
		{"skips at once", "", skipped("0"), "", `^$`, false},
		{"skips after 6 s", "", skipped("6"), "", `^WARNING: TestIt in \./p took 6 s beside the others and was not run again on its own; its limit is 5 s\n$`, false},
		{"skips after 12 s", "", skipped("12"), skipped("12"), `^TOO SLOW: TestIt in \./p took 12 s beside the others and 12 s on its own; its limit is 5 s\n`, true},
		{"fails on its own", "", took("11"), failed, `^FAILED: TestIt in \./p took 11 s beside the others and did not pass on its own`, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			list := "# limits\n"
			if c.limit != "" {
				list += c.limit + " ./p TestIt\n"
			}
			for name, text := range map[string]string{"limits": list, "beside": c.beside, "again": c.alone} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command("sh", "-euc", `out=$1 module=$2 skip='' limits=$1/limits
				. ../../docs/measurements/release-candidate/times.sh
				go() { echo >> "$out/runs"; cat "$out/again"; }
				judge rest "$out/beside"
				verdicts`, "sh", dir, module)
			out, err := cmd.CombinedOutput()
			if !regexp.MustCompile(c.want).Match(out) || (err != nil) != c.fails {
				t.Errorf("printed %q and ended with %v, want %q and failure %v", out, err, c.want, c.fails)
			}
			runs, _ := os.ReadFile(filepath.Join(dir, "runs")) // no file if it never ran
			want := 0
			if c.alone != "" {
				want = 1
			}
			if len(runs) != want {
				t.Errorf("run again %d times, want %d", len(runs), want)
			}
		})
	}
}

func expect(t *testing.T, got []string, want string) {
	t.Helper()
	if want == "" && len(got) == 0 {
		return
	}
	if want == "" || len(got) != 1 || !regexp.MustCompile(want).MatchString(got[0]) {
		t.Errorf("got %q, want one message like %q", got, want)
	}
}
