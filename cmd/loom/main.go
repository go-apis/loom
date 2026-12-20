// Command loom is the schema-first toolchain:
//
//	loom init <service>   scaffold loom.yml + schema/<service>.loom
//	loom generate         regenerate loomgen (one file per aggregate/record + shared) + missing stubs
//	loom generate --check write nothing; list stale/missing generated files, exit 1 if any
//	loom skill            write the Claude Code skill for this loom version into the repo
//	loom skill --check    exit 1 when the repo's loom skill is missing or from another version
//	loom rewrap           re-wrap sealed data keys under a new KeyWrapper
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"gopkg.in/yaml.v3"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/adopt"
	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/gkms"
	"github.com/go-apis/loom/internal/project"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
	"github.com/go-apis/loom/skill"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "paging":
		err = runPaging(context.Background(), os.Args[2:], os.Stdout)
	case "health":
		err = runHealth(context.Background(), os.Args[2:], os.Stdout, http.DefaultClient)
	case "perf":
		err = runPerf(context.Background(), os.Args[2:], os.Stdout, http.DefaultClient)
	case "migrate":
		err = runMigrations(context.Background(), os.Args[2:], os.Stdout)
	case "init":
		err = runInit(os.Args[2:])
	case "generate":
		err = runGenerate(os.Args[2:], os.Stdout)
	case "compat":
		os.Exit(runCompat(os.Args[2:], os.Stdout, os.Stderr))
	case "graph":
		err = runGraph(os.Args[2:], os.Stdout)
	case "check":
		err = runCheck(os.Args[2:])
	case "skill":
		err = runSkill(os.Args[2:], os.Stdout)
	case "adopt":
		err = runAdopt(os.Args[2:], os.Stdout)
	case "openapi":
		err = runEmit(os.Args[2:], "openapi.json", gen.OpenAPI)
	case "graphql":
		err = runEmit(os.Args[2:], "", gen.GraphQL)
	case "access":
		err = runEmit(os.Args[2:], "access.md", gen.Access)
	case "rewrap":
		err = runRewrap(os.Args[2:])
	case "archive":
		err = runArchive(os.Args[2:], os.Stdout)
	case "verify-archives":
		err = runVerifyArchives(os.Args[2:], os.Stdout)
	case "verify-export":
		err = runVerifyExport(os.Args[2:], os.Stdout)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "loom:", err)
		if errors.Is(err, errArchiveUsage) {
			os.Exit(2)
		}
		if errors.Is(err, errArchiveIntegrity) {
			os.Exit(3)
		}
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: loom init <service>")
	fmt.Fprintln(os.Stderr, "       loom paging --trust-registration --service NAME --namespace NS --projection NAME (--sqlite FILE | --postgres) [--cursor TOKEN --limit N --min-seq SEQ]")
	fmt.Fprintln(os.Stderr, "       loom health --url URL [--json]")
	fmt.Fprintln(os.Stderr, "       loom perf --url URL [--window 5m|15m|1h] [--json]")
	fmt.Fprintln(os.Stderr, "       loom generate [--dir <service dir>] [--check]")
	fmt.Fprintln(os.Stderr, "       loom check <schema.loom|schema dir ...>")
	fmt.Fprintln(os.Stderr, "       loom compat --old PATH --new PATH [--format human|json] (repeat paths per service)")
	fmt.Fprintln(os.Stderr, "       loom graph [--format human|json|mermaid] [--impact service.Event] [project|schema dir|file ...]")
	fmt.Fprintln(os.Stderr, "       loom skill [--root <repo root>] [--check]")
	fmt.Fprintln(os.Stderr, "       loom adopt [--root <repo root>] [--json]")
	fmt.Fprintln(os.Stderr, "       loom openapi [--dir <service dir>] [--out openapi.json] [--check]")
	fmt.Fprintln(os.Stderr, "       loom compat --old PATH --new PATH [--format human|json] (repeat paths per service)")
	fmt.Fprintln(os.Stderr, "       loom graphql [--dir <service dir>] [--out <service>.graphqls] [--check]")
	fmt.Fprintln(os.Stderr, "       loom access [--dir <service dir>] [--out access.md] [--check]")
	fmt.Fprintln(os.Stderr, "       loom rewrap --db <dsn> (--from-local <hex>|--from-kms <key>) (--to-local <hex>|--to-kms <key>)")
	fmt.Fprintln(os.Stderr, "       loom archive <status|preview|cost|verify|restore> --registry FILE --service NAME --namespace NS --aggregate NAME (--postgres|--sqlite FILE) [--stream UUID --execute]")
	fmt.Fprintln(os.Stderr, "       loom archive orphans --dry-run --bucket NAME --confirm-single-bucket (--postgres|--sqlite FILE) [--grace 24h]")
	fmt.Fprintln(os.Stderr, "       loom verify-archives --service <name> [--sqlite <file>] [--bucket <bucket>] [--after <seq>] [--limit <n>] [--aggregate <name> --namespace <ns> --id <uuid>]")
	fmt.Fprintln(os.Stderr, "       loom migrate <status|plan|verify> (--registry <file> | --dir <project>) [--sqlite <file> [--sqlite-list-indexes]]")
	fmt.Fprintln(os.Stderr, "       loom migrate apply --confirm (application-bound deployment command)")
	fmt.Fprintln(os.Stderr, "       loom verify-export --key <ed25519 public key, base64, or a file holding it> <export file>")
	os.Exit(2)
}

// runRewrap re-wraps loom_keys rows from one KeyWrapper to another —
// master-key rotation, or moving LocalKeys → Cloud KMS. Sealed data is
// untouched; only the DEK wrapping changes.
func runRewrap(args []string) error {
	fs := flag.NewFlagSet("rewrap", flag.ExitOnError)
	dsn := fs.String("db", "", "Postgres DSN (required)")
	fromLocal := fs.String("from-local", "", "current master key (64 hex chars)")
	fromKMS := fs.String("from-kms", "", "current Cloud KMS crypto key resource name")
	toLocal := fs.String("to-local", "", "new master key (64 hex chars)")
	toKMS := fs.String("to-kms", "", "new Cloud KMS crypto key resource name")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dsn == "" {
		return fmt.Errorf("rewrap: --db is required")
	}
	ctx := context.Background()
	wrapper := func(local, kms, side string) (loom.KeyWrapper, error) {
		switch {
		case local != "" && kms != "":
			return nil, fmt.Errorf("rewrap: give exactly one of --%s-local / --%s-kms", side, side)
		case local != "":
			key, err := hex.DecodeString(local)
			if err != nil {
				return nil, fmt.Errorf("rewrap: --%s-local is not hex: %w", side, err)
			}
			return loom.LocalKeys(key)
		case kms != "":
			return gkms.New(ctx, kms)
		default:
			return nil, fmt.Errorf("rewrap: give one of --%s-local / --%s-kms", side, side)
		}
	}
	from, err := wrapper(*fromLocal, *fromKMS, "from")
	if err != nil {
		return err
	}
	to, err := wrapper(*toLocal, *toKMS, "to")
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	n, err := loom.Rewrap(ctx, pool, from, to)
	if err != nil {
		return fmt.Errorf("rewrap: %d keys done, then: %w", n, err)
	}
	fmt.Printf("rewrapped %d data keys\n", n)
	return nil
}

// runEmit powers the schema projections (OpenAPI, GraphQL SDL): load the
// service's schema via loom.yml, run the emitter, write the artifact.
func runEmit(args []string, defaultOut string, emit func(*schema.Schema) ([]byte, error)) error {
	fs := flag.NewFlagSet("emit", flag.ExitOnError)
	dir := fs.String("dir", ".", "service directory (where loom.yml lives)")
	out := fs.String("out", "", "output file")
	check := fs.Bool("check", false, "write nothing; exit non-zero when the output file is missing or stale")
	if err := fs.Parse(args); err != nil {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(*dir, "loom.yml"))
	if err != nil {
		return fmt.Errorf("no loom.yml in %s: %w", *dir, err)
	}
	var cfg config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return fmt.Errorf("loom.yml: %w", err)
	}
	s, err := loadSchemas(*dir, cfg.Schema)
	if err != nil {
		return err
	}
	data, err := emit(s)
	if err != nil {
		return err
	}
	name := defaultOut
	if name == "" {
		name = s.Service + ".graphqls"
	}
	if *out != "" {
		name = *out
	} else {
		name = filepath.Join(*dir, name)
	}
	if *check {
		have, err := os.ReadFile(name)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%s is missing: run the command without --check and commit it", name)
		}
		if err != nil {
			return err
		}
		if !bytes.Equal(have, data) {
			return fmt.Errorf("%s is stale: the schema says otherwise. Run the command without --check and commit it", name)
		}
		fmt.Println("current", name)
		return nil
	}
	if err := os.WriteFile(name, data, 0o644); err != nil {
		return err
	}
	fmt.Println("wrote", name)
	return nil
}

// runCheck parses and validates schemas without generating anything — for
// designing schemas before their services exist. Each argument is one
// schema: a .loom file, or a directory of them.
func runCheck(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("check wants schema files or directories")
	}
	for _, path := range args {
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		var s *schema.Schema
		if info.IsDir() {
			s, err = sdl.ParseDir(path)
		} else {
			s, err = sdl.ParsePaths([]string{path})
		}
		if err != nil {
			return err
		}
		fmt.Printf("%s: ok — service %s: %d aggregates, %d events, %d policies, %d processes, %d projections\n",
			path, s.Service, len(s.Aggregates), len(s.Events), len(s.Policies), len(s.Processes), len(s.Projections))
	}
	return nil
}

// config is loom.yml. Everything except schema has a default.
type config struct {
	// Schema is a directory of .loom files, a single file, or a glob.
	Schema    string `yaml:"schema"`
	Module    string `yaml:"module,omitempty"`
	Package   string `yaml:"package,omitempty"`
	Generated string `yaml:"generated,omitempty"`
	// Layout: "flat" (default) or "folders" (stubs in aggregates/,
	// records/, policies/, processes/ packages).
	Layout string `yaml:"layout,omitempty"`
	// Wire, with layout folders, names a directory for a generated
	// package that wires implementations into the registry by
	// convention, one file per declaration (`wire: wire`).
	Wire string `yaml:"wire,omitempty"`
	// Target picks the SQL dialect tables_gen.sql is generated for:
	// "postgres" (default) or "sqlite".
	Target string `yaml:"target,omitempty"`
}

func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("init wants exactly one argument: the service name")
	}
	service := fs.Arg(0)

	if _, err := os.Stat("loom.yml"); err == nil {
		return fmt.Errorf("loom.yml already exists")
	}
	if err := os.MkdirAll("schema", 0o755); err != nil {
		return err
	}
	cfgYaml := "schema: schema/\n" // every *.loom under schema/; a new aggregate is a new file
	if err := os.WriteFile("loom.yml", []byte(cfgYaml), 0o644); err != nil {
		return err
	}
	skeleton := fmt.Sprintf(`service %s

// Declare aggregates, events, and reactions, then run: loom generate
//
// aggregate Thing {
//   state {
//     status: string
//   }
//   command CreateThing -> ThingCreated
//   event ThingCreated { status: string! }
// }
`, service)
	schemaPath := filepath.Join("schema", service+".loom")
	if err := os.WriteFile(schemaPath, []byte(skeleton), 0o644); err != nil {
		return err
	}
	fmt.Printf("initialised %s: loom.yml + %s\n", service, schemaPath)
	if err := pinGenerator("go.mod", os.Stdout); err != nil {
		return err
	}
	// and the agent skill, unless the repository already carries one
	root := repoRoot(".")
	if _, err := os.Stat(filepath.Join(root, skill.Path)); os.IsNotExist(err) {
		return writeSkill(root, os.Stdout)
	}
	return nil
}

// runSkill writes the Claude Code skill for this loom version at the
// repository root's .claude/skills/loom/SKILL.md (ADR 0007), or with
// --check exits non-zero when that file is missing or differs from what
// this version writes.
// runAdopt lists the code a repository writes by hand that a loom
// feature already does (package adopt). It is advice: it reads only and
// succeeds whatever it finds.
func runAdopt(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("adopt", flag.ExitOnError)
	rootFlag := fs.String("root", "", "repository root (default: the enclosing git repository, else the current directory)")
	asJSON := fs.Bool("json", false, "print the findings as JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	root := *rootFlag
	if root == "" {
		root = repoRoot(".")
	}
	findings, err := adopt.Scan(root)
	if err != nil {
		return err
	}
	if *asJSON {
		if findings == nil {
			findings = []adopt.Finding{}
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(findings)
	}
	var b strings.Builder
	adopt.Report(&b, findings)
	_, err = io.WriteString(out, b.String())
	return err
}

func runSkill(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("skill", flag.ExitOnError)
	rootFlag := fs.String("root", "", "repository root (default: the enclosing git repository, else the current directory)")
	check := fs.Bool("check", false, "write nothing; exit 1 when the skill is missing or stale")
	if err := fs.Parse(args); err != nil {
		return err
	}
	root := *rootFlag
	if root == "" {
		root = repoRoot(".")
	}
	if !*check {
		return writeSkill(root, out)
	}
	path := filepath.Join(root, skill.Path)
	have, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return fmt.Errorf("%s is missing: run `go tool loom skill`", skill.Path)
	}
	if err != nil {
		return err
	}
	if string(have) != string(skill.Render(loomVersion())) {
		return fmt.Errorf("%s is not the skill loom %s writes: run `go tool loom skill`", skill.Path, loomVersion())
	}
	fmt.Fprintf(out, "%s: current (loom %s)\n", skill.Path, loomVersion())
	return nil
}

func writeSkill(root string, out io.Writer) error {
	path := filepath.Join(root, skill.Path)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(path, skill.Render(loomVersion()), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(out, "wrote %s (loom %s)\n", path, loomVersion())
	return nil
}

// repoRoot is the nearest directory at or above dir holding .git (a
// directory, or a worktree's file), else dir itself.
func repoRoot(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return dir
	}
	for d := abs; ; d = filepath.Dir(d) {
		if _, err := os.Stat(filepath.Join(d, ".git")); err == nil {
			return d
		}
		if filepath.Dir(d) == d {
			return abs
		}
	}
}

// loomVersion is the version of loom this binary was built from: the
// main module's when loom is run from its own tree, else the
// github.com/go-apis/loom dependency's — what `go tool loom` runs at the
// version the consumer's go.mod pins.
func loomVersion() string {
	if versionOverride != "" {
		return versionOverride
	}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "(devel)"
	}
	if bi.Main.Path == "github.com/go-apis/loom" {
		return bi.Main.Version
	}
	for _, d := range bi.Deps {
		if d.Path == "github.com/go-apis/loom" {
			if d.Replace != nil {
				return "(devel)"
			}
			return d.Version
		}
	}
	return "(devel)"
}

// versionOverride is the tests' way to pin loomVersion.
var versionOverride string

const loomTool = "github.com/go-apis/loom/cmd/loom"

// pinGenerator makes sure the go.mod at path carries a tool directive for the
// generator, so the version a loom bump moves is the generator's version too.
// A missing go.mod is not an error; a go.mod below go 1.24 is left alone.
func pinGenerator(path string, out io.Writer) error {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var inTool bool
	var goVer string
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(strings.SplitN(line, "//", 2)[0])
		switch {
		case len(f) == 0:
		case inTool:
			if f[0] == ")" {
				inTool = false
			} else if f[0] == loomTool {
				fmt.Fprintf(out, "go.mod: tool %s already pinned\n", loomTool)
				return nil
			}
		case f[0] == "tool" && len(f) == 2 && f[1] == "(":
			inTool = true
		case f[0] == "tool" && len(f) == 2 && f[1] == loomTool:
			fmt.Fprintf(out, "go.mod: tool %s already pinned\n", loomTool)
			return nil
		case f[0] == "go" && len(f) == 2:
			goVer = f[1]
		}
	}
	var major, minor int
	if _, err := fmt.Sscanf(goVer, "%d.%d", &major, &minor); err != nil || major < 1 || (major == 1 && minor < 24) {
		fmt.Fprintf(out, "go.mod: not pinning %s: tool directives need go 1.24 or newer (go.mod says %q); raise the go line, then add: tool %s\n", loomTool, goVer, loomTool)
		return nil
	}
	text := string(raw)
	if !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	text += "\ntool " + loomTool + "\n"
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(out, "go.mod: added tool %s\n", loomTool)
	fmt.Fprintf(out, "run `go get -tool %s@<version>` or `go mod tidy` so go.mod has a require line for it\n", loomTool)
	return nil
}

func runGenerate(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("generate", flag.ExitOnError)
	dir := fs.String("dir", ".", "service directory (where loom.yml lives)")
	check := fs.Bool("check", false, "write nothing; name generated files that are stale or missing and fail if any")
	if err := fs.Parse(args); err != nil {
		return err
	}

	raw, err := os.ReadFile(filepath.Join(*dir, "loom.yml"))
	if err != nil {
		return fmt.Errorf("no loom.yml in %s (run loom init first): %w", *dir, err)
	}
	var cfg config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return fmt.Errorf("loom.yml: %w", err)
	}
	if cfg.Schema == "" {
		return fmt.Errorf("loom.yml: schema is required")
	}
	if cfg.Module == "" {
		cfg.Module, err = modulePath(*dir)
		if err != nil {
			return err
		}
	}

	s, err := loadSchemas(*dir, cfg.Schema)
	if err != nil {
		return err
	}

	if cfg.Layout != "" && cfg.Layout != "flat" && cfg.Layout != "folders" {
		return fmt.Errorf("loom.yml: layout must be flat or folders, got %q", cfg.Layout)
	}
	if cfg.Target != "" && cfg.Target != "postgres" && cfg.Target != "sqlite" {
		return fmt.Errorf("loom.yml: target must be postgres or sqlite, got %q", cfg.Target)
	}
	gcfg := gen.Config{
		Dir:     *dir,
		Package: cfg.Package,
		GenDir:  cfg.Generated,
		Module:  cfg.Module,
		Layout:  cfg.Layout,
		Wire:    cfg.Wire,
		Target:  cfg.Target,
	}
	if *check {
		stale, missing, err := gen.Check(s, gcfg)
		if err != nil {
			return err
		}
		unindexed, err := gen.UnindexedReads(s, *dir)
		if err != nil {
			return err
		}
		for _, f := range stale {
			fmt.Fprintln(out, "stale  ", rel(*dir, f))
		}
		for _, f := range missing {
			fmt.Fprintln(out, "missing", rel(*dir, f))
		}
		for _, u := range unindexed {
			u.File = rel(*dir, u.File)
			fmt.Fprintln(out, "unindexed", u.String())
		}
		if n := len(stale) + len(missing) + len(unindexed); n > 0 {
			return fmt.Errorf("%d generated file(s) out of date or list read(s) with no covering index; run loom generate, or declare the suggested index", n)
		}
		return nil
	}
	res, err := gen.Generate(s, gcfg)
	if err != nil {
		return err
	}
	for _, f := range res.Written {
		fmt.Fprintln(out, "wrote", rel(*dir, f))
	}
	for _, f := range res.Skipped {
		fmt.Fprintln(out, "kept ", rel(*dir, f), "(implemented)")
	}
	for _, f := range res.Removed {
		fmt.Fprintln(out, "removed", rel(*dir, f))
	}
	return nil
}

// loadSchemas reads loom.yml's schema: a directory (every *.loom under it,
// at any depth), a single file, or a glob. However many files it names,
// they are parsed as one schema, in path order.
func loadSchemas(dir, spec string) (*schema.Schema, error) {
	return project.LoadSchema(dir, spec)
}

func modulePath(dir string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		return "", fmt.Errorf("cannot determine module (no loom.yml module and no go.mod): %w", err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "module "); ok {
			return strings.TrimSpace(rest), nil
		}
	}
	return "", fmt.Errorf("no module line in %s/go.mod", dir)
}

func rel(dir, path string) string {
	if r, err := filepath.Rel(dir, path); err == nil {
		return r
	}
	return path
}
