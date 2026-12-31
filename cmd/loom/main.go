// Command loom is the schema-first toolchain:
//
//	loom init <service>   scaffold loom.yml + schema/<service>.loom
//	loom generate         regenerate loomgen (one file per aggregate/record + shared) + missing stubs
//	loom generate --dry-run list pending changes without writing; --diff shows unified diffs
//	loom generate --check write nothing; list stale/missing generated files, exit 1 if any
//	loom skill            write the Claude Code skill for this loom version into the repo
//	loom skill --check    exit 1 when the repo's loom skill is missing or from another version
//	loom rewrap           re-wrap sealed data keys under a new KeyWrapper, one step of a key move (see its --help); --dry-run counts them
//	loom resources list   list a running service's held resources, redacted
//	loom ledger verify    compare the log, the entries, the balances and the yearly totals; exit 1 if anything differs
//	loom ledger rebuild   write again what differs, and fill the yearly totals that were declared after transfers were posted
//	loom ledger balances|pending|overdrawn   what the accounts have, what waits, and what is below its minimum
//	loom workflow         inspect workflow status, one instance or its waiting reactions within a namespace, and versions in use
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"

	"github.com/go-apis/loom/cli/diagnostics"
	"github.com/go-apis/loom/cli/ledger"
	"github.com/go-apis/loom/cli/resources"
	"github.com/go-apis/loom/gen"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "workflow":
		err = runWorkflow(context.Background(), os.Args[2:], os.Stdout)
	case "ledger":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		err = ledger.Run(ctx, nil, os.Args[2:], os.Stdout)
		stop()
	case "paging":
		err = runPaging(context.Background(), os.Args[2:], os.Stdout)
	case "diagnostics":
		err = diagnostics.Run(context.Background(), nil, os.Args[2:], os.Stdout)
	case "resources":
		err = resources.Run(context.Background(), nil, os.Args[2:], os.Stdout)
	case "health":
		err = runHealth(context.Background(), os.Args[2:], os.Stdout, http.DefaultClient)
	case "perf":
		err = runPerf(context.Background(), os.Args[2:], os.Stdout, http.DefaultClient)
	case "migrate":
		err = runMigrations(context.Background(), os.Args[2:], os.Stdout)
	case "init":
		err = runInit(os.Args[2:])
	case "merge":
		err = runMerge(os.Args[2:], os.Stdout)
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
		err = runRewrap(context.Background(), os.Args[2:], os.Stdout)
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
	writeUsage(os.Stderr)
	os.Exit(2)
}

func writeUsage(out io.Writer) {
	fmt.Fprintln(out, "usage: loom init <service>")
	fmt.Fprintln(out, "       loom paging --trust-registration --service NAME --namespace NS --projection NAME (--sqlite FILE | --postgres) [--cursor TOKEN --limit N --min-seq SEQ]")
	fmt.Fprintln(out, "       loom ledger verify --service NAME (--sqlite FILE | --postgres)")
	fmt.Fprintln(out, "       loom ledger rebuild --service NAME (--sqlite FILE | --postgres) [--ledger NAME] [--total NAME] [--all] [--drop-lost]")
	fmt.Fprintln(out, "       loom ledger balances|pending|overdrawn --service NAME (--sqlite FILE | --postgres) [--older-than AGE]")
	fmt.Fprintln(out, "       loom workflow <status|inspect|retries|versions> --help")
	fmt.Fprintln(out, "       loom workflow <migrate|redrive> --help (application-bound operator command)")
	fmt.Fprintln(out, "       loom diagnostics [--require-ready] [--dir PROJECT] [--sqlite FILE [--sqlite-list-indexes]]")
	fmt.Fprintln(out, "       loom health --url URL [--json]")
	fmt.Fprintln(out, "       loom resources list --url URL [--driver D] [--status S] [--namespace NS] [--limit N] [--json]")
	fmt.Fprintln(out, "       loom resources <list|release|reconcile|resolve|reauthorize> --help (application-bound operator command)")
	fmt.Fprintln(out, "       loom perf --url URL [--window 5m|15m|1h] [--json]")
	fmt.Fprintln(out, "       loom merge (--check | --resolve-generated) [--dir <service dir>]")
	fmt.Fprintln(out, "       loom generate [--dir <service dir>] [--check | --dry-run | --diff]")
	fmt.Fprintln(out, "       loom check <schema.loom|schema dir ...>")
	fmt.Fprintln(out, "       loom compat --old PATH --new PATH [--format human|json] (repeat paths per service)")
	fmt.Fprintln(out, "       loom graph [--format human|json|mermaid] [--impact service.Event] [project|schema dir|file ...]")
	fmt.Fprintln(out, "       loom skill [--root <repo root>] [--check]")
	fmt.Fprintln(out, "       loom adopt [--root <repo root>] [--json]")
	fmt.Fprintln(out, "       loom openapi [--dir <service dir>] [--out openapi.json] [--check]")
	fmt.Fprintln(out, "       loom graphql [--dir <service dir>] [--out <service>.graphqls] [--check]")
	fmt.Fprintln(out, "       loom access [--dir <service dir>] [--out access.md] [--check]")
	fmt.Fprintln(out, "       loom rewrap (--db <dsn> | --sqlite <file>) (--from-local <hex>|--from-kms <key>) (--to-local <hex>|--to-kms <key>) [--dry-run]")
	fmt.Fprintln(out, "       loom archive <status|preview|cost|verify|restore> --registry FILE --service NAME --namespace NS --aggregate NAME (--postgres|--sqlite FILE) [--stream UUID --execute]")
	fmt.Fprintln(out, "       loom archive orphans --dry-run --bucket NAME --confirm-single-bucket (--postgres|--sqlite FILE) [--grace 24h]")
	fmt.Fprintln(out, "       loom verify-archives --service <name> [--sqlite <file>] [--bucket <bucket>] [--after <seq>] [--limit <n>] [--aggregate <name> --namespace <ns> --id <uuid>]")
	fmt.Fprintln(out, "       loom migrate <status|plan|verify> (--registry <file> | --dir <project>) [--sqlite <file> [--sqlite-list-indexes]]")
	fmt.Fprintln(out, "       loom migrate apply --confirm (application-bound deployment command)")
	fmt.Fprintln(out, "       loom verify-export --key <ed25519 public key, base64, or a file holding it> <export file>")
}
