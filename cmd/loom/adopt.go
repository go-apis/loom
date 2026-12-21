package main

import (
	"encoding/json"
	"flag"
	"io"
	"strings"

	"github.com/go-apis/loom/adopt"
)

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
