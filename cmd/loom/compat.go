package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/go-apis/loom/compat"
	"github.com/go-apis/loom/schema"
)

func runCompat(args []string, out, diag io.Writer) int {
	fs := flag.NewFlagSet("compat", flag.ContinueOnError)
	fs.SetOutput(diag)
	var old, next []string
	fs.Func("old", "baseline service project, schema directory or file (repeatable)", func(path string) error { old = append(old, path); return nil })
	fs.Func("new", "candidate service project, schema directory or file (repeatable)", func(path string) error { next = append(next, path); return nil })
	format := fs.String("format", "human", "human or json")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || len(old) == 0 || len(next) == 0 {
		fmt.Fprintln(diag, "usage: loom compat --old PATH --new PATH [--format human|json]")
		return 2
	}
	if *format != "human" && *format != "json" {
		fmt.Fprintf(diag, "unknown compat format %q\n", *format)
		return 2
	}
	load := func(side string, paths []string) ([]*schema.Schema, error) {
		var services []*schema.Schema
		for _, path := range paths {
			s, err := graphSchema(path)
			if err != nil {
				return nil, fmt.Errorf("%s input %q: %w", side, path, err)
			}
			services = append(services, s)
		}
		return services, nil
	}
	baseline, err := load("old", old)
	if err != nil {
		fmt.Fprintln(diag, err)
		return 2
	}
	candidate, err := load("new", next)
	if err != nil {
		fmt.Fprintln(diag, err)
		return 2
	}
	report, err := compat.Compare(baseline, candidate)
	if err == nil {
		err = report.Write(out, *format)
	}
	if err != nil {
		fmt.Fprintln(diag, err)
		return 2
	}
	if report.Breaking {
		return 1
	}
	return 0
}
