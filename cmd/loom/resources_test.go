package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGenerationResources(t *testing.T) {
	dir := t.TempDir()
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	read := func(name string) string {
		t.Helper()
		src, err := os.ReadFile(filepath.Join(dir, "loomgen", name))
		if err != nil {
			t.Fatal(err)
		}
		return string(src)
	}
	run := func(flags ...string) (string, error) {
		var out bytes.Buffer
		err := runGenerate(append([]string{"--dir", dir}, flags...), &out)
		return out.String(), err
	}
	generate := func() {
		t.Helper()
		if out, err := run(); err != nil {
			t.Fatalf("generate: %v\n%s", err, out)
		}
	}
	check := func() {
		t.Helper()
		if out, err := run("--check"); err != nil || out != "" {
			t.Fatalf("generate --check: %v\n%s", err, out)
		}
	}

	const (
		base = `service worker
aggregate Lease @loop {
  state { status: string }
  command Start -> Started
  event Started @v(2) { status: string! }
RESOURCES
}
upcast Started @from(1)
`
		pod    = `  resource pod { driver: "podman", start_timeout: 2m, stop_timeout: 30s }`
		egress = `  resource egress { driver: "proc" }`
	)
	write("loom.yml", "module: example.com/worker\npackage: worker\nschema: worker.loom\n")
	write("worker.loom", strings.Replace(base, "RESOURCES\n", "", 1))
	generate()
	check()
	beforeLease := read("lease_gen.go")
	beforeUpcasts := read("upcasts_gen.go")
	if strings.Contains(beforeLease, "Resources:") || strings.Contains(beforeLease, "LeaseResource") {
		t.Fatal("resource declarations emitted for a schema without resources")
	}

	write("worker.loom", strings.Replace(base, "RESOURCES", pod+"\n"+egress, 1))
	if out, err := run("--check"); err == nil || strings.Join(strings.Fields(out), " ") != "stale loomgen/lease_gen.go" {
		t.Fatalf("generate --check did not detect changed resources: %v\n%s", err, out)
	}
	generate()
	check()

	lease := read("lease_gen.go")
	normalized := strings.Join(strings.Fields(lease), " ")
	for _, want := range []string{
		`Resources: []loom.ResourceDef{ {Name: LeaseResourceEgress, Driver: "proc", StartTimeout: 300000000000, StopTimeout: 60000000000}, {Name: LeaseResourcePod, Driver: "podman", StartTimeout: 120000000000, StopTimeout: 30000000000}, },`,
		`const ( LeaseResourceEgress = "egress" LeaseResourcePod = "pod" )`,
	} {
		if !strings.Contains(normalized, want) {
			t.Errorf("lease_gen.go is missing %q\n%s", want, lease)
		}
	}
	beforeDecls, _, _ := strings.Cut(beforeLease, "func aggregateDefLease")
	decls, _, _ := strings.Cut(lease, "func aggregateDefLease")
	if decls != beforeDecls || read("upcasts_gen.go") != beforeUpcasts {
		t.Fatal("resource declarations changed generated event code or upcasts")
	}

	write("worker.loom", strings.Replace(base, "RESOURCES", egress+"\n"+pod, 1))
	check()
}
