package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/go-apis/loom/adopt"
	"github.com/go-apis/loom/sdl"
)

// TestLedgerExample: docs/notes/ledgers.md shows the code and the schemas of the examples
// that internal/e2e runs, and their generated files are up to date.
func TestLedgerExample(t *testing.T) {
	read := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "..", path))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	note := read("docs/notes/ledgers.md")

	t.Run("the code of the note", func(t *testing.T) {
		source := read("internal/e2e/credits/history.go") + read("internal/e2e/credits/postcredits.go")
		var want []string
		for _, part := range []string{"movement", "policy", "import", "compare"} {
			_, code, begun := strings.Cut(source, "\n// guide:begin "+part+"\n")
			code, _, ended := strings.Cut(code, "\n// guide:end "+part+"\n")
			if !begun || !ended {
				t.Fatalf("no part %q between guide:begin and guide:end", part)
			}
			want = append(want, strings.TrimSpace(code))
		}
		var got []string
		for _, block := range regexp.MustCompile("(?ms)^```go\n(.*?)^```$").FindAllStringSubmatch(note, -1) {
			got = append(got, strings.TrimSpace(block[1]))
		}
		if len(got) != len(want) {
			t.Fatalf("the note has %d blocks of Go, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("the note's block %d is not the code of internal/e2e/credits: copy it from there. It has\n%s", i+1, got[i])
			}
		}
	})

	t.Run("the schemas of the note", func(t *testing.T) {
		spaces := regexp.MustCompile(`\s+`)
		flat := func(text string) string { return spaces.ReplaceAllString(text, " ") }
		examples := flat(read("internal/e2e/billing/schema/billing.loom") + read("internal/e2e/credits/schema/credits.loom"))
		// the note's first release of Credits has no minimum yet
		examples = strings.ReplaceAll(examples, "account customer(id: uuid) { min: 0 }", "account customer(id: uuid)")
		blocks := regexp.MustCompile("(?ms)^```\n(ledger .*?)^```$").FindAllStringSubmatch(note, -1)
		if len(blocks) != 2 {
			t.Fatalf("the note has %d ledgers, want 2", len(blocks))
		}
		for _, block := range blocks {
			if _, err := sdl.Parse("service shop\n" + block[1]); err != nil {
				t.Errorf("%v in\n%s", err, block[1])
			}
			if !strings.Contains(examples, strings.TrimSpace(flat(block[1]))) {
				t.Errorf("no example has the ledger of the note:\n%s", block[1])
			}
		}
	})

	for _, name := range []string{"billing", "credits"} {
		t.Run("generated "+name, func(t *testing.T) {
			var out bytes.Buffer
			if err := runGenerate([]string{"--check", "--dir", filepath.Join("..", "..", "internal", "e2e", name)}, &out); err != nil {
				t.Errorf("%v\n%s", err, &out)
			}
		})
	}

	// billing has moved to a ledger, and credits still keeps its balance beside one
	t.Run("adopt", func(t *testing.T) {
		for name, want := range map[string]int{"billing": 0, "credits": 1} {
			var out bytes.Buffer
			if err := runAdopt([]string{"--json", "--root", filepath.Join("..", "..", "internal", "e2e", name)}, &out); err != nil {
				t.Fatal(err)
			}
			var found []adopt.Finding
			if err := json.Unmarshal(out.Bytes(), &found); err != nil {
				t.Fatal(err)
			}
			balances := 0
			for _, f := range found {
				if f.Rule == "hand-kept-balance" {
					balances++
				}
			}
			if balances != want {
				t.Errorf("%s keeps %d balances by hand, want %d: %+v", name, balances, want, found)
			}
		}
	})
}
