package depgraph

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestRoadmapGraphEscaping(t *testing.T) {
	id := "event svc.a\"]\nclick n0 \"<tag>&#34;"
	g := Graph{Nodes: []Node{{ID: id, Service: "svc"}}}
	var b bytes.Buffer
	if err := g.Write(&b, "mermaid"); err != nil {
		t.Fatal(err)
	}
	want := "flowchart LR\n  n0[\"event svc.a#34;#93;#92;u000aclick n0 #34;#60;tag#62;#38;#35;34#59;\"]\n"
	if b.String() != want {
		t.Fatalf("Mermaid output %q", b.String())
	}
	b.Reset()
	if err := g.Write(&b, "human"); err != nil {
		t.Fatal(err)
	}
	if strings.Count(b.String(), "\n") != 1 || !strings.Contains(b.String(), `\nclick`) {
		t.Fatalf("human output %q", b.String())
	}
	b.Reset()
	if err := g.Write(&b, "json"); err != nil {
		t.Fatal(err)
	}
	var decoded Graph
	if err := json.Unmarshal(b.Bytes(), &decoded); err != nil || len(decoded.Nodes) != 1 || decoded.Nodes[0].ID != id {
		t.Fatalf("JSON %q: %v", b.String(), err)
	}
}

func TestRoadmapGraphWriteError(t *testing.T) {
	reader, writer := io.Pipe()
	errWrite := errors.New("write failed")
	reader.CloseWithError(errWrite)
	defer writer.Close()
	for _, format := range []string{"json", "human", "mermaid"} {
		if err := (Graph{Nodes: []Node{{ID: "service empty"}}}).Write(writer, format); !errors.Is(err, errWrite) {
			t.Errorf("%s: %v", format, err)
		}
	}
}
