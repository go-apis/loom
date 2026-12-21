package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/solo"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/providers/gcs"
)

func TestRoadmapOrphanHelp(t *testing.T) {
	var out bytes.Buffer
	if err := runArchive([]string{"orphans", "--help"}, &out); err != nil || !strings.Contains(out.String(), "orphans --dry-run") {
		t.Fatalf("orphan invocation absent from help: %v", err)
	}
}

type cliOrphanListing struct {
	object loom.ArchiveObject
	err    error
}

func (cliOrphanListing) ArchiveBucket() string { return "orders-private" }
func (l cliOrphanListing) ListArchives(ctx context.Context, visit func(loom.ArchiveObject) error) error {
	if err := visit(l.object); err != nil {
		return err
	}
	return l.err
}

func TestRoadmapOrphanCLI(t *testing.T) {
	path := loomtest.SQLitePath(t)
	cfg := loom.Config{SQLitePath: path, Registry: solo.NewRegistry()}
	client, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	list := cliOrphanListing{object: loom.ArchiveObject{Key: "loom-archive/v1/" + strings.Repeat("a", 64), Generation: 13, Size: 512, Created: time.Now().UTC().Add(-48 * time.Hour)}}
	factory := func(_ context.Context, cfg gcs.Config) (loom.ArchiveLister, error) {
		if cfg.Bucket != list.ArchiveBucket() {
			t.Fatal("wrong bucket")
		}
		return list, nil
	}
	args := []string{"orphans", "--bucket", "orders-private", "--confirm-single-bucket", "--sqlite", path}
	var out bytes.Buffer
	if err := runArchiveWithLister(args, &out, factory); !errors.Is(err, errArchiveUsage) || out.Len() != 0 {
		t.Fatal(err, out.String())
	}
	args = append(args, "--dry-run")
	if err := runArchiveWithLister(args, &out, factory); err != nil {
		t.Fatal(err)
	}
	var got loom.ArchiveOrphanReport
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || len(got.Candidates) != 1 || got.Candidates[0] != list.object || got.CandidateBytes != 512 || got.Recovery == "" || got.Cost == "" {
		t.Fatal(got, err)
	}
	out.Reset()
	for _, bad := range [][]string{{"--execute"}, {"--service", "one"}, {"--namespace", "west"}, {"--bucket", "second"}, {"--grace", "0"}, {"--confirm-single-bucket=false"}, {"--postgres"}} {
		if err := runArchiveWithLister(append(args, bad...), &out, factory); !errors.Is(err, errArchiveUsage) || out.Len() != 0 {
			t.Fatal(err, out.String())
		}
	}
	list.err = errors.New("private-canary")
	if err := runArchiveWithLister(args, &out, factory); err == nil || strings.Contains(err.Error(), "private-canary") || out.Len() != 0 {
		t.Fatal(err, out.String())
	}
}
