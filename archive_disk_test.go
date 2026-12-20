package loom

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestArchiveDiskRestart(t *testing.T) {
	ctx := t.Context()
	s := new(testBlocks)
	writer, cfg := remoteClient(t, false, s)
	_, seq := startWorkflow(t, ctx, writer, "tenant", time.Now().Add(-48*time.Hour))
	if _, err := writer.db.Exec(ctx, `UPDATE loom_events SET data=$1::jsonb WHERE global_seq=$2`, `{"detail":"plaintext-canary"}`, seq); err != nil {
		t.Fatal(err)
	}
	if n, err := writer.ArchiveEvents(ctx, "Workflow"); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := writer.OffloadArchives(ctx, "Workflow"); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	dir := filepath.Join(t.TempDir(), "blocks")
	cfg.Cache.ArchiveDisk = ArchiveDiskConfig{Dir: dir, MaxBytes: 1 << 20}
	read := func(wantDownloads, wantDisk uint64) {
		t.Helper()
		client, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.db.(*sqliteStorage).db.Close()
		rows, err := client.QueryLog(ctx, LogQuery{Ascending: true})
		if err != nil || len(rows) != 1 || !bytes.Contains(rows[0].Data, []byte("plaintext-canary")) {
			t.Fatalf("replay: %v %v", rows, err)
		}
		stats := client.CacheStats()
		if stats.Archives.Downloads != wantDownloads || stats.Disk.Hits != wantDisk {
			t.Fatal(stats)
		}
		t.Logf("fresh client: disk hits=%d, downloads=%d", stats.Disk.Hits, stats.Archives.Downloads)
	}
	read(1, 0)
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	path := filepath.Join(dir, files[0].Name())
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("plaintext-canary")) || !bytes.Equal(raw, s.objects[blockKey(sha256.Sum256(raw))]) {
		t.Fatal("disk cache stored more than ciphertext")
	}
	s.corrupt = true
	read(0, 1)
	s.corrupt = false
	raw[0] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	read(1, 0)
	read(0, 1)
	past := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(path, past, past); err != nil {
		t.Fatal(err)
	}
	read(1, 0)
}
func TestArchiveDiskLimits(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	cfg := ArchiveDiskConfig{Dir: dir, MaxBytes: 8}
	d, err := openArchiveDisk(cfg, new(testBlocks))
	if err != nil {
		t.Fatal(err)
	}
	put := func(v string) [32]byte { b := []byte(v); id := sha256.Sum256(b); d.put(id, b); return id }
	a, b := put("1111"), put("2222")
	d.get(a)
	c := put("3333")
	put("way too large")
	if d.get(b) != nil || d.get(a) == nil || d.get(c) == nil || d.snapshot().Bytes != 8 {
		t.Fatal(d.snapshot())
	}
	other := filepath.Join(dir, "unrelated")
	if err := os.WriteFile(other, []byte("safe"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := (&Client{archiveDisk: d}).ClearArchiveDisk(); err != nil || d.snapshot().Bytes != 0 {
		t.Fatal(err, d.snapshot())
	}
	if _, err := os.Stat(other); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := openArchiveDisk(cfg, new(testBlocks)); err == nil {
		t.Fatal("accepted a shared directory")
	}
}
