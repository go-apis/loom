package loom

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

func TestRoadmapCostObjectExtents(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, store *testBlocks) {
		ctx := t.Context()
		old := nowUTC().Add(-48 * time.Hour)
		_, first := startWorkflow(t, ctx, c, "ns", old)
		_, second := startWorkflow(t, ctx, c, "ns", old)
		_, tail := startWorkflow(t, ctx, c, "outside", old)
		c.archiveOffload = true
		if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 3 {
			t.Fatal(n, err)
		}
		// The third record is outside the selector, but shares the same object.
		tailRef, err := decodeArchiveRef(verifyPacked(t, c, tail))
		if err != nil {
			t.Fatal(err)
		}
		if len(store.objects) != 1 || int(tailRef.Offset) >= len(store.objects[blockKey(tailRef.Digest)]) {
			t.Fatal("expected shared object with trailing bytes")
		}
		m := ArchiveCostModel{Currency: "AUD", Window: 360 * time.Hour, StoragePerGiBMonth: 1 << 30, ReadPer1000: 1000, RetrievalPerGiB: 1 << 30, ColdSweep: true}
		reads := store.reads.Load()
		run := func(ns string) ArchiveCostEstimate {
			t.Helper()
			r, err := c.EstimateArchiveCost(ctx, "Workflow", ns, m)
			if err != nil {
				t.Fatal(err)
			}
			if store.reads.Load() != reads {
				t.Fatal("estimate accessed archive store")
			}
			return r
		}
		want := float64(tailRef.Offset)
		r := run("ns")
		if r.ReferencedBlocks != 1 || r.MinimumReferencedBytes != int64(want) || r.StorageCost != want/2 || *r.ReadCost != 1 || *r.WriteCost != 0 || *r.RetrievalCost != want || *r.TotalCost != 1+want*1.5 {
			t.Fatal(r)
		}
		if r := run("empty"); r.ReferencedBlocks != 0 || *r.TotalCost != 0 {
			t.Fatal(r)
		}
		packed := verifyPacked(t, c, second)
		if !bytes.Equal(packed[1:33], tailRef.Digest[:]) {
			t.Fatal("reference changed")
		}
		// Corrupt metadata and a missing archive must yield incomplete coverage.
		binary.BigEndian.PutUint32(packed[33:37], ^uint32(0))
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", packed, second)
		verifyExec(t, c, "DELETE FROM loom_event_archive WHERE seq=$1", first)
		if r := run("ns"); r.UnknownEvents != 2 || r.MinimumReferencedBytes != 0 || r.TotalCost != nil {
			t.Fatal(r)
		}
	})
}
