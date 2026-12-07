package refs

import (
	"path/filepath"
	"testing"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
)

func agentX03HolderObject(t *testing.T, key string, chunks []manifest.ChunkRef) manifest.Object {
	t.Helper()
	profile := chunker.Config{Algorithm: chunker.FixedV1, Min: 1, Average: 64, Max: 512}
	object, err := manifest.NewObject(key, "", profile, chunks, time.Unix(1700000000, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	return object
}

// TestAgentX03_HoldersSplitNewAndOriginalReferences verifies that the ledger
// keeps per-key attribution (imported replica vs original source) while the
// aggregate Counts drives GC, and that Rebuild derives the same split exactly
// once including leased noncurrent generations.
func TestAgentX03_HoldersSplitNewAndOriginalReferences(t *testing.T) {
	ledger, err := Open(filepath.Join(t.TempDir(), "ledger.json"), RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	shared := blockstore.Sum([]byte("shared-block-plaintext")) // 22 bytes
	sourceOnly := blockstore.Sum([]byte("source-only"))        // 11 bytes

	source := agentX03HolderObject(t, "source", []manifest.ChunkRef{
		{Ordinal: 0, Offset: 0, Length: 22, BlockID: shared},
		{Ordinal: 1, Offset: 22, Length: 11, BlockID: sourceOnly},
	})
	replica := agentX03HolderObject(t, "source-archive", []manifest.ChunkRef{
		{Ordinal: 0, Offset: 0, Length: 22, BlockID: shared},
	})
	if err := ledger.ApplyPublish(nil, source); err != nil {
		t.Fatal(err)
	}
	if err := ledger.ApplyPublish(nil, replica); err != nil {
		t.Fatal(err)
	}

	snapshot := ledger.Snapshot()
	if snapshot.Counts[shared] != 2 {
		t.Fatalf("shared count = %d want 2 (source + replica)", snapshot.Counts[shared])
	}
	if snapshot.Counts[sourceOnly] != 1 {
		t.Fatalf("source-only count = %d want 1", snapshot.Counts[sourceOnly])
	}
	holders := ledger.HolderCounts(shared)
	if holders["source"] != 1 || holders["source-archive"] != 1 {
		t.Fatalf("per-key split wrong: %+v", holders)
	}

	// Rebuild from the current object set reproduces counts and attribution.
	if err := ledger.Rebuild([]manifest.Object{source, replica}, nil); err != nil {
		t.Fatal(err)
	}
	snapshot = ledger.Snapshot()
	if snapshot.Counts[shared] != 2 || snapshot.Counts[sourceOnly] != 1 {
		t.Fatalf("after rebuild counts wrong: shared=%d sourceOnly=%d", snapshot.Counts[shared], snapshot.Counts[sourceOnly])
	}
	holders = ledger.HolderCounts(shared)
	if holders["source"] != 1 || holders["source-archive"] != 1 {
		t.Fatalf("after rebuild per-key split wrong: %+v", holders)
	}

	// A live lease on a noncurrent generation adds exactly one more reference,
	// attributed to that generation's key.
	leasedOld := agentX03HolderObject(t, "source", []manifest.ChunkRef{
		{Ordinal: 0, Offset: 0, Length: 22, BlockID: shared},
	})
	if err := ledger.Rebuild([]manifest.Object{source, replica},
		map[manifest.Generation]manifest.Object{leasedOld.Generation: leasedOld}); err != nil {
		t.Fatal(err)
	}
	snapshot = ledger.Snapshot()
	if snapshot.Counts[shared] != 3 {
		t.Fatalf("leased reference must be counted once, got shared count %d", snapshot.Counts[shared])
	}
	holders = ledger.HolderCounts(shared)
	if holders["source"] != 2 || holders["source-archive"] != 1 {
		t.Fatalf("lease attribution wrong: %+v", holders)
	}
}
