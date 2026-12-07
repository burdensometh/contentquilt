package refs_test

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"contentquilt/blockstore"
	"contentquilt/manifest"
	"contentquilt/refs"
)

func obj(key, gen string, ids ...blockstore.ID) manifest.Object {
	o := manifest.Object{Key: key, Generation: manifest.Generation(gen)}
	for i, id := range ids {
		o.Chunks = append(o.Chunks, manifest.ChunkRef{Ordinal: i, BlockID: id, Length: 1})
	}
	return o
}

func count(snap refs.Snapshot, id blockstore.ID) int64 { return snap.Counts[id] }

func TestApplyCommitExactlyOnce(t *testing.T) {
	ledger, err := refs.Open(filepath.Join(t.TempDir(), "ledger.json"), refs.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	old := obj("k", "g0", "b1", "b2")
	new := obj("k", "g1", "b2", "b3")
	if err := ledger.ApplyCommit("base", nil, old); err != nil {
		t.Fatal(err)
	}
	if err := ledger.ApplyCommit("c1", &old, new); err != nil {
		t.Fatal(err)
	}
	snap := ledger.Snapshot()
	if count(snap, "b1") != 0 || count(snap, "b2") != 1 || count(snap, "b3") != 1 {
		t.Fatalf("unexpected counts after commit: %v", snap.Counts)
	}
	if _, ok := snap.AppliedCommits["c1"]; !ok {
		t.Fatal("commit marker missing")
	}
	// Redrive the same commit: delta must not apply again.
	if err := ledger.ApplyCommit("c1", &old, new); err != nil {
		t.Fatal(err)
	}
	snap2 := ledger.Snapshot()
	if snap2.Epoch != snap.Epoch {
		t.Fatalf("idempotent apply bumped epoch %d -> %d", snap.Epoch, snap2.Epoch)
	}
	if count(snap2, "b1") != 0 || count(snap2, "b2") != 1 || count(snap2, "b3") != 1 {
		t.Fatalf("double application changed counts: %v", snap2.Counts)
	}
	// A second, distinct commit moves the delta forward correctly.
	next := obj("k", "g2", "b3", "b4")
	if err := ledger.ApplyCommit("c2", &new, next); err != nil {
		t.Fatal(err)
	}
	snap3 := ledger.Snapshot()
	if count(snap3, "b2") != 0 || count(snap3, "b3") != 1 || count(snap3, "b4") != 1 {
		t.Fatalf("second commit counts wrong: %v", snap3.Counts)
	}
}

type oneShotPersistHook struct {
	refs.NoopHook
	mu    sync.Mutex
	armed bool
	fired bool
	err   error
}

func (h *oneShotPersistHook) BeforeLedgerPersist(s refs.Snapshot) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.armed && !h.fired {
		h.fired = true
		return h.err
	}
	return nil
}

func TestApplyCommitPersistFailureLeavesStateAndAllowsRetry(t *testing.T) {
	hook := &oneShotPersistHook{err: errors.New("injected ledger persist failure")}
	ledger, err := refs.OpenWithHook(filepath.Join(t.TempDir(), "ledger.json"), refs.RealClock{}, hook)
	if err != nil {
		t.Fatal(err)
	}
	old := obj("k", "g0", "b1")
	new := obj("k", "g1", "b1", "b2")
	if err := ledger.ApplyCommit("base", nil, old); err != nil {
		t.Fatal(err)
	}
	before := ledger.Snapshot().Epoch
	hook.mu.Lock()
	hook.armed = true
	hook.mu.Unlock()
	if err := ledger.ApplyCommit("c1", &old, new); err == nil {
		t.Fatal("expected injected persist failure")
	}
	// In-memory state must be untouched after a failed atomic persist.
	snap := ledger.Snapshot()
	if snap.Epoch != before {
		t.Fatalf("epoch changed after failed persist: %d vs %d", snap.Epoch, before)
	}
	if count(snap, "b2") != 0 {
		t.Fatalf("failed apply leaked counts: %v", snap.Counts)
	}
	// Retry with the same commit id now succeeds and applies once.
	if err := ledger.ApplyCommit("c1", &old, new); err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	snap2 := ledger.Snapshot()
	if count(snap2, "b1") != 1 || count(snap2, "b2") != 1 {
		t.Fatalf("retry counts wrong: %v", snap2.Counts)
	}
	if err := ledger.ApplyCommit("c1", &old, new); err != nil {
		t.Fatal(err)
	}
	if ledger.Snapshot().Counts["b2"] != 1 {
		t.Fatal("redrive double-applied")
	}
}

func TestApplyCommitRejectsNegativeDelta(t *testing.T) {
	ledger, err := refs.Open(filepath.Join(t.TempDir(), "ledger.json"), refs.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	// Ledger has no base references; claiming old generation counts must fail
	// rather than persist negative counts.
	old := obj("k", "g0", "missing-block")
	new := obj("k", "g1", "new-block")
	if err := ledger.ApplyCommit("c1", &old, new); err == nil {
		t.Fatal("expected negative count error")
	}
	snap := ledger.Snapshot()
	if _, marked := snap.AppliedCommits["c1"]; marked {
		t.Fatal("failed commit must not be marked applied")
	}
}
