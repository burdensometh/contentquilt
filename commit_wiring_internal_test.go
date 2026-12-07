package contentquilt

import (
	"bytes"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"contentquilt/blockstore"
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/refs"
)

// cqDirectFaultHook fails the first AfterManifestWrite call. It exercises the
// probe-style construction where a Repository is assembled directly with a
// hooked manifest store instead of going through Open.
type cqDirectFaultHook struct {
	manifest.NoopHook
	calls atomic.Int32
}

func (h *cqDirectFaultHook) AfterManifestWrite(manifest.Object) error {
	if h.calls.Add(1) == 1 {
		return errors.New("injected direct-wiring fault")
	}
	return nil
}

func TestCqDirectStructRepositoryUsesLazyCommitJournal(t *testing.T) {
	dir := t.TempDir()
	opts := testOptions()
	blocks, err := blockstore.Open(filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	hook := &cqDirectFaultHook{}
	ms, err := manifest.Open(filepath.Join(dir, "catalog"), hook)
	if err != nil {
		t.Fatal(err)
	}
	lg, err := refs.Open(filepath.Join(dir, "refs", "ledger.json"), opts.Clock)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := readpath.New(ms, []readpath.Source{blocks}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Deliberately construct Repository without Open: commits/keyLocks are nil.
	repo := &Repository{root: dir, options: opts, blocks: blocks, manifests: ms, refs: lg, reader: rd}

	payload := bytes.Repeat([]byte("direct-struct-probe/"), 200)
	if _, err := repo.Put("k", bytes.NewReader(payload), PutOptions{CommitID: "direct-1"}); err == nil {
		t.Fatal("expected injected fault on first manifest write")
	}
	// Same commit retry: hook is spent; lazy journal + resume must converge.
	receipt, err := repo.Put("k", bytes.NewReader(payload), PutOptions{CommitID: "direct-1"})
	if err != nil {
		t.Fatalf("retry after fault: %v", err)
	}
	if !receipt.Replayed && receipt.Generation == "" {
		t.Fatalf("bad receipt: %+v", receipt)
	}
	objects, err := ms.ListCurrent(false)
	if err != nil {
		t.Fatal(err)
	}
	snap := lg.Snapshot()
	want := map[blockstore.ID]int64{}
	for _, o := range objects {
		for _, c := range o.Chunks {
			want[c.BlockID]++
		}
	}
	for id, n := range want {
		if snap.Counts[id] != n {
			t.Fatalf("count for %s = %d want %d", id, snap.Counts[id], n)
		}
	}
	if _, err := repo.RecoverCommits(); err != nil {
		t.Fatalf("RecoverCommits on direct struct: %v", err)
	}
	// A fresh Open over the same dir must auto-recover and stay consistent.
	reopened, err := Open(dir, testOptions())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	handle, err := reopened.OpenObject("k", "")
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := handle.ReadAll()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("read mismatch err=%v", err)
	}
}
