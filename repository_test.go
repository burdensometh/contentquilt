package contentquilt

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"contentquilt/blockstore"
	"contentquilt/refs"
)

func testOptions() Options {
	options := DefaultOptions()
	options.Chunking.Min = 64
	options.Chunking.Average = 128
	options.Chunking.Max = 512
	options.Chunking.Seed = 42
	return options
}

func TestSimilarObjectsShareBlocksAndReadExactBytes(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	prefix := bytes.Repeat([]byte("stable-prefix/"), 300)
	suffix := bytes.Repeat([]byte("stable-suffix/"), 300)
	first := append(append(append([]byte(nil), prefix...), bytes.Repeat([]byte("A"), 90)...), suffix...)
	second := append(append(append([]byte(nil), prefix...), bytes.Repeat([]byte("B"), 90)...), suffix...)
	r1, err := repo.Put("first", bytes.NewReader(first), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := repo.Put("second", bytes.NewReader(second), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if r2.ReusedBlocks == 0 {
		t.Fatalf("expected shared blocks, first=%+v second=%+v", r1, r2)
	}
	for key, want := range map[string][]byte{"first": first, "second": second} {
		handle, err := repo.OpenObject(key, "")
		if err != nil {
			t.Fatal(err)
		}
		got, _, err := handle.ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s bytes differ", key)
		}
	}
}

func TestPinnedOldGenerationSurvivesReplaceAndGC(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Repeat([]byte("old-generation/"), 500)
	initial, err := repo.Put("object", bytes.NewReader(old), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	handle, release, err := repo.PinObject("object", initial.Generation, "reader-1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	newBytes := bytes.Repeat([]byte("new-generation/"), 500)
	if _, err := repo.Put("object", bytes.NewReader(newBytes), PutOptions{ExpectedCurrent: initial.Generation}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Collect(); err != nil {
		t.Fatal(err)
	}
	got, _, err := handle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, old) {
		t.Fatal("pinned reader mixed generations")
	}
}

func TestPinnedReadersDoNotReleaseEachOther(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Repeat([]byte("shared-old-generation/"), 500)
	initial, err := repo.Put("object", bytes.NewReader(old), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, release1, err := repo.PinObject("object", initial.Generation, "reader-1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	handle2, release2, err := repo.PinObject("object", initial.Generation, "reader-2", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	replacement := bytes.Repeat([]byte("replacement-generation/"), 500)
	if _, err := repo.Put("object", bytes.NewReader(replacement), PutOptions{ExpectedCurrent: initial.Generation}); err != nil {
		t.Fatal(err)
	}
	// reader-1 leaves; reader-2's lease must keep the old generation alive.
	if err := release1(); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Collect(); err != nil {
		t.Fatal(err)
	}
	got, _, err := handle2.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, old) {
		t.Fatal("remaining reader lost old-generation blocks after the other reader released")
	}
	if err := release2(); err != nil {
		t.Fatal(err)
	}
	receipt, err := repo.Collect()
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.Deleted) == 0 {
		t.Fatal("expected old-generation blocks swept once every reader released")
	}
}

func TestPinnedReadSurvivesConcurrentReplaceAndGC(t *testing.T) {
	root := t.TempDir()
	readerRepo, err := Open(root, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	// A second repository instance over the same root stands in for the
	// concurrent replacer+collector process.
	writerRepo, err := Open(root, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Repeat([]byte("cross-process-old/"), 500)
	initial, err := readerRepo.Put("object", bytes.NewReader(old), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// The ttl is far shorter than the read: only renewal keeps the lease live.
	handle, release, err := readerRepo.PinObject("object", initial.Generation, "long-reader", 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	replacement := bytes.Repeat([]byte("cross-process-new/"), 500)
	if _, err := writerRepo.Put("object", bytes.NewReader(replacement), PutOptions{ExpectedCurrent: initial.Generation}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(700 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, err := writerRepo.Collect(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(40 * time.Millisecond)
	}
	got, _, err := handle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, old) {
		t.Fatal("renewed reader lost old-generation blocks under concurrent GC")
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	receipt, err := writerRepo.Collect()
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.Deleted) == 0 {
		t.Fatal("expected old-generation blocks swept after the reader released")
	}
}

func TestPinnedReadFailsClosedWhenLeaseLost(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("fail-closed/"), 500)
	initial, err := repo.Put("object", bytes.NewReader(payload), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	handle, release, err := repo.PinObject("object", initial.Generation, "reader-x", 120*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	// The lease disappears underneath the reader; the renewal loop must
	// notice and every further read must fail instead of running unprotected.
	lease, ok := repo.References().Snapshot().Leases["reader-x"]
	if !ok {
		t.Fatal("lease not recorded")
	}
	if err := repo.References().Release("reader-x", lease.Owner); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, _, err := handle.ReadAll()
		if errors.Is(err, ErrLeaseLost) {
			break
		}
		if err != nil {
			t.Fatalf("expected ErrLeaseLost, got %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatal("reads kept succeeding after lease protection was lost")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestStaleGCPlanCannotDeleteNewReference(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("candidate"), 80)
	unreferenced, err := repo.Blocks().Put(payload, blockstore.CodecRaw)
	if err != nil {
		t.Fatal(err)
	}
	plan := repo.References().Plan([]blockstore.ID{unreferenced.ID})
	if _, err := repo.Put("rescued", bytes.NewReader(payload), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	_, sweepErr := repo.References().Sweep(plan, repo.Blocks())
	if !errors.Is(sweepErr, refs.ErrStalePlan) {
		t.Errorf("wanted stale plan, got %v", sweepErr)
	}
	_, readErr := repo.Blocks().Get(unreferenced.ID)
	if sweepErr == nil && errors.Is(readErr, blockstore.ErrMissing) {
		t.Errorf("business result: stale plan deleted block %s after it was referenced", unreferenced.ID)
	} else if readErr != nil {
		t.Fatalf("newly referenced block unavailable: %v", readErr)
	}
}

func TestPackFallbackAfterLooseRemoval(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("pack-fallback/"), 1000)
	if _, err := repo.Put("packed", bytes.NewReader(payload), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	_, packPath, err := repo.BuildPack("backup")
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.AddPackFallback(packPath, packPath+".index.json"); err != nil {
		t.Fatal(err)
	}
	ids, err := repo.Blocks().IDs()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := repo.Blocks().Delete(id); err != nil {
			t.Fatal(err)
		}
	}
	handle, err := repo.OpenObject("packed", "")
	if err != nil {
		t.Fatal(err)
	}
	got, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("pack fallback bytes differ")
	}
	fallbackObserved := false
	for _, attempt := range receipt.Attempts {
		if attempt.Success && len(attempt.Source) >= 5 && attempt.Source[:5] == "pack:" {
			fallbackObserved = true
		}
	}
	if !fallbackObserved {
		t.Fatal("receipt did not preserve fallback source")
	}
}

func TestFailedAtomicReadDoesNotOverwriteDestination(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Put("object", bytes.NewReader(bytes.Repeat([]byte("x"), 2000)), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	ids, _ := repo.Blocks().IDs()
	if err := repo.Blocks().Delete(ids[0]); err != nil {
		t.Fatal(err)
	}
	handle, err := repo.OpenObject("object", "")
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "out")
	if err := os.WriteFile(destination, []byte("sentinel"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.WriteFileAtomic(destination, 0, handle.Object().Length); err == nil {
		t.Fatal("expected read failure")
	}
	got, _ := os.ReadFile(destination)
	if string(got) != "sentinel" {
		t.Fatal("failed read overwrote destination")
	}
}

func BenchmarkLocalizedReplacement(b *testing.B) {
	base := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
	for i := 0; i < b.N; i++ {
		repo, err := Open(b.TempDir(), testOptions())
		if err != nil {
			b.Fatal(err)
		}
		if _, err := repo.Put("before", bytes.NewReader(base), PutOptions{}); err != nil {
			b.Fatal(err)
		}
		changed := append([]byte(nil), base...)
		copy(changed[len(changed)/2:], []byte("localized-change"))
		if _, err := repo.Put("after", bytes.NewReader(changed), PutOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}
