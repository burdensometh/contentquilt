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

func TestMigrationChangesOnlyEncodingVersion(t *testing.T) {
	repo, err := Open(t.TempDir(), testOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("pre-upgrade payload/"), 700)
	receipt, err := repo.Put("object", bytes.NewReader(payload), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	manifestBefore, err := repo.Manifests().Get("object", receipt.Generation)
	if err != nil {
		t.Fatal(err)
	}
	pointerBefore, err := repo.Manifests().Current("object")
	if err != nil {
		t.Fatal(err)
	}
	ledgerBefore := repo.References().Snapshot()
	// Rewrite every loose block as its historical CQB2 form to simulate a
	// repository that predates the CQB3 writer.
	ids, err := repo.Blocks().IDs()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		plain, err := repo.Blocks().Get(id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, _, err := blockstore.EncodeV2(plain, blockstore.CodecZlib)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(loosePath(repo.Blocks().Root(), id), encoded, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	versionsBefore, unknownBefore, err := repo.LooseVersions()
	if err != nil {
		t.Fatal(err)
	}
	if len(versionsBefore[2]) != len(ids) || len(unknownBefore) != 0 {
		t.Fatalf("fixture not fully CQB2: %+v", versionsBefore)
	}

	report, err := repo.MigrateLoose(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Upgraded) != len(ids) || len(report.Failed) != 0 {
		t.Fatalf("unexpected migration report: %+v", report)
	}

	manifestAfter, err := repo.Manifests().Get("object", receipt.Generation)
	if err != nil {
		t.Fatal(err)
	}
	pointerAfter, err := repo.Manifests().Current("object")
	if err != nil {
		t.Fatal(err)
	}
	if manifestAfter.Generation != manifestBefore.Generation || manifestAfter.RootDigest != manifestBefore.RootDigest {
		t.Fatal("migration changed the object generation")
	}
	if pointerAfter.Generation != pointerBefore.Generation || pointerAfter.Sequence != pointerBefore.Sequence {
		t.Fatal("migration changed the published pointer")
	}
	if ledgerAfter := repo.References().Snapshot(); ledgerAfter.Epoch != ledgerBefore.Epoch || ledgerAfter.Counts == nil || len(ledgerAfter.Counts) != len(ledgerBefore.Counts) {
		t.Fatal("migration touched the reference ledger")
	}
	handle, err := repo.OpenObject("object", "")
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := handle.ReadAll()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("published bytes changed: %v", err)
	}
	versionsAfter, _, err := repo.LooseVersions()
	if err != nil {
		t.Fatal(err)
	}
	if len(versionsAfter[3]) != len(ids) {
		t.Fatalf("not all blocks upgraded: %+v", versionsAfter)
	}
}

func loosePath(root string, id blockstore.ID) string {
	value := string(id)
	return filepath.Join(root, "blocks", value[:2], value[2:]+".cqb")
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
