package contentquilt_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"contentquilt"
	"contentquilt/blockstore"
)

func cq20Options() contentquilt.Options {
	opts := contentquilt.DefaultOptions()
	opts.Chunking.Min = 64
	opts.Chunking.Average = 128
	opts.Chunking.Max = 512
	opts.Chunking.Seed = 42
	return opts
}

func cq20RepoRoot(repo *contentquilt.Repository) string {
	return filepath.Dir(repo.Blocks().Root())
}

// cq20ReplaceBlockWithV1 overwrites one existing CQB2 loose block with the
// real historical CQB1 encoding of the same plaintext, keeping the same
// content-addressed id and path.
func cq20ReplaceBlockWithV1(t *testing.T, repo *contentquilt.Repository, id blockstore.ID) []byte {
	t.Helper()
	plain, err := repo.Blocks().Get(id)
	if err != nil {
		t.Fatalf("read block %s before replacement: %v", id, err)
	}
	encoded, v1ID := blockstore.EncodeV1(plain)
	if v1ID != id {
		t.Fatalf("V1 identity %s != existing id %s", v1ID, id)
	}
	path := filepath.Join(repo.Blocks().Root(), "blocks", string(id)[:2], string(id)[2:]+".cqb")
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	return plain
}

func cq20WriteStandaloneV1(t *testing.T, repo *contentquilt.Repository, plain []byte) blockstore.ID {
	t.Helper()
	encoded, id := blockstore.EncodeV1(plain)
	path := filepath.Join(repo.Blocks().Root(), "blocks", string(id)[:2], string(id)[2:]+".cqb")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	return id
}

func cq20CurrentBytes(t *testing.T, repo *contentquilt.Repository) map[string][]byte {
	t.Helper()
	objects, err := repo.Manifests().ListCurrent(false)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string][]byte, len(objects))
	for _, object := range objects {
		handle, err := repo.OpenObject(object.Key, object.Generation)
		if err != nil {
			t.Fatalf("open %s@%s: %v", object.Key, object.Generation, err)
		}
		got, _, err := handle.ReadAll()
		if err != nil {
			t.Fatalf("read %s: %v", object.Key, err)
		}
		want[object.Key] = append([]byte(nil), got...)
	}
	return want
}

func cq20GenerationFingerprint(t *testing.T, repo *contentquilt.Repository) []string {
	t.Helper()
	objects, err := repo.Manifests().ListAll()
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := make([]string, 0, len(objects))
	for _, object := range objects {
		fingerprint = append(fingerprint, string(object.Key)+"@"+string(object.Generation))
	}
	return fingerprint
}

func TestCQ20MigrationPreservesAllInvariantsAndSurvivesReopen(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cq20Options())
	if err != nil {
		t.Fatal(err)
	}
	root := cq20RepoRoot(repo)

	payloadA := bytes.Repeat([]byte("alpha-generation-content/"), 400)
	payloadB := bytes.Repeat([]byte("beta-generation-content/"), 300)
	if _, err := repo.Put("alpha", bytes.NewReader(payloadA), contentquilt.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Put("beta", bytes.NewReader(payloadB), contentquilt.PutOptions{}); err != nil {
		t.Fatal(err)
	}

	// Turn one referenced block of alpha into a historical CQB1 loose block.
	ids, err := repo.Blocks().IDs()
	if err != nil || len(ids) == 0 {
		t.Fatalf("list blocks: %v ids=%v", err, ids)
	}
	replacedID := ids[0]
	replacedPlain := cq20ReplaceBlockWithV1(t, repo, replacedID)

	// Add unreferenced historical CQB1 blocks, including the shipped sample.
	standalone := map[blockstore.ID][]byte{}
	standaloneOne := []byte("standalone historical one")
	standalone[cq20WriteStandaloneV1(t, repo, standaloneOne)] = standaloneOne
	standaloneTwo := bytes.Repeat([]byte("standalone-two-"), 120)
	standalone[cq20WriteStandaloneV1(t, repo, standaloneTwo)] = standaloneTwo
	sampleBytes, err := os.ReadFile(filepath.Join("samples", "v1-block.sample.json"))
	if err == nil {
		var sample struct {
			Plaintext     string `json:"plaintext"`
			BlockID       string `json:"block_id"`
			EncodedBase64 string `json:"encoded_base64"`
		}
		if err := json.Unmarshal(sampleBytes, &sample); err != nil {
			t.Fatal(err)
		}
		encoded, decErr := base64.StdEncoding.DecodeString(sample.EncodedBase64)
		if decErr != nil {
			t.Fatal(decErr)
		}
		sampleID, parseErr := blockstore.ParseID(sample.BlockID)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
		path := filepath.Join(repo.Blocks().Root(), "blocks", string(sampleID)[:2], string(sampleID)[2:]+".cqb")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, encoded, 0o644); err != nil {
			t.Fatal(err)
		}
		standalone[sampleID] = []byte(sample.Plaintext)
	}

	beforeBytes := cq20CurrentBytes(t, repo)
	beforeGenerations := cq20GenerationFingerprint(t, repo)
	beforeCounts := repo.References().Snapshot().Counts

	receipt, err := repo.Migrate(contentquilt.MigrateOptions{Name: "cq20-invariants"})
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if receipt.Phase != "done" {
		t.Fatalf("phase=%s receipt=%+v", receipt.Phase, receipt)
	}
	wantV1 := 1 + len(standalone)
	if receipt.Discovered != wantV1 {
		t.Fatalf("discovered=%d want %d (receipt=%+v)", receipt.Discovered, wantV1, receipt)
	}
	if len(receipt.Retained) != 0 {
		t.Fatalf("unexpected retained: %v", receipt.Retained)
	}

	// Block IDs, object generations and ref counts are unchanged.
	afterGenerations := cq20GenerationFingerprint(t, repo)
	if !reflect.DeepEqual(beforeGenerations, afterGenerations) {
		t.Fatalf("generations changed:\nbefore=%v\nafter =%v", beforeGenerations, afterGenerations)
	}
	afterCounts := repo.References().Snapshot().Counts
	if !reflect.DeepEqual(beforeCounts, afterCounts) {
		t.Fatalf("reference counts changed:\nbefore=%v\nafter =%v", beforeCounts, afterCounts)
	}

	// Every current object still assembles byte-identical content, and the
	// migrated referenced block is now served by the pack source.
	afterBytes := cq20CurrentBytes(t, repo)
	if !reflect.DeepEqual(beforeBytes, afterBytes) {
		t.Fatal("object bytes changed across migration")
	}
	handle, err := repo.OpenObject("alpha", "")
	if err != nil {
		t.Fatal(err)
	}
	_, readReceipt, err := handle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	packObserved := false
	for _, attempt := range readReceipt.Attempts {
		if attempt.BlockID == replacedID && attempt.Success && strings.HasPrefix(attempt.Source, "pack:") {
			packObserved = true
		}
	}
	if !packObserved {
		t.Fatalf("migrated block %s not served from pack; attempts=%+v", replacedID, readReceipt.Attempts)
	}
	if got := afterBytes["alpha"]; !bytes.Equal(got, payloadA) {
		t.Fatal("alpha bytes differ from original input")
	}

	// All migrated CQB1 plaintexts are readable from the new pack by identity.
	pack, err := blockstore.OpenPack(receipt.PackPath, receipt.IndexPath)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range standalone {
		got, err := pack.Get(id)
		if err != nil {
			t.Fatalf("pack read standalone %s: %v", id, err)
		}
		if !bytes.Equal(got, want) || blockstore.Sum(got) != id {
			t.Fatalf("standalone %s bytes/identity mismatch", id)
		}
	}
	gotReplaced, err := pack.Get(replacedID)
	if err != nil || !bytes.Equal(gotReplaced, replacedPlain) {
		t.Fatalf("replaced block not intact in pack: %v", err)
	}
	for _, id := range append([]blockstore.ID{replacedID}, cq20MapKeys(standalone)...) {
		path := filepath.Join(repo.Blocks().Root(), "blocks", string(id)[:2], string(id)[2:]+".cqb")
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("historical loose %s still present after completed migration", id)
		}
	}

	// A brand-new process opening the same repository auto-attaches the
	// catalog-registered pack and reads identical bytes.
	reopened, err := contentquilt.Open(root, cq20Options())
	if err != nil {
		t.Fatal(err)
	}
	reopenedBytes := cq20CurrentBytes(t, reopened)
	if !reflect.DeepEqual(beforeBytes, reopenedBytes) {
		t.Fatal("reopened repository reads differ")
	}

	// Re-running the same migration on the reopened repo resumes idempotently
	// and keeps every pack record at the same physical range.
	indexBefore, err := os.ReadFile(receipt.IndexPath)
	if err != nil {
		t.Fatal(err)
	}
	var indexBeforeJSON blockstore.PackIndex
	if err := json.Unmarshal(indexBefore, &indexBeforeJSON); err != nil {
		t.Fatal(err)
	}
	rerun, err := reopened.Migrate(contentquilt.MigrateOptions{Name: "cq20-invariants"})
	if err != nil {
		t.Fatalf("rerun after reopen: %v", err)
	}
	if !rerun.Resumed || rerun.Phase != "done" {
		t.Fatalf("rerun must resume to done: %+v", rerun)
	}
	rebuilt, err := blockstore.RebuildPackIndex(receipt.PackPath)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range indexBeforeJSON.Entries {
		got := rebuilt.Entries[id]
		if got.RecordOffset != want.RecordOffset || got.RecordLength != want.RecordLength {
			t.Fatalf("conflicting position on rerun for %s: %+v vs %+v", id, want, got)
		}
	}
}

func TestCQ20MigrationKeepsLooseWhileLeaseActiveAndDeletesAfterRelease(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cq20Options())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("pinned-generation-bytes/"), 250)
	put, err := repo.Put("pinned", bytes.NewReader(payload), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := repo.Blocks().IDs()
	if err != nil || len(ids) == 0 {
		t.Fatalf("ids=%v err=%v", ids, err)
	}
	target := ids[0]
	original := cq20ReplaceBlockWithV1(t, repo, target)
	loosePath := filepath.Join(repo.Blocks().Root(), "blocks", string(target)[:2], string(target)[2:]+".cqb")

	handle, release, err := repo.PinObject("pinned", put.Generation, "cq20-reader-lease", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	receipt, err := repo.Migrate(contentquilt.MigrateOptions{Name: "cq20-lease"})
	if err != nil {
		t.Fatalf("migration with active lease: %v", err)
	}
	if !cq20ContainsID(receipt.Retained, target) || cq20ContainsID(receipt.Deleted, target) {
		t.Fatalf("leased block must be retained: receipt=%+v", receipt)
	}
	if _, err := os.Stat(loosePath); err != nil {
		t.Fatalf("leased loose copy must exist: %v", err)
	}
	// The active pinned reader still reads exact bytes through the stable reader.
	got, _, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("pinned read during migration: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("pinned reader bytes changed")
	}
	if plain, err := repo.Blocks().Get(target); err != nil || !bytes.Equal(plain, original) {
		t.Fatalf("V1 loose block not readable while retained: %v", err)
	}

	if err := release(); err != nil {
		t.Fatal(err)
	}
	resume, err := repo.Migrate(contentquilt.MigrateOptions{Name: "cq20-lease"})
	if err != nil {
		t.Fatalf("migration after release: %v", err)
	}
	if !cq20ContainsID(resume.Deleted, target) || resume.Phase != "done" {
		t.Fatalf("released block should be deleted: %+v", resume)
	}
	if _, err := os.Stat(loosePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("loose copy should be gone after release: stat=%v", err)
	}
	afterHandle, err := repo.OpenObject("pinned", put.Generation)
	if err != nil {
		t.Fatal(err)
	}
	after, _, err := afterHandle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, payload) {
		t.Fatal("bytes differ after lease release migration")
	}
}

func TestCQ20MigrationConcurrentReadsAndWrites(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cq20Options())
	if err != nil {
		t.Fatal(err)
	}
	baseline := map[string][]byte{
		"base-a": bytes.Repeat([]byte("concurrent-base-a/"), 200),
		"base-b": bytes.Repeat([]byte("concurrent-base-b/"), 200),
	}
	for key, payload := range baseline {
		if _, err := repo.Put(key, bytes.NewReader(payload), contentquilt.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 24; i++ {
		cq20WriteStandaloneV1(t, repo, []byte(fmt.Sprintf("concurrent-v1-block-%03d-%s", i, strings.Repeat("q", 256))))
	}

	var workerErr sync.Mutex
	var errs []error
	addErr := func(err error) {
		if err == nil {
			return
		}
		workerErr.Lock()
		errs = append(errs, err)
		workerErr.Unlock()
	}
	var completedMu sync.Mutex
	completed := map[string][]byte{}

	migDone := make(chan struct{})
	var migErr error
	go func() {
		_, migErr = repo.Migrate(contentquilt.MigrateOptions{Name: "cq20-concurrent"})
		close(migDone)
	}()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("cw-%d-%d", worker, i)
				payload := []byte(fmt.Sprintf("writer-%d-iteration-%d-%s", worker, i, strings.Repeat("w", 128)))
				if _, err := repo.Put(key, bytes.NewReader(payload), contentquilt.PutOptions{}); err != nil {
					addErr(fmt.Errorf("put %s: %w", key, err))
					return
				}
				completedMu.Lock()
				completed[key] = payload
				completedMu.Unlock()
			}
		}(w)
	}
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 120; i++ {
				select {
				case <-stop:
					return
				default:
				}
				for key, want := range baseline {
					handle, err := repo.OpenObject(key, "")
					if err != nil {
						addErr(fmt.Errorf("open %s: %w", key, err))
						return
					}
					got, _, err := handle.ReadAll()
					if err != nil {
						addErr(fmt.Errorf("read %s: %w", key, err))
						return
					}
					if !bytes.Equal(got, want) {
						addErr(fmt.Errorf("bytes mismatch for %s", key))
						return
					}
				}
			}
		}()
	}

	<-migDone
	if migErr != nil {
		t.Fatalf("concurrent migration failed: %v", migErr)
	}
	close(stop)
	wg.Wait()
	workerErr.Lock()
	if len(errs) > 0 {
		workerErr.Unlock()
		t.Fatalf("concurrent workers reported errors: %v", errs[:minInt(3, len(errs))])
	}
	workerErr.Unlock()

	for key, want := range completed {
		handle, err := repo.OpenObject(key, "")
		if err != nil {
			t.Fatalf("reopen handle %s: %v", key, err)
		}
		got, _, err := handle.ReadAll()
		if err != nil {
			t.Fatalf("read written key %s: %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("written key %s bytes differ", key)
		}
	}
	receipt, err := repo.Migrate(contentquilt.MigrateOptions{Name: "cq20-concurrent"})
	if err != nil {
		t.Fatal(err)
	}
	if !receipt.Resumed || receipt.Phase != "done" {
		t.Fatalf("concurrent migration final state wrong: %+v", receipt)
	}
}

func TestCQ20MigrateZeroArgsUsesDefaultName(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cq20Options())
	if err != nil {
		t.Fatal(err)
	}
	id := cq20WriteStandaloneV1(t, repo, []byte("default-name-migration"))
	receipt, err := repo.Migrate()
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Name != contentquilt.DefaultMigrationName {
		t.Fatalf("name=%q", receipt.Name)
	}
	if !cq20ContainsID(receipt.Deleted, id) {
		t.Fatalf("default migration did not delete %s: %+v", id, receipt)
	}
}

func cq20ContainsID(ids []blockstore.ID, want blockstore.ID) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

// cq20RootDeleteHook is the ordinary blockstore.Hook failure boundary wired
// through contentquilt.Options.Hook, mirroring native test injection.
type cq20RootDeleteHook struct {
	blockstore.NoopHook
	failID blockstore.ID
}

func (h *cq20RootDeleteHook) BeforeBlockDelete(id blockstore.ID, _ string) error {
	if id == h.failID {
		return errors.New("cq20 root injected delete fault")
	}
	return nil
}

func TestCQ20RepoHookFaultAndReopenResume(t *testing.T) {
	dir := t.TempDir()
	hook := &cq20RootDeleteHook{}
	opts := cq20Options()
	opts.Hook = hook
	repo, err := contentquilt.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	var ids []blockstore.ID
	for i := 0; i < 4; i++ {
		ids = append(ids, cq20WriteStandaloneV1(t, repo, []byte(fmt.Sprintf("hook-fault-block-%d-%s", i, strings.Repeat("h", 96)))))
	}
	hook.failID = ids[2]

	if _, err := repo.Migrate(contentquilt.MigrateOptions{Name: "cq20-hook-resume"}); err == nil ||
		!strings.Contains(err.Error(), "cq20 root injected delete fault") {
		t.Fatalf("expected injected delete fault, got %v", err)
	}
	targetPath := filepath.Join(repo.Blocks().Root(), "blocks", string(hook.failID)[:2], string(hook.failID)[2:]+".cqb")
	if _, err := os.Stat(targetPath); err != nil {
		t.Fatalf("faulted block loose copy must remain: %v", err)
	}

	// New process: reopen with the default no-op hook and resume.
	reopened, err := contentquilt.Open(dir, cq20Options())
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := reopened.Migrate(contentquilt.MigrateOptions{Name: "cq20-hook-resume"})
	if err != nil {
		t.Fatalf("resume after hook fault: %v", err)
	}
	if !receipt.Resumed || receipt.Phase != "done" {
		t.Fatalf("resume receipt wrong: %+v", receipt)
	}
	for _, id := range ids {
		path := filepath.Join(reopened.Blocks().Root(), "blocks", string(id)[:2], string(id)[2:]+".cqb")
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("loose block %s survived resume", id)
		}
	}
	pack, err := blockstore.OpenPack(receipt.PackPath, receipt.IndexPath)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		got, err := pack.Get(id)
		if err != nil {
			t.Fatalf("pack read %s: %v", id, err)
		}
		want := []byte(fmt.Sprintf("hook-fault-block-%d-%s", i, strings.Repeat("h", 96)))
		if !bytes.Equal(got, want) {
			t.Fatalf("pack bytes for %s differ", id)
		}
	}
}

func cq20MapKeys(m map[blockstore.ID][]byte) []blockstore.ID {
	keys := make([]blockstore.ID, 0, len(m))
	for id := range m {
		keys = append(keys, id)
	}
	return keys
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
