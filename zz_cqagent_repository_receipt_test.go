package contentquilt_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"contentquilt"
	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
	"contentquilt/refs"
)

func cqReceiptOptions() contentquilt.Options {
	options := contentquilt.DefaultOptions()
	options.Chunking = chunker.Config{Algorithm: chunker.GearV2, Min: 64, Average: 128, Max: 512, Seed: 42}
	return options
}

func cqCountsOfObject(t *testing.T, repo *contentquilt.Repository, key string, generation manifest.Generation) map[blockstore.ID]int64 {
	t.Helper()
	object, err := repo.Manifests().Get(key, generation)
	if err != nil {
		t.Fatalf("load %s@%s: %v", key, generation, err)
	}
	counts := make(map[blockstore.ID]int64)
	for _, ref := range object.Chunks {
		counts[ref.BlockID]++
	}
	return counts
}

func cqMergeCounts(maps ...map[blockstore.ID]int64) map[blockstore.ID]int64 {
	merged := make(map[blockstore.ID]int64)
	for _, m := range maps {
		for id, count := range m {
			merged[id] += count
		}
	}
	return merged
}

func cqAllBlockIDs(t *testing.T, repo *contentquilt.Repository) []blockstore.ID {
	t.Helper()
	ids, err := repo.Blocks().IDs()
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

// TestCQRcptRepoAfterLedgerLoss is the headline recovery flow: the ledger
// file is lost, counts are rebuilt from publish receipts including a pinned
// old generation, a pre-rebuild GC plan is rejected as stale, and the new GC
// plan deletes only the orphan block while every referenced generation reads.
func TestCQRcptRepoAfterLedgerLoss(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cqReceiptOptions())
	if err != nil {
		t.Fatal(err)
	}
	oldPayload := bytes.Repeat([]byte("old-generation/"), 500)
	first, err := repo.Put("object", bytes.NewReader(oldPayload), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	handle, release, err := repo.PinObject("object", first.Generation, "reader-1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	newPayload := bytes.Repeat([]byte("new-generation/"), 500)
	second, err := repo.Put("object", bytes.NewReader(newPayload), contentquilt.PutOptions{ExpectedCurrent: first.Generation})
	if err != nil {
		t.Fatal(err)
	}
	betaPayload := bytes.Repeat([]byte("beta-object/"), 400)
	if _, err := repo.Put("beta", bytes.NewReader(betaPayload), contentquilt.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	orphan, err := repo.Blocks().Put(bytes.Repeat([]byte("orphan-block"), 10), blockstore.CodecRaw)
	if err != nil {
		t.Fatal(err)
	}

	allIDs := cqAllBlockIDs(t, repo)
	stalePlan := repo.References().Plan(allIDs)
	if stalePlan.LedgerEpoch == 0 {
		t.Fatal("expected a populated ledger epoch before loss")
	}

	// Simulate loss of the reference ledger file.
	ledgerPath := filepath.Join(repo.Root(), "refs", "ledger.json")
	if err := os.Remove(ledgerPath); err != nil {
		t.Fatal(err)
	}

	report, err := repo.RebuildFromReceipts()
	if err != nil {
		t.Fatalf("rebuild from receipts: %v", err)
	}
	if report.Directory.Records != 3 {
		t.Fatalf("receipt records = %d, want 3 (report=%+v)", report.Directory.Records, report)
	}
	if report.CurrentKeys != 2 || report.LeasedGenerations != 1 {
		t.Fatalf("selection report = %+v", report)
	}
	if report.SequenceToken == "" {
		t.Fatal("rebuild report missing explicit sequence token")
	}
	if _, err := os.Stat(ledgerPath); err != nil {
		t.Fatalf("ledger was not republished after rebuild: %v", err)
	}

	wantCounts := cqMergeCounts(
		cqCountsOfObject(t, repo, "object", second.Generation),
		cqCountsOfObject(t, repo, "object", first.Generation),
		cqCountsOfObject(t, repo, "beta", ""),
	)
	if got := repo.References().Snapshot().Counts; !reflect.DeepEqual(got, wantCounts) {
		t.Fatalf("rebuilt counts mismatch:\n got=%v\nwant=%v", got, wantCounts)
	}

	// A plan bound to the pre-rebuild epoch must be refused.
	if _, err := repo.References().Sweep(stalePlan, repo.Blocks()); !errors.Is(err, refs.ErrStalePlan) {
		t.Fatalf("pre-rebuild sweep error = %v, want ErrStalePlan", err)
	}

	// The fresh plan must protect every re-referenced block and candidate only
	// the orphan.
	freshPlan := repo.References().Plan(allIDs)
	if len(freshPlan.Candidates) != 1 || freshPlan.Candidates[0] != orphan.ID {
		t.Fatalf("fresh candidates = %v, want only orphan %s", freshPlan.Candidates, orphan.ID)
	}
	sweepReceipt, err := repo.References().Sweep(freshPlan, repo.Blocks())
	if err != nil {
		t.Fatal(err)
	}
	if len(sweepReceipt.Deleted) != 1 || sweepReceipt.Deleted[0] != orphan.ID {
		t.Fatalf("sweep deleted = %v, want [%s]", sweepReceipt.Deleted, orphan.ID)
	}
	if _, err := repo.Blocks().Get(orphan.ID); !errors.Is(err, blockstore.ErrMissing) {
		t.Fatalf("orphan still readable or wrong error: %v", err)
	}

	// Every generation the rebuild counted remains readable byte-exact.
	gotOld, _, err := handle.ReadAll()
	if err != nil || !bytes.Equal(gotOld, oldPayload) {
		t.Fatalf("pinned old generation read mismatch (err=%v)", err)
	}
	currentHandle, err := repo.OpenObject("object", "")
	if err != nil {
		t.Fatal(err)
	}
	gotNew, _, err := currentHandle.ReadAll()
	if err != nil || !bytes.Equal(gotNew, newPayload) {
		t.Fatalf("current object read mismatch (err=%v)", err)
	}
	betaHandle, err := repo.OpenObject("beta", "")
	if err != nil {
		t.Fatal(err)
	}
	gotBeta, _, err := betaHandle.ReadAll()
	if err != nil || !bytes.Equal(gotBeta, betaPayload) {
		t.Fatalf("beta read mismatch (err=%v)", err)
	}
}

// TestCQRcptRepoTornCurrentReceiptRecovers verifies that a truncated
// receipt for the generation named by the current pointer does not change the
// counts: the pointer anchor plus immutable manifest recover the blocks, and
// the subsequent GC plan deletes nothing live.
func TestCQRcptRepoTornCurrentReceiptRecovers(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cqReceiptOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("torn-current-switch/"), 400)
	published, err := repo.Put("torn", bytes.NewReader(payload), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(repo.ReceiptsDir())
	if err != nil {
		t.Fatal(err)
	}
	var last string
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		if last == "" || entry.Name() > last {
			last = entry.Name()
		}
	}
	if last == "" {
		t.Fatal("no receipt files written")
	}
	tornPath := filepath.Join(repo.ReceiptsDir(), last)
	raw, err := os.ReadFile(tornPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tornPath, raw[:len(raw)*3/4], 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(repo.Root(), "refs", "ledger.json")); err != nil {
		t.Fatal(err)
	}

	report, err := repo.RebuildFromReceipts()
	if err != nil {
		t.Fatalf("rebuild with torn current receipt: %v", err)
	}
	if len(report.Directory.TruncatedFiles) != 1 {
		t.Fatalf("truncated files = %v, want exactly the torn receipt", report.Directory.TruncatedFiles)
	}
	if report.ManifestGenerations < 1 {
		t.Fatalf("torn current must be recovered from manifest, report=%+v", report)
	}
	want := cqCountsOfObject(t, repo, "torn", published.Generation)
	if got := repo.References().Snapshot().Counts; !reflect.DeepEqual(got, want) {
		t.Fatalf("counts after torn-receipt rebuild:\n got=%v\nwant=%v", got, want)
	}

	ids := cqAllBlockIDs(t, repo)
	plan := repo.References().Plan(ids)
	if len(plan.Candidates) != 0 {
		t.Fatalf("GC candidates after recovery = %v; rebuilt current blocks must be protected", plan.Candidates)
	}
	receipt, err := repo.References().Sweep(plan, repo.Blocks())
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.Deleted) != 0 {
		t.Fatalf("GC deleted re-referenced blocks: %v", receipt.Deleted)
	}
	handle, err := repo.OpenObject("torn", "")
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := handle.ReadAll()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("torn scenario object unreadable/mismatch: err=%v", err)
	}
}

// TestCQRcptRepoDuplicateReceiptFiles keeps counts stable when the journal
// directory contains duplicate deliveries and an extra torn file.
func TestCQRcptRepoDuplicateReceiptFiles(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cqReceiptOptions())
	if err != nil {
		t.Fatal(err)
	}
	payloadA := bytes.Repeat([]byte("duplicate-alpha/"), 300)
	payloadB := bytes.Repeat([]byte("duplicate-beta/"), 300)
	putA, err := repo.Put("dup-a", bytes.NewReader(payloadA), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	putB, err := repo.Put("dup-b", bytes.NewReader(payloadB), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(repo.ReceiptsDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(repo.ReceiptsDir(), entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		// Exact duplicate delivery under a new file name.
		copyName := entry.Name() + ".copy.json"
		if err := os.WriteFile(filepath.Join(repo.ReceiptsDir(), copyName), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// One extra truncated record.
	firstRaw, err := os.ReadFile(filepath.Join(repo.ReceiptsDir(), entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo.ReceiptsDir(), "torn-extra.json"), firstRaw[:120], 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(filepath.Join(repo.Root(), "refs", "ledger.json")); err != nil {
		t.Fatal(err)
	}
	report, err := repo.RebuildFromReceipts()
	if err != nil {
		t.Fatal(err)
	}
	if report.Directory.DuplicatesIgnored < 2 {
		t.Fatalf("duplicates ignored = %d, want >= 2", report.Directory.DuplicatesIgnored)
	}
	if len(report.Directory.TruncatedFiles) != 1 {
		t.Fatalf("truncated = %v", report.Directory.TruncatedFiles)
	}
	want := cqMergeCounts(
		cqCountsOfObject(t, repo, "dup-a", putA.Generation),
		cqCountsOfObject(t, repo, "dup-b", putB.Generation),
	)
	if got := repo.References().Snapshot().Counts; !reflect.DeepEqual(got, want) {
		t.Fatalf("duplicate-journal counts mismatch:\n got=%v\nwant=%v", got, want)
	}
	collect, err := repo.Collect()
	if err != nil {
		t.Fatal(err)
	}
	if len(collect.Deleted) != 0 {
		t.Fatalf("Collect deleted live blocks: %v", collect.Deleted)
	}
}

// TestCQRcptRepoCustomDirectory replays an externally supplied receipt
// directory through the Repository facade's string override.
func TestCQRcptRepoCustomDirectory(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cqReceiptOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("custom-dir-receipt/"), 250)
	published, err := repo.Put("custom-source", bytes.NewReader(payload), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := repo.Manifests().Get("custom-source", published.Generation)
	if err != nil {
		t.Fatal(err)
	}
	customDir := filepath.Join(t.TempDir(), "custom-receipts")
	if err := os.MkdirAll(customDir, 0o755); err != nil {
		t.Fatal(err)
	}
	rec := refs.Receipt{
		FormatVersion:   refs.ReceiptFormatVersion,
		JournalSequence: 1,
		Key:             source.Key,
		Generation:      source.Generation,
		Sequence:        published.Sequence,
		PublishedAt:     time.Now().UTC(),
		Chunks:          source.Chunks,
	}
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(customDir, "00000000000000000001-custom.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}

	report, err := repo.RebuildFromReceipts(customDir)
	if err != nil {
		t.Fatalf("custom directory rebuild: %v", err)
	}
	if report.Directory.Records != 1 || report.CurrentKeys != 1 {
		t.Fatalf("custom report = %+v", report)
	}
	want := cqCountsOfObject(t, repo, "custom-source", published.Generation)
	if got := repo.References().Snapshot().Counts; !reflect.DeepEqual(got, want) {
		t.Fatalf("custom-dir counts = %v want %v", got, want)
	}
}

// TestCQRcptRepoConcurrentPublishPinsSequence injects a publish while the
// receipt directory is enumerated. The report must name the exact captured
// sequence; the resulting ledger and a following GC must keep both the captured
// and the concurrent generation's blocks.
func TestCQRcptRepoConcurrentPublishPinsSequence(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cqReceiptOptions())
	if err != nil {
		t.Fatal(err)
	}
	stablePayload := bytes.Repeat([]byte("stable-during-rebuild/"), 300)
	if _, err := repo.Put("stable", bytes.NewReader(stablePayload), contentquilt.PutOptions{}); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var capturedNames []string
	var hookErr error
	var once sync.Once
	repo.References().SetReceiptHook(refs.ReceiptHookFunc(func(dir string, names []string) error {
		mu.Lock()
		capturedNames = append([]string(nil), names...)
		mu.Unlock()
		once.Do(func() {
			duringPayload := bytes.Repeat([]byte("during-rebuild-publish/"), 300)
			_, hookErr = repo.Put("during", bytes.NewReader(duringPayload), contentquilt.PutOptions{})
		})
		return hookErr
	}))

	report, err := repo.RebuildFromReceipts()
	if err != nil {
		t.Fatalf("rebuild with concurrent publish: %v", err)
	}
	if hookErr != nil {
		t.Fatalf("injected publish failed: %v", hookErr)
	}
	mu.Lock()
	names := append([]string(nil), capturedNames...)
	mu.Unlock()
	if !reflect.DeepEqual(report.Directory.FileNames, names) {
		t.Fatalf("report sequence %v does not match enumerated sequence %v", report.Directory.FileNames, names)
	}
	if report.Directory.FilesSeen != len(names) || report.Directory.FilesSeen != 1 {
		t.Fatalf("captured sequence size = %d names=%v", report.Directory.FilesSeen, names)
	}
	for _, name := range report.Directory.FileNames {
		if bytes.Contains([]byte(name), []byte("during")) {
			t.Fatalf("concurrent receipt %s belonged to the captured sequence", name)
		}
	}

	collect, err := repo.Collect()
	if err != nil {
		t.Fatalf("GC after concurrent rebuild: %v", err)
	}
	if len(collect.Deleted) != 0 {
		t.Fatalf("GC deleted blocks re-referenced around rebuild: %v", collect.Deleted)
	}
	for key, want := range map[string][]byte{
		"stable": bytes.Repeat([]byte("stable-during-rebuild/"), 300),
		"during": bytes.Repeat([]byte("during-rebuild-publish/"), 300),
	} {
		handle, openErr := repo.OpenObject(key, "")
		if openErr != nil {
			t.Fatalf("open %s: %v", key, openErr)
		}
		got, _, readErr := handle.ReadAll()
		if readErr != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s bytes mismatch: readErr=%v", key, readErr)
		}
	}
}
