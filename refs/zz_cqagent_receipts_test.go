package refs_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
	"contentquilt/refs"
)

func cqRcptConfig() chunker.Config {
	return chunker.Config{Algorithm: chunker.GearV2, Min: 64, Average: 128, Max: 512, Seed: 42}
}

func cqRcptObject(t *testing.T, key string, previous manifest.Generation, chunks [][]byte, at time.Time) manifest.Object {
	t.Helper()
	var refsList []manifest.ChunkRef
	var offset int64
	for i, data := range chunks {
		id := blockstore.Sum(data)
		refsList = append(refsList, manifest.ChunkRef{
			Ordinal:      i,
			Offset:       offset,
			Length:       int64(len(data)),
			BlockID:      id,
			StoredLength: int64(len(data)),
			Codec:        blockstore.CodecRaw,
		})
		offset += int64(len(data))
	}
	object, err := manifest.NewObject(key, previous, cqRcptConfig(), refsList, at)
	if err != nil {
		t.Fatalf("NewObject: %v", err)
	}
	return object
}

func cqRcptWriteFile(t *testing.T, dir, name string, rec refs.Receipt) {
	t.Helper()
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func cqRcptCounts(object manifest.Object) map[blockstore.ID]int64 {
	counts := make(map[blockstore.ID]int64)
	for _, ref := range object.Chunks {
		counts[ref.BlockID]++
	}
	return counts
}

func TestCQRcptJournalAppendAndScanSequence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "receipts")
	journal, err := refs.OpenReceiptJournal(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	first := cqRcptObject(t, "doc", "", [][]byte{[]byte("first-generation-block")}, base)
	r1, err := journal.Append(first, manifest.PublishReceipt{Key: "doc", Generation: first.Generation, Sequence: 1})
	if err != nil {
		t.Fatal(err)
	}
	if r1.JournalSequence != 1 {
		t.Fatalf("first journal sequence = %d, want 1", r1.JournalSequence)
	}
	second := cqRcptObject(t, "doc", first.Generation, [][]byte{[]byte("second-generation-block")}, base.Add(time.Second))
	r2, err := journal.Append(second, manifest.PublishReceipt{Key: "doc", Generation: second.Generation, Previous: first.Generation, Sequence: 2})
	if err != nil {
		t.Fatal(err)
	}
	if r2.JournalSequence != 2 {
		t.Fatalf("second journal sequence = %d, want 2", r2.JournalSequence)
	}

	scan, err := refs.ScanReceiptDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	if scan.Report.FilesSeen != 2 || scan.Report.Records != 2 {
		t.Fatalf("scan report = %+v", scan.Report)
	}
	if scan.Report.BoundarySequence != 2 {
		t.Fatalf("boundary = %d, want 2", scan.Report.BoundarySequence)
	}
	if scan.Report.SequenceToken == "" || scan.Report.DirectoryDigest == "" {
		t.Fatalf("missing sequence identity: %+v", scan.Report)
	}
	if scan.Records[0].Generation != first.Generation || scan.Records[1].Generation != second.Generation {
		t.Fatalf("canonical order wrong: %s then %s", scan.Records[0].Generation, scan.Records[1].Generation)
	}
	current := refs.CurrentReceipts(scan.Records)
	if current["doc"].Generation != second.Generation {
		t.Fatalf("current tip = %s, want %s", current["doc"].Generation, second.Generation)
	}
	counts, derivation, err := refs.BuildCountsFromReceipts(scan.Records, refs.ReceiptBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := cqRcptCounts(second)
	if !reflect.DeepEqual(counts, want) {
		t.Fatalf("counts = %v, want %v (derivation=%+v)", counts, want, derivation)
	}
}

func TestCQRcptFaultsDuplicatesReorderAndTruncation(t *testing.T) {
	base := time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)
	g1 := cqRcptObject(t, "doc", "", [][]byte{[]byte("shared-block"), []byte("g1-only")}, base)
	g2 := cqRcptObject(t, "doc", g1.Generation, [][]byte{[]byte("shared-block"), []byte("g2-only")}, base.Add(time.Second))
	gOther := cqRcptObject(t, "other", "", [][]byte{[]byte("other-block")}, base.Add(2*time.Second))

	recG1 := refs.Receipt{FormatVersion: refs.ReceiptFormatVersion, JournalSequence: 1, Key: "doc", Generation: g1.Generation, Sequence: 1, PublishedAt: base, Chunks: g1.Chunks}
	recG2 := refs.Receipt{FormatVersion: refs.ReceiptFormatVersion, JournalSequence: 2, Key: "doc", Generation: g2.Generation, Previous: g1.Generation, Sequence: 2, PublishedAt: base.Add(time.Second), Chunks: g2.Chunks}
	recOther := refs.Receipt{FormatVersion: refs.ReceiptFormatVersion, JournalSequence: 3, Key: "other", Generation: gOther.Generation, Sequence: 1, PublishedAt: base.Add(2 * time.Second), Chunks: gOther.Chunks}

	wantCounts := cqRcptCounts(g2)
	for id, c := range cqRcptCounts(gOther) {
		wantCounts[id] += c
	}

	// Variant 1: clean sequence-named directory.
	clean := filepath.Join(t.TempDir(), "clean")
	if err := os.MkdirAll(clean, 0o755); err != nil {
		t.Fatal(err)
	}
	cqRcptWriteFile(t, clean, "00000000000000000001-doc.json", recG1)
	cqRcptWriteFile(t, clean, "00000000000000000002-doc.json", recG2)
	cqRcptWriteFile(t, clean, "00000000000000000003-other.json", recOther)
	scanClean, err := refs.ScanReceiptDirectory(clean)
	if err != nil {
		t.Fatal(err)
	}
	countsClean, _, err := refs.BuildCountsFromReceipts(scanClean.Records, refs.ReceiptBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(countsClean, wantCounts) {
		t.Fatalf("clean counts = %v want %v", countsClean, wantCounts)
	}

	// Variant 2: scrambled file names/order plus duplicate deliveries.
	scramble := filepath.Join(t.TempDir(), "scramble")
	if err := os.MkdirAll(scramble, 0o755); err != nil {
		t.Fatal(err)
	}
	cqRcptWriteFile(t, scramble, "zz-current.json", recG2)
	cqRcptWriteFile(t, scramble, "aaa-root.json", recG1)
	cqRcptWriteFile(t, scramble, "mmm-other.json", recOther)
	cqRcptWriteFile(t, scramble, "dup-current-copy.json", recG2)
	cqRcptWriteFile(t, scramble, "dup-root-copy.json", recG1)
	scanScramble, err := refs.ScanReceiptDirectory(scramble)
	if err != nil {
		t.Fatal(err)
	}
	if scanScramble.Report.DuplicatesIgnored != 2 {
		t.Fatalf("duplicates ignored = %d, want 2 (report=%+v)", scanScramble.Report.DuplicatesIgnored, scanScramble.Report)
	}
	if scanScramble.Report.Records != 3 {
		t.Fatalf("canonical records = %d, want 3", scanScramble.Report.Records)
	}
	countsScramble, _, err := refs.BuildCountsFromReceipts(scanScramble.Records, refs.ReceiptBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(countsScramble, wantCounts) {
		t.Fatalf("scrambled/duplicate counts = %v want %v", countsScramble, wantCounts)
	}

	// Variant 3: an extra tail receipt is truncated mid-JSON. The scan must
	// tolerate it and the complete sequence keeps the same final counts.
	trunc := filepath.Join(t.TempDir(), "trunc")
	if err := os.MkdirAll(trunc, 0o755); err != nil {
		t.Fatal(err)
	}
	cqRcptWriteFile(t, trunc, "00000000000000000001-doc.json", recG1)
	cqRcptWriteFile(t, trunc, "00000000000000000002-doc.json", recG2)
	cqRcptWriteFile(t, trunc, "00000000000000000003-other.json", recOther)
	torn := refs.Receipt{FormatVersion: refs.ReceiptFormatVersion, JournalSequence: 4, Key: "doc", Generation: manifest.Generation("deadbeefdeadbeefdeadbeefdeadbeef"), Sequence: 3, Chunks: []manifest.ChunkRef{{BlockID: blockstore.Sum([]byte("torn"))}}}
	tornBytes, _ := json.MarshalIndent(torn, "", "  ")
	if err := os.WriteFile(filepath.Join(trunc, "00000000000000000004-torn.json"), tornBytes[:len(tornBytes)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	scanTrunc, err := refs.ScanReceiptDirectory(trunc)
	if err != nil {
		t.Fatalf("truncated receipt must be tolerated: %v", err)
	}
	if len(scanTrunc.Report.TruncatedFiles) != 1 || scanTrunc.Report.TruncatedFiles[0] != "00000000000000000004-torn.json" {
		t.Fatalf("truncated report = %+v", scanTrunc.Report.TruncatedFiles)
	}
	countsTrunc, _, err := refs.BuildCountsFromReceipts(scanTrunc.Records, refs.ReceiptBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(countsTrunc, wantCounts) {
		t.Fatalf("truncated-stream counts = %v want %v", countsTrunc, wantCounts)
	}

	// Variant 4: the CURRENT-switch receipt itself is torn. Authoritative
	// pointer anchors plus a targeted manifest lookup recover the exact count.
	currentTorn := filepath.Join(t.TempDir(), "current-torn")
	if err := os.MkdirAll(currentTorn, 0o755); err != nil {
		t.Fatal(err)
	}
	cqRcptWriteFile(t, currentTorn, "00000000000000000001-doc.json", recG1)
	cqRcptWriteFile(t, currentTorn, "00000000000000000003-other.json", recOther)
	currentBytes, _ := json.MarshalIndent(recG2, "", "  ")
	if err := os.WriteFile(filepath.Join(currentTorn, "00000000000000000002-doc-current.json"), currentBytes[:len(currentBytes)*3/4], 0o644); err != nil {
		t.Fatal(err)
	}
	scanCT, err := refs.ScanReceiptDirectory(currentTorn)
	if err != nil {
		t.Fatal(err)
	}
	if len(scanCT.Report.TruncatedFiles) != 1 {
		t.Fatalf("expected one torn current receipt, got %+v", scanCT.Report.TruncatedFiles)
	}
	objects := map[string]manifest.Object{
		"doc\x00" + string(g2.Generation): g2,
	}
	lookup := func(key string, generation manifest.Generation) (manifest.Object, error) {
		obj, ok := objects[key+"\x00"+string(generation)]
		if !ok {
			return manifest.Object{}, manifest.ErrNotFound
		}
		return obj, nil
	}
	countsRecovered, derivation, err := refs.BuildCountsFromReceipts(scanCT.Records, refs.ReceiptBuildOptions{
		Currents: []refs.CurrentAnchor{{Key: "doc", Generation: g2.Generation}},
		Lookup:   lookup,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(countsRecovered, cqRcptCounts(g2)) {
		t.Fatalf("anchor-recovered counts = %v want g2 counts %v (derivation=%+v)", countsRecovered, cqRcptCounts(g2), derivation)
	}
	if derivation.ManifestGenerations < 1 {
		t.Fatalf("expected manifest recovery to be counted, derivation=%+v", derivation)
	}
}

func TestCQRcptLedgerRebuildCountsCurrentAndLeased(t *testing.T) {
	root := t.TempDir()
	ledger, err := refs.Open(filepath.Join(root, "refs", "ledger.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	oldObject := cqRcptObject(t, "obj", "", [][]byte{[]byte("old-block-a"), []byte("old-block-b")}, base)
	newObject := cqRcptObject(t, "obj", oldObject.Generation, [][]byte{[]byte("new-block-a")}, base.Add(time.Second))

	lease, err := ledger.Acquire("reader-old", "obj", oldObject, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(lease.BlockIDs) != len(oldObject.Chunks) {
		t.Fatalf("lease block ids = %d, want %d", len(lease.BlockIDs), len(oldObject.Chunks))
	}

	journal, err := refs.OpenReceiptJournal(filepath.Join(root, "refs", "receipts"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Append(oldObject, manifest.PublishReceipt{Key: "obj", Generation: oldObject.Generation, Sequence: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Append(newObject, manifest.PublishReceipt{Key: "obj", Generation: newObject.Generation, Previous: oldObject.Generation, Sequence: 2}); err != nil {
		t.Fatal(err)
	}

	before := ledger.Snapshot().Epoch
	report, err := ledger.RebuildFromReceipts(journal.Dir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if report.AfterEpoch != before+1 {
		t.Fatalf("epoch %d -> %d, want +1 (before snapshot=%d)", report.BeforeEpoch, report.AfterEpoch, before)
	}
	if report.CurrentKeys != 1 || report.LeasedGenerations != 1 {
		t.Fatalf("report = %+v", report)
	}

	want := cqRcptCounts(newObject)
	for id, count := range cqRcptCounts(oldObject) {
		want[id] += count
	}
	snapshot := ledger.Snapshot()
	if !reflect.DeepEqual(snapshot.Counts, want) {
		t.Fatalf("ledger counts = %v want %v", snapshot.Counts, want)
	}
	if _, ok := snapshot.Leases["reader-old"]; !ok {
		t.Fatal("live lease was dropped by rebuild")
	}

	orphanID := blockstore.Sum([]byte("totally-orphan"))
	storeIDs := make([]blockstore.ID, 0, len(want)+1)
	for id := range want {
		storeIDs = append(storeIDs, id)
	}
	storeIDs = append(storeIDs, orphanID)
	plan := ledger.Plan(storeIDs)
	if len(plan.Candidates) != 1 || plan.Candidates[0] != orphanID {
		t.Fatalf("candidates = %v, want only orphan %s", plan.Candidates, orphanID)
	}

	report2, err := ledger.RebuildFromReceipts(journal.Dir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ledger.Snapshot().Counts, want) {
		t.Fatalf("second rebuild changed counts: %v", ledger.Snapshot().Counts)
	}
	if report2.AfterEpoch != report.AfterEpoch+1 {
		t.Fatalf("second rebuild epoch = %d after %d", report2.AfterEpoch, report.AfterEpoch)
	}
}

func TestCQRcptTombstoneCurrentAndLeasedOldGeneration(t *testing.T) {
	root := t.TempDir()
	ledger, err := refs.Open(filepath.Join(root, "refs", "ledger.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	oldObject := cqRcptObject(t, "gone", "", [][]byte{[]byte("still-leased-block")}, base)
	tombstone, err := manifest.NewTombstone("gone", oldObject.Generation, base.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Acquire("pin-gone", "gone", oldObject, time.Hour); err != nil {
		t.Fatal(err)
	}
	journal, err := refs.OpenReceiptJournal(filepath.Join(root, "refs", "receipts"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Append(oldObject, manifest.PublishReceipt{Key: "gone", Generation: oldObject.Generation, Sequence: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Append(tombstone, manifest.PublishReceipt{Key: "gone", Generation: tombstone.Generation, Previous: oldObject.Generation, Sequence: 2, Deleted: true}); err != nil {
		t.Fatal(err)
	}

	report, err := ledger.RebuildFromReceipts(journal.Dir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if report.TombstoneKeys != 1 || report.CurrentKeys != 0 || report.LeasedGenerations != 1 {
		t.Fatalf("report = %+v", report)
	}
	want := cqRcptCounts(oldObject)
	if !reflect.DeepEqual(ledger.Snapshot().Counts, want) {
		t.Fatalf("tombstone+lease counts = %v want %v", ledger.Snapshot().Counts, want)
	}

	fresh, err := refs.Open(filepath.Join(t.TempDir(), "ledger.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	reportNoLease, err := fresh.RebuildFromReceipts(journal.Dir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if reportNoLease.DistinctBlocks != 0 || len(fresh.Snapshot().Counts) != 0 {
		t.Fatalf("tombstone-only rebuild counts = %v report=%+v", fresh.Snapshot().Counts, reportNoLease)
	}
}

func TestCQRcptScanHookPinsEnumeratedSequence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "receipts")
	journal, err := refs.OpenReceiptJournal(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	object := cqRcptObject(t, "stable", "", [][]byte{[]byte("stable-block")}, time.Now().UTC())
	if _, err := journal.Append(object, manifest.PublishReceipt{Key: "stable", Generation: object.Generation, Sequence: 1}); err != nil {
		t.Fatal(err)
	}

	var captured []string
	hook := refs.ReceiptHookFunc(func(scanDir string, names []string) error {
		captured = append([]string(nil), names...)
		late := refs.Receipt{
			FormatVersion:   refs.ReceiptFormatVersion,
			JournalSequence: 99,
			Key:             "late",
			Generation:      manifest.Generation("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
			Sequence:        1,
			PublishedAt:     time.Now().UTC(),
			BlockIDs:        []blockstore.ID{blockstore.Sum([]byte("late-block"))},
		}
		cqRcptWriteFile(t, scanDir, "00000000000000000099-late.json", late)
		return nil
	})
	scan, err := refs.ScanReceiptDirectoryWithHook(dir, hook)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(scan.Report.FileNames, captured) {
		t.Fatalf("report names %v != hook names %v", scan.Report.FileNames, captured)
	}
	if scan.Report.FilesSeen != 1 {
		t.Fatalf("FilesSeen = %d, want 1 (snapshot must exclude the late file)", scan.Report.FilesSeen)
	}
	for _, rec := range scan.Records {
		if rec.Key == "late" {
			t.Fatal("record appended during enumeration leaked into the captured sequence")
		}
	}
	scan2, err := refs.ScanReceiptDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	if scan2.Report.FilesSeen != 2 || scan2.Report.BoundarySequence != 99 {
		t.Fatalf("second scan = %+v", scan2.Report)
	}
}

func TestCQRcptFacadeShapes(t *testing.T) {
	root := t.TempDir()
	ledger, err := refs.Open(filepath.Join(root, "ledger.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	object := cqRcptObject(t, "facade", "", [][]byte{[]byte("facade-block")}, time.Now().UTC())
	rec := refs.Receipt{
		FormatVersion:   refs.ReceiptFormatVersion,
		JournalSequence: 1,
		Key:             object.Key,
		Generation:      object.Generation,
		Sequence:        1,
		PublishedAt:     time.Now().UTC(),
		Chunks:          object.Chunks,
	}
	report, err := ledger.RebuildFromReceipts([]refs.Receipt{rec})
	if err != nil {
		t.Fatal(err)
	}
	if report.CurrentKeys != 1 || !reflect.DeepEqual(ledger.Snapshot().Counts, cqRcptCounts(object)) {
		t.Fatalf("in-memory facade rebuild bad: report=%+v counts=%v", report, ledger.Snapshot().Counts)
	}
	scan := refs.ReceiptScan{Records: []refs.Receipt{rec}}
	scan.Report.Records = 1
	if _, err := ledger.RebuildFromReceipts(&scan); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.RebuildFromReceipts(42); err == nil {
		t.Fatal("expected unsupported argument error")
	}
}

func TestCQRcptSortedCountsHelper(t *testing.T) {
	snapshot := refs.Snapshot{Counts: map[blockstore.ID]int64{
		blockstore.ID("b"): 1,
		blockstore.ID("a"): 2,
	}}
	ids := refs.SortedCounts(snapshot)
	want := []blockstore.ID{"a", "b"}
	if !reflect.DeepEqual(ids, want) || !sort.StringsAreSorted([]string{string(ids[0]), string(ids[1])}) {
		t.Fatalf("SortedCounts = %v want %v", ids, want)
	}
}
