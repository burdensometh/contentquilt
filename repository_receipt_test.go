package contentquilt_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	contentquilt "contentquilt"
	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/verify"
)

func cq10Options() contentquilt.Options {
	options := contentquilt.DefaultOptions()
	options.Chunking = chunker.Config{
		Algorithm: chunker.GearV2,
		Min:       64,
		Average:   128,
		Max:       512,
		Seed:      42,
	}
	return options
}

// cq10HeaderSize is the fixed CQB2 header length (blockstore.headerSize).
const cq10HeaderSize = 60

// cq10CorruptLooseBlock flips a byte inside the CRC-covered stored payload of
// a loose block, turning it into a stored-payload corruption while leaving the
// CQB2 header structurally intact.
func cq10CorruptLooseBlock(t *testing.T, repo *contentquilt.Repository, id blockstore.ID) {
	t.Helper()
	path, err := repo.Blocks().Path(id)
	if err != nil {
		t.Fatalf("resolve loose path: %v", err)
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read loose block %s: %v", id, err)
	}
	if len(encoded) <= cq10HeaderSize {
		t.Fatalf("block %s too small to corrupt", id)
	}
	encoded[len(encoded)-1] ^= 0xff
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatalf("corrupt loose block: %v", err)
	}
}

type cq10FailingSink struct {
	mu     sync.Mutex
	writes int
	err    error
}

func (s *cq10FailingSink) WriteReceipt(readpath.Receipt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	return s.err
}

func (s *cq10FailingSink) WriteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

// End-to-end maintenance loop: a corrupted primary loose block is served from
// the pack fallback; the receipt exposes the aggregated fault; the durable
// journal is consumed by audit which re-verifies the fault live and queues a
// restore; repair replaces the corrupt file and clears quarantine; re-audit of
// the same receipt finds the location healthy and queues nothing.
func TestCQ10ReceiptPipelineCorruptLooseAuditRepairLoop(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cq10Options())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("receipt-pipeline-payload/"), 200)
	if _, err := repo.Put("pipe", bytes.NewReader(payload), contentquilt.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	packIndex, packPath, err := repo.BuildPack("backup")
	if err != nil {
		t.Fatal(err)
	}
	if len(packIndex.Entries) == 0 {
		t.Fatal("pack index empty")
	}
	if err := repo.AddPackFallback(packPath, packPath+".index.json"); err != nil {
		t.Fatal(err)
	}
	object, err := repo.Manifests().Get("pipe", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(object.Chunks) < 2 {
		t.Fatalf("test payload should produce multiple chunks, got %d", len(object.Chunks))
	}
	target := object.Chunks[0].BlockID
	cq10CorruptLooseBlock(t, repo, target)

	handle, err := repo.OpenObject("pipe", "")
	if err != nil {
		t.Fatal(err)
	}
	got, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("pack fallback must serve corrupted primary: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("restored object bytes differ from original")
	}

	cause := receipt.RootCauseFor(target)
	if cause == nil {
		t.Fatalf("receipt missing root cause for degraded block %s: %+v", target, receipt.RootCauses)
	}
	if cause.FailedSource != "loose" {
		t.Errorf("failed source = %q want loose", cause.FailedSource)
	}
	if cause.Class != blockstore.FailureStoredPayload {
		t.Errorf("class = %q want stored-payload-corrupt", cause.Class)
	}
	if cause.FallbackSource != "pack:backup.cqpack" {
		t.Errorf("fallback source = %q want pack:backup.cqpack", cause.FallbackSource)
	}
	block := receipt.Block(target)
	if block == nil || !block.Degraded || block.FinalSource != "pack:backup.cqpack" {
		t.Fatalf("per-block aggregation wrong: %+v", block)
	}
	var looseFailed, packSucceeded bool
	for _, attempt := range receipt.Attempts {
		if attempt.BlockID == target && attempt.Source == "loose" && !attempt.Success && attempt.Class == blockstore.FailureStoredPayload {
			looseFailed = true
		}
		if attempt.BlockID == target && attempt.Source == "pack:backup.cqpack" && attempt.Success {
			packSucceeded = true
		}
	}
	if !looseFailed || !packSucceeded {
		t.Fatalf("flat attempts must preserve both sources: looseFailed=%v packSucceeded=%v", looseFailed, packSucceeded)
	}

	// The read receipt was durably journaled, one file per range read.
	pending, err := repo.ReceiptJournal().Pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("want 1 pending receipt file, got %d", len(pending))
	}
	if len(pending[0].Receipt.RootCauses) != len(receipt.RootCauses) {
		t.Fatal("journaled receipt differs from returned receipt")
	}

	// Audit consumes the journal and re-verifies against live storage.
	consumption, err := repo.ProcessReceipts()
	if err != nil {
		t.Fatalf("ProcessReceipts: %v", err)
	}
	if consumption.ConsumedReceipts != 1 {
		t.Fatalf("consumed = %d want 1", consumption.ConsumedReceipts)
	}
	if len(consumption.Queued) != 1 {
		t.Fatalf("want 1 queued repair item, got %+v (faults=%+v notes=%v)", consumption.Queued, consumption.Faults, consumption.Notes)
	}
	item := consumption.Queued[0]
	if item.BlockID != target || item.Action != verify.RepairRestoreLoose || item.From != "pack:backup.cqpack" {
		t.Fatalf("queued item wrong: %+v", item)
	}
	if len(consumption.Resolved) != 0 {
		t.Fatalf("corrupt fault must still be unresolved: %+v", consumption.Resolved)
	}

	// The degraded primary location is marked quarantined in the catalog.
	quarantined := repo.LocationCatalog().Locations(target, true)
	var marked bool
	for _, loc := range quarantined {
		if loc.Name == "loose" && loc.Quarantined {
			marked = true
		}
	}
	if !marked {
		t.Fatalf("loose location not quarantined: %+v", quarantined)
	}
	for _, loc := range repo.LocationCatalog().Locations(target, false) {
		if loc.Name == "loose" && loc.Quarantined {
			t.Fatalf("quarantined loose location must be hidden by default: %+v", loc)
		}
	}

	// Consumed receipt files are archived, not left pending.
	pending, _ = repo.ReceiptJournal().Pending()
	if len(pending) != 0 {
		t.Fatalf("consumed receipts should be archived, %d pending remain", len(pending))
	}
	consumedFiles, err := repo.ReceiptJournal().Consumed()
	if err != nil || len(consumedFiles) != 1 {
		t.Fatalf("consumed archive = %v err=%v", consumedFiles, err)
	}

	// Apply the queue: corrupt loose file is replaced from the verified pack.
	repairReceipt, err := repo.ApplyReceiptQueue(consumption)
	if err != nil {
		t.Fatalf("ApplyReceiptQueue: %v", err)
	}
	if len(repairReceipt.Applied) != 1 || len(repairReceipt.Failed) != 0 {
		t.Fatalf("repair receipt wrong: %+v", repairReceipt)
	}
	if restored, err := repo.Blocks().Get(target); err != nil || blockstore.Sum(restored) != target {
		t.Fatalf("loose block not restored/verified: dataLen=%d err=%v", len(restored), err)
	}
	for _, loc := range repo.LocationCatalog().Locations(target, false) {
		if loc.Quarantined {
			t.Fatalf("quarantine not cleared after restore: %+v", loc)
		}
	}

	// Re-running the audit over the SAME consumed receipt re-verifies live and
	// must not queue the repaired location.
	reverified := verify.ConsumeReceipts([]readpath.Receipt{receipt}, repo.Blocks(), repo.AlternateReaders())
	if len(reverified.Queued) != 0 {
		t.Fatalf("repaired location must not be queued again: %+v", reverified.Queued)
	}
	if len(reverified.Resolved) != 1 || reverified.Resolved[0].BlockID != target {
		t.Fatalf("want target resolved after repair: %+v", reverified.Resolved)
	}

	// A fresh read now hits the healthy primary with no root causes and writes
	// a clean receipt; consuming the journal again yields an empty queue.
	got2, receipt2, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("post-repair read failed: %v", err)
	}
	if !bytes.Equal(got2, payload) {
		t.Fatal("post-repair bytes differ")
	}
	if len(receipt2.RootCauses) != 0 {
		t.Fatalf("healthy read must have no root causes: %+v", receipt2.RootCauses)
	}
	if rc := receipt2.Block(target); rc == nil || rc.FinalSource != "loose" || rc.Degraded {
		t.Fatalf("post-repair block should be served by loose: %+v", rc)
	}
	second, err := repo.ProcessReceipts()
	if err != nil {
		t.Fatalf("second ProcessReceipts: %v", err)
	}
	if second.ConsumedReceipts != 1 || len(second.Queued) != 0 {
		t.Fatalf("clean receipt consumption must queue nothing: consumed=%d queued=%+v", second.ConsumedReceipts, second.Queued)
	}
}

// One physical fault shared by three chunk references produces exactly one root
// cause with three retained intervals. A failing receipt sink must not change
// the successful read outcome.
func TestCQ10DuplicateBlockFaultSingleRootCauseAndSinkFailure(t *testing.T) {
	sink := &cq10FailingSink{err: errors.New("receipt sink unavailable")}
	options := cq10Options()
	options.ReceiptSink = sink
	repo, err := contentquilt.Open(t.TempDir(), options)
	if err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte("dup-block-fault-payload!"), 10)
	id := blockstore.Sum(payload)
	if _, err := repo.Blocks().Put(payload, blockstore.CodecRaw); err != nil {
		t.Fatal(err)
	}
	chunkLen := int64(len(payload))
	chunks := []manifest.ChunkRef{
		{Ordinal: 0, Offset: 0, Length: chunkLen, BlockID: id, StoredLength: chunkLen, Codec: blockstore.CodecRaw},
		{Ordinal: 1, Offset: chunkLen, Length: chunkLen, BlockID: id, StoredLength: chunkLen, Codec: blockstore.CodecRaw},
		{Ordinal: 2, Offset: 2 * chunkLen, Length: chunkLen, BlockID: id, StoredLength: chunkLen, Codec: blockstore.CodecRaw},
	}
	object, err := manifest.NewObject("dup", "", options.Chunking, chunks, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Manifests().Publish(object, manifest.PublishCondition{}); err != nil {
		t.Fatal(err)
	}

	packPath := filepath.Join(t.TempDir(), "dup.cqpack")
	if _, err := blockstore.BuildPack(packPath, repo.Blocks(), []blockstore.ID{id}); err != nil {
		t.Fatal(err)
	}
	if err := repo.AddPackFallback(packPath, packPath+".index.json"); err != nil {
		t.Fatal(err)
	}
	cq10CorruptLooseBlock(t, repo, id)

	handle, err := repo.OpenObject("dup", "")
	if err != nil {
		t.Fatal(err)
	}
	got, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("read must succeed via pack despite sink failure and corruption: %v", err)
	}
	if want := bytes.Repeat(payload, 3); !bytes.Equal(got, want) {
		t.Fatal("duplicate-block assembled bytes differ")
	}
	if sink.WriteCount() != 1 {
		t.Fatalf("sink should be invoked once per range read, got %d", sink.WriteCount())
	}
	if receipt.SinkError == "" || !strings.Contains(receipt.SinkError, "receipt sink unavailable") {
		t.Fatalf("sink failure must be recorded on receipt: %q", receipt.SinkError)
	}
	if len(receipt.RootCauses) != 1 {
		t.Fatalf("same physical fault must yield one root cause, got %d: %+v", len(receipt.RootCauses), receipt.RootCauses)
	}
	cause := receipt.RootCauses[0]
	if cause.BlockID != id || cause.Occurrences != 3 {
		t.Fatalf("root cause occurrence count wrong: %+v", cause)
	}
	if len(cause.Intervals) != 3 {
		t.Fatalf("all affected output intervals must be retained: %+v", cause.Intervals)
	}
	wantStarts := []int64{0, chunkLen, 2 * chunkLen}
	for i, interval := range cause.Intervals {
		if interval.Start != wantStarts[i] || interval.End != wantStarts[i]+chunkLen {
			t.Errorf("interval %d = %+v", i, interval)
		}
	}
	if len(receipt.Blocks) != 1 || len(receipt.Blocks[0].Intervals) != 3 {
		t.Fatalf("block aggregation should carry all intervals: %+v", receipt.Blocks)
	}

	// Audit over this receipt queues the single fault with its intervals.
	consumption := verify.ConsumeReceipts([]readpath.Receipt{receipt}, repo.Blocks(), repo.AlternateReaders())
	if len(consumption.Queued) != 1 || consumption.Queued[0].BlockID != id {
		t.Fatalf("audit queue wrong: %+v", consumption.Queued)
	}
	if len(consumption.Faults[0].Intervals) != 3 {
		t.Fatalf("audit must preserve all intervals: %+v", consumption.Faults[0].Intervals)
	}
}

// A repository reopened after packing auto-discovers <root>/packs and can fall
// back to the pack even though no explicit AddPackFallback call happens. This
// is the CLI/maintainer restart path.
func TestCQ10ReceiptJournalAndPackAutoDiscoveryOnReopen(t *testing.T) {
	root := t.TempDir()
	first, err := contentquilt.Open(root, cq10Options())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("auto-discovery-pack/"), 100)
	if _, err := first.Put("auto", bytes.NewReader(payload), contentquilt.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := first.BuildPack("snapshot"); err != nil {
		t.Fatal(err)
	}
	object, err := first.Manifests().Get("auto", "")
	if err != nil {
		t.Fatal(err)
	}
	target := object.Chunks[0].BlockID
	cq10CorruptLooseBlock(t, first, target)

	// Reopen in a fresh Repository instance: packs are discovered from disk.
	second, err := contentquilt.Open(root, cq10Options())
	if err != nil {
		t.Fatal(err)
	}
	if second.ReceiptJournal() == nil {
		t.Fatal("default file receipt journal should be configured")
	}
	handle, err := second.OpenObject("auto", "")
	if err != nil {
		t.Fatal(err)
	}
	got, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("auto-discovered pack fallback failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("bytes differ after reopen fallback")
	}
	cause := receipt.RootCauseFor(target)
	if cause == nil || cause.FallbackSource != "pack:snapshot.cqpack" {
		t.Fatalf("expected auto-discovered pack root cause: %+v", receipt.RootCauses)
	}
	pending, err := second.ReceiptJournal().Pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("reopened repo should journal the read, pending=%d", len(pending))
	}
}
