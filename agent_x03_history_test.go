package contentquilt

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/history"
	"contentquilt/manifest"
)

// agentX03Options is the self-contained small-boundary profile used by the
// agent's own probes. It deliberately does not reuse repository_test.go's
// testOptions so this file stays compilable alongside any injected probe set.
func agentX03Options() Options {
	options := DefaultOptions()
	options.Chunking = chunker.Config{Algorithm: chunker.GearV2, Min: 64, Average: 128, Max: 512, Seed: 42}
	return options
}

// agentX03FixedProfile is a deterministic boundary contract distinct from the
// repository's gear-v2 test profile.
func agentX03FixedProfile() chunker.Config {
	return chunker.Config{Algorithm: chunker.FixedV1, Min: 64, Average: 128, Max: 512}
}

// agentX03CQB1Entry builds an external-history block entry that carries the real
// historical CQB1 encoding of plain.
func agentX03CQB1Entry(ordinal int, offset int64, plain []byte, encoding string) history.Block {
	encoded, id := blockstore.EncodeV1(plain)
	entry := history.Block{
		Ordinal:       ordinal,
		Offset:        offset,
		Length:        int64(len(plain)),
		BlockID:       id,
		Encoding:      history.EncodingCQB1,
		EncodedBase64: base64.StdEncoding.EncodeToString(encoded),
	}
	if encoding != "" {
		entry.Encoding = encoding
	}
	return entry
}

// agentX03SplitDocument chunks payload with profile and wraps every span in a
// CQB1 historical block entry.
func agentX03SplitDocument(t *testing.T, payload []byte, profile chunker.Config, importID, sourceKey string) *history.Document {
	t.Helper()
	chunks, err := chunker.SplitBytes(payload, profile)
	if err != nil {
		t.Fatal(err)
	}
	doc := &history.Document{
		Format:       history.FormatV1,
		ImportID:     importID,
		SourceKey:    sourceKey,
		ChunkProfile: profile,
	}
	for _, chunk := range chunks {
		doc.Chunks = append(doc.Chunks, agentX03CQB1Entry(chunk.Ordinal, chunk.Offset, chunk.Data, ""))
	}
	return doc
}

func agentX03ReadReplica(t *testing.T, repo *Repository, key string) []byte {
	t.Helper()
	handle, err := repo.OpenObject(key, "")
	if err != nil {
		t.Fatalf("open replica %s: %v", key, err)
	}
	got, _, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("read replica %s: %v", key, err)
	}
	return got
}

func TestAgentX03_ImportHistoryRegistersReadOnlyReplicaWithExactBytes(t *testing.T) {
	repo, err := Open(t.TempDir(), agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("historical-list-adoption/"), 1200)
	profile := agentX03FixedProfile()
	doc := agentX03SplitDocument(t, payload, profile, "external-list-001", "origin-key")

	receipt, err := repo.ImportHistory("archive/legacy", doc)
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	if receipt.Generation == "" || receipt.Key != "archive/legacy" {
		t.Fatalf("bad receipt %+v", receipt)
	}
	if receipt.Chunks != len(doc.Chunks) || receipt.Bytes != int64(len(payload)) {
		t.Fatalf("receipt counts wrong: %+v", receipt)
	}
	// The periodic payload yields repeated identical spans; content addressing
	// creates each unique block once and reuses every duplicate within the list.
	uniqueIDs := map[blockstore.ID]struct{}{}
	for _, block := range doc.Chunks {
		uniqueIDs[block.BlockID] = struct{}{}
	}
	if receipt.NewBlocks != len(uniqueIDs) {
		t.Fatalf("expected %d new unique blocks, receipt=%+v", len(uniqueIDs), receipt)
	}
	if receipt.NewBlocks+receipt.ReusedBlocks != receipt.Chunks {
		t.Fatalf("new+reused must equal chunks: %+v", receipt)
	}
	if receipt.Idempotent || !receipt.ReadOnly {
		t.Fatalf("first import must be new and read-only: %+v", receipt)
	}

	if got := agentX03ReadReplica(t, repo, "archive/legacy"); !bytes.Equal(got, payload) {
		t.Fatal("replica bytes differ from historical payload")
	}
	object, err := repo.Manifests().Get("archive/legacy", "")
	if err != nil {
		t.Fatal(err)
	}
	if !object.ReadOnly {
		t.Fatal("registered manifest is not marked read-only")
	}
	if object.Origin == nil || object.Origin.Kind != "historical-list" || object.Origin.SourceKey != "origin-key" {
		t.Fatalf("origin provenance missing: %+v", object.Origin)
	}
	if object.ChunkProfileID == "" || object.ChunkProfile.Algorithm != chunker.FixedV1 {
		t.Fatalf("historical profile not preserved: %+v", object.ChunkProfile)
	}

	// The read-only copy rejects normal mutation through the repository.
	if _, err := repo.Put("archive/legacy", bytes.NewReader([]byte("mutate")), PutOptions{}); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("Put on replica wanted ErrReadOnlyReplica, got %v", err)
	}
	if _, err := repo.Delete("archive/legacy", ""); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("Delete on replica wanted ErrReadOnlyReplica, got %v", err)
	}
	// Reads and explicit generation opens still work.
	if handle, err := repo.OpenObject("archive/legacy", receipt.Generation); err != nil {
		t.Fatalf("open pinned generation: %v", err)
	} else if _, _, err := handle.ReadAll(); err != nil {
		t.Fatalf("read pinned generation: %v", err)
	}
}

func TestAgentX03_ImportHistoryDefectMakesWholeCopyInvisible(t *testing.T) {
	payload := bytes.Repeat([]byte("defect-barrier-content/"), 400)
	profile := agentX03FixedProfile()
	good := agentX03SplitDocument(t, payload, profile, "defect-list", "source")
	if len(good.Chunks) < 2 {
		t.Fatalf("test needs multiple chunks, got %d", len(good.Chunks))
	}

	// mutate returns a fresh defective document for each case.
	cases := map[string]func(*history.Document){
		"claimed identity mismatch": func(d *history.Document) {
			d.Chunks[0].BlockID = blockstore.ID(strings.Repeat("ab", 32))
		},
		"claimed logical length mismatch": func(d *history.Document) {
			d.Chunks[1].Length++
		},
		"corrupt encoded payload": func(d *history.Document) {
			raw, _ := base64.StdEncoding.DecodeString(d.Chunks[0].EncodedBase64)
			raw[20] ^= 0xff
			d.Chunks[0].EncodedBase64 = base64.StdEncoding.EncodeToString(raw)
		},
		"malformed base64": func(d *history.Document) {
			d.Chunks[0].EncodedBase64 = "!!!not-base64!!!"
		},
		"invalid chunk profile": func(d *history.Document) {
			d.ChunkProfile.Max = 1
			d.ChunkProfile.Average = 1024
		},
		"non-contiguous offsets": func(d *history.Document) {
			d.Chunks[1].Offset += 7
		},
		"bad ordinal": func(d *history.Document) {
			d.Chunks[1].Ordinal = 9
		},
		"unknown encoding": func(d *history.Document) {
			d.Chunks[0].Encoding = "CQB9"
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			repo, err := Open(t.TempDir(), agentX03Options())
			if err != nil {
				t.Fatal(err)
			}
			doc := agentX03SplitDocument(t, payload, profile, "defect-"+name, "source")
			mutate(doc)
			_, err = repo.ImportHistory("invisible-copy", doc)
			if err == nil {
				t.Fatal("expected import to fail for defective list")
			}
			if _, err := repo.Manifests().Current("invisible-copy"); !errors.Is(err, manifest.ErrNotFound) {
				t.Fatalf("copy must have no current pointer, got err=%v", err)
			}
			if _, err := repo.OpenObject("invisible-copy", ""); !errors.Is(err, manifest.ErrNotFound) {
				t.Fatalf("copy must be unopenable, got err=%v", err)
			}
			if records := repo.HistoryRegistry().List(); len(records) != 0 {
				t.Fatalf("failed import must not register, got %+v", records)
			}
		})
	}

	t.Run("reference-only block missing locally", func(t *testing.T) {
		repo, err := Open(t.TempDir(), agentX03Options())
		if err != nil {
			t.Fatal(err)
		}
		doc := agentX03SplitDocument(t, payload, profile, "missing-ref", "source")
		for i := range doc.Chunks {
			doc.Chunks[i].Encoding = history.EncodingReference
			doc.Chunks[i].EncodedBase64 = ""
			doc.Chunks[i].PlaintextBase64 = ""
		}
		if _, err := repo.ImportHistory("invisible-copy", doc); err == nil {
			t.Fatal("reference-only import of absent blocks must fail")
		}
		if _, err := repo.Manifests().Current("invisible-copy"); !errors.Is(err, manifest.ErrNotFound) {
			t.Fatalf("copy visible after defect: %v", err)
		}
	})

	t.Run("malformed JSON document", func(t *testing.T) {
		repo, err := Open(t.TempDir(), agentX03Options())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.ImportHistoryReader("invisible-copy", strings.NewReader("{not json")); err == nil {
			t.Fatal("expected JSON parse failure")
		}
		if _, err := repo.Manifests().Current("invisible-copy"); !errors.Is(err, manifest.ErrNotFound) {
			t.Fatalf("copy visible after parse defect: %v", err)
		}
	})
}

func TestAgentX03_ImportReusesSameBlockAcrossChunkingStrategies(t *testing.T) {
	root := t.TempDir()
	gearRepo, err := Open(root, agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	// Native object cut with the repository's gear-v2 profile.
	payload := append(append(bytes.Repeat([]byte("stable-prefix-cross/"), 200),
		bytes.Repeat([]byte("GEAR-MIDDLE-UNIQUE-"), 40)...),
		bytes.Repeat([]byte("stable-suffix-cross/"), 200)...)
	source, err := gearRepo.Put("origin-gear", bytes.NewReader(payload), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sourceObject, err := gearRepo.Manifests().Get("origin-gear", source.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if len(sourceObject.Chunks) == 0 {
		t.Fatal("source produced no chunks")
	}

	// The external retainer's list names the exact same plaintext blocks but
	// records a different (fixed-v1) chunking contract and carries CQB1 bytes.
	doc := &history.Document{
		Format:       history.FormatV1,
		ImportID:     "cross-strategy-list",
		SourceKey:    "origin-gear",
		ChunkProfile: agentX03FixedProfile(),
	}
	for _, ref := range sourceObject.Chunks {
		plain, err := gearRepo.Blocks().Get(ref.BlockID)
		if err != nil {
			t.Fatal(err)
		}
		doc.Chunks = append(doc.Chunks, agentX03CQB1Entry(ref.Ordinal, ref.Offset, plain, ""))
	}
	receipt, err := gearRepo.ImportHistory("replica-fixed-profile", doc)
	if err != nil {
		t.Fatalf("cross-strategy import: %v", err)
	}
	if receipt.NewBlocks != 0 || receipt.ReusedBlocks != len(sourceObject.Chunks) {
		t.Fatalf("same blocks must all be reused across strategies: %+v (chunks=%d)", receipt, len(sourceObject.Chunks))
	}
	if got := agentX03ReadReplica(t, gearRepo, "replica-fixed-profile"); !bytes.Equal(got, payload) {
		t.Fatal("cross-strategy replica bytes differ")
	}

	// A second adoption that lists identities only (no payload) re-proves
	// against the local store and reuses the same blocks again.
	refDoc := &history.Document{
		Format:       history.FormatV1,
		ImportID:     "reference-only-list",
		SourceKey:    "origin-gear",
		ChunkProfile: chunker.Config{Algorithm: chunker.GearV2, Min: 64, Average: 128, Max: 512, Seed: 7},
	}
	for _, ref := range sourceObject.Chunks {
		refDoc.Chunks = append(refDoc.Chunks, history.Block{
			Ordinal: ref.Ordinal, Offset: ref.Offset, Length: ref.Length,
			BlockID: ref.BlockID, Encoding: history.EncodingReference,
		})
	}
	refReceipt, err := gearRepo.ImportHistory("replica-reference", refDoc)
	if err != nil {
		t.Fatalf("reference-only import: %v", err)
	}
	if refReceipt.NewBlocks != 0 || refReceipt.ReusedBlocks != len(sourceObject.Chunks) {
		t.Fatalf("reference-only adoption must reuse every block: %+v", refReceipt)
	}
	if got := agentX03ReadReplica(t, gearRepo, "replica-reference"); !bytes.Equal(got, payload) {
		t.Fatal("reference replica bytes differ")
	}

	// The two replicas and the source each hold their own reference; the
	// ledger attribution keeps the keys separate.
	for _, ref := range sourceObject.Chunks {
		holders := gearRepo.References().HolderCounts(ref.BlockID)
		if holders["origin-gear"] < 1 {
			t.Fatalf("source attribution missing for %s: %+v", ref.BlockID, holders)
		}
		if holders["replica-fixed-profile"] < 1 || holders["replica-reference"] < 1 {
			t.Fatalf("replica attributions missing for %s: %+v", ref.BlockID, holders)
		}
	}
}

func TestAgentX03_ImportHistoryIdempotentReturnsOriginalGeneration(t *testing.T) {
	root := t.TempDir()
	repo, err := Open(root, agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("idempotent-import-payload/"), 500)
	doc := agentX03SplitDocument(t, payload, agentX03FixedProfile(), "stable-list-id", "source")

	first, err := repo.ImportHistory("replica", doc)
	if err != nil {
		t.Fatal(err)
	}
	if first.Idempotent {
		t.Fatal("first import must not be idempotent replay")
	}
	snapBefore := repo.References().Snapshot()
	countsBefore := agentX03CloneCounts(snapBefore.Counts)
	epochBefore := snapBefore.Epoch

	second, err := repo.ImportHistory("replica", doc)
	if err != nil {
		t.Fatalf("repeat import: %v", err)
	}
	if !second.Idempotent {
		t.Fatal("repeat import must report idempotent replay")
	}
	if second.Generation != first.Generation {
		t.Fatalf("repeat returned generation %s want original %s", second.Generation, first.Generation)
	}
	if second.Sequence != first.Sequence || second.Key != first.Key {
		t.Fatalf("replay receipt identity differs: first=%+v second=%+v", first.PublishReceipt, second.PublishReceipt)
	}
	snapAfter := repo.References().Snapshot()
	if snapAfter.Epoch != epochBefore {
		t.Fatalf("replay must not advance ledger epoch: %d -> %d", epochBefore, snapAfter.Epoch)
	}
	if !agentX03EqualCounts(snapAfter.Counts, countsBefore) {
		t.Fatalf("replay changed counts: before=%v after=%v", countsBefore, snapAfter.Counts)
	}
	if records := repo.HistoryRegistry().List(); len(records) != 1 {
		t.Fatalf("registry must hold exactly one record, got %d", len(records))
	}

	// Reopening the repository (fresh process-equivalent handles) still
	// converges to the original generation from the durable registry.
	reopened, err := Open(root, agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	third, err := reopened.ImportHistory("replica", doc)
	if err != nil {
		t.Fatalf("reopened repeat import: %v", err)
	}
	if !third.Idempotent || third.Generation != first.Generation {
		t.Fatalf("after reopen wanted original %s replay, got %+v", first.Generation, third)
	}

	// A different document under the same occupied key is a conflict, not a
	// second generation of the read-only key.
	other := agentX03SplitDocument(t, append([]byte("different-list-content-"), payload...), agentX03FixedProfile(), "other-list-id", "source")
	if _, err := repo.ImportHistory("replica", other); !errors.Is(err, manifest.ErrConflict) {
		t.Fatalf("different list on occupied key wanted conflict, got %v", err)
	}
}

func TestAgentX03_ImportedReplicaSurvivesSourceReplaceDeleteAndGC(t *testing.T) {
	repo, err := Open(t.TempDir(), agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Repeat([]byte("source-original-generation/"), 700)
	sourcePut, err := repo.Put("source", bytes.NewReader(original), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sourceObject, err := repo.Manifests().Get("source", sourcePut.Generation)
	if err != nil {
		t.Fatal(err)
	}
	multiplicity := map[blockstore.ID]int64{}
	for _, ref := range sourceObject.Chunks {
		multiplicity[ref.BlockID]++
	}

	// The external retained list is the source object's own chunk list,
	// carried as CQB1 blocks under the source profile.
	doc := &history.Document{
		Format:       history.FormatV1,
		ImportID:     "retained-source-list",
		SourceKey:    "source",
		ChunkProfile: sourceObject.ChunkProfile,
	}
	for _, ref := range sourceObject.Chunks {
		plain, err := repo.Blocks().Get(ref.BlockID)
		if err != nil {
			t.Fatal(err)
		}
		doc.Chunks = append(doc.Chunks, agentX03CQB1Entry(ref.Ordinal, ref.Offset, plain, ""))
	}
	replica, err := repo.ImportHistory("source-archive", doc)
	if err != nil {
		t.Fatal(err)
	}

	// New reference and original reference are counted separately per key.
	for id, mult := range multiplicity {
		holders := repo.References().HolderCounts(id)
		if holders["source"] != mult {
			t.Fatalf("stage import: source holder %s = %d want %d (%+v)", id, holders["source"], mult, holders)
		}
		if holders["source-archive"] != mult {
			t.Fatalf("stage import: replica holder %s = %d want %d (%+v)", id, holders["source-archive"], mult, holders)
		}
		if got := repo.References().Snapshot().Counts[id]; got != 2*mult {
			t.Fatalf("stage import: count %s = %d want %d", id, got, 2*mult)
		}
	}

	// Replace the source key with a new generation.
	replaced := bytes.Repeat([]byte("source-replaced-generation-/"), 700)
	replacePut, err := repo.Put("source", bytes.NewReader(replaced), PutOptions{ExpectedCurrent: sourcePut.Generation})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Collect(); err != nil {
		t.Fatal(err)
	}
	if got := agentX03ReadReplica(t, repo, "source-archive"); !bytes.Equal(got, original) {
		t.Fatal("replica changed after source replacement + GC")
	}
	if sourceHandle, openErr := repo.OpenObject("source", ""); openErr != nil {
		t.Fatalf("source current should be openable: %v", openErr)
	} else if got, _, readErr := sourceHandle.ReadAll(); readErr != nil || !bytes.Equal(got, replaced) {
		t.Fatalf("source current should be replaced bytes, err=%v", readErr)
	}
	// Old source blocks are now attributed only to the replica.
	for id, mult := range multiplicity {
		holders := repo.References().HolderCounts(id)
		if _, ok := holders["source"]; ok {
			t.Fatalf("after replace: source still holds old block %s: %+v", id, holders)
		}
		if holders["source-archive"] != mult {
			t.Fatalf("after replace: replica holder %s = %d want %d (%+v)", id, holders["source-archive"], mult, holders)
		}
		if got := repo.References().Snapshot().Counts[id]; got != mult {
			t.Fatalf("after replace: count %s = %d want %d", id, got, mult)
		}
	}

	// Delete the source key entirely; GC must still spare the replica blocks.
	if _, err := repo.Delete("source", replacePut.Generation); err != nil {
		t.Fatal(err)
	}
	gcReceipt, err := repo.Collect()
	if err != nil {
		t.Fatal(err)
	}
	replicaIDs := make(map[blockstore.ID]struct{}, len(multiplicity))
	for id := range multiplicity {
		replicaIDs[id] = struct{}{}
	}
	for _, deleted := range gcReceipt.Deleted {
		if _, protected := replicaIDs[deleted]; protected {
			t.Fatalf("GC deleted replica block %s after source deletion", deleted)
		}
	}
	for id, mult := range multiplicity {
		if _, err := repo.Blocks().Get(id); err != nil {
			t.Fatalf("replica block %s reclaimed after source delete: %v", id, err)
		}
		holders := repo.References().HolderCounts(id)
		if holders["source-archive"] != mult {
			t.Fatalf("after delete: replica holder %s = %d want %d (%+v)", id, holders["source-archive"], mult, holders)
		}
	}
	if got := agentX03ReadReplica(t, repo, "source-archive"); !bytes.Equal(got, original) {
		t.Fatal("replica bytes differ after source deletion + GC")
	}

	// The deleted source key carries a tombstone current pointer and cannot be
	// opened; the replica pointer remains live.
	sourcePointer, err := repo.Manifests().Current("source")
	if err != nil {
		t.Fatalf("source tombstone pointer should remain readable: %v", err)
	}
	if !sourcePointer.Deleted {
		t.Fatalf("source current pointer should be a tombstone, got %+v", sourcePointer)
	}
	if _, err := repo.OpenObject("source", ""); !errors.Is(err, manifest.ErrNotFound) {
		t.Fatalf("deleted source must not open, got %v", err)
	}
	if _, err := repo.Manifests().Current("source-archive"); err != nil {
		t.Fatalf("replica pointer missing: %v", err)
	}
	if replica.Generation == "" {
		t.Fatal("replica receipt generation lost")
	}
}

func TestAgentX03_ImportShippedCQB1SampleThroughRepository(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("samples", "v1-block.sample.json"))
	if err != nil {
		t.Skipf("sample not available: %v", err)
	}
	doc, err := history.Parse(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	repo, err := Open(t.TempDir(), agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := repo.ImportHistory("sample-copy", doc)
	if err != nil {
		t.Fatalf("import sample: %v", err)
	}
	if receipt.Chunks != 1 || receipt.Bytes != 37 || receipt.NewBlocks != 1 {
		t.Fatalf("unexpected sample receipt: %+v", receipt)
	}
	want := []byte("representative contentquilt v1 block\n")
	if got := agentX03ReadReplica(t, repo, "sample-copy"); !bytes.Equal(got, want) {
		t.Fatalf("sample replica bytes = %q want %q", got, want)
	}
}

func TestAgentX03_ImportHistoryFileRoundTripAndRegistryPersistence(t *testing.T) {
	repo, err := Open(t.TempDir(), agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("file-list-roundtrip/"), 300)
	doc := agentX03SplitDocument(t, payload, agentX03FixedProfile(), "file-list", "src")
	listPath := filepath.Join(t.TempDir(), "history.json")
	encoded, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(listPath, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	receipt, err := repo.ImportHistoryFile("from-file", listPath)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Generation == "" {
		t.Fatal("empty generation")
	}
	if got := agentX03ReadReplica(t, repo, "from-file"); !bytes.Equal(got, payload) {
		t.Fatal("file import bytes differ")
	}
	// Registry file is real JSON on disk and survives.
	registryBytes, err := os.ReadFile(filepath.Join(repo.Root(), "imports", "registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	var state history.State
	if err := json.Unmarshal(registryBytes, &state); err != nil {
		t.Fatal(err)
	}
	if len(state.Records) != 1 {
		t.Fatalf("registry state records=%d", len(state.Records))
	}
}

func agentX03CloneCounts(source map[blockstore.ID]int64) map[blockstore.ID]int64 {
	result := make(map[blockstore.ID]int64, len(source))
	for id, count := range source {
		result[id] = count
	}
	return result
}

func agentX03EqualCounts(a, b map[blockstore.ID]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for id, count := range a {
		if b[id] != count {
			return false
		}
	}
	return true
}

// TestAgentX03_ImportConvergesAfterRegistryLoss proves that a repeat import
// still returns the original generation when the durable registry record is
// gone but the immutable replica manifest (with its origin fingerprint) remains.
func TestAgentX03_ImportConvergesAfterRegistryLoss(t *testing.T) {
	root := t.TempDir()
	repo, err := Open(root, agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("registry-loss-convergence/"), 200)
	doc := agentX03SplitDocument(t, payload, agentX03FixedProfile(), "loss-list", "source")

	first, err := repo.ImportHistory("replica", doc)
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation == "" {
		t.Fatal("empty first generation")
	}

	if err := os.Remove(filepath.Join(root, "imports", "registry.json")); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root, agentX03Options())
	if err != nil {
		t.Fatal(err)
	}
	retry, err := reopened.ImportHistory("replica", doc)
	if err != nil {
		t.Fatalf("convergent retry should succeed: %v", err)
	}
	if !retry.Idempotent || retry.Generation != first.Generation {
		t.Fatalf("wanted original generation %s replay, got %+v", first.Generation, retry)
	}
	if records := reopened.HistoryRegistry().List(); len(records) != 1 {
		t.Fatalf("registry should be re-registered with one record, got %d", len(records))
	}
	if got := agentX03ReadReplica(t, reopened, "replica"); !bytes.Equal(got, payload) {
		t.Fatal("converged replica bytes differ")
	}
}
