package history

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
)

var agentX03SamplePath = filepath.Join("..", "samples", "v1-block.sample.json")

func TestAgentX03_ParseShippedCQB1SampleAndProveIdentity(t *testing.T) {
	data, err := os.ReadFile(agentX03SamplePath)
	if err != nil {
		t.Skipf("sample fixture unavailable: %v", err)
	}
	doc, err := Parse(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if err := doc.Validate(); err != nil {
		t.Fatalf("sample document invalid: %v", err)
	}
	if len(doc.Chunks) != 1 {
		t.Fatalf("want one folded chunk, got %d", len(doc.Chunks))
	}
	block := doc.Chunks[0]
	wantID := blockstore.ID("24c5bf3adaa86f90b29b8972a5e904dfd62e528b3315caecb706326e41550954")
	if block.BlockID != wantID {
		t.Fatalf("block id = %s want %s", block.BlockID, wantID)
	}
	if block.Length != 37 {
		t.Fatalf("logical length = %d want 37", block.Length)
	}
	plain, err := ProveBlock(block)
	if err != nil {
		t.Fatalf("prove sample block: %v", err)
	}
	if string(plain) != "representative contentquilt v1 block\n" {
		t.Fatalf("plaintext = %q", plain)
	}
	if blockstore.Sum(plain) != wantID {
		t.Fatal("proved identity mismatch")
	}
}

func TestAgentX03_FingerprintStableAndKeyBoundToTarget(t *testing.T) {
	profile := chunker.Config{Algorithm: chunker.FixedV1, Min: 16, Average: 64, Max: 256}
	plain := bytes.Repeat([]byte("fingerprint-stable-block/"), 20)
	encoded, id := blockstore.EncodeV1(plain)
	doc := &Document{
		Format:       FormatV1,
		ImportID:     "list-x",
		ChunkProfile: profile,
		Chunks: []Block{{
			Ordinal: 0, Offset: 0, Length: int64(len(plain)), BlockID: id,
			Encoding: EncodingCQB1, EncodedBase64: base64.StdEncoding.EncodeToString(encoded),
		}},
	}
	fp1, err := doc.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	canonical, _ := doc.CanonicalBytes()
	var reparsed Document
	if err := json.Unmarshal(canonical, &reparsed); err != nil {
		t.Fatal(err)
	}
	fp2, err := reparsed.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if fp1 != fp2 {
		t.Fatalf("fingerprint not stable across marshal/unmarshal: %s != %s", fp1, fp2)
	}
	keyA, err := doc.RegistryKey("key-a")
	if err != nil {
		t.Fatal(err)
	}
	keyA2, _ := doc.RegistryKey("key-a")
	keyB, _ := doc.RegistryKey("key-b")
	if keyA != keyA2 {
		t.Fatal("same target must yield same registry key")
	}
	if keyA == keyB {
		t.Fatal("different targets must yield different registry keys")
	}
}

func TestAgentX03_ProveBlockRejectsIdentityAndLengthDefects(t *testing.T) {
	plain := []byte("prove-me-exactly-this-bytes")
	encoded, id := blockstore.EncodeV1(plain)
	b64 := base64.StdEncoding.EncodeToString(encoded)

	t.Run("wrong claimed id", func(t *testing.T) {
		block := Block{Ordinal: 0, Length: int64(len(plain)), BlockID: blockstore.ID(strings.Repeat("00", 32)), Encoding: EncodingCQB1, EncodedBase64: b64}
		if _, err := ProveBlock(block); err == nil {
			t.Fatal("expected identity proof failure")
		}
	})
	t.Run("wrong claimed length", func(t *testing.T) {
		block := Block{Ordinal: 0, Length: int64(len(plain)) + 1, BlockID: id, Encoding: EncodingCQB1, EncodedBase64: b64}
		if _, err := ProveBlock(block); err == nil {
			t.Fatal("expected length proof failure")
		}
	})
	t.Run("raw plaintext path", func(t *testing.T) {
		block := Block{Ordinal: 0, Length: int64(len(plain)), BlockID: id, Encoding: EncodingRaw, PlaintextBase64: base64.StdEncoding.EncodeToString(plain)}
		got, err := ProveBlock(block)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatal("raw proof bytes differ")
		}
	})
	t.Run("no payload is ErrNoPayload", func(t *testing.T) {
		block := Block{Ordinal: 0, Length: 1, BlockID: id, Encoding: EncodingReference}
		if _, err := ProveBlock(block); err != ErrNoPayload {
			t.Fatalf("wanted ErrNoPayload, got %v", err)
		}
	})
	t.Run("auto sniff CQB2", func(t *testing.T) {
		cqb2, _, err := blockstore.Encode(plain, blockstore.CodecRaw)
		if err != nil {
			t.Fatal(err)
		}
		block := Block{Ordinal: 0, Length: int64(len(plain)), BlockID: id, Encoding: EncodingAuto, EncodedBase64: base64.StdEncoding.EncodeToString(cqb2)}
		got, err := ProveBlock(block)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatal("auto-sniff CQB2 proof bytes differ")
		}
	})
}

func TestAgentX03_RegistryPutGetReopenAndConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "registry.json")
	registry, err := OpenRegistry(path)
	if err != nil {
		t.Fatal(err)
	}
	record := Record{Key: "fp:k1", TargetKey: "replica", Receipt: manifest.PublishReceipt{Key: "replica", Generation: manifest.Generation("gen-1"), Sequence: 1}, Chunks: 2}
	if err := registry.Put(record); err != nil {
		t.Fatal(err)
	}
	got, ok := registry.Get("fp:k1")
	if !ok || got.Receipt.Generation != "gen-1" {
		t.Fatalf("registry get failed: %+v ok=%v", got, ok)
	}
	// Same binding re-Put is convergent and keeps the original creation time.
	record2 := record
	record2.CreatedAt = record.CreatedAt.Add(time.Hour)
	if err := registry.Put(record2); err != nil {
		t.Fatal(err)
	}
	// Divergent binding is rejected.
	conflict := record
	conflict.TargetKey = "other"
	if err := registry.Put(conflict); !errors.Is(err, ErrRegistrationConflict) {
		t.Fatalf("wanted conflict, got %v", err)
	}
	// Durable reopen.
	reopened, err := OpenRegistry(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := reopened.Get("fp:k1"); !ok || got.TargetKey != "replica" {
		t.Fatalf("registry did not persist: %+v", got)
	}
	if len(reopened.List()) != 1 {
		t.Fatalf("expected one record, got %d", len(reopened.List()))
	}
}
