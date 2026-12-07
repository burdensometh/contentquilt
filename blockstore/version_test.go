package blockstore

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writeLoose(t *testing.T, store *Store, id ID, encoded []byte) {
	t.Helper()
	path, err := store.path(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestNewBlocksAreCQB3(t *testing.T) {
	store, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := store.Put([]byte("fresh block that must be CQB3"), CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Version != 3 {
		t.Fatalf("new block version = %d, want 3", receipt.Version)
	}
	encoded, err := store.Encoded(receipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded[:4]) != "CQB3" {
		t.Fatalf("new block magic = %q, want CQB3", encoded[:4])
	}
	if _, err := store.Get(receipt.ID); err != nil {
		t.Fatal(err)
	}
}

func TestDecodeReadsEveryPersistedVersion(t *testing.T) {
	plain := []byte("representative contentquilt v1 block\n")
	v1, v1id := EncodeV1(plain)
	v2, v2meta, err := EncodeV2(plain, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	v3, v3meta, err := EncodeV3(plain, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		encoded []byte
		id      ID
		version uint8
	}{
		"v1": {v1, v1id, 1},
		"v2": {v2, v2meta.ID, 2},
		"v3": {v3, v3meta.ID, 3},
	} {
		got, meta, err := Decode(tc.encoded, tc.id)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !bytes.Equal(got, plain) || meta.Version != tc.version || meta.ID != tc.id {
			t.Fatalf("%s: got version=%d id=%s", name, meta.Version, meta.ID)
		}
	}
}

func TestUnknownMagicNeverFallsBackToDecode(t *testing.T) {
	plain := []byte("block with a future format header")
	future := append([]byte("CQB9"), append(make([]byte, 56), plain...)...)
	if _, _, err := Decode(future, Sum(plain)); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("wanted ErrUnsupported, got %v", err)
	} else if FallbackAllowed(err) {
		t.Fatal("unknown encoding must not be interchangeable")
	}
}

func TestCorruptHeaderRemainsInterchangeable(t *testing.T) {
	plain := bytes.Repeat([]byte("header-corruption"), 100)
	encoded, meta, err := EncodeV3(plain, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), encoded...)
	corrupt[9] ^= 0x01 // header checksum no longer matches
	_, _, err = Decode(corrupt, meta.ID)
	if !errors.Is(err, ErrCorruptHeader) {
		t.Fatalf("wanted corrupt header, got %v", err)
	}
	if !FallbackAllowed(err) {
		t.Fatal("corrupt header should permit replica fallback")
	}
}

func TestUpgradeLoosePreservesIdentityAndResumesAfterInterruption(t *testing.T) {
	root := t.TempDir()
	store, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	plainOne := []byte("legacy one")
	plainTwo := bytes.Repeat([]byte("legacy two "), 50)
	v1, idOne := EncodeV1(plainOne)
	v2, metaTwo, err := EncodeV2(plainTwo, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	writeLoose(t, store, idOne, v1)
	writeLoose(t, store, metaTwo.ID, v2)

	failing := &failNthRename{n: 2}
	resumed, err := Open(root, failing)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resumed.UpgradeLoose(nil); err == nil {
		t.Fatal("expected interruption on second rename")
	}
	if failing.count != 2 {
		t.Fatalf("hook fired %d times", failing.count)
	}

	// One block was migrated before the interruption; the other still old.
	firstVersion, _ := resumed.FormatVersion(idOne)
	secondVersion, _ := resumed.FormatVersion(metaTwo.ID)
	if (firstVersion == 3) == (secondVersion == 3) {
		t.Fatalf("expected exactly one migrated block, got %d and %d", firstVersion, secondVersion)
	}

	report, err := resumed.UpgradeLoose(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Upgraded) != 1 || len(report.AlreadyCurrent) != 1 {
		t.Fatalf("resume report = %+v", report)
	}
	for id, want := range map[ID][]byte{idOne: plainOne, metaTwo.ID: plainTwo} {
		got, err := resumed.Get(id)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("bytes changed for %s: %v", id, err)
		}
		if version, _ := resumed.FormatVersion(id); version != 3 {
			t.Fatalf("block %s version = %d", id, version)
		}
	}
}

func TestPutDoesNotRewriteExistingLegacyBlock(t *testing.T) {
	store, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("legacy block kept as-is")
	v1, id := EncodeV1(plain)
	writeLoose(t, store, id, v1)
	receipt, err := store.Put(plain, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Created || receipt.Version != 1 {
		t.Fatalf("receipt = %+v, want existing v1", receipt)
	}
	encoded, err := store.Encoded(id)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded[:4]) != "CQB1" {
		t.Fatal("Put silently upgraded an existing legacy record")
	}
}

func TestMigrationLeavesStoredPayloadByteIdentical(t *testing.T) {
	store, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	plain := bytes.Repeat([]byte("payload stays identical/"), 400)
	v2, meta, err := EncodeV2(plain, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	writeLoose(t, store, meta.ID, v2)
	storedBefore, _, _, err := Stored(v2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpgradeLoose(nil); err != nil {
		t.Fatal(err)
	}
	encoded, err := store.Encoded(meta.ID)
	if err != nil {
		t.Fatal(err)
	}
	storedAfter, afterMeta, _, err := Stored(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(storedBefore, storedAfter) {
		t.Fatal("migration recompressed the stored payload")
	}
	if afterMeta.StoredCRC32 != meta.StoredCRC32 {
		t.Fatal("storage CRC changed")
	}
}

func TestRebuildPackIndexReadsMixedVersionRecords(t *testing.T) {
	plainA := []byte("alpha record")
	plainB := bytes.Repeat([]byte("beta record "), 200)
	plainC := []byte("gamma record")
	v1, idA := EncodeV1(plainA)
	v2, metaB, err := EncodeV2(plainB, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	v3, metaC, err := EncodeV3(plainC, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	packPath := filepath.Join(t.TempDir(), "mixed.pack")
	writePackRecord(t, packPath, v1)
	writePackRecord(t, packPath, v2)
	writePackRecord(t, packPath, v3)

	index, err := RebuildPackIndex(packPath)
	if err != nil {
		t.Fatal(err)
	}
	for id, version := range map[ID]uint8{idA: 1, metaB.ID: 2, metaC.ID: 3} {
		entry, ok := index.Entries[id]
		if !ok {
			t.Fatalf("missing entry %s", id)
		}
		if entry.Version != version {
			t.Fatalf("%s version = %d, want %d", id, entry.Version, version)
		}
		if entry.RecordLength <= 0 {
			t.Fatalf("%s invalid record length", id)
		}
	}
	indexBytes, _ := json.Marshal(index)
	if err := os.WriteFile(packPath+".index.json", indexBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	pack, err := OpenPack(packPath, packPath+".index.json")
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[ID][]byte{idA: plainA, metaB.ID: plainB, metaC.ID: plainC} {
		got, err := pack.Get(id)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("pack read %s: %v", id, err)
		}
	}
}

func writePackRecord(t *testing.T, path string, encoded []byte) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() == 0 {
		if _, err := file.Write(packMagic[:]); err != nil {
			t.Fatal(err)
		}
	}
	var prefix [8]byte
	binary.BigEndian.PutUint64(prefix[:], uint64(len(encoded)))
	if _, err := file.Write(prefix[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(encoded); err != nil {
		t.Fatal(err)
	}
}

type failNthRename struct {
	n     int
	count int
}

func (h *failNthRename) BeforeBlockRename(ID, string, string) error {
	h.count++
	if h.count == h.n {
		return errors.New("injected rename interruption")
	}
	return nil
}
func (h *failNthRename) BeforeBlockDelete(ID, string) error { return nil }
