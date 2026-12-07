package blockstore

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestEncodingRoundTripAndClassification(t *testing.T) {
	plain := bytes.Repeat([]byte("shared payload "), 1000)
	encoded, meta, err := Encode(plain, CodecZlib)
	if err != nil {
		t.Fatal(err)
	}
	decoded, gotMeta, err := Decode(encoded, meta.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, plain) || gotMeta.ID != meta.ID {
		t.Fatal("round trip mismatch")
	}
	corrupt := append([]byte(nil), encoded...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, _, err := Decode(corrupt, meta.ID); Classify(err) != FailureStoredPayload {
		t.Fatalf("wanted stored payload classification, got %v", err)
	}
}

func TestLegacyWriterProducesReadableV1(t *testing.T) {
	plain := []byte("representative contentquilt v1 block\n")
	encoded, id := EncodeV1(plain)
	decoded, err := DecodeV1(encoded, id)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, plain) {
		t.Fatal("v1 bytes differ")
	}
}

func TestPackIndexRebuildReadsExactRecords(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "loose"), nil)
	if err != nil {
		t.Fatal(err)
	}
	var ids []ID
	for _, data := range [][]byte{[]byte("alpha"), bytes.Repeat([]byte("beta"), 100), []byte("gamma")} {
		receipt, err := store.Put(data, CodecZlib)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, receipt.ID)
	}
	packPath := filepath.Join(t.TempDir(), "backup.pack")
	original, err := BuildPack(packPath, store, ids)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := RebuildPackIndex(packPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(original.Entries) != len(rebuilt.Entries) {
		t.Fatal("rebuilt index lost entries")
	}
	for id, expected := range original.Entries {
		actual := rebuilt.Entries[id]
		if actual.RecordOffset != expected.RecordOffset || actual.RecordLength != expected.RecordLength || actual.PlainLength != expected.PlainLength || actual.Version != expected.Version {
			t.Fatalf("rebuilt range differs for %s: got %+v want %+v", id, actual, expected)
		}
	}
	indexPath := packPath + ".index.json"
	if _, err := os.Stat(indexPath); err != nil {
		t.Fatal(err)
	}
	pack, err := OpenPack(packPath, indexPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := pack.Get(id); err != nil {
			t.Fatalf("read %s: %v", id, err)
		}
	}
}
