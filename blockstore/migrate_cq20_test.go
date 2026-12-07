package blockstore_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"contentquilt/blockstore"
)

// cq20V1Path returns the canonical loose path for a block id under a store root.
func cq20V1Path(storeRoot string, id blockstore.ID) string {
	value := string(id)
	return filepath.Join(storeRoot, "blocks", value[:2], value[2:]+".cqb")
}

// cq20WriteV1Loose encodes plaintext with the real historical CQB1 writer and
// places the bytes at the content-addressed loose path.
func cq20WriteV1Loose(t *testing.T, storeRoot string, plain []byte) blockstore.ID {
	t.Helper()
	encoded, id := blockstore.EncodeV1(plain)
	path := cq20V1Path(storeRoot, id)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	return id
}

type cq20DeleteFailHook struct {
	blockstore.NoopHook
	failID blockstore.ID
	calls  atomic.Int32
}

func (h *cq20DeleteFailHook) BeforeBlockDelete(id blockstore.ID, _ string) error {
	h.calls.Add(1)
	if id == h.failID {
		return errors.New("cq20 injected delete failure")
	}
	return nil
}

func cq20MigrationConfig(dir, name string, catalog *blockstore.LocationCatalog) blockstore.MigrationConfig {
	return blockstore.MigrationConfig{
		Name:        name,
		PackPath:    filepath.Join(dir, "packs", name+".cqpack"),
		IndexPath:   filepath.Join(dir, "packs", name+".cqpack.index.json"),
		JournalPath: filepath.Join(dir, "migrations", name+".json"),
		Catalog:     catalog,
	}
}

func TestCQ20MigrateV1VerifiesAndPacks(t *testing.T) {
	dir := t.TempDir()
	store, err := blockstore.Open(filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	plains := map[blockstore.ID][]byte{
		cq20WriteV1Loose(t, store.Root(), []byte("first historical payload\n")):     nil,
		cq20WriteV1Loose(t, store.Root(), bytes.Repeat([]byte("cqb1-block-"), 200)): nil,
		cq20WriteV1Loose(t, store.Root(), []byte("gamma")):                          nil,
	}
	for id := range plains {
		plain, err := store.Get(id) // V1-aware loose read during migration
		if err != nil {
			t.Fatalf("V1 loose read %s: %v", id, err)
		}
		plains[id] = plain
	}

	catalog, err := blockstore.OpenLocationCatalog(filepath.Join(dir, "data", "locations.json"))
	if err != nil {
		t.Fatal(err)
	}
	report, err := blockstore.MigrateLegacyV1(store, cq20MigrationConfig(dir, "basic", catalog))
	if err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if report.Phase != blockstore.PhaseDone {
		t.Fatalf("phase = %q, want done (report=%+v)", report.Phase, report)
	}
	if report.Discovered != len(plains) || report.PackEntries != len(plains) {
		t.Fatalf("counts discovered=%d entries=%d want %d", report.Discovered, report.PackEntries, len(plains))
	}
	if len(report.Deleted) != len(plains) || len(report.Retained) != 0 {
		t.Fatalf("deleted=%v retained=%v", report.Deleted, report.Retained)
	}
	for id, plain := range plains {
		if _, err := os.Stat(cq20V1Path(store.Root(), id)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("loose %s still present (stat err=%v)", id, err)
		}
		pack, err := blockstore.OpenPack(report.PackPath, report.IndexPath)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pack.Get(id)
		if err != nil {
			t.Fatalf("pack read %s: %v", id, err)
		}
		if !bytes.Equal(got, plain) || blockstore.Sum(got) != id {
			t.Fatalf("pack bytes/identity mismatch for %s", id)
		}
		locs := catalog.Locations(id, false)
		var packLocs int
		for _, loc := range locs {
			if loc.Kind == blockstore.LocationPack && loc.Name == "pack:basic.cqpack" {
				packLocs++
			}
		}
		if packLocs != 1 {
			t.Fatalf("expected exactly one pack location for %s, got %+v", id, locs)
		}
	}
}

func TestCQ20MigrateResumesAfterDeleteFailureAndIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	dataRoot := filepath.Join(dir, "data")
	hook := &cq20DeleteFailHook{}
	store, err := blockstore.Open(dataRoot, hook)
	if err != nil {
		t.Fatal(err)
	}
	var ids []blockstore.ID
	var failID blockstore.ID
	for i := 0; i < 6; i++ {
		id := cq20WriteV1Loose(t, store.Root(), []byte(fmt.Sprintf("resume-payload-%02d-%s", i, strings.Repeat("x", 64))))
		ids = append(ids, id)
		if i == 3 {
			failID = id
			hook.failID = id
		}
	}
	cfg := cq20MigrationConfig(dir, "resume", nil)

	first, err := blockstore.MigrateLegacyV1(store, cfg)
	if err == nil || !strings.Contains(err.Error(), "cq20 injected delete failure") {
		t.Fatalf("want injected delete failure, got report=%+v err=%v", first, err)
	}
	if _, statErr := os.Stat(cq20V1Path(store.Root(), failID)); statErr != nil {
		t.Fatalf("failed block loose copy must remain: %v", statErr)
	}
	journalBytes, err := os.ReadFile(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(journalBytes), `"deleted": true`) {
		t.Fatal("journal should contain confirmed deletions from the first attempt")
	}

	// Reopen the store (new process equivalent) with a working hook and resume.
	store2, err := blockstore.Open(dataRoot, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := blockstore.MigrateLegacyV1(store2, cfg)
	if err != nil {
		t.Fatalf("resume migrate: %v", err)
	}
	if !second.Resumed {
		t.Fatal("second run must load the existing journal")
	}
	if second.Phase != blockstore.PhaseDone || len(second.Retained) != 0 {
		t.Fatalf("resume report not complete: %+v", second)
	}
	for _, id := range ids {
		if _, err := os.Stat(cq20V1Path(store2.Root(), id)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("loose %s not removed after resume", id)
		}
	}

	// Third run: pure idempotent replay; pack ranges must not move.
	indexBefore, err := os.ReadFile(cfg.IndexPath)
	if err != nil {
		t.Fatal(err)
	}
	var published blockstore.PackIndex
	if err := json.Unmarshal(indexBefore, &published); err != nil {
		t.Fatal(err)
	}
	third, err := blockstore.MigrateLegacyV1(store2, cfg)
	if err != nil {
		t.Fatalf("idempotent rerun: %v", err)
	}
	if !third.Resumed {
		t.Fatal("third run should resume from journal")
	}
	rebuilt, err := blockstore.RebuildPackIndex(cfg.PackPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(rebuilt.Entries) != len(published.Entries) {
		t.Fatalf("entry count changed %d -> %d", len(published.Entries), len(rebuilt.Entries))
	}
	for id, want := range published.Entries {
		got := rebuilt.Entries[id]
		if got.RecordOffset != want.RecordOffset || got.RecordLength != want.RecordLength || got.PlainLength != want.PlainLength {
			t.Fatalf("position conflict for %s: published=%+v rebuilt=%+v", id, want, got)
		}
	}
}

func TestCQ20MigrateCatalogRerunMergesPositions(t *testing.T) {
	dir := t.TempDir()
	store, err := blockstore.Open(filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	id := cq20WriteV1Loose(t, store.Root(), bytes.Repeat([]byte("catalog-merge-"), 50))
	catalogPath := filepath.Join(dir, "data", "locations.json")
	catalog, err := blockstore.OpenLocationCatalog(catalogPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg := cq20MigrationConfig(dir, "cat", catalog)
	if _, err := blockstore.MigrateLegacyV1(store, cfg); err != nil {
		t.Fatal(err)
	}
	// Reopen catalog from disk and rerun against the same pack name.
	catalog2, err := blockstore.OpenLocationCatalog(catalogPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Catalog = catalog2
	if _, err := blockstore.MigrateLegacyV1(store, cfg); err != nil {
		t.Fatalf("rerun with catalog: %v", err)
	}
	locs := catalog2.Locations(id, true)
	var names []string
	for _, loc := range locs {
		names = append(names, string(loc.Kind)+":"+loc.Name)
	}
	var packEntries int
	seenPackNames := map[string]int{}
	for _, loc := range locs {
		if loc.Kind == blockstore.LocationPack {
			packEntries++
			seenPackNames[loc.Name]++
		}
	}
	if packEntries != 1 {
		t.Fatalf("want one pack location after rerun, got %d (%v)", packEntries, names)
	}
	for name, count := range seenPackNames {
		if count != 1 {
			t.Fatalf("pack location %s registered %d times: %v", name, count, names)
		}
	}
}

func TestCQ20MigrateCorruptV1BlocksPackAndCanRecover(t *testing.T) {
	dir := t.TempDir()
	store, err := blockstore.Open(filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("this historical block has a bad stored crc!\n")
	encoded, id := blockstore.EncodeV1(plain)
	encoded[len(encoded)-1] ^= 0xff // corrupt a plaintext byte without fixing CRC
	path := cq20V1Path(store.Root(), id)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := cq20MigrationConfig(dir, "corrupt", nil)
	report, err := blockstore.MigrateLegacyV1(store, cfg)
	if err == nil || !strings.Contains(err.Error(), "CQB1 identity verification") {
		t.Fatalf("want CQB1 verification error, report=%+v err=%v", report, err)
	}
	if _, statErr := os.Stat(cfg.PackPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("pack must not be published before verification succeeds, stat=%v", statErr)
	}
	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("corrupt loose block must be left in place: %v", statErr)
	}

	// Repair the historical bytes with the real writer and retry.
	good, goodID := blockstore.EncodeV1(plain)
	if goodID != id {
		t.Fatalf("repair changed identity: %s != %s", goodID, id)
	}
	if err := os.WriteFile(path, good, 0o644); err != nil {
		t.Fatal(err)
	}
	repaired, err := blockstore.MigrateLegacyV1(store, cfg)
	if err != nil {
		t.Fatalf("migration after repair: %v", err)
	}
	if repaired.Phase != blockstore.PhaseDone {
		t.Fatalf("phase=%s", repaired.Phase)
	}
}

type cq20Gate struct{ blocked map[blockstore.ID]bool }

func (g cq20Gate) AllowDelete(id blockstore.ID) bool { return !g.blocked[id] }

func TestCQ20MigrateGateRetainsLooseAndLaterDeletes(t *testing.T) {
	dir := t.TempDir()
	store, err := blockstore.Open(filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	id := cq20WriteV1Loose(t, store.Root(), bytes.Repeat([]byte("gate-block-"), 100))
	cfg := cq20MigrationConfig(dir, "gate", nil)
	cfg.Gate = cq20Gate{blocked: map[blockstore.ID]bool{id: true}}
	report, err := blockstore.MigrateLegacyV1(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Retained) != 1 || report.Retained[0] != id || len(report.Deleted) != 0 {
		t.Fatalf("gate report wrong: %+v", report)
	}
	if _, err := os.Stat(cq20V1Path(store.Root(), id)); err != nil {
		t.Fatalf("gated loose copy must remain: %v", err)
	}
	cfg.Gate = nil
	resume, err := blockstore.MigrateLegacyV1(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(resume.Deleted) != 1 || resume.Phase != blockstore.PhaseDone {
		t.Fatalf("post-gate resume wrong: %+v", resume)
	}
}

func TestCQ20MigrateReadsRealSampleContract(t *testing.T) {
	sampleBytes, err := os.ReadFile(filepath.Join("..", "samples", "v1-block.sample.json"))
	if err != nil {
		t.Skipf("sample not available: %v", err)
	}
	var sample struct {
		Plaintext     string `json:"plaintext"`
		BlockID       string `json:"block_id"`
		EncodedBase64 string `json:"encoded_base64"`
	}
	if err := json.Unmarshal(sampleBytes, &sample); err != nil {
		t.Fatal(err)
	}
	encoded, err := base64.StdEncoding.DecodeString(sample.EncodedBase64)
	if err != nil {
		t.Fatal(err)
	}
	id, err := blockstore.ParseID(sample.BlockID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blockstore.DecodeV1(encoded, id); err != nil {
		t.Fatalf("sample fails CQB1 contract: %v", err)
	}

	dir := t.TempDir()
	store, err := blockstore.Open(filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	path := cq20V1Path(store.Root(), id)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := cq20MigrationConfig(dir, "sample", nil)
	report, err := blockstore.MigrateLegacyV1(store, cfg)
	if err != nil {
		t.Fatalf("migrate sample: %v", err)
	}
	pack, err := blockstore.OpenPack(report.PackPath, report.IndexPath)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pack.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != sample.Plaintext {
		t.Fatalf("sample plaintext changed: %q", string(got))
	}
}
