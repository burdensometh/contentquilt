package migration_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"contentquilt/blockstore"
	"contentquilt/migration"
)

func TestCQ20FacadeRunAndLeaseGate(t *testing.T) {
	dir := t.TempDir()
	store, err := blockstore.Open(filepath.Join(dir, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	plain := bytes.Repeat([]byte("facade-migration-"), 80)
	encoded, id := blockstore.EncodeV1(plain)
	path := filepath.Join(store.Root(), "blocks", string(id)[:2], string(id)[2:]+".cqb")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}

	report, err := migration.Run(store, migration.Options{
		Name:        "facade",
		PackPath:    filepath.Join(dir, "packs", "facade.cqpack"),
		IndexPath:   filepath.Join(dir, "packs", "facade.cqpack.index.json"),
		JournalPath: filepath.Join(dir, "migrations", "facade.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Phase != blockstore.PhaseDone || len(report.Deleted) != 1 {
		t.Fatalf("facade report wrong: %+v", report)
	}
	pack, err := blockstore.OpenPack(report.PackPath, report.IndexPath)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pack.Get(id)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("facade pack read: got=%q err=%v", got, err)
	}

	gate := migration.LeaseGate(nil)
	if !gate.AllowDelete(id) {
		t.Fatal("nil ledger gate must allow deletion")
	}
}
