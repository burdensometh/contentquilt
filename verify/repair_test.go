package verify

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"contentquilt/blockstore"
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/refs"
)

type repairFixture struct {
	root     string
	loose    *blockstore.Store
	pack     *blockstore.PackSource
	catalog  *blockstore.LocationCatalog
	ids      []blockstore.ID
	packPath string
}

func newRepairFixture(t *testing.T, payloads ...[]byte) repairFixture {
	t.Helper()
	root := t.TempDir()
	loose, err := blockstore.Open(filepath.Join(root, "data"), nil)
	if err != nil {
		t.Fatal(err)
	}
	var ids []blockstore.ID
	for _, payload := range payloads {
		receipt, err := loose.Put(payload, blockstore.CodecZlib)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, receipt.ID)
	}
	packPath := filepath.Join(root, "packs", "backup.cqpack")
	index, err := blockstore.BuildPack(packPath, loose, ids)
	if err != nil {
		t.Fatal(err)
	}
	pack, err := blockstore.OpenPack(packPath, packPath+".index.json")
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := blockstore.OpenLocationCatalog(filepath.Join(root, "locations.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.RegisterLoose(ids); err != nil {
		t.Fatal(err)
	}
	if err := catalog.RegisterPack(packPath, packPath+".index.json", index); err != nil {
		t.Fatal(err)
	}
	return repairFixture{root: root, loose: loose, pack: pack, catalog: catalog, ids: ids, packPath: packPath}
}

func (f repairFixture) alternate(t *testing.T) NamedReader {
	t.Helper()
	alternate, err := NamedAlternate(f.pack.Name(), f.pack)
	if err != nil {
		t.Fatal(err)
	}
	return alternate
}

func (f repairFixture) newRepairer(t *testing.T, hooks RepairHooks) *Repairer {
	t.Helper()
	repairer, err := NewRepairer(f.loose, f.catalog, []NamedReader{f.alternate(t)}, hooks)
	if err != nil {
		t.Fatal(err)
	}
	return repairer
}

// corruptLoose flips a payload byte so Decode fails the stored CRC (or plain
// identity) while the logical id stays pinned by the manifest.
func corruptLoose(t *testing.T, store *blockstore.Store, id blockstore.ID) string {
	t.Helper()
	path, err := store.LoosePath(id)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	encoded[len(encoded)-1] ^= 0xff
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func removeLoose(t *testing.T, store *blockstore.Store, id blockstore.ID) {
	t.Helper()
	path, err := store.LoosePath(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}

func newFallbackReader(t *testing.T, loose *blockstore.Store, pack *blockstore.PackSource) *readpath.SourceSet {
	t.Helper()
	reader, err := readpath.NewSourceSet(loose, pack)
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

// TestRepairRestoresHealthyLooseFromPackAndUpdatesCatalog drives the full
// happy path: corrupt loose, healthy pack replica, verified restore, catalog
// transition and preserved forensic bytes.
func TestRepairRestoresHealthyLooseFromPackAndUpdatesCatalog(t *testing.T) {
	payload := bytes.Repeat([]byte("repair-me/"), 256)
	fixture := newRepairFixture(t, payload)
	id := fixture.ids[0]
	corruptLoose(t, fixture.loose, id)

	if _, err := fixture.loose.Get(id); err == nil {
		t.Fatal("expected corrupt loose read to fail")
	}

	repairer := fixture.newRepairer(t, nil)
	outcome, err := repairer.RestoreLoose(id)
	if err != nil {
		t.Fatalf("repair failed: %v", err)
	}
	if !outcome.Restored || outcome.Source != fixture.pack.Name() {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}

	restored, err := fixture.loose.Get(id)
	if err != nil {
		t.Fatalf("loose still unreadable: %v", err)
	}
	if !bytes.Equal(restored, payload) || blockstore.Sum(restored) != id {
		t.Fatal("restored plaintext identity differs")
	}

	locations := fixture.catalog.Locations(id, false)
	var looseRow *blockstore.Location
	for i := range locations {
		if locations[i].Kind == blockstore.LocationLoose {
			looseRow = &locations[i]
		}
	}
	if looseRow == nil || looseRow.Quarantined {
		t.Fatalf("loose location not returned to service: %+v", locations)
	}

	history := fixture.catalog.History(id)
	var sawQuarantine, sawRestore bool
	for _, event := range history {
		if event.Event == blockstore.EventQuarantined && event.LocationName == "loose" && event.Reason != "" {
			sawQuarantine = true
		}
		if event.Event == blockstore.EventLooseRestored {
			sawRestore = true
		}
	}
	if !sawQuarantine || !sawRestore {
		t.Fatalf("quarantine reason not traceable in history: %+v", history)
	}

	quarantinePath, err := fixture.loose.QuarantinePath(id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(quarantinePath); err != nil {
		t.Fatalf("corrupt bytes not preserved for forensics: %v", err)
	}
	if corruptBytes, err := os.ReadFile(quarantinePath); err == nil {
		if _, _, decodeErr := blockstore.Decode(corruptBytes, id); decodeErr == nil {
			t.Fatal("quarantined file unexpectedly decodes healthy")
		}
	}
}

// TestRepairReverifiesPackIdentityBeforeAnyWrite ensures a replica whose
// plaintext no longer matches the logical id cannot be used for restore, and
// that no loose/catalog mutation happened during the failed attempt.
func TestRepairReverifiesPackIdentityBeforeAnyWrite(t *testing.T) {
	payload := bytes.Repeat([]byte("identity-check/"), 128)
	fixture := newRepairFixture(t, payload)
	id := fixture.ids[0]
	corruptLoose(t, fixture.loose, id)

	evil := bytes.Repeat([]byte("different-bytes/"), 128)
	evilStore, err := blockstore.Open(filepath.Join(fixture.root, "evil"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := evilStore.Put(evil, blockstore.CodecZlib); err != nil {
		t.Fatal(err)
	}
	evilPath := filepath.Join(fixture.root, "evil-pack.cqpack")
	if _, err := blockstore.BuildPack(evilPath, evilStore, []blockstore.ID{blockstore.Sum(evil)}); err != nil {
		t.Fatal(err)
	}
	evilPack, err := blockstore.OpenPack(evilPath, evilPath+".index.json")
	if err != nil {
		t.Fatal(err)
	}
	namedEvil, err := NamedAlternate(evilPack.Name(), evilPack)
	if err != nil {
		t.Fatal(err)
	}
	repairer, err := NewRepairer(fixture.loose, fixture.catalog, []NamedReader{namedEvil}, nil)
	if err != nil {
		t.Fatal(err)
	}

	before := fixture.catalog.Snapshot().Revision
	if _, err := repairer.RestoreLoose(id); err == nil {
		t.Fatal("repair with wrong-identity pack must fail")
	}
	if fixture.catalog.Snapshot().Revision != before {
		t.Fatal("catalog mutated before replica identity was proven")
	}
	loosePath, _ := fixture.loose.LoosePath(id)
	if encoded, readErr := os.ReadFile(loosePath); readErr == nil {
		if _, _, decodeErr := blockstore.Decode(encoded, id); decodeErr == nil {
			t.Fatal("loose bytes changed despite failed verification")
		}
	}
}

// TestRepairRejectsTamperedPackIndex rewrites a healthy pack's index so it
// answers a different logical id from the same physical record. The record
// header carries the real id, so Decode must reject it before any write.
func TestRepairRejectsTamperedPackIndex(t *testing.T) {
	payload := bytes.Repeat([]byte("tamper-index/"), 128)
	fixture := newRepairFixture(t, payload)
	id := fixture.ids[0]
	corruptLoose(t, fixture.loose, id)

	indexBytes, err := os.ReadFile(fixture.packPath + ".index.json")
	if err != nil {
		t.Fatal(err)
	}
	var index blockstore.PackIndex
	if err := json.Unmarshal(indexBytes, &index); err != nil {
		t.Fatal(err)
	}
	realEntry := index.Entries[id]
	delete(index.Entries, id)
	index.Entries[blockstore.ID("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")] = realEntry
	tamperedIndexPath := filepath.Join(fixture.root, "packs", "tampered.index.json")
	tamperedBytes, err := json.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tamperedIndexPath, tamperedBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	tamperedPack, err := blockstore.OpenPack(fixture.packPath, tamperedIndexPath)
	if err != nil {
		t.Fatal(err)
	}
	named, err := NamedAlternate(tamperedPack.Name(), tamperedPack)
	if err != nil {
		t.Fatal(err)
	}
	repairer, err := NewRepairer(fixture.loose, fixture.catalog, []NamedReader{named}, nil)
	if err != nil {
		t.Fatal(err)
	}
	before := fixture.catalog.Snapshot().Revision
	if _, err := repairer.RestoreLoose(id); err == nil {
		t.Fatal("tampered index mapping must not restore the block")
	}
	if fixture.catalog.Snapshot().Revision != before {
		t.Fatal("catalog mutated on tampered-index failure")
	}
	if _, err := fixture.loose.Get(id); err == nil {
		t.Fatal("corrupt loose must remain in place after rejected restore")
	}
}

// TestRepairFailureOrderingKeepsReaderOnHealthyPack checks each failure
// boundary: the catalog is quarantined first and the loose row is only
// released after the loose bytes are durably published, so readers keep
// succeeding via the pack throughout.
func TestRepairFailureOrderingKeepsReaderOnHealthyPack(t *testing.T) {
	payload := bytes.Repeat([]byte("ordering/"), 512)

	cases := []struct {
		name string
		hook func(*phaseHook)
	}{
		{"quarantine-move", func(h *phaseHook) { h.failQuarantineMove = true }},
		{"before-loose-publish", func(h *phaseHook) { h.failLoosePublish = true }},
		{"before-catalog-restore", func(h *phaseHook) { h.failCatalogRestore = true }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Each subtest starts from its own corrupt-loose state.
			sub := newRepairFixture(t, payload)
			subID := sub.ids[0]
			corruptLoose(t, sub.loose, subID)
			reader := newFallbackReader(t, sub.loose, sub.pack)

			if data, err := reader.Get(subID); err != nil || !bytes.Equal(data, payload) {
				t.Fatalf("reader cannot use healthy pack: %v", err)
			}
			hook := &phaseHook{}
			tc.hook(hook)
			sub.loose.SetQuarantineHook(&storeQuarantineHook{fail: hook.failQuarantineMove})
			repairer := sub.newRepairer(t, hook)

			if _, err := repairer.RestoreLoose(subID); err == nil {
				t.Fatal("expected injected failure")
			}
			if data, err := reader.Get(subID); err != nil || !bytes.Equal(data, payload) {
				t.Fatalf("reader lost healthy pack path after failure: %v", err)
			}
			locations := sub.catalog.Locations(subID, true)
			var loose blockstore.Location
			for _, candidate := range locations {
				if candidate.Kind == blockstore.LocationLoose {
					loose = candidate
				}
			}
			if loose.Name == "" || !loose.Quarantined || loose.Reason == "" {
				t.Fatalf("loose location must stay quarantined with reason: %+v", locations)
			}

			// Retry without the injected failure: the idempotent sequence converges.
			sub.loose.SetQuarantineHook(nil)
			repairer = sub.newRepairer(t, nil)
			outcome, err := repairer.RestoreLoose(subID)
			if err != nil {
				t.Fatalf("retry repair failed: %v", err)
			}
			if data, err := sub.loose.Get(subID); err != nil || !bytes.Equal(data, payload) {
				t.Fatalf("loose not restored on retry: %v", err)
			}
			if !outcome.Restored {
				t.Fatalf("retry should report restored outcome: %+v", outcome)
			}
			healthy := sub.catalog.Locations(subID, false)
			var found bool
			for _, location := range healthy {
				if location.Kind == blockstore.LocationLoose && !location.Quarantined {
					found = true
				}
			}
			if !found {
				t.Fatal("loose row still quarantined after successful retry")
			}
			if data, err := reader.Get(subID); err != nil || !bytes.Equal(data, payload) {
				t.Fatalf("reader broken after retry: %v", err)
			}
		})
	}
}

// TestConcurrentRepairProducesSingleLoose proves per-block serialization:
// many goroutines repair one corrupt block, the loose publish happens once and
// every waiter observes the same healthy bytes and traceable history.
func TestConcurrentRepairProducesSingleLoose(t *testing.T) {
	payload := bytes.Repeat([]byte("concurrent/"), 400)
	fixture := newRepairFixture(t, payload)
	id := fixture.ids[0]
	corruptLoose(t, fixture.loose, id)

	const waiters = 8
	hook := &phaseHook{startPublish: make(chan struct{}), releasePublish: make(chan struct{})}
	repairer := fixture.newRepairer(t, hook)

	var wg sync.WaitGroup
	errs := make([]error, waiters)
	outcomes := make([]RestoreOutcome, waiters)
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			outcomes[index], errs[index] = repairer.RestoreLoose(id)
		}(i)
	}
	<-hook.startPublish
	close(hook.releasePublish)
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			t.Fatalf("concurrent repair failed: %v", err)
		}
	}
	created := 0
	restored := 0
	for _, outcome := range outcomes {
		if outcome.LooseCreated {
			created++
		}
		if outcome.Restored {
			restored++
		}
	}
	if created != 1 {
		t.Fatalf("expected exactly one loose publish, got %d", created)
	}
	if restored != 1 {
		t.Fatalf("only one waiter should perform the restore, got %d", restored)
	}
	if data, err := fixture.loose.Get(id); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("restored loose bytes wrong: %v", err)
	}
	events := fixture.catalog.History(id)
	var quarantineEvents, restoreEvents int
	for _, event := range events {
		switch event.Event {
		case blockstore.EventQuarantined:
			quarantineEvents++
		case blockstore.EventLooseRestored:
			restoreEvents++
		}
	}
	if quarantineEvents != 1 || restoreEvents != 1 {
		t.Fatalf("history must hold one quarantine and one restore event: %+v", events)
	}

	// A later repair on the already-healthy block is a no-op fast path.
	again, err := repairer.RestoreLoose(id)
	if err != nil {
		t.Fatal(err)
	}
	if !again.AlreadyHealthy || again.Restored {
		t.Fatalf("healthy block should take the no-op path: %+v", again)
	}
}

// TestRepairDoesNotChangeLogicalIdentityOrReferences confirms the repair path
// never rewrites the logical id and never touches reference counts.
func TestRepairDoesNotChangeLogicalIdentityOrReferences(t *testing.T) {
	payloads := [][]byte{
		bytes.Repeat([]byte("logical-a/"), 100),
		bytes.Repeat([]byte("logical-b/"), 100),
	}
	fixture := newRepairFixture(t, payloads...)
	ledger, err := refs.Open(filepath.Join(fixture.root, "refs.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate logical references: first block twice, second block once.
	ledgerCounts := map[blockstore.ID]int64{fixture.ids[0]: 2, fixture.ids[1]: 1}
	for id, count := range ledgerCounts {
		for i := int64(0); i < count; i++ {
			if err := ledger.ApplyPublish(nil, manifest.Object{
				Key: fmt.Sprintf("key-%d", i), Generation: manifest.Generation(fmt.Sprintf("gen-%s-%d", id, i)),
				Chunks: []manifest.ChunkRef{{BlockID: id, Length: 1}},
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	beforeEpoch := ledger.Snapshot().Epoch
	beforeCounts := ledger.Snapshot().Counts

	for _, id := range fixture.ids {
		corruptLoose(t, fixture.loose, id)
	}
	logicalBefore := append([]blockstore.ID(nil), fixture.ids...)
	repairer := fixture.newRepairer(t, nil)
	for _, id := range logicalBefore {
		if _, err := repairer.RestoreLoose(id); err != nil {
			t.Fatal(err)
		}
	}
	afterSnapshot := ledger.Snapshot()
	if afterSnapshot.Epoch != beforeEpoch {
		t.Fatalf("repair bumped ref ledger epoch: before=%d after=%d", beforeEpoch, afterSnapshot.Epoch)
	}
	for id, count := range beforeCounts {
		if afterSnapshot.Counts[id] != count {
			t.Fatalf("reference count for %s changed: before=%d after=%d", id, count, afterSnapshot.Counts[id])
		}
	}
	physicalAfter, err := fixture.loose.IDs()
	if err != nil {
		t.Fatal(err)
	}
	if len(physicalAfter) != len(logicalBefore) {
		t.Fatalf("physical replica count changed: before=%d after=%d", len(logicalBefore), len(physicalAfter))
	}
	afterSet := make(map[blockstore.ID]struct{}, len(physicalAfter))
	for _, id := range physicalAfter {
		afterSet[id] = struct{}{}
	}
	for _, id := range logicalBefore {
		if _, ok := afterSet[id]; !ok {
			t.Fatalf("logical id %s missing after repair; physical=%v", id, physicalAfter)
		}
		data, err := fixture.loose.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if blockstore.Sum(data) != id {
			t.Fatal("restored block no longer hashes to its logical id")
		}
	}
}

// TestRepairMissingLooseRebuildsFromPack covers the missing (not just corrupt)
// primary case and idempotent re-runs.
func TestRepairMissingLooseRebuildsFromPack(t *testing.T) {
	payload := bytes.Repeat([]byte("missing/"), 200)
	fixture := newRepairFixture(t, payload)
	id := fixture.ids[0]
	removeLoose(t, fixture.loose, id)

	repairer := fixture.newRepairer(t, nil)
	outcome, err := repairer.RestoreLoose(id)
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.Restored || outcome.QuarantinedPath == "" {
		t.Fatalf("missing-block restore outcome wrong: %+v", outcome)
	}
	data, err := fixture.loose.Get(id)
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("rebuilt loose bytes wrong: %v", err)
	}
	second, err := repairer.RestoreLoose(id)
	if err != nil || !second.AlreadyHealthy {
		t.Fatalf("second run should be a no-op: %+v %v", second, err)
	}
}

// TestRepairCrashBetweenLoosePublishAndCatalogRelease reproduces the window
// where the healthy loose bytes are durable but the catalog still shows the
// loose row quarantined. A retry must only finish the catalog transition: it
// must not move the healthy file away or publish a second copy.
func TestRepairCrashBetweenLoosePublishAndCatalogRelease(t *testing.T) {
	payload := bytes.Repeat([]byte("crash-window/"), 200)
	fixture := newRepairFixture(t, payload)
	id := fixture.ids[0]

	// Recreate the post-phase-3 state directly: healthy loose bytes on disk,
	// catalog loose row still quarantined with the original reason.
	if err := fixture.catalog.RecordQuarantine(id, "loose", "simulated crash before catalog release"); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.loose.Get(id); err != nil {
		t.Fatalf("loose bytes should already be healthy: %v", err)
	}
	loosePath, err := fixture.loose.LoosePath(id)
	if err != nil {
		t.Fatal(err)
	}
	healthyInfo, err := os.Stat(loosePath)
	if err != nil {
		t.Fatal(err)
	}
	revisionBefore := fixture.catalog.Snapshot().Revision

	repairer := fixture.newRepairer(t, nil)
	outcome, err := repairer.RestoreLoose(id)
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.Restored || outcome.LooseCreated || outcome.QuarantinedPath != "" {
		t.Fatalf("retry must only finish catalog work: %+v", outcome)
	}
	if info, err := os.Stat(loosePath); err != nil || !info.ModTime().Equal(healthyInfo.ModTime()) {
		t.Fatal("healthy loose file was rewritten during catalog-only recovery")
	}
	quarantinePath, _ := fixture.loose.QuarantinePath(id)
	if _, err := os.Stat(quarantinePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("healthy bytes must not be moved into quarantine on recovery")
	}
	if fixture.catalog.Snapshot().Revision == revisionBefore {
		t.Fatal("catalog release revision expected to advance")
	}
	locations := fixture.catalog.Locations(id, false)
	for _, location := range locations {
		if location.Kind == blockstore.LocationLoose && location.Quarantined {
			t.Fatal("loose row still quarantined after recovery")
		}
	}
	events := fixture.catalog.History(id)
	var reasons []string
	for _, event := range events {
		reasons = append(reasons, event.Reason)
	}
	if !contains(reasons, "simulated crash before catalog release") {
		t.Fatalf("original quarantine reason lost: %v", reasons)
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// TestRepairWithoutHealthyAlternateFailsClosed ensures a block with no
// verified replica is never fabricated and stays unavailable.
func TestRepairWithoutHealthyAlternateFailsClosed(t *testing.T) {
	payload := bytes.Repeat([]byte("no-replica/"), 64)
	fixture := newRepairFixture(t, payload)
	id := fixture.ids[0]
	corruptLoose(t, fixture.loose, id)
	repairer, err := NewRepairer(fixture.loose, fixture.catalog, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repairer.RestoreLoose(id); err == nil {
		t.Fatal("repair without alternates must fail")
	}
	if _, err := fixture.loose.Get(id); err == nil {
		t.Fatal("corrupt loose must not be reported healthy after failed repair")
	}
}

// TestPlanRepairAndRestorePlanIntegration checks the plan-driven entry point.
func TestPlanRepairAndRestorePlanIntegration(t *testing.T) {
	fixture := newRepairFixture(t,
		bytes.Repeat([]byte("plan-a/"), 90),
		bytes.Repeat([]byte("plan-b/"), 90),
	)
	corruptLoose(t, fixture.loose, fixture.ids[0])
	removeLoose(t, fixture.loose, fixture.ids[1])

	plan := PlanRepair(fixture.ids, fixture.loose, []NamedReader{fixture.alternate(t)})
	if len(plan.Items) != 2 {
		t.Fatalf("expected two plan items, got %d", len(plan.Items))
	}
	for _, item := range plan.Items {
		if item.Action != RepairRestoreLoose {
			t.Fatalf("unexpected plan action: %+v", item)
		}
	}
	repairer := fixture.newRepairer(t, nil)
	receipt, err := repairer.RestorePlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.Applied) != 2 || len(receipt.Failed) != 0 {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	for _, id := range fixture.ids {
		if _, err := fixture.loose.Get(id); err != nil {
			t.Fatalf("planned restore did not repair %s: %v", id, err)
		}
	}
}

type phaseHook struct {
	failQuarantineMove bool
	failLoosePublish   bool
	failCatalogRestore bool
	startPublish       chan struct{}
	releasePublish     chan struct{}
	publishOnce        sync.Once
}

func (h *phaseHook) AfterAlternateVerified(blockstore.ID) error { return nil }

func (h *phaseHook) BeforeLoosePublish(blockstore.ID) error {
	if h.startPublish != nil {
		h.publishOnce.Do(func() { close(h.startPublish) })
		<-h.releasePublish
	}
	if h.failLoosePublish {
		return errors.New("injected loose publish failure")
	}
	return nil
}

func (h *phaseHook) BeforeCatalogRestore(blockstore.ID) error {
	if h.failCatalogRestore {
		return errors.New("injected catalog restore failure")
	}
	return nil
}

type storeQuarantineHook struct{ fail bool }

func (h *storeQuarantineHook) BeforeQuarantineMove(blockstore.ID, string, string) error {
	if h.fail {
		return fmt.Errorf("injected quarantine move failure")
	}
	return nil
}
