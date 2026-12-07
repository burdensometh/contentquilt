package contentquilt_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	"contentquilt"
	"contentquilt/blockstore"
	"contentquilt/commit"
	"contentquilt/manifest"
	"contentquilt/refs"
	"contentquilt/verify"
)

// cqOptions mirrors the deterministic chunking contract used by the package's
// own tests.
func cqOptions() contentquilt.Options {
	options := contentquilt.DefaultOptions()
	options.Chunking.Min = 64
	options.Chunking.Average = 128
	options.Chunking.Max = 512
	options.Chunking.Seed = 42
	return options
}

func cqPayload(seed string, repeats int) []byte {
	return bytes.Repeat([]byte(seed), repeats)
}

// cqAssertAgreement verifies the core invariant: for every current key, the
// ledger counts exactly equal the block references of the current manifest
// generation.
func cqAssertAgreement(t *testing.T, repo *contentquilt.Repository) {
	t.Helper()
	objects, err := repo.Manifests().ListCurrent(false)
	if err != nil {
		t.Fatalf("ListCurrent: %v", err)
	}
	snapshot := repo.References().Snapshot()
	want := make(map[blockstore.ID]int64)
	for _, object := range objects {
		if object.Deleted {
			continue
		}
		for _, ref := range object.Chunks {
			want[ref.BlockID]++
		}
	}
	for id, expected := range want {
		if snapshot.Counts[id] != expected {
			t.Fatalf("ledger count for %s = %d, want %d (counts=%v)", id, snapshot.Counts[id], expected, snapshot.Counts)
		}
	}
	for id, actual := range snapshot.Counts {
		if actual > 0 && want[id] != actual {
			t.Fatalf("ledger retains %s=%d but current manifests derive %d (counts=%v)", id, actual, want[id], snapshot.Counts)
		}
	}
}

func cqReadCurrent(t *testing.T, repo *contentquilt.Repository, key string) []byte {
	t.Helper()
	handle, err := repo.OpenObject(key, "")
	if err != nil {
		t.Fatalf("OpenObject %s: %v", key, err)
	}
	got, _, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll %s: %v", key, err)
	}
	return got
}

func cqLoadRecord(t *testing.T, repo *contentquilt.Repository, id string) commit.Record {
	t.Helper()
	journal, err := repo.CommitJournal()
	if err != nil {
		t.Fatalf("CommitJournal: %v", err)
	}
	record, err := journal.Load(id)
	if err != nil {
		t.Fatalf("Load commit %s: %v", id, err)
	}
	return record
}

type cqFailAfterManifestWriteHook struct {
	manifest.NoopHook
	failAt int
	calls  int
	err    error
}

func (h *cqFailAfterManifestWriteHook) AfterManifestWrite(manifest.Object) error {
	h.calls++
	if h.calls == h.failAt {
		return h.err
	}
	return nil
}

type cqFailBeforePointerRenameHook struct {
	manifest.NoopHook
	failAt int
	calls  int
	err    error
}

func (h *cqFailBeforePointerRenameHook) BeforePointerRename(manifest.Object, string, string) error {
	h.calls++
	if h.calls == h.failAt {
		return h.err
	}
	return nil
}

// cqRenameThenFailPointerHook performs the pointer rename itself and then
// returns an error, reproducing the crash window where the pointer is already
// at the new generation but the journal state was never advanced to pointer.
type cqRenameThenFailPointerHook struct {
	manifest.NoopHook
	calls int
	err   error
}

func (h *cqRenameThenFailPointerHook) BeforePointerRename(_ manifest.Object, temporary, final string) error {
	h.calls++
	if h.calls == 1 {
		if err := os.Rename(temporary, final); err != nil {
			return err
		}
		return h.err
	}
	return nil
}

type cqArmedRefsHook struct {
	refs.NoopHook
	mu    sync.Mutex
	armed bool
	fired bool
	err   error
}

func (h *cqArmedRefsHook) BeforeLedgerPersist(refs.Snapshot) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.armed && !h.fired {
		h.fired = true
		return h.err
	}
	return nil
}

func (h *cqArmedRefsHook) Arm() {
	h.mu.Lock()
	h.armed = true
	h.mu.Unlock()
}

// TestCqCommitThreeWayAgreementAndIdempotentReplay covers acceptance 1 and the
// clean-replay half of acceptance 3: a successful receipt means current
// pointer, immutable manifest and reference ledger name/count the same
// generation, and repeating the same commit returns the same receipt without
// touching the ledger.
func TestCqCommitThreeWayAgreementAndIdempotentReplay(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := cqPayload("three-way-agreement-payload/", 300)
	first, err := repo.Put("key", bytes.NewReader(payload), contentquilt.PutOptions{CommitID: "cq-fixed-token-1"})
	if err != nil {
		t.Fatal(err)
	}
	if first.CommitID != "cq-fixed-token-1" || first.Generation == "" {
		t.Fatalf("bad receipt: %+v", first)
	}
	pointer, err := repo.Manifests().Current("key")
	if err != nil {
		t.Fatal(err)
	}
	if pointer.Generation != first.Generation {
		t.Fatalf("current %s != receipt generation %s", pointer.Generation, first.Generation)
	}
	object, err := repo.Manifests().Get("key", first.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if object.RootDigest == "" || len(object.Chunks) == 0 {
		t.Fatalf("manifest incomplete: %+v", object)
	}
	cqAssertAgreement(t, repo)
	if got := cqReadCurrent(t, repo, "key"); !bytes.Equal(got, payload) {
		t.Fatal("read bytes differ")
	}

	epochBefore := repo.References().Snapshot().Epoch
	// Same explicit commit token: exact replay, no new generation, no ledger
	// mutation.
	replay, err := repo.Put("key", bytes.NewReader(payload), contentquilt.PutOptions{CommitID: "cq-fixed-token-1"})
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed || replay.Generation != first.Generation {
		t.Fatalf("replay = %+v, want replayed same generation %s", replay, first.Generation)
	}
	if epochAfter := repo.References().Snapshot().Epoch; epochAfter != epochBefore {
		t.Fatalf("replay mutated ledger epoch %d -> %d", epochBefore, epochAfter)
	}
	cqAssertAgreement(t, repo)

	// A submission without a token gets a stable key+profile+content id: repeating
	// the exact same bytes replays the original generation instead of chaining a
	// new timestamped generation and adding references again.
	derivedPayload := cqPayload("derived-content-id-repeat-payload/", 260)
	derivedFirst, err := repo.Put("derived-key", bytes.NewReader(derivedPayload), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if derivedFirst.Replayed || derivedFirst.CommitID == "" {
		t.Fatalf("first derived put should be a fresh commit: %+v", derivedFirst)
	}
	derivedRepeat, err := repo.Put("derived-key", bytes.NewReader(derivedPayload), contentquilt.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !derivedRepeat.Replayed || derivedRepeat.Generation != derivedFirst.Generation || derivedRepeat.CommitID != derivedFirst.CommitID {
		t.Fatalf("derived repeat = %+v, want replay of %s (%s)", derivedRepeat, derivedFirst.Generation, derivedFirst.CommitID)
	}
	cqAssertAgreement(t, repo)
	if got := cqReadCurrent(t, repo, "derived-key"); !bytes.Equal(got, derivedPayload) {
		t.Fatal("derived-key bytes differ")
	}
}

// TestCqManifestWriteFailureReopenCompletesOriginalGeneration covers
// acceptance 2 at the manifest-write boundary: the failure leaves current on
// the old generation and a prepared journal record; reopening completes the
// ORIGINAL generation (not a fresh one) and all three layers converge.
func TestCqManifestWriteFailureReopenCompletesOriginalGeneration(t *testing.T) {
	dir := t.TempDir()
	seed, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	oldPayload := cqPayload("old-generation-before-manifest-fault/", 300)
	base, err := seed.Put("key", bytes.NewReader(oldPayload), contentquilt.PutOptions{CommitID: "seed"})
	if err != nil {
		t.Fatal(err)
	}
	baseGen := base.Generation

	hook := &cqFailAfterManifestWriteHook{failAt: 1, err: errors.New("injected after-manifest-write failure")}
	faultyOptions := cqOptions()
	faultyOptions.ManifestHook = hook
	faulty, err := contentquilt.Open(dir, faultyOptions)
	if err != nil {
		t.Fatal(err)
	}
	newPayload := cqPayload("new-generation-manifest-fault/", 300)
	const commitID = "manifest-fault-commit"
	_, putErr := faulty.Put("key", bytes.NewReader(newPayload), contentquilt.PutOptions{
		ExpectedCurrent: baseGen,
		CommitID:        commitID,
	})
	if putErr == nil || !errors.Is(putErr, hook.err) {
		t.Fatalf("want injected hook error, got %v", putErr)
	}

	// Half state is unambiguous: pointer still names the old generation.
	pointer, err := faulty.Manifests().Current("key")
	if err != nil {
		t.Fatal(err)
	}
	if pointer.Generation != baseGen {
		t.Fatalf("after manifest-write fault current = %s, want old %s", pointer.Generation, baseGen)
	}
	record := cqLoadRecord(t, faulty, commitID)
	if record.State != "prepared" {
		t.Fatalf("record state = %s, want prepared", record.State)
	}
	originalGen := record.New.Generation
	if _, err := faulty.Manifests().Get("key", originalGen); err != nil {
		t.Fatalf("immutable manifest should already be durable: %v", err)
	}

	// Reopen with clean hooks: Open's recovery must finish the original gen.
	reopened, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatalf("reopen recovery failed: %v", err)
	}
	pointer, err = reopened.Manifests().Current("key")
	if err != nil {
		t.Fatal(err)
	}
	if pointer.Generation != originalGen {
		t.Fatalf("recovery current = %s, want original %s", pointer.Generation, originalGen)
	}
	done := cqLoadRecord(t, reopened, commitID)
	if done.State != "done" || done.Receipt == nil || done.Receipt.Generation != originalGen {
		t.Fatalf("recovered record not done: %+v", done)
	}
	cqAssertAgreement(t, reopened)
	if got := cqReadCurrent(t, reopened, "key"); !bytes.Equal(got, newPayload) {
		t.Fatal("recovered generation bytes differ")
	}
	// GC must not touch any block of the completed generation.
	if _, err := reopened.Collect(); err != nil {
		t.Fatalf("collect after recovery: %v", err)
	}
	if got := cqReadCurrent(t, reopened, "key"); !bytes.Equal(got, newPayload) {
		t.Fatal("post-GC read differs")
	}
}

// TestCqPointerRenameFailureSameCommitRetryResumes covers the pointer boundary
// and acceptance 3: retrying the same commit id after the rename hook fails
// resumes the same generation and applies the reference delta exactly once.
func TestCqPointerRenameFailureSameCommitRetryResumes(t *testing.T) {
	dir := t.TempDir()
	seed, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	oldPayload := cqPayload("old-before-pointer-fault/", 250)
	base, err := seed.Put("key", bytes.NewReader(oldPayload), contentquilt.PutOptions{CommitID: "seed"})
	if err != nil {
		t.Fatal(err)
	}

	hook := &cqFailBeforePointerRenameHook{failAt: 1, err: errors.New("injected before-pointer-rename failure")}
	options := cqOptions()
	options.ManifestHook = hook
	repo, err := contentquilt.Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	newPayload := cqPayload("new-pointer-fault-resume/", 250)
	const commitID = "pointer-fault-commit"
	if _, err := repo.Put("key", bytes.NewReader(newPayload), contentquilt.PutOptions{
		ExpectedCurrent: base.Generation,
		CommitID:        commitID,
	}); err == nil || !errors.Is(err, hook.err) {
		t.Fatalf("want injected hook error, got %v", err)
	}
	record := cqLoadRecord(t, repo, commitID)
	if record.State != "manifest" {
		t.Fatalf("state = %s want manifest", record.State)
	}
	originalGen := record.New.Generation
	if cur, _ := repo.Manifests().Current("key"); cur.Generation != base.Generation {
		t.Fatalf("pointer moved before rename fault: %s", cur.Generation)
	}

	// Repeat the SAME submission in the SAME process; the armed fault is spent.
	retry, err := repo.Put("key", bytes.NewReader(newPayload), contentquilt.PutOptions{
		ExpectedCurrent: base.Generation,
		CommitID:        commitID,
	})
	if err != nil {
		t.Fatalf("same-commit retry failed: %v", err)
	}
	if retry.Generation != originalGen {
		t.Fatalf("retry generation %s != original %s (a fresh generation was created)", retry.Generation, originalGen)
	}
	if hook.calls < 2 {
		t.Fatalf("expected pointer hook redrive, calls=%d", hook.calls)
	}
	cqAssertAgreement(t, repo)
	snapshot := repo.References().Snapshot()
	if _, marked := snapshot.AppliedCommits[commitID]; !marked {
		t.Fatal("commit marker missing after resume")
	}
	if got := cqReadCurrent(t, repo, "key"); !bytes.Equal(got, newPayload) {
		t.Fatal("resumed bytes differ")
	}

	// A fresh reopen stays convergent and does not re-apply anything.
	reopened, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	cqAssertAgreement(t, reopened)
	if got := cqReadCurrent(t, reopened, "key"); !bytes.Equal(got, newPayload) {
		t.Fatal("reopened bytes differ")
	}
}

// TestCqPointerRenamedBeforeJournalStateReopenCompletes reproduces the narrow
// crash window after the current pointer rename succeeded but before the
// journal record advanced to "pointer". Reopen must recognize the pointer already
// names the original generation (idempotent shortcut), apply the ledger delta
// once and finish the same generation.
func TestCqPointerRenamedBeforeJournalStateReopenCompletes(t *testing.T) {
	dir := t.TempDir()
	seed, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	oldPayload := cqPayload("old-before-rename-window/", 220)
	base, err := seed.Put("key", bytes.NewReader(oldPayload), contentquilt.PutOptions{CommitID: "seed"})
	if err != nil {
		t.Fatal(err)
	}

	hook := &cqRenameThenFailPointerHook{err: errors.New("crash after pointer rename")}
	options := cqOptions()
	options.ManifestHook = hook
	faulty, err := contentquilt.Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	newPayload := cqPayload("new-rename-window-recovery/", 220)
	const commitID = "rename-window-commit"
	_, putErr := faulty.Put("key", bytes.NewReader(newPayload), contentquilt.PutOptions{
		ExpectedCurrent: base.Generation,
		CommitID:        commitID,
	})
	if putErr == nil || !errors.Is(putErr, hook.err) {
		t.Fatalf("want rename-then-fail error, got %v", putErr)
	}
	record := cqLoadRecord(t, faulty, commitID)
	if record.State != commit.StateManifest {
		t.Fatalf("record state = %s want manifest (journal not advanced)", record.State)
	}
	originalGen := record.New.Generation
	current, err := faulty.Manifests().Current("key")
	if err != nil {
		t.Fatal(err)
	}
	if current.Generation != originalGen {
		t.Fatalf("pointer should already be at original gen %s, got %s", originalGen, current.Generation)
	}
	// Ledger has not applied the new delta yet.
	beforeRecovery := faulty.References().Snapshot()
	for _, ref := range record.New.Chunks {
		if cqCountIn(*record.Old, ref.BlockID) == 0 && beforeRecovery.Counts[ref.BlockID] != 0 {
			t.Fatalf("new-only block counted before recovery: %s", ref.BlockID)
		}
	}

	reopened, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	cqAssertAgreement(t, reopened)
	done := cqLoadRecord(t, reopened, commitID)
	if done.State != commit.StateDone || done.Receipt == nil || done.Receipt.Generation != originalGen {
		t.Fatalf("record not completed to original gen: %+v", done)
	}
	snapshot := reopened.References().Snapshot()
	if _, marked := snapshot.AppliedCommits[commitID]; !marked {
		t.Fatal("exactly-once marker missing")
	}
	newObject, err := reopened.Manifests().Get("key", originalGen)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range newObject.Chunks {
		if snapshot.Counts[ref.BlockID] != cqCountIn(newObject, ref.BlockID) {
			t.Fatalf("count %s=%d want %d", ref.BlockID, snapshot.Counts[ref.BlockID], cqCountIn(newObject, ref.BlockID))
		}
	}
	if got := cqReadCurrent(t, reopened, "key"); !bytes.Equal(got, newPayload) {
		t.Fatal("recovered bytes differ")
	}
}

// TestCqRefsFailureReopenCompletesExactlyOnce is the headline half-commit case:
// pointer and manifest already name the new generation while the ledger update
// failed. Reopening completes the original commit with exactly one delta; the
// repeated drive is a no-op thanks to the commit marker.
func TestCqRefsFailureReopenCompletesExactlyOnce(t *testing.T) {
	dir := t.TempDir()
	seed, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	oldPayload := cqPayload("old-before-refs-fault/", 250)
	base, err := seed.Put("key", bytes.NewReader(oldPayload), contentquilt.PutOptions{CommitID: "seed"})
	if err != nil {
		t.Fatal(err)
	}
	oldObject, err := seed.Manifests().Get("key", base.Generation)
	if err != nil {
		t.Fatal(err)
	}

	hook := &cqArmedRefsHook{err: errors.New("injected ledger persist failure")}
	options := cqOptions()
	options.RefsHook = hook
	faulty, err := contentquilt.Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	newPayload := cqPayload("new-refs-recovery-generation/", 250)
	const commitID = "refs-fault-commit"
	hook.Arm()
	_, putErr := faulty.Put("key", bytes.NewReader(newPayload), contentquilt.PutOptions{
		ExpectedCurrent: base.Generation,
		CommitID:        commitID,
	})
	if putErr == nil {
		t.Fatal("expected refs persist failure")
	}

	// The dangerous half-commit is on disk/in memory: current points at the new
	// generation, the ledger still counts the old one.
	current, err := faulty.Manifests().Current("key")
	if err != nil {
		t.Fatal(err)
	}
	record := cqLoadRecord(t, faulty, commitID)
	originalGen := record.New.Generation
	if current.Generation != originalGen {
		t.Fatalf("current %s != new gen %s", current.Generation, originalGen)
	}
	if record.State != "pointer" {
		t.Fatalf("record state = %s want pointer", record.State)
	}
	halfSnapshot := faulty.References().Snapshot()
	for _, ref := range record.New.Chunks {
		if cqCountIn(oldObject, ref.BlockID) == 0 && halfSnapshot.Counts[ref.BlockID] != 0 {
			t.Fatalf("new-only block %s already counted %d before recovery", ref.BlockID, halfSnapshot.Counts[ref.BlockID])
		}
	}

	// Reopen clean: recovery finishes the refs step of the original generation.
	reopened, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatalf("reopen after refs failure: %v", err)
	}
	cqAssertAgreement(t, reopened)
	done := cqLoadRecord(t, reopened, commitID)
	if done.State != "done" || done.Receipt.Generation != originalGen {
		t.Fatalf("commit not completed: %+v", done)
	}
	snapshot := reopened.References().Snapshot()
	if _, marked := snapshot.AppliedCommits[commitID]; !marked {
		t.Fatal("exactly-once marker missing")
	}
	newObject, err := reopened.Manifests().Get("key", originalGen)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range newObject.Chunks {
		if snapshot.Counts[ref.BlockID] != cqCountIn(newObject, ref.BlockID) {
			t.Fatalf("count for %s = %d want %d", ref.BlockID, snapshot.Counts[ref.BlockID], cqCountIn(newObject, ref.BlockID))
		}
	}
	// Direct redrive of the same commit must not change counts or epoch.
	epochBefore := snapshot.Epoch
	if err := reopened.References().ApplyCommit(commitID, &oldObject, newObject); err != nil {
		t.Fatal(err)
	}
	if after := reopened.References().Snapshot(); after.Epoch != epochBefore {
		t.Fatalf("marker redrive bumped epoch %d -> %d", epochBefore, after.Epoch)
	}
	if got := cqReadCurrent(t, reopened, "key"); !bytes.Equal(got, newPayload) {
		t.Fatal("recovered bytes differ")
	}
	sweep, err := reopened.Collect()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range sweep.Deleted {
		for _, ref := range newObject.Chunks {
			if ref.BlockID == id {
				t.Fatalf("GC deleted recovered live block %s", id)
			}
		}
	}
	if got := cqReadCurrent(t, reopened, "key"); !bytes.Equal(got, newPayload) {
		t.Fatal("post-GC bytes differ")
	}
}

func cqCountIn(object manifest.Object, id blockstore.ID) int64 {
	var n int64
	for _, ref := range object.Chunks {
		if ref.BlockID == id {
			n++
		}
	}
	return n
}

// TestCqConcurrentConditionalWritesSingleWinnerAndGC covers acceptance 4:
// N concurrent conditional writes to one key have exactly one winner; every
// loser is conflicted, its journal record aborted and its unpublished manifest
// removed; the ledger never counts loser blocks; subsequent GC reclaims all
// orphaned blocks while the winner stays readable and the audit is clean.
func TestCqConcurrentConditionalWritesSingleWinnerAndGC(t *testing.T) {
	const n = 16
	dir := t.TempDir()
	repo, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	basePayload := cqPayload("cq-race-base-generation-pattern/", 400)
	base, err := repo.Put("race", bytes.NewReader(basePayload), contentquilt.PutOptions{CommitID: "race-base"})
	if err != nil {
		t.Fatal(err)
	}
	baseGen := base.Generation

	payloads := make([][]byte, n)
	for i := 0; i < n; i++ {
		payloads[i] = append([]byte(fmt.Sprintf("cq-race-version-%02d-unique-marker-", i)),
			bytes.Repeat([]byte(fmt.Sprintf("v%02d-distinct-block-pattern/", i)), 300)...)
	}

	var wg sync.WaitGroup
	errs := make([]error, n)
	receipts := make([]contentquilt.PutReceipt, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			receipts[i], errs[i] = repo.Put("race", bytes.NewReader(payloads[i]), contentquilt.PutOptions{
				ExpectedCurrent: baseGen,
			})
		}(i)
	}
	wg.Wait()

	winners, conflicts, winnerIdx := 0, 0, -1
	for i, err := range errs {
		switch {
		case err == nil:
			winners++
			winnerIdx = i
		case errors.Is(err, manifest.ErrConflict):
			conflicts++
		default:
			t.Fatalf("goroutine %d returned unexpected error: %v", i, err)
		}
	}
	if winners != 1 || conflicts != n-1 || winnerIdx < 0 {
		t.Fatalf("race outcome winners=%d conflicts=%d winnerIdx=%d", winners, conflicts, winnerIdx)
	}
	winnerGen := receipts[winnerIdx].Generation

	if outcomes, err := repo.RecoverCommits(); err != nil {
		t.Fatalf("post-race recovery: %v", err)
	} else if len(outcomes) != 0 {
		t.Fatalf("no pending records expected after serialized race, got %+v", outcomes)
	}
	pointer, err := repo.Manifests().Current("race")
	if err != nil {
		t.Fatal(err)
	}
	if pointer.Generation != winnerGen {
		t.Fatalf("current %s != winner %s", pointer.Generation, winnerGen)
	}
	cqAssertAgreement(t, repo)

	objects, err := repo.Manifests().ListCurrent(false)
	if err != nil {
		t.Fatal(err)
	}
	auditor, err := verify.New(repo.Blocks(), repo.Reader())
	if err != nil {
		t.Fatal(err)
	}
	auditReport, err := auditor.Audit(objects, repo.References().Snapshot(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(auditReport.Issues) != 0 {
		t.Fatalf("audit found issues after race:\n%+v", auditReport.Issues)
	}
	if got := cqReadCurrent(t, repo, "race"); !bytes.Equal(got, payloads[winnerIdx]) {
		t.Fatal("winner bytes differ")
	}

	// Reopen must keep the winner and converge (loser records are terminal
	// aborted and skipped).
	reopened, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	cqAssertAgreement(t, reopened)
	if got := cqReadCurrent(t, reopened, "race"); !bytes.Equal(got, payloads[winnerIdx]) {
		t.Fatal("winner bytes differ after reopen")
	}

	// GC plans from the authoritative ledger and reclaims every unreferenced
	// block: superseded base blocks plus all loser-unique blocks.
	sweep, err := reopened.Collect()
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if len(sweep.Deleted) == 0 {
		t.Fatal("expected loser/superseded blocks to be reclaimable")
	}
	winnerObject, err := reopened.Manifests().Get("race", "")
	if err != nil {
		t.Fatal(err)
	}
	live := make(map[blockstore.ID]struct{}, len(winnerObject.Chunks))
	for _, ref := range winnerObject.Chunks {
		live[ref.BlockID] = struct{}{}
	}
	for _, id := range sweep.Deleted {
		if _, ok := live[id]; ok {
			t.Fatalf("GC deleted a block referenced by the winning generation: %s", id)
		}
	}
	if got := cqReadCurrent(t, reopened, "race"); !bytes.Equal(got, payloads[winnerIdx]) {
		t.Fatal("winner bytes destroyed by GC")
	}
	// A second GC has nothing live to delete and stays clean.
	second, err := reopened.Collect()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range second.Deleted {
		if _, ok := live[id]; ok {
			t.Fatalf("second GC deleted live block %s", id)
		}
	}
}

// TestCqRequireMissingConditionalWrite is the RequireMissing variant of the CAS
// contract.
func TestCqRequireMissingConditionalWrite(t *testing.T) {
	repo, err := contentquilt.Open(t.TempDir(), cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := cqPayload("require-missing-key/", 120)
	if _, err := repo.Put("fresh", bytes.NewReader(payload), contentquilt.PutOptions{RequireMissing: true, CommitID: "first"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Put("fresh", bytes.NewReader(payload), contentquilt.PutOptions{RequireMissing: true, CommitID: "second"}); !errors.Is(err, manifest.ErrConflict) {
		t.Fatalf("second RequireMissing put: want ErrConflict, got %v", err)
	}
	cqAssertAgreement(t, repo)
}

// TestCqDeleteCommitConvergesAndIsIdempotent covers the tombstone path through
// the same journal machinery and GC of the deleted generation's blocks.
func TestCqDeleteCommitConvergesAndIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	repo, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	payload := cqPayload("delete-commit-payload/", 250)
	put, err := repo.Put("gone", bytes.NewReader(payload), contentquilt.PutOptions{CommitID: "put-gone"})
	if err != nil {
		t.Fatal(err)
	}
	object, err := repo.Manifests().Get("gone", put.Generation)
	if err != nil {
		t.Fatal(err)
	}
	del, err := repo.Delete("gone", put.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if !del.Deleted || del.Generation == put.Generation {
		t.Fatalf("bad delete receipt: %+v", del)
	}
	cqAssertAgreement(t, repo)
	snapshot := repo.References().Snapshot()
	for _, ref := range object.Chunks {
		if snapshot.Counts[ref.BlockID] != 0 {
			t.Fatalf("deleted generation block %s still counted %d", ref.BlockID, snapshot.Counts[ref.BlockID])
		}
	}
	// Repeating delete is an idempotent no-op returning the same tombstone.
	again, err := repo.Delete("gone", "")
	if err != nil {
		t.Fatal(err)
	}
	if again.Generation != del.Generation || !again.Deleted {
		t.Fatalf("repeat delete = %+v want same tombstone %s", again, del.Generation)
	}
	// Reopen + GC reclaims the deleted blocks; opening the key fails as missing.
	reopened, err := contentquilt.Open(dir, cqOptions())
	if err != nil {
		t.Fatal(err)
	}
	sweep, err := reopened.Collect()
	if err != nil {
		t.Fatal(err)
	}
	if len(sweep.Deleted) == 0 {
		t.Fatal("deleted object blocks should be GC candidates")
	}
	if _, err := reopened.OpenObject("gone", ""); !errors.Is(err, manifest.ErrNotFound) {
		t.Fatalf("open deleted key: want ErrNotFound, got %v", err)
	}
}
