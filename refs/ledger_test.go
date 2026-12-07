package refs

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"contentquilt/blockstore"
	"contentquilt/manifest"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func leaseObject(key string, generation manifest.Generation, blocks ...blockstore.ID) manifest.Object {
	var chunks []manifest.ChunkRef
	var offset int64
	for i, id := range blocks {
		chunks = append(chunks, manifest.ChunkRef{Ordinal: i, Offset: offset, Length: 16, BlockID: id})
		offset += 16
	}
	return manifest.Object{Key: key, Generation: generation, Chunks: chunks}
}

type deleteFunc func(blockstore.ID) error

func (f deleteFunc) Delete(id blockstore.ID) error { return f(id) }

func openTestLedger(t *testing.T, clock Clock) *Ledger {
	t.Helper()
	ledger, err := Open(filepath.Join(t.TempDir(), "ledger.json"), clock)
	if err != nil {
		t.Fatal(err)
	}
	return ledger
}

func TestLeaseOwnershipGuardsRenewAndRelease(t *testing.T) {
	clock := newFakeClock()
	ledger := openTestLedger(t, clock)
	object := leaseObject("alpha", "gen-1", "block-a")
	lease, err := ledger.Acquire("reader-1", "alpha", object, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Owner == "" {
		t.Fatal("acquire must mint an ownership token")
	}
	if _, err := ledger.Renew("reader-1", "someone-else", time.Hour); !errors.Is(err, ErrLeaseOwnership) {
		t.Fatalf("renew with foreign token: got %v", err)
	}
	if _, err := ledger.Renew("reader-1", "", time.Hour); !errors.Is(err, ErrLeaseOwnership) {
		t.Fatalf("renew without token: got %v", err)
	}
	if err := ledger.Release("reader-1", "someone-else"); !errors.Is(err, ErrLeaseOwnership) {
		t.Fatalf("release with foreign token: got %v", err)
	}
	if err := ledger.Release("reader-1", ""); !errors.Is(err, ErrLeaseOwnership) {
		t.Fatalf("release without token: got %v", err)
	}
	if _, ok := ledger.Snapshot().Leases["reader-1"]; !ok {
		t.Fatal("rejected renew/release must not disturb the lease")
	}
	renewed, err := ledger.Renew("reader-1", lease.Owner, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if want := clock.Now().Add(2 * time.Hour); !renewed.ExpiresAt.Equal(want) {
		t.Fatalf("renewed deadline = %s, want %s", renewed.ExpiresAt, want)
	}
	if err := ledger.Release("reader-1", lease.Owner); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Release("reader-1", lease.Owner); err != nil {
		t.Fatal("release must stay idempotent once the lease is gone")
	}
	if _, ok := ledger.Snapshot().Leases["reader-1"]; ok {
		t.Fatal("lease survived owner release")
	}
}

func TestLeaseExpiresWithoutRenewal(t *testing.T) {
	clock := newFakeClock()
	ledger := openTestLedger(t, clock)
	object := leaseObject("alpha", "gen-1", "block-a")
	lease, err := ledger.Acquire("reader-1", "alpha", object, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// The owner never renews (process crashed): the lease must expire on its
	// own absolute deadline and stop protecting its blocks.
	clock.Advance(31 * time.Minute)
	if _, err := ledger.Renew("reader-1", lease.Owner, time.Hour); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("renew after expiry: got %v", err)
	}
	if len(ledger.Snapshot().Leases) != 0 {
		t.Fatal("expired lease still visible")
	}
	plan := ledger.Plan([]blockstore.ID{"block-a"})
	if len(plan.Candidates) != 1 || plan.Candidates[0] != "block-a" {
		t.Fatalf("expired lease still protects blocks: %+v", plan)
	}
}

func TestReopenKeepsOriginalAbsoluteDeadline(t *testing.T) {
	clock := newFakeClock()
	ledger := openTestLedger(t, clock)
	object := leaseObject("alpha", "gen-1", "block-a")
	first, err := ledger.Acquire("reader-1", "alpha", object, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(20 * time.Minute)
	// Reopening with a larger ttl must not restart the clock: the remaining
	// lifetime still runs against the original absolute deadline.
	again, err := ledger.Acquire("reader-1", "alpha", object, 3*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !again.ExpiresAt.Equal(first.ExpiresAt) {
		t.Fatalf("reopen moved deadline to %s, want original %s", again.ExpiresAt, first.ExpiresAt)
	}
	if again.Owner != first.Owner {
		t.Fatal("reopen must return the original ownership token")
	}
	if _, err := ledger.Acquire("reader-1", "alpha", leaseObject("alpha", "gen-2", "block-b"), time.Hour); err == nil {
		t.Fatal("lease id reused for another generation must be rejected")
	}
	if _, err := ledger.Acquire("reader-1", "beta", leaseObject("beta", "gen-1", "block-a"), time.Hour); err == nil {
		t.Fatal("lease id reused for another key must be rejected")
	}
}

func TestRenewNeverShortensAndInvalidatesPlans(t *testing.T) {
	clock := newFakeClock()
	ledger := openTestLedger(t, clock)
	object := leaseObject("alpha", "gen-1", "block-a")
	lease, err := ledger.Acquire("reader-1", "alpha", object, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	deadline := lease.ExpiresAt
	clock.Advance(30 * time.Minute)
	// now+1h lands before the current deadline: renewal must not shorten it.
	renewed, err := ledger.Renew("reader-1", lease.Owner, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !renewed.ExpiresAt.Equal(deadline) {
		t.Fatalf("renewal shortened deadline to %s, want %s", renewed.ExpiresAt, deadline)
	}
	// A GC plan made now must go stale once a later renewal lands.
	plan := ledger.Plan([]blockstore.ID{"block-c"})
	if len(plan.Candidates) != 1 {
		t.Fatalf("expected unreferenced candidate, got %+v", plan)
	}
	clock.Advance(30 * time.Minute)
	if _, err := ledger.Renew("reader-1", lease.Owner, 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	deleted := false
	_, err = ledger.Sweep(plan, deleteFunc(func(blockstore.ID) error { deleted = true; return nil }))
	if !errors.Is(err, ErrStalePlan) {
		t.Fatalf("sweep after concurrent renewal: got %v", err)
	}
	if deleted {
		t.Fatal("stale plan deleted blocks after a concurrent renewal")
	}
}

func TestLedgerSharesStateAcrossProcesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.json")
	clock := newFakeClock()
	readerSide, err := Open(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	collectorSide, err := Open(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	object := leaseObject("alpha", "gen-1", "block-a")
	lease, err := readerSide.Acquire("reader-1", "alpha", object, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// The collector process must observe the reader's lease when planning.
	if plan := collectorSide.Plan([]blockstore.ID{"block-a"}); len(plan.Candidates) != 0 {
		t.Fatalf("second process planned deletion of a leased block: %+v", plan)
	}
	// A publish from the collector process must not lose the reader's lease.
	if err := collectorSide.ApplyPublish(nil, leaseObject("beta", "gen-2", "block-b")); err != nil {
		t.Fatal(err)
	}
	snapshot := readerSide.Snapshot()
	if _, ok := snapshot.Leases["reader-1"]; !ok {
		t.Fatal("concurrent publish dropped another process's lease")
	}
	if snapshot.Counts["block-b"] != 1 {
		t.Fatalf("publish not visible across processes: %+v", snapshot.Counts)
	}
	// Renewal keeps the lease live past its original deadline, and the
	// collector keeps honoring it.
	clock.Advance(50 * time.Minute)
	if _, err := readerSide.Renew("reader-1", lease.Owner, time.Hour); err != nil {
		t.Fatal(err)
	}
	clock.Advance(50 * time.Minute) // past the original 1h deadline
	if plan := collectorSide.Plan([]blockstore.ID{"block-a"}); len(plan.Candidates) != 0 {
		t.Fatal("renewal not visible across processes")
	}
	// After the owner releases, the collector may plan deletion.
	if err := readerSide.Release("reader-1", lease.Owner); err != nil {
		t.Fatal(err)
	}
	if plan := collectorSide.Plan([]blockstore.ID{"block-a"}); len(plan.Candidates) != 1 {
		t.Fatal("release not visible across processes")
	}
}
