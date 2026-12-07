// Package refs maintains logical block references, read leases, and generation-bound GC plans.
package refs

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"contentquilt/blockstore"
	"contentquilt/manifest"
)

var (
	// ErrLeaseNotFound reports a renew/release against a lease that is gone
	// (released or expired). A crashed reader's lease reaches this state once
	// its absolute deadline passes.
	ErrLeaseNotFound = errors.New("lease not found")
	// ErrLeaseOwnership reports a renew/release presented without the
	// ownership token recorded when the lease was acquired.
	ErrLeaseOwnership = errors.New("lease ownership token mismatch")
)

type Clock interface{ Now() time.Time }

type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now().UTC() }

type Lease struct {
	ID         string              `json:"id"`
	Key        string              `json:"key"`
	Generation manifest.Generation `json:"generation"`
	// Owner is a random token minted at acquire time. Only callers presenting
	// this token may renew or release the lease, so readers pinning the same
	// generation through different lease ids cannot drop each other's
	// protection, and a stale process cannot release a lease it does not own.
	Owner     string          `json:"owner"`
	BlockIDs  []blockstore.ID `json:"block_ids"`
	ExpiresAt time.Time       `json:"expires_at"`
}

type Snapshot struct {
	FormatVersion int                     `json:"format_version"`
	Epoch         uint64                  `json:"epoch"`
	Counts        map[blockstore.ID]int64 `json:"counts"`
	Leases        map[string]Lease        `json:"leases"`
	UpdatedAt     time.Time               `json:"updated_at"`
}

type Ledger struct {
	path  string
	clock Clock
	mu    sync.Mutex
	state Snapshot
}

func Open(path string, clock Clock) (*Ledger, error) {
	if clock == nil {
		clock = RealClock{}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	ledger := &Ledger{path: path, clock: clock}
	unlock, err := ledger.lock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		ledger.state = Snapshot{FormatVersion: 2, Counts: make(map[blockstore.ID]int64), Leases: make(map[string]Lease), UpdatedAt: clock.Now()}
		if err := ledger.persist(); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	default:
		if err := ledger.loadLocked(b); err != nil {
			return nil, err
		}
	}
	ledger.dropExpiredLocked()
	return ledger, nil
}

// lock takes the host-wide ledger lock and returns the unlock function. The
// lock file is opened per critical section so no descriptor is held between
// operations.
func (l *Ledger) lock() (func(), error) {
	file, err := os.OpenFile(l.path+".lock", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open refs ledger lock: %w", err)
	}
	if err := lockExclusive(file.Fd()); err != nil {
		file.Close()
		return nil, fmt.Errorf("lock refs ledger: %w", err)
	}
	return func() {
		_ = lockRelease(file.Fd())
		_ = file.Close()
	}, nil
}

// beginLocked starts one serialized operation: it takes the cross-process lock
// and reloads the latest persisted state, so a mutation never overwrites
// another process's concurrent leases, renewals, or publishes. Callers must
// hold l.mu and must defer the returned unlock.
func (l *Ledger) beginLocked() (func(), error) {
	unlock, err := l.lock()
	if err != nil {
		return nil, err
	}
	if err := l.reloadLocked(); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

func (l *Ledger) reloadLocked() error {
	b, err := os.ReadFile(l.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return l.loadLocked(b)
}

func (l *Ledger) loadLocked(b []byte) error {
	var snapshot Snapshot
	if err := json.Unmarshal(b, &snapshot); err != nil {
		return err
	}
	if snapshot.FormatVersion != 2 {
		return errors.New("unsupported ref ledger version")
	}
	if snapshot.Counts == nil {
		snapshot.Counts = make(map[blockstore.ID]int64)
	}
	if snapshot.Leases == nil {
		snapshot.Leases = make(map[string]Lease)
	}
	l.state = snapshot
	return nil
}

func (l *Ledger) Snapshot() Snapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	if unlock, err := l.beginLocked(); err == nil {
		defer unlock()
		l.dropExpiredLocked()
	}
	return cloneSnapshot(l.state)
}

func (l *Ledger) ApplyPublish(oldObject *manifest.Object, newObject manifest.Object) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	unlock, err := l.beginLocked()
	if err != nil {
		return err
	}
	defer unlock()
	next := cloneSnapshot(l.state)
	if oldObject != nil && !oldObject.Deleted {
		for _, ref := range oldObject.Chunks {
			next.Counts[ref.BlockID]--
			if next.Counts[ref.BlockID] < 0 {
				return fmt.Errorf("negative reference count for %s", ref.BlockID)
			}
		}
	}
	if !newObject.Deleted {
		for _, ref := range newObject.Chunks {
			next.Counts[ref.BlockID]++
		}
	}
	next.Epoch++
	next.UpdatedAt = l.clock.Now()
	if err := l.persistSnapshot(next); err != nil {
		return err
	}
	l.state = next
	return nil
}

// Rebuild derives counts from the current object set plus live leases for noncurrent generations.
func (l *Ledger) Rebuild(current []manifest.Object, leased map[manifest.Generation]manifest.Object) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	unlock, err := l.beginLocked()
	if err != nil {
		return err
	}
	defer unlock()
	next := cloneSnapshot(l.state)
	next.Counts = make(map[blockstore.ID]int64)
	for _, object := range current {
		if object.Deleted {
			continue
		}
		for _, ref := range object.Chunks {
			next.Counts[ref.BlockID]++
		}
	}
	for generation, object := range leased {
		if generation != object.Generation {
			return errors.New("leased generation identity mismatch")
		}
		for _, ref := range object.Chunks {
			next.Counts[ref.BlockID]++
		}
	}
	next.Epoch++
	next.UpdatedAt = l.clock.Now()
	if err := l.persistSnapshot(next); err != nil {
		return err
	}
	l.state = next
	return nil
}

// Acquire records a lease protecting the object's blocks. Reopening an
// existing live lease id for the same object returns the original lease
// unchanged: the remaining lifetime keeps running against the original
// absolute deadline instead of restarting the clock, and the same ownership
// token comes back so the same logical owner can keep renewing it.
func (l *Ledger) Acquire(id, key string, object manifest.Object, ttl time.Duration) (Lease, error) {
	if id == "" || ttl <= 0 {
		return Lease{}, errors.New("lease id and positive ttl required")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	unlock, err := l.beginLocked()
	if err != nil {
		return Lease{}, err
	}
	defer unlock()
	l.dropExpiredLocked()
	if existing, ok := l.state.Leases[id]; ok {
		if existing.Key != key || existing.Generation != object.Generation {
			return Lease{}, errors.New("lease id reused for another object")
		}
		return existing, nil
	}
	owner, err := newOwnerToken()
	if err != nil {
		return Lease{}, err
	}
	lease := Lease{ID: id, Key: key, Generation: object.Generation, Owner: owner, ExpiresAt: l.clock.Now().Add(ttl)}
	for _, ref := range object.Chunks {
		lease.BlockIDs = append(lease.BlockIDs, ref.BlockID)
	}
	next := cloneSnapshot(l.state)
	next.Leases[id] = lease
	next.Epoch++
	next.UpdatedAt = l.clock.Now()
	if err := l.persistSnapshot(next); err != nil {
		return Lease{}, err
	}
	l.state = next
	return lease, nil
}

// Renew extends a live lease in one atomic ledger mutation, so GC never sees
// a window where the lease is gone between release and re-acquire. Only the
// holder of the lease's ownership token may renew. The renewal never moves
// the absolute deadline earlier, and the epoch bump invalidates every GC plan
// made before the renewal landed; a planner running afterwards observes the
// extended deadline.
func (l *Ledger) Renew(id, owner string, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		return Lease{}, errors.New("positive ttl required")
	}
	if owner == "" {
		return Lease{}, ErrLeaseOwnership
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	unlock, err := l.beginLocked()
	if err != nil {
		return Lease{}, err
	}
	defer unlock()
	l.dropExpiredLocked()
	lease, ok := l.state.Leases[id]
	if !ok {
		return Lease{}, ErrLeaseNotFound
	}
	if lease.Owner != owner {
		return Lease{}, ErrLeaseOwnership
	}
	candidate := l.clock.Now().Add(ttl)
	if !candidate.After(lease.ExpiresAt) {
		return lease, nil
	}
	lease.ExpiresAt = candidate
	next := cloneSnapshot(l.state)
	next.Leases[id] = lease
	next.Epoch++
	next.UpdatedAt = l.clock.Now()
	if err := l.persistSnapshot(next); err != nil {
		return Lease{}, err
	}
	l.state = next
	return lease, nil
}

// Release drops a lease. Only the holder of the lease's ownership token may
// release it; releasing an already-gone lease is a no-op so release functions
// stay idempotent.
func (l *Ledger) Release(id, owner string) error {
	if owner == "" {
		return ErrLeaseOwnership
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	unlock, err := l.beginLocked()
	if err != nil {
		return err
	}
	defer unlock()
	lease, ok := l.state.Leases[id]
	if !ok {
		return nil
	}
	if lease.Owner != owner {
		return ErrLeaseOwnership
	}
	next := cloneSnapshot(l.state)
	delete(next.Leases, id)
	next.Epoch++
	next.UpdatedAt = l.clock.Now()
	if err := l.persistSnapshot(next); err != nil {
		return err
	}
	l.state = next
	return nil
}

func newOwnerToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func (l *Ledger) dropExpiredLocked() {
	now := l.clock.Now()
	changed := false
	for id, lease := range l.state.Leases {
		if !now.Before(lease.ExpiresAt) {
			delete(l.state.Leases, id)
			changed = true
		}
	}
	if changed {
		l.state.Epoch++
		l.state.UpdatedAt = now
		_ = l.persist()
	}
}

func (l *Ledger) blockLeasedLocked(id blockstore.ID) bool {
	for _, lease := range l.state.Leases {
		for _, blockID := range lease.BlockIDs {
			if blockID == id {
				return true
			}
		}
	}
	return false
}

func (l *Ledger) persist() error { return l.persistSnapshot(l.state) }

func (l *Ledger) persistSnapshot(snapshot Snapshot) error {
	b, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(l.path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(l.path), ".refs-*.tmp")
	if err != nil {
		return err
	}
	name := temp.Name()
	defer os.Remove(name)
	if _, err := temp.Write(b); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(name, l.path)
}

func cloneSnapshot(source Snapshot) Snapshot {
	result := source
	result.Counts = make(map[blockstore.ID]int64, len(source.Counts))
	for id, count := range source.Counts {
		result.Counts[id] = count
	}
	result.Leases = make(map[string]Lease, len(source.Leases))
	for id, lease := range source.Leases {
		lease.BlockIDs = append([]blockstore.ID(nil), lease.BlockIDs...)
		result.Leases[id] = lease
	}
	return result
}

func SortedCounts(snapshot Snapshot) []blockstore.ID {
	ids := make([]blockstore.ID, 0, len(snapshot.Counts))
	for id := range snapshot.Counts {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
