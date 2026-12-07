// Package refs maintains logical block references, read leases, and generation-bound GC plans.
package refs

import (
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

type Clock interface{ Now() time.Time }

type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now().UTC() }

type Lease struct {
	ID         string              `json:"id"`
	Key        string              `json:"key"`
	Generation manifest.Generation `json:"generation"`
	BlockIDs   []blockstore.ID     `json:"block_ids"`
	ExpiresAt  time.Time           `json:"expires_at"`
}

type Snapshot struct {
	FormatVersion int                     `json:"format_version"`
	Epoch         uint64                  `json:"epoch"`
	Counts        map[blockstore.ID]int64 `json:"counts"`
	// Holders attributes every current-generation chunk reference to the object
	// key that owns it. Counts is the sum over Holders plus leased generations;
	// the split lets reclamation account for an imported replica reference and
	// the original source reference independently.
	Holders   map[blockstore.ID]map[string]int64 `json:"holders,omitempty"`
	Leases    map[string]Lease                   `json:"leases"`
	UpdatedAt time.Time                          `json:"updated_at"`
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
	ledger := &Ledger{path: path, clock: clock}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		ledger.state = Snapshot{FormatVersion: 2, Counts: make(map[blockstore.ID]int64), Holders: make(map[blockstore.ID]map[string]int64), Leases: make(map[string]Lease), UpdatedAt: clock.Now()}
		if err := ledger.persist(); err != nil {
			return nil, err
		}
		return ledger, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &ledger.state); err != nil {
		return nil, err
	}
	if ledger.state.FormatVersion != 2 {
		return nil, errors.New("unsupported ref ledger version")
	}
	if ledger.state.Counts == nil {
		ledger.state.Counts = make(map[blockstore.ID]int64)
	}
	if ledger.state.Holders == nil {
		ledger.state.Holders = make(map[blockstore.ID]map[string]int64)
	}
	if ledger.state.Leases == nil {
		ledger.state.Leases = make(map[string]Lease)
	}
	ledger.dropExpiredLocked()
	return ledger, nil
}

func (l *Ledger) Snapshot() Snapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropExpiredLocked()
	return cloneSnapshot(l.state)
}

// ApplyPublish moves the ledger from one published generation to the next.
// The aggregate Counts drive GC; Holders keeps the per-key split so references
// contributed by an imported replica are accounted separately from the source.
func (l *Ledger) ApplyPublish(oldObject *manifest.Object, newObject manifest.Object) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	next := cloneSnapshot(l.state)
	if next.Holders == nil {
		next.Holders = make(map[blockstore.ID]map[string]int64)
	}
	if oldObject != nil && !oldObject.Deleted {
		for _, ref := range oldObject.Chunks {
			next.Counts[ref.BlockID]--
			if next.Counts[ref.BlockID] < 0 {
				return fmt.Errorf("negative reference count for %s", ref.BlockID)
			}
			adjustHolder(next.Holders, ref.BlockID, oldObject.Key, -1)
		}
	}
	if !newObject.Deleted {
		for _, ref := range newObject.Chunks {
			next.Counts[ref.BlockID]++
			adjustHolder(next.Holders, ref.BlockID, newObject.Key, +1)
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

// adjustHolder applies a per-key reference delta and drops empty buckets.
func adjustHolder(holders map[blockstore.ID]map[string]int64, id blockstore.ID, key string, delta int64) {
	if key == "" {
		return
	}
	bucket := holders[id]
	if bucket == nil {
		if delta <= 0 {
			return
		}
		bucket = make(map[string]int64)
		holders[id] = bucket
	}
	bucket[key] += delta
	if bucket[key] <= 0 {
		delete(bucket, key)
	}
	if len(bucket) == 0 {
		delete(holders, id)
	}
}

// HolderCounts returns the per-key attribution of current-generation references
// for one block. The returned map is a copy.
func (l *Ledger) HolderCounts(id blockstore.ID) map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropExpiredLocked()
	source := l.state.Holders[id]
	if len(source) == 0 {
		return map[string]int64{}
	}
	result := make(map[string]int64, len(source))
	for key, count := range source {
		result[key] = count
	}
	return result
}

// HoldersSnapshot returns a deep copy of the per-key reference attribution.
func (l *Ledger) HoldersSnapshot() map[blockstore.ID]map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropExpiredLocked()
	return cloneHolders(l.state.Holders)
}

func cloneHolders(source map[blockstore.ID]map[string]int64) map[blockstore.ID]map[string]int64 {
	result := make(map[blockstore.ID]map[string]int64, len(source))
	for id, bucket := range source {
		copied := make(map[string]int64, len(bucket))
		for key, count := range bucket {
			copied[key] = count
		}
		result[id] = copied
	}
	return result
}

// Rebuild derives counts from the current object set plus live leases for noncurrent generations.
func (l *Ledger) Rebuild(current []manifest.Object, leased map[manifest.Generation]manifest.Object) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	next := cloneSnapshot(l.state)
	next.Counts = make(map[blockstore.ID]int64)
	next.Holders = make(map[blockstore.ID]map[string]int64)
	for _, object := range current {
		if object.Deleted {
			continue
		}
		for _, ref := range object.Chunks {
			next.Counts[ref.BlockID]++
			adjustHolder(next.Holders, ref.BlockID, object.Key, +1)
		}
	}
	for generation, object := range leased {
		if generation != object.Generation {
			return errors.New("leased generation identity mismatch")
		}
		for _, ref := range object.Chunks {
			next.Counts[ref.BlockID]++
			adjustHolder(next.Holders, ref.BlockID, object.Key, +1)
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

func (l *Ledger) Acquire(id, key string, object manifest.Object, ttl time.Duration) (Lease, error) {
	if id == "" || ttl <= 0 {
		return Lease{}, errors.New("lease id and positive ttl required")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropExpiredLocked()
	if existing, ok := l.state.Leases[id]; ok {
		if existing.Key != key || existing.Generation != object.Generation {
			return Lease{}, errors.New("lease id reused for another object")
		}
		return existing, nil
	}
	lease := Lease{ID: id, Key: key, Generation: object.Generation, ExpiresAt: l.clock.Now().Add(ttl)}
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

func (l *Ledger) Renew(id string, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		return Lease{}, errors.New("positive ttl required")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropExpiredLocked()
	lease, ok := l.state.Leases[id]
	if !ok {
		return Lease{}, errors.New("lease not found")
	}
	lease.ExpiresAt = l.clock.Now().Add(ttl)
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

func (l *Ledger) Release(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.state.Leases[id]; !ok {
		return nil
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
	result.Holders = cloneHolders(source.Holders)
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
