package refs

import (
	"fmt"
	"sort"

	"contentquilt/blockstore"
	"contentquilt/manifest"
)

type Drift struct {
	BlockID blockstore.ID `json:"block_id"`
	Stored  int64         `json:"stored"`
	Derived int64         `json:"derived"`
}

type ReconcileReport struct {
	BeforeEpoch uint64  `json:"before_epoch"`
	AfterEpoch  uint64  `json:"after_epoch"`
	Drift       []Drift `json:"drift"`
	Applied     bool    `json:"applied"`
}

// Reconcile derives active counts and live noncurrent generations protected by leases.
func (l *Ledger) Reconcile(current []manifest.Object, lookup func(string, manifest.Generation) (manifest.Object, error), apply bool) (ReconcileReport, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropExpiredLocked()
	report := ReconcileReport{BeforeEpoch: l.state.Epoch, AfterEpoch: l.state.Epoch, Applied: apply}
	derived := make(map[blockstore.ID]int64)
	holders := make(map[blockstore.ID]map[string]int64)
	currentGenerations := make(map[string]manifest.Generation)
	for _, object := range current {
		currentGenerations[object.Key] = object.Generation
		if object.Deleted {
			continue
		}
		for _, ref := range object.Chunks {
			derived[ref.BlockID]++
			adjustHolder(holders, ref.BlockID, object.Key, +1)
		}
	}
	leasedGenerations := make(map[string]struct{})
	for _, lease := range l.state.Leases {
		if currentGenerations[lease.Key] == lease.Generation {
			continue
		}
		identity := lease.Key + "\x00" + string(lease.Generation)
		if _, seen := leasedGenerations[identity]; seen {
			continue
		}
		object, err := lookup(lease.Key, lease.Generation)
		if err != nil {
			return report, fmt.Errorf("load leased generation %s@%s: %w", lease.Key, lease.Generation, err)
		}
		for _, ref := range object.Chunks {
			derived[ref.BlockID]++
			adjustHolder(holders, ref.BlockID, object.Key, +1)
		}
		leasedGenerations[identity] = struct{}{}
	}
	all := make(map[blockstore.ID]struct{})
	for id := range l.state.Counts {
		all[id] = struct{}{}
	}
	for id := range derived {
		all[id] = struct{}{}
	}
	for id := range all {
		if l.state.Counts[id] != derived[id] {
			report.Drift = append(report.Drift, Drift{BlockID: id, Stored: l.state.Counts[id], Derived: derived[id]})
		}
	}
	sort.Slice(report.Drift, func(i, j int) bool { return report.Drift[i].BlockID < report.Drift[j].BlockID })
	if apply && len(report.Drift) > 0 {
		next := cloneSnapshot(l.state)
		next.Counts = derived
		next.Holders = holders
		next.Epoch++
		next.UpdatedAt = l.clock.Now()
		if err := l.persistSnapshot(next); err != nil {
			return report, err
		}
		l.state = next
		report.AfterEpoch = next.Epoch
	}
	return report, nil
}
