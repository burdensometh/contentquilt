package refs

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"contentquilt/blockstore"
)

var ErrStalePlan = errors.New("stale garbage collection plan")

type Plan struct {
	LedgerEpoch uint64          `json:"ledger_epoch"`
	CreatedAt   time.Time       `json:"created_at"`
	Candidates  []blockstore.ID `json:"candidates"`
}

type SweepReceipt struct {
	PlanEpoch uint64          `json:"plan_epoch"`
	Deleted   []blockstore.ID `json:"deleted"`
	Skipped   []blockstore.ID `json:"skipped"`
}

func (l *Ledger) Plan(storeIDs []blockstore.ID) Plan {
	l.mu.Lock()
	defer l.mu.Unlock()
	if unlock, err := l.beginLocked(); err == nil {
		defer unlock()
		l.dropExpiredLocked()
	}
	plan := Plan{LedgerEpoch: l.state.Epoch, CreatedAt: l.clock.Now()}
	for _, id := range storeIDs {
		if l.state.Counts[id] == 0 && !l.blockLeasedLocked(id) {
			plan.Candidates = append(plan.Candidates, id)
		}
	}
	sort.Slice(plan.Candidates, func(i, j int) bool { return plan.Candidates[i] < plan.Candidates[j] })
	return plan
}

type BlockDeleter interface{ Delete(blockstore.ID) error }

func (l *Ledger) Sweep(plan Plan, store BlockDeleter) (SweepReceipt, error) {
	if store == nil {
		return SweepReceipt{}, errors.New("nil block deleter")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	unlock, err := l.beginLocked()
	if err != nil {
		return SweepReceipt{}, err
	}
	defer unlock()
	l.dropExpiredLocked()
	if plan.LedgerEpoch != l.state.Epoch {
		return SweepReceipt{}, ErrStalePlan
	}
	receipt := SweepReceipt{PlanEpoch: plan.LedgerEpoch}
	for _, id := range plan.Candidates {
		if l.state.Counts[id] != 0 || l.blockLeasedLocked(id) {
			receipt.Skipped = append(receipt.Skipped, id)
			continue
		}
		if err := store.Delete(id); err != nil {
			return receipt, fmt.Errorf("delete %s: %w", id, err)
		}
		receipt.Deleted = append(receipt.Deleted, id)
		delete(l.state.Counts, id)
	}
	if len(receipt.Deleted) > 0 {
		l.state.Epoch++
		l.state.UpdatedAt = l.clock.Now()
		if err := l.persist(); err != nil {
			return receipt, err
		}
	}
	return receipt, nil
}
