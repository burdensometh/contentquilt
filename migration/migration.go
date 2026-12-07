// Package migration orchestrates the online CQB1 loose-block to CQB2 pack
// migration. The durable state machine, journal and physical protocol live in
// blockstore; this package is the small orchestration entry point for callers
// that prefer a dedicated migration package.
package migration

import (
	"contentquilt/blockstore"
	"contentquilt/refs"
)

// Options configures one resumable migration. It is an alias of
// blockstore.MigrationConfig so the same fields apply at every layer.
type Options = blockstore.MigrationConfig

// Report is the result of a migration run.
type Report = blockstore.MigrationReport

// Gate decides whether a historical loose replica may be deleted.
type Gate = blockstore.DeleteGate

// DefaultName is the stable migration/pack identity.
const DefaultName = blockstore.DefaultMigrationName

// Run executes (or resumes) one named CQB1 -> CQB2 migration against store.
func Run(store *blockstore.Store, options Options) (*Report, error) {
	return blockstore.MigrateLegacyV1(store, options)
}

// New creates a resumable migrator, loading any existing journal for the
// configured name so a reopened process continues from confirmed records.
func New(store *blockstore.Store, options Options) (*blockstore.LegacyMigrator, error) {
	return blockstore.NewLegacyMigrator(store, options)
}

// LeaseGate deletes a loose block only when no unexpired ref-ledger lease
// (pinned reader generation) lists that block id.
func LeaseGate(ledger *refs.Ledger) Gate {
	return leaseGate{ledger: ledger}
}

type leaseGate struct {
	ledger *refs.Ledger
}

func (g leaseGate) AllowDelete(id blockstore.ID) bool {
	if g.ledger == nil {
		return true
	}
	snapshot := g.ledger.Snapshot()
	for _, lease := range snapshot.Leases {
		for _, blockID := range lease.BlockIDs {
			if blockID == id {
				return false
			}
		}
	}
	return true
}
