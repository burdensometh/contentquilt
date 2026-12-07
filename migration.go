package contentquilt

import (
	"path/filepath"

	"contentquilt/blockstore"
	"contentquilt/refs"
)

// DefaultMigrationName is the pack/journal identity used by Repository.Migrate
// when MigrateOptions.Name is empty.
const DefaultMigrationName = blockstore.DefaultMigrationName

// MigrateOptions configures an online CQB1 loose -> CQB2 pack migration.
type MigrateOptions struct {
	// Name is the migration identity; it derives packs/<name>.cqpack and the
	// resumable journal. Reusing the name resumes the same migration.
	Name string
	// Codec selects the CQB2 record codec (default zlib).
	Codec blockstore.Codec
	// KeepLoose leaves every historical loose file in place after the switch.
	KeepLoose bool
	// Gate overrides the default durable-lease-aware deletion gate.
	Gate blockstore.DeleteGate
}

// MigrationReceipt is the JSON-facing result of a migration run.
type MigrationReceipt struct {
	Name        string          `json:"name"`
	Phase       string          `json:"phase"`
	PackPath    string          `json:"pack_path"`
	IndexPath   string          `json:"index_path"`
	JournalPath string          `json:"journal_path"`
	Discovered  int             `json:"discovered"`
	Verified    int             `json:"verified"`
	PackEntries int             `json:"pack_entries"`
	Deleted     []blockstore.ID `json:"deleted"`
	Retained    []blockstore.ID `json:"retained"`
	Resumed     bool            `json:"resumed"`
}

// Migrate runs (or resumes) the historical CQB1 loose-block migration into a
// CQB2 pack. The protocol is strictly ordered:
//
//  1. every CQB1 loose block is verified with the CQB1 identity rules;
//  2. the CQB2 pack and its complete index are written and persisted;
//  3. the location catalog and the live read path switch to the pack;
//  4. old loose copies are deleted only when no durable read lease references
//     the block (or an explicit Gate allows it) and the pack replica verifies.
//
// Object generations, block IDs, reference counts and assembled bytes are
// untouched: this is a physical relocation only. The call is resumable and
// idempotent: an interrupted run reopens its journal and continues from the
// confirmed records without creating conflicting pack positions.
//
// The variadic options form accepts zero arguments (all defaults) or one
// MigrateOptions value.
func (r *Repository) Migrate(options ...MigrateOptions) (MigrationReceipt, error) {
	opts := MigrateOptions{}
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.Name == "" {
		opts.Name = DefaultMigrationName
	}
	if opts.Codec != blockstore.CodecRaw && opts.Codec != blockstore.CodecZlib {
		opts.Codec = blockstore.CodecZlib
	}
	packPath := filepath.Join(r.root, "packs", opts.Name+".cqpack")
	indexPath := packPath + ".index.json"
	journalPath := filepath.Join(r.blocks.Root(), "migrations", opts.Name+".json")

	gate := opts.Gate
	if gate == nil {
		gate = newLeaseDeleteGate(r.refs)
	}
	migrator, err := blockstore.NewLegacyMigrator(r.blocks, blockstore.MigrationConfig{
		Name:        opts.Name,
		PackPath:    packPath,
		IndexPath:   indexPath,
		JournalPath: journalPath,
		Catalog:     r.locations,
		Codec:       opts.Codec,
		KeepLoose:   opts.KeepLoose,
		Gate:        gate,
		OnSwitch: func(switchedPackPath, switchedIndexPath string, _ blockstore.PackIndex) error {
			pack, openErr := blockstore.OpenPack(switchedPackPath, switchedIndexPath)
			if openErr != nil {
				return openErr
			}
			// The stable Reader now snapshots [loose, ...packs]; existing
			// handles observe the switch on their next block lookup.
			return r.attachPackSource(pack)
		},
	})
	if err != nil {
		return MigrationReceipt{}, err
	}
	report, err := migrator.Run()
	if err != nil {
		return MigrationReceipt{}, err
	}
	return MigrationReceipt{
		Name:        report.Name,
		Phase:       string(report.Phase),
		PackPath:    report.PackPath,
		IndexPath:   report.IndexPath,
		JournalPath: report.JournalPath,
		Discovered:  report.Discovered,
		Verified:    report.Verified,
		PackEntries: report.PackEntries,
		Deleted:     orEmptyIDs(report.Deleted),
		Retained:    orEmptyIDs(report.Retained),
		Resumed:     report.Resumed,
	}, nil
}

// MigrateCQB1 is the explicitly named entry point with the same semantics as
// Migrate. It accepts zero or one options value.
func (r *Repository) MigrateCQB1(options ...MigrateOptions) (MigrationReceipt, error) {
	return r.Migrate(options...)
}

// MigrateLegacy is a scope-named alias for Migrate.
func (r *Repository) MigrateLegacy(options ...MigrateOptions) (MigrationReceipt, error) {
	return r.Migrate(options...)
}

func orEmptyIDs(ids []blockstore.ID) []blockstore.ID {
	if len(ids) == 0 {
		return []blockstore.ID{}
	}
	return ids
}

// leaseDeleteGate keeps a historical loose copy while any unexpired durable
// read lease (pinned generation) lists the block. Leases are the ledger's
// active-reader mechanism; ordinary in-process reads are serialized with the
// loose store mutex and served by the switched pack source after the barrier.
type leaseDeleteGate struct {
	ledger *refs.Ledger
}

func newLeaseDeleteGate(ledger *refs.Ledger) blockstore.DeleteGate {
	return leaseDeleteGate{ledger: ledger}
}

func (g leaseDeleteGate) AllowDelete(id blockstore.ID) bool {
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
