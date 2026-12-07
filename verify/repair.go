package verify

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"contentquilt/blockstore"
)

type RepairAction string

const (
	RepairRestoreLoose  RepairAction = "restore-loose"
	RepairQuarantine    RepairAction = "quarantine-location"
	RepairUnrecoverable RepairAction = "unrecoverable"
)

type RepairItem struct {
	BlockID blockstore.ID `json:"block_id"`
	Action  RepairAction  `json:"action"`
	From    string        `json:"from,omitempty"`
	Reason  string        `json:"reason"`
}

type RepairPlan struct {
	CreatedAt time.Time    `json:"created_at"`
	Items     []RepairItem `json:"items"`
}

type RepairReceipt struct {
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt time.Time    `json:"finished_at"`
	Applied    []RepairItem `json:"applied"`
	Failed     []RepairItem `json:"failed"`
}

type WritableStore interface {
	Get(blockstore.ID) ([]byte, error)
	Put([]byte, blockstore.Codec) (blockstore.Receipt, error)
}

// LooseStore is the repair surface of the loose block store. blockstore.Store
// satisfies it: health checks, atomic republish and forensic quarantine.
type LooseStore interface {
	Get(blockstore.ID) ([]byte, error)
	Put([]byte, blockstore.Codec) (blockstore.Receipt, error)
	QuarantineFile(blockstore.ID) (string, error)
}

// LocationDirectory persists physical locations and their quarantine history.
type LocationDirectory interface {
	Locations(id blockstore.ID, includeQuarantined bool) []blockstore.Location
	RecordQuarantine(id blockstore.ID, name, reason string) error
	RecordLooseRestore(id blockstore.ID, sourceName, reason string) error
	History(id blockstore.ID) []blockstore.LocationEvent
}

type blockReader interface {
	Get(blockstore.ID) ([]byte, error)
}
type NamedReader struct {
	Name   string
	Reader blockReader
}

// NamedAlternate is the public constructor that prevents empty source names.
func NamedAlternate(name string, reader interface {
	Get(blockstore.ID) ([]byte, error)
}) (NamedReader, error) {
	if name == "" || reader == nil {
		return NamedReader{}, errors.New("alternate name and reader required")
	}
	return NamedReader{Name: name, Reader: reader}, nil
}

// PlanRepair selects a verified alternate for each missing or corrupt logical block.
func PlanRepair(ids []blockstore.ID, primary blockReader, alternates []NamedReader) RepairPlan {
	plan := RepairPlan{CreatedAt: time.Now().UTC()}
	unique := make(map[blockstore.ID]struct{})
	for _, id := range ids {
		if _, seen := unique[id]; seen {
			continue
		}
		unique[id] = struct{}{}
		if _, err := primary.Get(id); err == nil {
			continue
		}
		item := RepairItem{BlockID: id, Action: RepairUnrecoverable, Reason: "no verified alternate"}
		for _, alternate := range alternates {
			data, err := alternate.Reader.Get(id)
			if err == nil && blockstore.Sum(data) == id {
				item = RepairItem{BlockID: id, Action: RepairRestoreLoose, From: alternate.Name, Reason: "primary unavailable and alternate identity verified"}
				break
			}
		}
		plan.Items = append(plan.Items, item)
	}
	sort.Slice(plan.Items, func(i, j int) bool { return plan.Items[i].BlockID < plan.Items[j].BlockID })
	return plan
}

func ApplyRepair(plan RepairPlan, primary WritableStore, alternates []NamedReader) (RepairReceipt, error) {
	receipt := RepairReceipt{StartedAt: time.Now().UTC()}
	byName := make(map[string]blockReader)
	for _, alternate := range alternates {
		byName[alternate.Name] = alternate.Reader
	}
	for _, item := range plan.Items {
		if item.Action != RepairRestoreLoose {
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		alternate := byName[item.From]
		if alternate == nil {
			item.Reason = "planned alternate is unavailable"
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		data, err := alternate.Get(item.BlockID)
		if err != nil || blockstore.Sum(data) != item.BlockID {
			item.Reason = fmt.Sprintf("alternate failed verification: %v", err)
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		stored, err := primary.Put(data, blockstore.CodecZlib)
		if err != nil || stored.ID != item.BlockID {
			item.Reason = fmt.Sprintf("primary restore failed: %v", err)
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		receipt.Applied = append(receipt.Applied, item)
	}
	receipt.FinishedAt = time.Now().UTC()
	if len(receipt.Failed) > 0 {
		return receipt, fmt.Errorf("%d repair items not applied", len(receipt.Failed))
	}
	return receipt, nil
}

// RepairHooks exposes deterministic failure boundaries for repair ordering
// tests. All hooks default to nil (no failure).
type RepairHooks interface {
	// AfterAlternateVerified runs after the pack plaintext identity is
	// re-verified and before any quarantine or loose write.
	AfterAlternateVerified(id blockstore.ID) error
	// BeforeLoosePublish runs after the corrupt bytes are quarantined and
	// before the healthy loose block is atomically published.
	BeforeLoosePublish(id blockstore.ID) error
	// BeforeCatalogRestore runs after the loose publish and before the
	// location catalog takes the loose row out of quarantine.
	BeforeCatalogRestore(id blockstore.ID) error
}

// NoopRepairHooks is the zero-failure default.
type NoopRepairHooks struct{}

func (NoopRepairHooks) AfterAlternateVerified(blockstore.ID) error { return nil }
func (NoopRepairHooks) BeforeLoosePublish(blockstore.ID) error     { return nil }
func (NoopRepairHooks) BeforeCatalogRestore(blockstore.ID) error   { return nil }

// RestoreOutcome reports what one repair invocation actually changed.
type RestoreOutcome struct {
	BlockID          blockstore.ID `json:"block_id"`
	Source           string        `json:"source"`
	Restored         bool          `json:"restored"`
	AlreadyHealthy   bool          `json:"-"`
	QuarantinedPath  string        `json:"quarantined_path,omitempty"`
	LooseCreated     bool          `json:"loose_created"`
	CatalogRevision  uint64        `json:"catalog_revision,omitempty"`
	QuarantineReason string        `json:"quarantine_reason,omitempty"`
}

// Repairer serializes per-block repairs so two concurrent repairs converge on
// a single usable loose copy, while keeping every step idempotent and
// crash-recoverable. The logical block id and reference counts are never
// touched: repair only moves physical bytes and location metadata.
type Repairer struct {
	loose      LooseStore
	catalog    LocationDirectory
	alternates []NamedReader
	hooks      RepairHooks

	mu    sync.Mutex
	locks map[blockstore.ID]*sync.Mutex
}

// NewRepairer wires the loose store, location catalog and verified
// alternates (for example healthy pack sources). Hooks may be nil.
func NewRepairer(loose LooseStore, catalog LocationDirectory, alternates []NamedReader, hooks RepairHooks) (*Repairer, error) {
	if loose == nil {
		return nil, errors.New("loose store required")
	}
	if catalog == nil {
		return nil, errors.New("location catalog required")
	}
	if hooks == nil {
		hooks = NoopRepairHooks{}
	}
	return &Repairer{loose: loose, catalog: catalog, alternates: alternates, hooks: hooks, locks: make(map[blockstore.ID]*sync.Mutex)}, nil
}

// RestoreLoose restores one logical block into the loose store from a healthy
// alternate. It is safe to call concurrently for the same id: exactly one
// invocation performs the work and the others observe the converged healthy
// state. Every phase is retried on a later call if an earlier attempt failed
// or crashed.
func (r *Repairer) RestoreLoose(id blockstore.ID) (RestoreOutcome, error) {
	if _, err := blockstore.ParseID(string(id)); err != nil {
		return RestoreOutcome{BlockID: id}, err
	}
	blockMu := r.lockFor(id)
	blockMu.Lock()
	defer blockMu.Unlock()
	return r.runRestore(id)
}

// lockFor returns a stable mutex for an id. The map entries are retained for
// the process lifetime; the map is tiny relative to a block id set and the
// alternative (deleting entries) needs an extra reference count.
func (r *Repairer) lockFor(id blockstore.ID) *sync.Mutex {
	r.mu.Lock()
	defer r.mu.Unlock()
	blockMu, exists := r.locks[id]
	if !exists {
		blockMu = &sync.Mutex{}
		r.locks[id] = blockMu
	}
	return blockMu
}

func (r *Repairer) runRestore(id blockstore.ID) (RestoreOutcome, error) {
	outcome := RestoreOutcome{BlockID: id}

	// Phase 1: re-verify the pack plaintext identity before touching anything.
	// A block cannot be repaired at all until a healthy replica is proven, so
	// this runs even when the loose bytes turn out to already be healthy.
	source, data, err := r.verifiedAlternate(id)
	if err != nil {
		return outcome, err
	}
	outcome.Source = source.Name
	if err := r.hooks.AfterAlternateVerified(id); err != nil {
		return outcome, err
	}

	// Fast path: healthy loose bytes and a non-quarantined catalog row mean
	// nothing physical needs to move (a concurrent repair won, or an earlier
	// call crashed only before the catalog update).
	if r.looseHealthy(id) && !r.looseQuarantined(id) {
		outcome.AlreadyHealthy = true
		return outcome, nil
	}

	// Phase 2: only move loose bytes that are actually damaged. The catalog
	// records the quarantine (with reason) before the file moves, and the move
	// preserves the corrupt bytes for forensics. On failure readers keep using
	// the healthy pack because the loose row stays marked bad/quarantined.
	if !r.looseHealthy(id) {
		reason := r.quarantineReason(id)
		if err := r.catalog.RecordQuarantine(id, "loose", reason); err != nil {
			return outcome, fmt.Errorf("record loose quarantine: %w", err)
		}
		outcome.QuarantineReason = reason
		moved, err := r.loose.QuarantineFile(id)
		if err != nil {
			return outcome, fmt.Errorf("move corrupt loose block: %w", err)
		}
		outcome.QuarantinedPath = moved

		// Phase 3: publish healthy bytes through the atomic loose write. Between
		// phases 2 and 4 the catalog loose row stays quarantined, so no reader
		// can be directed at a half-restored path; the pack remains the live
		// source.
		if err := r.hooks.BeforeLoosePublish(id); err != nil {
			return outcome, err
		}
		receipt, err := r.loose.Put(data, blockstore.CodecZlib)
		if err != nil {
			return outcome, fmt.Errorf("publish restored loose block: %w", err)
		}
		if receipt.ID != id {
			return outcome, fmt.Errorf("restored block identity mismatch: got %s want %s", receipt.ID, id)
		}
		outcome.LooseCreated = receipt.Created
	}

	// Phase 4: take the loose location out of quarantine and append the
	// restore history in the same atomic catalog revision. If this fails,
	// the loose bytes are already durable and a retry converges here without
	// rewriting them.
	if err := r.hooks.BeforeCatalogRestore(id); err != nil {
		return outcome, err
	}
	restoreReason := fmt.Sprintf("restored from verified alternate %s", source.Name)
	if err := r.catalog.RecordLooseRestore(id, source.Name, restoreReason); err != nil {
		return outcome, fmt.Errorf("publish loose location restore: %w", err)
	}
	if snapshottable, ok := r.catalog.(interface {
		Snapshot() blockstore.LocationCatalogState
	}); ok {
		outcome.CatalogRevision = snapshottable.Snapshot().Revision
	}
	outcome.Restored = true
	return outcome, nil
}

func (r *Repairer) looseHealthy(id blockstore.ID) bool {
	_, err := r.loose.Get(id)
	return err == nil
}

func (r *Repairer) looseQuarantined(id blockstore.ID) bool {
	for _, location := range r.catalog.Locations(id, true) {
		if location.Kind == blockstore.LocationLoose && location.Quarantined {
			return true
		}
	}
	return false
}

func (r *Repairer) quarantineReason(id blockstore.ID) string {
	if _, err := r.loose.Get(id); err != nil {
		return fmt.Sprintf("loose block unavailable before restore: %s: %v", blockstore.Classify(err), err)
	}
	return "loose block flagged for repair despite readable bytes"
}

// verifiedAlternate re-reads and fully verifies a candidate immediately before
// use: Decode already validates header, stored CRC, plaintext length and
// identity, and the explicit Sum check pins the plaintext to the logical id.
func (r *Repairer) verifiedAlternate(id blockstore.ID) (NamedReader, []byte, error) {
	var failures []error
	for _, alternate := range r.alternates {
		data, err := alternate.Reader.Get(id)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", alternate.Name, err))
			continue
		}
		if blockstore.Sum(data) != id {
			failures = append(failures, fmt.Errorf("%s: plaintext identity mismatch for %s", alternate.Name, id))
			continue
		}
		return alternate, data, nil
	}
	if len(failures) == 0 {
		return NamedReader{}, nil, fmt.Errorf("no alternate configured for %s", id)
	}
	return NamedReader{}, nil, fmt.Errorf("no verified alternate for %s: %w", id, errors.Join(failures...))
}

// RestorePlan applies a PlanRepair result through the ordered, catalog-aware
// repair path and returns the same receipt shape as ApplyRepair.
func (r *Repairer) RestorePlan(plan RepairPlan) (RepairReceipt, error) {
	receipt := RepairReceipt{StartedAt: time.Now().UTC()}
	for _, item := range plan.Items {
		if item.Action != RepairRestoreLoose {
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		if _, err := r.RestoreLoose(item.BlockID); err != nil {
			item.Reason = err.Error()
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		receipt.Applied = append(receipt.Applied, item)
	}
	receipt.FinishedAt = time.Now().UTC()
	if len(receipt.Failed) > 0 {
		return receipt, fmt.Errorf("%d repair items not applied", len(receipt.Failed))
	}
	return receipt, nil
}
