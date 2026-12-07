// Package contentquilt wires the chunker, block store, manifests, read path, references, and verifier.
package contentquilt

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/commit"
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/refs"
)

type Options struct {
	Chunking chunker.Config
	Codec    blockstore.Codec
	Clock    refs.Clock
	// Optional deterministic fault-injection hooks. Tests inject failures through
	// these ordinary Hook interfaces; production callers leave them nil.
	BlockHook    blockstore.Hook
	ManifestHook manifest.Hook
	RefsHook     refs.Hook
}

func DefaultOptions() Options {
	return Options{Chunking: chunker.DefaultConfig(), Codec: blockstore.CodecZlib, Clock: refs.RealClock{}}
}

type Repository struct {
	root      string
	options   Options
	blocks    *blockstore.Store
	manifests *manifest.Store
	refs      *refs.Ledger
	reader    *readpath.Reader

	commitsMu  sync.Mutex
	commits    *commit.Journal
	keyLocksMu sync.Mutex
	keyLocks   map[string]*sync.Mutex
}

func Open(root string, options Options) (*Repository, error) {
	if err := options.Chunking.Validate(); err != nil {
		return nil, err
	}
	if options.Clock == nil {
		options.Clock = refs.RealClock{}
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	blocks, err := blockstore.Open(filepath.Join(root, "data"), options.BlockHook)
	if err != nil {
		return nil, err
	}
	manifests, err := manifest.Open(filepath.Join(root, "catalog"), options.ManifestHook)
	if err != nil {
		return nil, err
	}
	ledger, err := refs.OpenWithHook(filepath.Join(root, "refs", "ledger.json"), options.Clock, options.RefsHook)
	if err != nil {
		return nil, err
	}
	journal, err := commit.Open(filepath.Join(root, "commits"), options.Clock.Now)
	if err != nil {
		return nil, err
	}
	reader, err := readpath.New(manifests, []readpath.Source{blocks}, nil)
	if err != nil {
		return nil, err
	}
	repo := &Repository{
		root:      root,
		options:   options,
		blocks:    blocks,
		manifests: manifests,
		refs:      ledger,
		reader:    reader,
		commits:   journal,
		keyLocks:  make(map[string]*sync.Mutex),
	}
	// Reopen recovery: drive every interrupted commit to its terminal state and
	// reconcile the ledger against current generations plus live leases. When
	// this returns, current pointer, immutable manifest and reference ledger
	// describe the same generations (or every losing commit was aborted).
	if _, err := repo.RecoverCommits(); err != nil {
		return nil, fmt.Errorf("recover repository commits: %w", err)
	}
	return repo, nil
}

func (r *Repository) clock() refs.Clock {
	if r.options.Clock != nil {
		return r.options.Clock
	}
	return refs.RealClock{}
}

// CommitJournal returns the durable commit log, lazily opening it for
// Repository values constructed directly by in-package tests.
func (r *Repository) CommitJournal() (*commit.Journal, error) {
	r.commitsMu.Lock()
	defer r.commitsMu.Unlock()
	if r.commits != nil {
		return r.commits, nil
	}
	journal, err := commit.Open(filepath.Join(r.root, "commits"), r.clock().Now)
	if err != nil {
		return nil, err
	}
	r.commits = journal
	return journal, nil
}

func (r *Repository) keyLock(key string) *sync.Mutex {
	r.keyLocksMu.Lock()
	defer r.keyLocksMu.Unlock()
	if r.keyLocks == nil {
		r.keyLocks = make(map[string]*sync.Mutex)
	}
	mu, ok := r.keyLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		r.keyLocks[key] = mu
	}
	return mu
}

type PutOptions struct {
	ExpectedCurrent manifest.Generation
	RequireMissing  bool
	// CommitID is the idempotency token of the submission. Empty derives a
	// stable id from key, chunk profile and plaintext content: repeating the
	// same bytes retries the same generation instead of adding references.
	CommitID string
}

type PutReceipt struct {
	manifest.PublishReceipt
	CommitID     string `json:"commit_id,omitempty"`
	Replayed     bool   `json:"replayed,omitempty"`
	Bytes        int64  `json:"bytes"`
	Chunks       int    `json:"chunks"`
	NewBlocks    int    `json:"new_blocks"`
	ReusedBlocks int    `json:"reused_blocks"`
}

func (r *Repository) Put(key string, input io.Reader, options PutOptions) (PutReceipt, error) {
	if input == nil {
		return PutReceipt{}, errors.New("nil object input")
	}
	// Snapshot the current generation as the commit basis. The conditional CAS
	// in the manifest store remains the final arbiter under concurrency.
	var previous manifest.Generation
	var oldObject *manifest.Object
	if pointer, err := r.manifests.Current(key); err == nil {
		previous = pointer.Generation
		object, getErr := r.manifests.Get(key, previous)
		if getErr != nil {
			return PutReceipt{}, getErr
		}
		oldObject = &object
	} else if !errors.Is(err, manifest.ErrNotFound) {
		return PutReceipt{}, err
	}
	splitter, err := chunker.New(input, r.options.Chunking)
	if err != nil {
		return PutReceipt{}, err
	}
	var refsList []manifest.ChunkRef
	stats := commit.Stats{}
	contentHash := sha256.New()
	for {
		chunk, nextErr := splitter.Next()
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return PutReceipt{}, nextErr
		}
		_, _ = contentHash.Write(chunk.Data)
		stored, putErr := r.blocks.Put(chunk.Data, r.options.Codec)
		if putErr != nil {
			return PutReceipt{}, putErr
		}
		refsList = append(refsList, manifest.ChunkRef{Ordinal: chunk.Ordinal, Offset: chunk.Offset, Length: int64(len(chunk.Data)), BlockID: stored.ID, StoredLength: stored.StoredLength, Codec: stored.Codec})
		stats.Bytes += int64(len(chunk.Data))
		stats.Chunks++
		if stored.Created {
			stats.NewBlocks++
		} else {
			stats.ReusedBlocks++
		}
	}
	commitID := options.CommitID
	contentSum := hex.EncodeToString(contentHash.Sum(nil))
	if commitID == "" {
		profileID, profileErr := chunker.ProfileID(r.options.Chunking)
		if profileErr != nil {
			return PutReceipt{}, profileErr
		}
		idSum := sha256.Sum256([]byte("contentquilt-commit-v1\x00" + key + "\x00" + profileID + "\x00" + contentSum))
		commitID = hex.EncodeToString(idSum[:])
	}
	object, err := manifest.NewObject(key, previous, r.options.Chunking, refsList, r.clock().Now())
	if err != nil {
		return PutReceipt{}, err
	}
	record := commit.Record{
		ID:          commitID,
		Kind:        commit.KindPut,
		Key:         key,
		State:       commit.StatePrepared,
		Condition:   manifest.PublishCondition{ExpectedCurrent: options.ExpectedCurrent, RequireMissing: options.RequireMissing},
		ContentHash: contentSum,
		New:         object,
		Old:         oldObject,
		Stats:       stats,
		CreatedAt:   r.clock().Now(),
	}
	final, replayed, submitErr := r.submitCommit(record)
	if submitErr != nil {
		return PutReceipt{}, submitErr
	}
	return receiptFromRecord(final, replayed), nil
}

func receiptFromRecord(record commit.Record, replayed bool) PutReceipt {
	receipt := PutReceipt{
		CommitID:     record.ID,
		Replayed:     replayed,
		Bytes:        record.Stats.Bytes,
		Chunks:       record.Stats.Chunks,
		NewBlocks:    record.Stats.NewBlocks,
		ReusedBlocks: record.Stats.ReusedBlocks,
	}
	if record.Receipt != nil {
		receipt.PublishReceipt = *record.Receipt
	}
	return receipt
}

// submitCommit durably records the intent and drives the state machine. An
// existing Done record is replayed exactly; an existing pending record is
// resumed (crash/retry); an Aborted record is a lost attempt and the fresh
// record takes its id for a new generation.
func (r *Repository) submitCommit(record commit.Record) (commit.Record, bool, error) {
	journal, err := r.CommitJournal()
	if err != nil {
		return record, false, err
	}
	mu := r.keyLock(record.Key)
	mu.Lock()
	defer mu.Unlock()
	if existing, loadErr := journal.Load(record.ID); loadErr == nil {
		if existing.Key != record.Key {
			return record, false, fmt.Errorf("commit id %s reused for different key %q (existing %q)", record.ID, record.Key, existing.Key)
		}
		if existing.State == commit.StateDone {
			return existing, true, nil
		}
		if existing.State != commit.StateAborted {
			if _, driveErr := r.driveLocked(journal, &existing); driveErr != nil {
				return existing, false, driveErr
			}
			return existing, false, nil
		}
		// Fall through: the prior attempt lost its conditional write.
	} else if !errors.Is(loadErr, commit.ErrNotFound) {
		return record, false, loadErr
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = r.clock().Now()
	}
	if err := journal.Save(record); err != nil {
		return record, false, err
	}
	if _, err := r.driveLocked(journal, &record); err != nil {
		return record, false, err
	}
	return record, false, nil
}

// driveLocked advances one record through manifest write → pointer CAS → refs
// exactly-once apply → done. The caller holds the per-key commit lock. Each
// step is idempotent on redrive and every state transition is persisted before
// the next side effect.
func (r *Repository) driveLocked(journal *commit.Journal, record *commit.Record) (commit.Outcome, error) {
	outcome := commit.Outcome{ID: record.ID, Key: record.Key, Kind: record.Kind, State: record.State, Generation: record.New.Generation}
	switch record.State {
	case commit.StateDone:
		outcome.Action = "replayed"
		outcome.Receipt = record.Receipt
		return outcome, nil
	case commit.StateAborted:
		outcome.Action = "aborted"
		outcome.Reason = record.Reason
		return outcome, nil
	}
	// Step 1: durable immutable manifest.
	if record.State == commit.StatePrepared {
		if err := r.manifests.WriteObject(record.New); err != nil {
			return outcome, err
		}
		record.State = commit.StateManifest
		if err := journal.Save(*record); err != nil {
			return outcome, err
		}
	}
	// Step 2: conditional current-pointer advance.
	if record.State == commit.StateManifest {
		publishReceipt, err := r.advancePointer(record)
		if err != nil {
			if errors.Is(err, manifest.ErrConflict) {
				record.State = commit.StateAborted
				record.Reason = err.Error()
				_ = journal.Save(*record)
				// The loser generation never became current; remove its
				// unpublished manifest so the chain stays linear and its blocks
				// are the only orphaned state for GC.
				_ = r.manifests.RemoveObject(record.Key, record.New.Generation)
				outcome.State = record.State
				outcome.Action = "aborted"
				outcome.Reason = record.Reason
				return outcome, err
			}
			return outcome, err
		}
		record.Receipt = &publishReceipt
		record.State = commit.StatePointer
		if err := journal.Save(*record); err != nil {
			return outcome, err
		}
	}
	// Step 3: reference ledger delta with a commit-scoped exactly-once marker.
	if record.State == commit.StatePointer {
		if err := r.refs.ApplyCommit(record.ID, record.Old, record.New); err != nil {
			return outcome, err
		}
		record.State = commit.StateDone
		if err := journal.Save(*record); err != nil {
			return outcome, err
		}
	}
	outcome.State = record.State
	outcome.Action = "completed"
	outcome.Receipt = record.Receipt
	return outcome, nil
}

// advancePointer makes the pointer step redrive-safe: a pointer already naming
// this record's generation means the rename happened before the journal state
// was advanced.
func (r *Repository) advancePointer(record *commit.Record) (manifest.PublishReceipt, error) {
	current, err := r.manifests.Current(record.Key)
	if err == nil && current.Generation == record.New.Generation {
		return manifest.PublishReceipt{Key: record.Key, Generation: record.New.Generation, Previous: record.New.Previous, Sequence: current.Sequence, Deleted: record.New.Deleted}, nil
	}
	if err != nil && !errors.Is(err, manifest.ErrNotFound) {
		return manifest.PublishReceipt{}, err
	}
	return r.manifests.AdvancePointer(record.New, record.Condition)
}

// RecoveryOutcome describes one commit reconciled by RecoverCommits.
type RecoveryOutcome struct {
	CommitID   string                   `json:"commit_id"`
	Key        string                   `json:"key"`
	Kind       commit.Kind              `json:"kind"`
	Action     string                   `json:"action"`
	State      commit.State             `json:"state"`
	Generation manifest.Generation      `json:"generation"`
	Reason     string                   `json:"reason,omitempty"`
	Receipt    *manifest.PublishReceipt `json:"receipt,omitempty"`
}

// RecoverCommits drives every non-terminal journal record to completion or
// abort and then reconciles the ledger counts with the current generations
// and live leases. It is invoked automatically by Open and may be called again
// after clearing a transient fault.
func (r *Repository) RecoverCommits() ([]RecoveryOutcome, error) {
	journal, err := r.CommitJournal()
	if err != nil {
		return nil, err
	}
	records, err := journal.List()
	if err != nil {
		return nil, err
	}
	var outcomes []RecoveryOutcome
	for _, listed := range records {
		if listed.State == commit.StateDone || listed.State == commit.StateAborted {
			continue
		}
		record := listed
		outcome, driveErr := r.driveCommit(&record)
		if driveErr != nil {
			return outcomes, fmt.Errorf("recover commit %s for key %q: %w", record.ID, record.Key, driveErr)
		}
		outcomes = append(outcomes, RecoveryOutcome{
			CommitID: outcome.ID, Key: outcome.Key, Kind: outcome.Kind, Action: outcome.Action,
			State: outcome.State, Generation: outcome.Generation, Reason: outcome.Reason, Receipt: outcome.Receipt,
		})
	}
	// Final convergence net: even a record whose marker bookkeeping was
	// interrupted is aligned to the authoritative current set plus leases.
	current, err := r.manifests.ListCurrent(false)
	if err != nil {
		return outcomes, err
	}
	if _, err := r.refs.Reconcile(current, r.manifests.Get, true); err != nil {
		return outcomes, fmt.Errorf("reconcile reference ledger after recovery: %w", err)
	}
	return outcomes, nil
}

func (r *Repository) driveCommit(record *commit.Record) (commit.Outcome, error) {
	mu := r.keyLock(record.Key)
	mu.Lock()
	defer mu.Unlock()
	journal, err := r.CommitJournal()
	if err != nil {
		return commit.Outcome{}, err
	}
	return r.driveLocked(journal, record)
}

func (r *Repository) Delete(key string, expected manifest.Generation) (manifest.PublishReceipt, error) {
	old, err := r.manifests.Get(key, "")
	if err != nil {
		return manifest.PublishReceipt{}, err
	}
	if expected != "" && old.Generation != expected {
		return manifest.PublishReceipt{}, manifest.ErrConflict
	}
	// Deleting an already-tombstoned key is an idempotent no-op.
	if old.Deleted {
		return manifest.PublishReceipt{Key: key, Generation: old.Generation, Deleted: true}, nil
	}
	tombstone, err := manifest.NewTombstone(key, old.Generation, r.clock().Now())
	if err != nil {
		return manifest.PublishReceipt{}, err
	}
	idSum := sha256.Sum256([]byte("contentquilt-delete-v1\x00" + key + "\x00" + string(old.Generation)))
	record := commit.Record{
		ID:        hex.EncodeToString(idSum[:]),
		Kind:      commit.KindDelete,
		Key:       key,
		State:     commit.StatePrepared,
		Condition: manifest.PublishCondition{ExpectedCurrent: old.Generation},
		New:       tombstone,
		Old:       &old,
		CreatedAt: r.clock().Now(),
	}
	final, _, err := r.submitCommit(record)
	if err != nil {
		return manifest.PublishReceipt{}, err
	}
	if final.Receipt == nil {
		return manifest.PublishReceipt{}, errors.New("delete commit completed without receipt")
	}
	return *final.Receipt, nil
}

func (r *Repository) OpenObject(key string, generation manifest.Generation) (*readpath.Handle, error) {
	return r.reader.Open(key, generation)
}

// PinObject opens an immutable generation and records a durable lease before GC can plan deletion.
// The returned release function is idempotent.
func (r *Repository) PinObject(key string, generation manifest.Generation, leaseID string, ttl time.Duration) (*readpath.Handle, func() error, error) {
	handle, err := r.reader.Open(key, generation)
	if err != nil {
		return nil, nil, err
	}
	if _, err := r.refs.Acquire(leaseID, key, handle.Object(), ttl); err != nil {
		return nil, nil, err
	}
	return handle, func() error { return r.refs.Release(leaseID) }, nil
}

func (r *Repository) Blocks() *blockstore.Store  { return r.blocks }
func (r *Repository) Manifests() *manifest.Store { return r.manifests }
func (r *Repository) References() *refs.Ledger   { return r.refs }
func (r *Repository) Reader() *readpath.Reader   { return r.reader }

func (r *Repository) AddPackFallback(path, indexPath string) error {
	pack, err := blockstore.OpenPack(path, indexPath)
	if err != nil {
		return err
	}
	reader, err := readpath.New(r.manifests, []readpath.Source{r.blocks, pack}, nil)
	if err != nil {
		return err
	}
	r.reader = reader
	return nil
}

func (r *Repository) Collect() (refs.SweepReceipt, error) {
	ids, err := r.blocks.IDs()
	if err != nil {
		return refs.SweepReceipt{}, err
	}
	plan := r.refs.Plan(ids)
	return r.refs.Sweep(plan, r.blocks)
}

func (r *Repository) BuildPack(name string) (blockstore.PackIndex, string, error) {
	ids, err := r.blocks.IDs()
	if err != nil {
		return blockstore.PackIndex{}, "", err
	}
	path := filepath.Join(r.root, "packs", name+".cqpack")
	index, err := blockstore.BuildPack(path, r.blocks, ids)
	return index, path, err
}
