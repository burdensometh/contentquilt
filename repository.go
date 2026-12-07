// Package contentquilt wires the chunker, block store, manifests, read path, references, and verifier.
package contentquilt

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/refs"
	"contentquilt/verify"
)

type Options struct {
	Chunking chunker.Config
	Codec    blockstore.Codec
	Clock    refs.Clock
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
	packs     []*blockstore.PackSource

	catalogMu sync.Mutex
	catalog   *blockstore.LocationCatalog
}

// LocationCatalog lazily opens the physical-location directory under the
// repository root. Repair and pack registration share the same instance.
func (r *Repository) LocationCatalog() (*blockstore.LocationCatalog, error) {
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	if r.catalog == nil {
		catalog, err := blockstore.OpenLocationCatalog(filepath.Join(r.root, "locations.json"))
		if err != nil {
			return nil, err
		}
		r.catalog = catalog
	}
	return r.catalog, nil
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
	blocks, err := blockstore.Open(filepath.Join(root, "data"), nil)
	if err != nil {
		return nil, err
	}
	manifests, err := manifest.Open(filepath.Join(root, "catalog"), nil)
	if err != nil {
		return nil, err
	}
	ledger, err := refs.Open(filepath.Join(root, "refs", "ledger.json"), options.Clock)
	if err != nil {
		return nil, err
	}
	reader, err := readpath.New(manifests, []readpath.Source{blocks}, nil)
	if err != nil {
		return nil, err
	}
	return &Repository{root: root, options: options, blocks: blocks, manifests: manifests, refs: ledger, reader: reader}, nil
}

type PutOptions struct {
	ExpectedCurrent manifest.Generation
	RequireMissing  bool
}

type PutReceipt struct {
	manifest.PublishReceipt
	Bytes        int64 `json:"bytes"`
	Chunks       int   `json:"chunks"`
	NewBlocks    int   `json:"new_blocks"`
	ReusedBlocks int   `json:"reused_blocks"`
}

func (r *Repository) Put(key string, input io.Reader, options PutOptions) (PutReceipt, error) {
	if input == nil {
		return PutReceipt{}, errors.New("nil object input")
	}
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
	receipt := PutReceipt{}
	for {
		chunk, nextErr := splitter.Next()
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return PutReceipt{}, nextErr
		}
		stored, putErr := r.blocks.Put(chunk.Data, r.options.Codec)
		if putErr != nil {
			return PutReceipt{}, putErr
		}
		refsList = append(refsList, manifest.ChunkRef{Ordinal: chunk.Ordinal, Offset: chunk.Offset, Length: int64(len(chunk.Data)), BlockID: stored.ID, StoredLength: stored.StoredLength, Codec: stored.Codec})
		receipt.Bytes += int64(len(chunk.Data))
		receipt.Chunks++
		if stored.Created {
			receipt.NewBlocks++
		} else {
			receipt.ReusedBlocks++
		}
	}
	object, err := manifest.NewObject(key, previous, r.options.Chunking, refsList, r.options.Clock.Now())
	if err != nil {
		return PutReceipt{}, err
	}
	published, err := r.manifests.Publish(object, manifest.PublishCondition{ExpectedCurrent: options.ExpectedCurrent, RequireMissing: options.RequireMissing})
	if err != nil {
		return PutReceipt{}, err
	}
	if err := r.refs.ApplyPublish(oldObject, object); err != nil {
		return PutReceipt{}, fmt.Errorf("manifest published at %s but ref update requires rebuild: %w", object.Generation, err)
	}
	receipt.PublishReceipt = published
	return receipt, nil
}

func (r *Repository) Delete(key string, expected manifest.Generation) (manifest.PublishReceipt, error) {
	old, err := r.manifests.Get(key, "")
	if err != nil {
		return manifest.PublishReceipt{}, err
	}
	if expected != "" && old.Generation != expected {
		return manifest.PublishReceipt{}, manifest.ErrConflict
	}
	tombstone, err := manifest.NewTombstone(key, old.Generation, r.options.Clock.Now())
	if err != nil {
		return manifest.PublishReceipt{}, err
	}
	receipt, err := r.manifests.Publish(tombstone, manifest.PublishCondition{ExpectedCurrent: old.Generation})
	if err != nil {
		return manifest.PublishReceipt{}, err
	}
	if err := r.refs.ApplyPublish(&old, tombstone); err != nil {
		return receipt, err
	}
	return receipt, nil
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
	r.packs = append(r.packs, pack)
	// Keep the location directory consistent when one has been opened.
	r.catalogMu.Lock()
	catalog := r.catalog
	r.catalogMu.Unlock()
	if catalog != nil {
		index, err := loadPackIndex(indexPath)
		if err != nil {
			return err
		}
		if err := catalog.RegisterPack(path, indexPath, index); err != nil {
			return err
		}
	}
	return nil
}

func loadPackIndex(indexPath string) (blockstore.PackIndex, error) {
	data, err := os.ReadFile(indexPath)
	if err != nil {
		return blockstore.PackIndex{}, err
	}
	var index blockstore.PackIndex
	if err := json.Unmarshal(data, &index); err != nil {
		return blockstore.PackIndex{}, err
	}
	return index, nil
}

// RepairLooseBlock restores a damaged or missing loose block from a healthy
// pack replica, re-verifying plaintext identity before any write and updating
// the physical-location catalog in a recoverable order. Concurrent calls for
// the same block converge on a single loose copy; the logical id and the
// reference ledger are untouched.
func (r *Repository) RepairLooseBlock(id blockstore.ID) (verify.RestoreOutcome, error) {
	if _, err := blockstore.ParseID(string(id)); err != nil {
		return verify.RestoreOutcome{}, err
	}
	catalog, err := r.LocationCatalog()
	if err != nil {
		return verify.RestoreOutcome{}, err
	}
	alternates := make([]verify.NamedReader, 0, len(r.packs))
	for _, pack := range r.packs {
		named, err := verify.NamedAlternate(pack.Name(), pack)
		if err != nil {
			return verify.RestoreOutcome{}, err
		}
		alternates = append(alternates, named)
	}
	repairer, err := verify.NewRepairer(r.blocks, catalog, alternates, nil)
	if err != nil {
		return verify.RestoreOutcome{}, err
	}
	return repairer.RestoreLoose(id)
}

// RepairLooseBlocks repairs many blocks; a failure on one block is collected
// rather than aborting the rest.
func (r *Repository) RepairLooseBlocks(ids []blockstore.ID) ([]verify.RestoreOutcome, error) {
	catalog, err := r.LocationCatalog()
	if err != nil {
		return nil, err
	}
	alternates := make([]verify.NamedReader, 0, len(r.packs))
	for _, pack := range r.packs {
		named, err := verify.NamedAlternate(pack.Name(), pack)
		if err != nil {
			return nil, err
		}
		alternates = append(alternates, named)
	}
	repairer, err := verify.NewRepairer(r.blocks, catalog, alternates, nil)
	if err != nil {
		return nil, err
	}
	outcomes := make([]verify.RestoreOutcome, 0, len(ids))
	var failures []error
	for _, id := range ids {
		outcome, repairErr := repairer.RestoreLoose(id)
		outcomes = append(outcomes, outcome)
		if repairErr != nil {
			failures = append(failures, fmt.Errorf("repair %s: %w", id, repairErr))
		}
	}
	return outcomes, errors.Join(failures...)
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
	if err != nil {
		return blockstore.PackIndex{}, "", err
	}
	r.catalogMu.Lock()
	catalog := r.catalog
	r.catalogMu.Unlock()
	if catalog != nil {
		if err := catalog.RegisterLoose(ids); err != nil {
			return blockstore.PackIndex{}, "", err
		}
		if err := catalog.RegisterPack(path, path+".index.json", index); err != nil {
			return blockstore.PackIndex{}, "", err
		}
	}
	return index, path, err
}
