// Package contentquilt wires the chunker, block store, manifests, read path, references, and verifier.
package contentquilt

import (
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
)

type Options struct {
	Chunking chunker.Config
	Codec    blockstore.Codec
	Clock    refs.Clock
	// BlockHook, when set, is passed to the loose block store so native tests
	// can inject deterministic rename/delete failure boundaries. Hook is an
	// alias accepted for the same purpose.
	BlockHook blockstore.Hook
	Hook      blockstore.Hook
}

func DefaultOptions() Options {
	return Options{Chunking: chunker.DefaultConfig(), Codec: blockstore.CodecZlib, Clock: refs.RealClock{}}
}

type Repository struct {
	root        string
	options     Options
	blocks      *blockstore.Store
	manifests   *manifest.Store
	refs        *refs.Ledger
	locations   *blockstore.LocationCatalog
	reader      *readpath.Reader
	readerMu    sync.RWMutex
	packSources []readpath.Source
}

func Open(root string, options Options) (*Repository, error) {
	if err := options.Chunking.Validate(); err != nil {
		return nil, err
	}
	if options.Clock == nil {
		options.Clock = refs.RealClock{}
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	blockHook := options.BlockHook
	if blockHook == nil {
		blockHook = options.Hook
	}
	blocks, err := blockstore.Open(filepath.Join(root, "data"), blockHook)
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
	locations, err := blockstore.OpenLocationCatalog(filepath.Join(root, "data", "locations.json"))
	if err != nil {
		return nil, err
	}
	repo := &Repository{
		root:      root,
		options:   options,
		blocks:    blocks,
		manifests: manifests,
		refs:      ledger,
		locations: locations,
	}
	// Packs registered by completed (or durable-switch) migrations survive a
	// process restart: attach every non-quarantined catalog pack ahead of any
	// new read. The loose store stays first so current CQB2 writes read direct.
	sources := []readpath.Source{blocks}
	attachedPacks := make(map[string]struct{})
	for _, locs := range locations.Snapshot().Blocks {
		for _, location := range locs {
			if location.Kind != blockstore.LocationPack || location.Quarantined {
				continue
			}
			key := location.PackPath
			if key == "" {
				key = location.Name
			}
			if _, seen := attachedPacks[key]; seen {
				continue
			}
			attachedPacks[key] = struct{}{}
			pack, packErr := blockstore.OpenPack(location.PackPath, location.IndexPath)
			if packErr != nil {
				return nil, fmt.Errorf("attach registered pack %s: %w", location.Name, packErr)
			}
			sources = append(sources, pack)
			repo.packSources = append(repo.packSources, pack)
		}
	}
	reader, err := readpath.New(manifests, sources, nil)
	if err != nil {
		return nil, err
	}
	repo.reader = reader
	return repo, nil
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
	return r.attachPackSource(pack)
}

// attachPackSource adds a pack to the live read source list exactly once by
// source name and atomically swaps the Reader's snapshot. Existing handles keep
// using the same Reader and pick up the new source on their next block lookup.
func (r *Repository) attachPackSource(pack *blockstore.PackSource) error {
	r.readerMu.Lock()
	defer r.readerMu.Unlock()
	for _, existing := range r.packSources {
		if existing.Name() == pack.Name() {
			return r.reader.ReplaceSources(r.readSourcesLocked()...)
		}
	}
	r.packSources = append(r.packSources, pack)
	return r.reader.ReplaceSources(r.readSourcesLocked()...)
}

func (r *Repository) readSourcesLocked() []readpath.Source {
	sources := make([]readpath.Source, 0, 1+len(r.packSources))
	sources = append(sources, r.blocks)
	sources = append(sources, r.packSources...)
	return sources
}

// LocationCatalog exposes the durable physical-location registry.
func (r *Repository) LocationCatalog() *blockstore.LocationCatalog { return r.locations }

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
