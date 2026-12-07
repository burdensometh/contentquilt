// Package contentquilt wires the chunker, block store, manifests, read path, references, and verifier.
package contentquilt

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/history"
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/refs"
)

// ErrReadOnlyReplica is returned when a normal mutation targets a key that
// was registered as a read-only historical replica.
var ErrReadOnlyReplica = errors.New("object key is a read-only historical replica")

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
	history   *history.Registry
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
	historyRegistry, err := history.OpenRegistry(filepath.Join(root, "imports", "registry.json"))
	if err != nil {
		return nil, err
	}
	reader, err := readpath.New(manifests, []readpath.Source{blocks}, nil)
	if err != nil {
		return nil, err
	}
	return &Repository{root: root, options: options, blocks: blocks, manifests: manifests, refs: ledger, reader: reader, history: historyRegistry}, nil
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
	if oldObject != nil && oldObject.ReadOnly {
		return PutReceipt{}, fmt.Errorf("%w: %q", ErrReadOnlyReplica, key)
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
	if old.ReadOnly {
		return manifest.PublishReceipt{}, fmt.Errorf("%w: %q", ErrReadOnlyReplica, key)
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

func (r *Repository) Blocks() *blockstore.Store          { return r.blocks }
func (r *Repository) Manifests() *manifest.Store         { return r.manifests }
func (r *Repository) References() *refs.Ledger           { return r.refs }
func (r *Repository) Reader() *readpath.Reader           { return r.reader }
func (r *Repository) HistoryRegistry() *history.Registry { return r.history }
func (r *Repository) Root() string                       { return r.root }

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
