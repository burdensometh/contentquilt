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
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/refs"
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
	receipts  *refs.ReceiptJournal
	reader    *readpath.Reader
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
	receiptJournal, err := refs.OpenReceiptJournal(filepath.Join(root, "refs", "receipts"), options.Clock)
	if err != nil {
		return nil, err
	}
	reader, err := readpath.New(manifests, []readpath.Source{blocks}, nil)
	if err != nil {
		return nil, err
	}
	return &Repository{root: root, options: options, blocks: blocks, manifests: manifests, refs: ledger, receipts: receiptJournal, reader: reader}, nil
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
	if _, err := r.receipts.Append(object, published); err != nil {
		return PutReceipt{}, fmt.Errorf("append publish receipt for %s@%s: %w", key, object.Generation, err)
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
	if _, err := r.receipts.Append(tombstone, receipt); err != nil {
		return receipt, fmt.Errorf("append tombstone receipt for %s: %w", key, err)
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

// Root returns the repository root directory.
func (r *Repository) Root() string { return r.root }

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

// ReceiptJournal exposes the durable publish-receipt journal.
func (r *Repository) ReceiptJournal() *refs.ReceiptJournal { return r.receipts }

// Receipts returns the durable publish-receipt journal.
func (r *Repository) Receipts() *refs.ReceiptJournal { return r.receipts }

// ReceiptsDir returns the directory containing ordered object publish receipts.
func (r *Repository) ReceiptsDir() string { return r.receipts.Dir() }

// RebuildFromReceipts incrementally reconstructs the reference counts from
// the object publish-receipt directory instead of scanning every historical
// manifest. Only each key's current generation and live leased noncurrent
// generations contribute; tombstones contribute no blocks.
//
// With no arguments the repository's own journal is used and the current
// generation set is anchored to the catalog current pointers (read after the
// receipt sequence is enumerated), so duplicate, reordered, or truncated
// receipts around a current switch cannot change the final counts. The returned
// report names the exact directory sequence the result is bound to.
//
// Optional arguments support recovery tooling and tests: a string overrides
// the receipt directory; a refs.ReceiptLookup or matching function overrides
// targeted manifest lookup; []manifest.Pointer / []refs.CurrentAnchor supply
// anchors; a refs.RebuildOption is passed through.
func (r *Repository) RebuildFromReceipts(optional ...any) (refs.ReceiptRebuildReport, error) {
	dir := r.receipts.Dir()
	lookup := refs.ReceiptLookup(r.manifests.Get)
	var options []refs.RebuildOption
	for _, arg := range optional {
		switch value := arg.(type) {
		case string:
			dir = value
		case refs.ReceiptLookup:
			lookup = value
		case func(string, manifest.Generation) (manifest.Object, error):
			lookup = refs.ReceiptLookup(value)
		case []manifest.Pointer:
			options = append(options, refs.WithCurrentPointers(value))
		case []refs.CurrentAnchor:
			options = append(options, refs.WithCurrentAnchors(value))
		case refs.RebuildOption:
			options = append(options, value)
		default:
			return refs.ReceiptRebuildReport{}, fmt.Errorf("unsupported RebuildFromReceipts argument %T", arg)
		}
	}
	if len(options) == 0 && dir == r.receipts.Dir() {
		// Anchor to the atomic current-pointer switch authority. The provider
		// runs after the directory enumeration so a publish landing during the
		// scan is either inside the captured sequence or recovered via its
		// pointer and immutable manifest.
		options = append(options, refs.WithAnchorProvider(func() ([]refs.CurrentAnchor, error) {
			pointers, err := r.manifests.ListPointers()
			if err != nil {
				return nil, err
			}
			return refs.CurrentAnchorsFromPointers(pointers), nil
		}))
	}
	return r.refs.RebuildFromReceiptDirectory(dir, lookup, options...)
}

// RebuildLedgerFromReceipts is an explicit alias for RebuildFromReceipts.
func (r *Repository) RebuildLedgerFromReceipts(optional ...any) (refs.ReceiptRebuildReport, error) {
	return r.RebuildFromReceipts(optional...)
}

// ReconstructLedgerFromReceipts is an explicit alias for RebuildFromReceipts.
func (r *Repository) ReconstructLedgerFromReceipts(optional ...any) (refs.ReceiptRebuildReport, error) {
	return r.RebuildFromReceipts(optional...)
}

// RebuildReferencesFromReceipts is an explicit alias for RebuildFromReceipts.
func (r *Repository) RebuildReferencesFromReceipts(optional ...any) (refs.ReceiptRebuildReport, error) {
	return r.RebuildFromReceipts(optional...)
}

// RebuildLedger rebuilds the reference ledger from publish receipts.
func (r *Repository) RebuildLedger() (refs.ReceiptRebuildReport, error) {
	return r.RebuildFromReceipts()
}

// RecoverLedgerFromReceipts is an explicit alias for RebuildFromReceipts.
func (r *Repository) RecoverLedgerFromReceipts(optional ...any) (refs.ReceiptRebuildReport, error) {
	return r.RebuildFromReceipts(optional...)
}

// RestoreLedgerFromReceipts is an explicit alias for RebuildFromReceipts.
func (r *Repository) RestoreLedgerFromReceipts(optional ...any) (refs.ReceiptRebuildReport, error) {
	return r.RebuildFromReceipts(optional...)
}

// RecoverLedger is an alias for the receipt-driven ledger rebuild.
func (r *Repository) RecoverLedger() (refs.ReceiptRebuildReport, error) {
	return r.RebuildFromReceipts()
}
