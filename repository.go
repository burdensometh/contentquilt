// Package contentquilt wires the chunker, block store, manifests, read path, references, and verifier.
package contentquilt

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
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
	// ReadHook is passed to the read path (nil selects NoopHook). It is the
	// deterministic injection point for native read interleavings.
	ReadHook readpath.Hook
	// ReceiptSink overrides the default durable receipt journal at
	// <root>/receipts. A failing sink must not fail reads.
	ReceiptSink readpath.ReceiptSink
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
	reader      *readpath.Reader
	locations   *blockstore.LocationCatalog
	journal     *readpath.FileReceiptJournal
	receiptSink readpath.ReceiptSink
	readHook    readpath.Hook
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
	locations, err := blockstore.OpenLocationCatalog(filepath.Join(root, "locations.json"))
	if err != nil {
		return nil, err
	}
	var receiptSink readpath.ReceiptSink
	var journal *readpath.FileReceiptJournal
	if options.ReceiptSink != nil {
		receiptSink = options.ReceiptSink
	} else {
		journal, err = readpath.NewFileReceiptJournal(filepath.Join(root, "receipts"))
		if err != nil {
			return nil, err
		}
		receiptSink = journal
	}
	sources := []readpath.Source{blocks}
	for _, pack := range discoverPackSources(filepath.Join(root, "packs")) {
		sources = append(sources, pack)
		if err := locations.RegisterPack(pack.PackPath(), pack.IndexPath(), pack.Index()); err != nil {
			return nil, err
		}
	}
	reader, err := readpath.NewWithReceiptSink(manifests, sources, options.ReadHook, receiptSink)
	if err != nil {
		return nil, err
	}
	return &Repository{
		root:        root,
		options:     options,
		blocks:      blocks,
		manifests:   manifests,
		refs:        ledger,
		reader:      reader,
		locations:   locations,
		journal:     journal,
		receiptSink: receiptSink,
		readHook:    options.ReadHook,
	}, nil
}

// discoverPackSources loads every complete pack (pack file plus index) found in
// the repository packs directory, ordered by source name. Incomplete packs
// (for example a pack whose index was never published) are skipped.
func discoverPackSources(packDir string) []*blockstore.PackSource {
	entries, err := os.ReadDir(packDir)
	if err != nil {
		return nil
	}
	var packs []*blockstore.PackSource
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".cqpack" {
			continue
		}
		packPath := filepath.Join(packDir, entry.Name())
		pack, err := blockstore.OpenPack(packPath, packPath+".index.json")
		if err != nil {
			continue
		}
		packs = append(packs, pack)
	}
	sort.Slice(packs, func(i, j int) bool { return packs[i].Name() < packs[j].Name() })
	return packs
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
	blockIDs := make([]blockstore.ID, 0, len(refsList))
	seenBlocks := make(map[blockstore.ID]struct{}, len(refsList))
	for _, ref := range refsList {
		if _, seen := seenBlocks[ref.BlockID]; seen {
			continue
		}
		seenBlocks[ref.BlockID] = struct{}{}
		blockIDs = append(blockIDs, ref.BlockID)
	}
	if err := r.locations.RegisterLoose(blockIDs); err != nil {
		return PutReceipt{}, fmt.Errorf("register loose locations: %w", err)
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
	reader, err := readpath.NewWithReceiptSink(r.manifests, []readpath.Source{r.blocks, pack}, r.readHook, r.receiptSink)
	if err != nil {
		return err
	}
	r.reader = reader
	if err := r.locations.RegisterPack(path, indexPath, pack.Index()); err != nil {
		return err
	}
	return nil
}

func (r *Repository) LocationCatalog() *blockstore.LocationCatalog { return r.locations }
func (r *Repository) ReceiptJournal() *readpath.FileReceiptJournal { return r.journal }
func (r *Repository) ReceiptSink() readpath.ReceiptSink            { return r.receiptSink }

// AlternateReaders returns the non-primary block sources as verify.NamedReader
// values (pack fallbacks), suitable for PlanRepair/ApplyRepair.
func (r *Repository) AlternateReaders() []verify.NamedReader {
	alternates := make([]verify.NamedReader, 0, len(r.reader.Sources()))
	for _, source := range r.reader.Sources() {
		if source.Name() == r.blocks.Name() {
			continue
		}
		named, err := verify.NamedAlternate(source.Name(), source)
		if err != nil {
			continue
		}
		alternates = append(alternates, named)
	}
	return alternates
}

// ProcessReceipts consumes the durable receipt journal: it loads every pending
// receipt, extracts deduplicated root causes and re-verifies each fault against
// the live loose store. Still-broken locations enter the repair queue (and are
// marked quarantined in the location catalog); healthy locations are reported as
// resolved and never queued. Consumed receipt files are archived.
func (r *Repository) ProcessReceipts() (verify.Consumption, error) {
	if r.journal == nil {
		return verify.Consumption{}, errors.New("file receipt journal is not configured; provide Options.ReceiptSink for in-process receipt handling")
	}
	stored, err := r.journal.Pending()
	if err != nil {
		return verify.Consumption{}, err
	}
	receipts := make([]readpath.Receipt, 0, len(stored))
	paths := make([]string, 0, len(stored))
	for _, item := range stored {
		receipts = append(receipts, item.Receipt)
		paths = append(paths, item.Path)
	}
	consumption := verify.ConsumeReceipts(receipts, r.blocks, r.AlternateReaders())
	for _, item := range consumption.Queued {
		// Every queued fault was re-verified as still failing on the loose
		// primary, so mark that physical location quarantined for maintainers.
		reason := item.Reason
		if reason == "" {
			reason = "read receipt root cause re-verified on primary"
		}
		if err := r.locations.Quarantine(item.BlockID, r.blocks.Name(), reason); err != nil {
			if registerErr := r.locations.RegisterLoose([]blockstore.ID{item.BlockID}); registerErr == nil {
				if quarantineErr := r.locations.Quarantine(item.BlockID, r.blocks.Name(), reason); quarantineErr != nil {
					consumption.Notes = append(consumption.Notes, fmt.Sprintf("quarantine %s: %v", item.BlockID, quarantineErr))
				}
			} else {
				consumption.Notes = append(consumption.Notes, fmt.Sprintf("quarantine %s: %v", item.BlockID, err))
			}
		}
	}
	for _, path := range paths {
		if err := r.journal.Ack(path); err != nil {
			return consumption, err
		}
	}
	return consumption, nil
}

// AuditReceipts is the audit-worded entry point for the durable receipt
// journal; it is equivalent to ProcessReceipts.
func (r *Repository) AuditReceipts() (verify.Consumption, error) {
	return r.ProcessReceipts()
}

// ApplyReceiptQueue applies the repair plan produced by ProcessReceipts using
// the verified pack alternates, then clears the quarantine marker for every
// restored loose location.
func (r *Repository) ApplyReceiptQueue(consumption verify.Consumption) (verify.RepairReceipt, error) {
	plan := consumption.Plan
	if len(plan.Items) == 0 && len(consumption.Queued) > 0 {
		plan = verify.RepairPlan{CreatedAt: r.options.Clock.Now(), Items: consumption.Queued}
	}
	repairReceipt, err := verify.ApplyRepair(plan, r.blocks, r.AlternateReaders())
	if err != nil {
		return repairReceipt, err
	}
	for _, item := range repairReceipt.Applied {
		if item.Action != verify.RepairRestoreLoose {
			continue
		}
		if err := r.locations.RegisterLoose([]blockstore.ID{item.BlockID}); err != nil {
			return repairReceipt, fmt.Errorf("clear quarantine via location catalog for %s: %w", item.BlockID, err)
		}
	}
	return repairReceipt, nil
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
	if err := r.locations.RegisterPack(path, path+".index.json", index); err != nil {
		return blockstore.PackIndex{}, "", err
	}
	return index, path, nil
}
