package contentquilt

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/history"
	"contentquilt/manifest"
)

// HistoryDocument is the external retained historical object list contract.
// It is re-exported at the repository package so callers can use either
// contentquilt.HistoryDocument or contentquilt/history.Document.
type HistoryDocument = history.Document

// HistoryBlock is one claimed chunk of a historical list.
type HistoryBlock = history.Block

// HistoryRecord is the durable idempotency record of a registered replica.
type HistoryRecord = history.Record

// ImportHistoryOptions controls one historical-list adoption.
type ImportHistoryOptions struct {
	// IdempotencyKey overrides the registry key derived from (target key,
	// canonical document). Repeat calls with the same key return the original
	// generation.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// ImportID is an optional stable external list identity. When the document
	// already carries ImportID it is used for diagnostics; the registry key is
	// still bound to the destination key.
	ImportID string `json:"import_id,omitempty"`
	// Writable opts out of the read-only replica marking. The default and the
	// required operating mode is read-only.
	Writable bool `json:"writable,omitempty"`
	// VerifyOnly runs every plaintext identity and logical-length proof and
	// ingests payload blocks, but never publishes a manifest or registry
	// record. It is the "prove first" dry run.
	VerifyOnly bool `json:"verify_only,omitempty"`
}

// HistoryImportOptions and ImportOptions are accepted aliases for callers
// that name the options type differently.
type HistoryImportOptions = ImportHistoryOptions
type ImportOptions = ImportHistoryOptions
type HistoricalImportOptions = ImportHistoryOptions

// ImportHistoryReceipt is the outcome of registering a historical list as a
// read-only replica under TargetKey.
type ImportHistoryReceipt struct {
	manifest.PublishReceipt

	// Fingerprint is the canonical content fingerprint of the list.
	Fingerprint string `json:"fingerprint,omitempty"`
	// RegistryKey is the idempotency key under which the adoption is recorded.
	RegistryKey string `json:"registry_key,omitempty"`
	// ImportID is the external list identity, when provided.
	ImportID string `json:"import_id,omitempty"`
	// SourceKey is the original key named by the list, when known.
	SourceKey string `json:"source_key,omitempty"`

	Bytes        int64 `json:"bytes"`
	Chunks       int   `json:"chunks"`
	NewBlocks    int   `json:"new_blocks"`
	ReusedBlocks int   `json:"reused_blocks"`
	Verified     int   `json:"verified_blocks"`

	// Idempotent is true when this call returned the registration made by an
	// earlier import instead of creating a new generation.
	Idempotent bool `json:"idempotent"`
	// ReadOnly reports whether the registered key is protected from mutation.
	ReadOnly bool `json:"read_only"`
}

// ImportHistory adopts an externally retained historical object list under
// targetKey as an immutable, read-only replica.
//
// Every block is proven (plaintext SHA-256 identity and logical length) and
// migrated into the content-addressed block store BEFORE the replica manifest
// is published. If any block is missing or defective the method returns an
// error and targetKey has no current pointer: the whole copy is invisible.
// Blocks whose plaintext identity already exists (including blocks produced
// by a different chunking strategy) are reused, so adopting the list never
// re-uploads data the store already holds.
//
// Repeating the same adoption returns the original generation and does not
// add another reference. The published manifest goes through the normal
// reference ledger, so the new key's references are counted separately from
// the source key's; replacing or deleting the source key cannot reclaim blocks
// still held by the replica.
//
// Options are variadic so the common two-argument call
// (repo.ImportHistory(key, doc)) and the explicit-options call both work.
func (r *Repository) ImportHistory(targetKey string, doc *history.Document, options ...ImportHistoryOptions) (ImportHistoryReceipt, error) {
	opts := ImportHistoryOptions{}
	if len(options) > 0 {
		opts = options[0]
	}
	return r.importHistory(targetKey, doc, opts)
}

// ImportHistorical is an alias for ImportHistory.
func (r *Repository) ImportHistorical(targetKey string, doc *history.Document, options ...ImportHistoryOptions) (ImportHistoryReceipt, error) {
	return r.ImportHistory(targetKey, doc, options...)
}

// ImportHistoryList is an alias for ImportHistory.
func (r *Repository) ImportHistoryList(targetKey string, doc *history.Document, options ...ImportHistoryOptions) (ImportHistoryReceipt, error) {
	return r.ImportHistory(targetKey, doc, options...)
}

// Import is the shortest alias for adopting a historical list.
func (r *Repository) Import(targetKey string, doc *history.Document, options ...ImportHistoryOptions) (ImportHistoryReceipt, error) {
	return r.ImportHistory(targetKey, doc, options...)
}

// ImportHistoryReader parses a list from r and adopts it.
func (r *Repository) ImportHistoryReader(targetKey string, reader io.Reader, options ...ImportHistoryOptions) (ImportHistoryReceipt, error) {
	doc, err := history.Parse(reader)
	if err != nil {
		return ImportHistoryReceipt{}, err
	}
	return r.ImportHistory(targetKey, doc, options...)
}

// ImportHistoryFile reads a list document from path and adopts it.
func (r *Repository) ImportHistoryFile(targetKey, path string, options ...ImportHistoryOptions) (ImportHistoryReceipt, error) {
	file, err := os.Open(path)
	if err != nil {
		return ImportHistoryReceipt{}, err
	}
	defer file.Close()
	return r.ImportHistoryReader(targetKey, file, options...)
}

// RegisterHistoryReplica is a descriptive alias for ImportHistory.
func (r *Repository) RegisterHistoryReplica(targetKey string, doc *history.Document, options ...ImportHistoryOptions) (ImportHistoryReceipt, error) {
	return r.ImportHistory(targetKey, doc, options...)
}

func (r *Repository) importHistory(targetKey string, doc *history.Document, opts ImportHistoryOptions) (ImportHistoryReceipt, error) {
	if doc == nil {
		return ImportHistoryReceipt{}, errors.New("nil history document")
	}
	doc.Normalize()
	if strings.TrimSpace(targetKey) == "" {
		targetKey = strings.TrimSpace(doc.TargetKey)
	}
	if strings.TrimSpace(targetKey) == "" {
		return ImportHistoryReceipt{}, errors.New("import target key required")
	}
	if opts.ImportID == "" {
		opts.ImportID = doc.ImportID
	}
	if err := doc.Validate(); err != nil {
		return ImportHistoryReceipt{}, err
	}
	fingerprint, err := doc.Fingerprint()
	if err != nil {
		return ImportHistoryReceipt{}, err
	}
	registryKey := opts.IdempotencyKey
	if registryKey == "" {
		registryKey, err = doc.RegistryKey(targetKey)
		if err != nil {
			return ImportHistoryReceipt{}, err
		}
	}

	// Idempotent fast path: a repeat adoption returns the original generation.
	if record, ok := r.history.Get(registryKey); ok {
		if record.TargetKey != targetKey {
			return ImportHistoryReceipt{}, fmt.Errorf("%w: key %q already registered under %q",
				history.ErrRegistrationConflict, registryKey, record.TargetKey)
		}
		return replayImportReceipt(record, fingerprint), nil
	}

	// A target key that already carries a current generation is never silently
	// overwritten by an import; the read-only contract and the manifest chain
	// both require an explicit new key. A convergent retry (for example after a
	// registry write failure) is recognized by the list fingerprint recorded in
	// the immutable manifest origin and returns the original generation.
	if pointer, err := r.manifests.Current(targetKey); err == nil {
		currentObject, getErr := r.manifests.Get(targetKey, pointer.Generation)
		if getErr == nil && currentObject.ReadOnly && currentObject.Origin != nil &&
			currentObject.Origin.Fingerprint == fingerprint {
			published := manifest.PublishReceipt{
				Key: targetKey, Generation: currentObject.Generation,
				Sequence: pointer.Sequence, Deleted: currentObject.Deleted,
			}
			record := history.Record{
				Key:            registryKey,
				Fingerprint:    fingerprint,
				ImportID:       opts.ImportID,
				TargetKey:      targetKey,
				SourceKey:      currentObject.Origin.SourceKey,
				Receipt:        published,
				ChunkProfileID: currentObject.ChunkProfileID,
				Bytes:          currentObject.Length,
				Chunks:         len(currentObject.Chunks),
			}
			_ = r.history.Put(record)
			return replayImportReceipt(record, fingerprint), nil
		}
		return ImportHistoryReceipt{}, fmt.Errorf("target key %q already has current generation %s: %w",
			targetKey, pointer.Generation, manifest.ErrConflict)
	} else if !errors.Is(err, manifest.ErrNotFound) {
		return ImportHistoryReceipt{}, err
	}

	// ---- Visibility barrier: prove and ingest every block first. ----
	chunkRefs := make([]manifest.ChunkRef, 0, len(doc.Chunks))
	var totalBytes int64
	var newBlocks, reusedBlocks, verified int
	for i, block := range doc.Chunks {
		plain, proveErr := history.ProveBlock(block)
		var stored blockstore.Receipt
		switch {
		case proveErr == nil:
			// Supplied payload: migrate (CQB1/CQB2/raw) into the current
			// content-addressed store. Put is idempotent by plaintext identity.
			stored, proveErr = r.blocks.Put(plain, r.options.Codec)
			if proveErr != nil {
				return ImportHistoryReceipt{}, fmt.Errorf("adopt chunk %d (%s): %w", i, block.BlockID, proveErr)
			}
		case errors.Is(proveErr, history.ErrNoPayload):
			// Reference-only entry: the block must already be in the local
			// store, and the store decode re-proves identity and length.
			plain, proveErr = r.blocks.Get(block.BlockID)
			if proveErr != nil {
				return ImportHistoryReceipt{}, fmt.Errorf("chunk %d (%s) has no payload and is unavailable locally: %w",
					i, block.BlockID, proveErr)
			}
			if int64(len(plain)) != block.Length {
				return ImportHistoryReceipt{}, fmt.Errorf("chunk %d: logical length mismatch: list claims %d, store has %d: %w",
					i, block.Length, len(plain), blockstore.ErrCorruptPlain)
			}
			meta, inspectErr := r.blocks.Inspect(block.BlockID)
			if inspectErr != nil {
				return ImportHistoryReceipt{}, fmt.Errorf("inspect chunk %d (%s): %w", i, block.BlockID, inspectErr)
			}
			stored = blockstore.Receipt{Metadata: meta, Created: false}
		default:
			return ImportHistoryReceipt{}, proveErr
		}
		if stored.ID != block.BlockID {
			return ImportHistoryReceipt{}, fmt.Errorf("chunk %d: stored identity %s does not match claimed %s",
				i, stored.ID, block.BlockID)
		}
		chunkRefs = append(chunkRefs, manifest.ChunkRef{
			Ordinal:      block.Ordinal,
			Offset:       block.Offset,
			Length:       block.Length,
			BlockID:      block.BlockID,
			StoredLength: stored.StoredLength,
			Codec:        stored.Codec,
		})
		totalBytes += block.Length
		verified++
		if stored.Created {
			newBlocks++
		} else {
			reusedBlocks++
		}
	}

	if opts.VerifyOnly {
		return ImportHistoryReceipt{
			Fingerprint:  fingerprint,
			RegistryKey:  registryKey,
			ImportID:     opts.ImportID,
			SourceKey:    doc.SourceKey,
			Bytes:        totalBytes,
			Chunks:       len(doc.Chunks),
			NewBlocks:    newBlocks,
			ReusedBlocks: reusedBlocks,
			Verified:     verified,
			ReadOnly:     !opts.Writable,
		}, nil
	}

	// ---- Publish the immutable replica generation and its pointer. ----
	createdAt := doc.CreatedAt
	if createdAt.IsZero() {
		createdAt = r.options.Clock.Now()
	}
	object, err := manifest.NewObject(targetKey, "", doc.ChunkProfile, chunkRefs, createdAt)
	if err != nil {
		return ImportHistoryReceipt{}, err
	}
	object.ReadOnly = !opts.Writable
	object.Origin = &manifest.Origin{
		Kind:             "historical-list",
		SourceKey:        doc.SourceKey,
		SourceGeneration: doc.SourceGeneration,
		ImportID:         opts.ImportID,
		Fingerprint:      fingerprint,
	}
	published, err := r.manifests.Publish(object, manifest.PublishCondition{RequireMissing: true})
	if err != nil {
		return ImportHistoryReceipt{}, fmt.Errorf("publish replica %q: %w", targetKey, err)
	}
	// Register the new key's references in the ledger through the same path as
	// a native Put. oldObject is nil because targetKey is a fresh key, so the
	// replica's references are added additively and are never mixed with the
	// source key's counts.
	if err := r.refs.ApplyPublish(nil, object); err != nil {
		return ImportHistoryReceipt{}, fmt.Errorf("replica manifest published at %s but ref update requires rebuild: %w",
			object.Generation, err)
	}
	profileID, err := chunker.ProfileID(doc.ChunkProfile)
	if err != nil {
		return ImportHistoryReceipt{}, err
	}
	record := history.Record{
		Key:            registryKey,
		Fingerprint:    fingerprint,
		ImportID:       opts.ImportID,
		TargetKey:      targetKey,
		SourceKey:      doc.SourceKey,
		Receipt:        published,
		ChunkProfileID: profileID,
		Bytes:          totalBytes,
		Chunks:         len(doc.Chunks),
		NewBlocks:      newBlocks,
		ReusedBlocks:   reusedBlocks,
	}
	if err := r.history.Put(record); err != nil {
		// The adoption is already visible and counted; a registry failure must
		// not turn the successful copy into an error that invites a second
		// divergent publish. Surface it as a wrapped error only when the record
		// cannot be persisted; the caller can retry and converge via the
		// registry/conflict paths.
		return ImportHistoryReceipt{}, fmt.Errorf("persist import registration: %w", err)
	}
	return ImportHistoryReceipt{
		PublishReceipt: published,
		Fingerprint:    fingerprint,
		RegistryKey:    registryKey,
		ImportID:       opts.ImportID,
		SourceKey:      doc.SourceKey,
		Bytes:          totalBytes,
		Chunks:         len(doc.Chunks),
		NewBlocks:      newBlocks,
		ReusedBlocks:   reusedBlocks,
		Verified:       verified,
		Idempotent:     false,
		ReadOnly:       !opts.Writable,
	}, nil
}

func replayImportReceipt(record history.Record, fingerprint string) ImportHistoryReceipt {
	return ImportHistoryReceipt{
		PublishReceipt: record.Receipt,
		Fingerprint:    firstNonEmpty(record.Fingerprint, fingerprint),
		RegistryKey:    record.Key,
		ImportID:       record.ImportID,
		SourceKey:      record.SourceKey,
		Bytes:          record.Bytes,
		Chunks:         record.Chunks,
		NewBlocks:      record.NewBlocks,
		ReusedBlocks:   record.ReusedBlocks,
		Verified:       record.Chunks,
		Idempotent:     true,
		ReadOnly:       true,
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
