// Package readpath assembles immutable object generations through interchangeable block sources.
package readpath

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"contentquilt/blockstore"
	"contentquilt/manifest"
)

type Source interface {
	Name() string
	Get(blockstore.ID) ([]byte, error)
}

type LeaseManager interface {
	Acquire(id, key string, object manifest.Object, ttl time.Duration) (any, error)
	Release(id string) error
}

// Hook supports deterministic replace/read/GC interleavings in native tests.
type Hook interface {
	BeforeBlock(manifest.Object, manifest.ChunkRef) error
}

type NoopHook struct{}

func (NoopHook) BeforeBlock(manifest.Object, manifest.ChunkRef) error { return nil }

type Attempt struct {
	Source  string                  `json:"source"`
	BlockID blockstore.ID           `json:"block_id"`
	Class   blockstore.FailureClass `json:"class,omitempty"`
	Success bool                    `json:"success"`
}

type Receipt struct {
	Key        string              `json:"key"`
	Generation manifest.Generation `json:"generation"`
	Offset     int64               `json:"offset"`
	Length     int64               `json:"length"`
	Attempts   []Attempt           `json:"attempts"`
}

type Catalog interface {
	Get(key string, generation manifest.Generation) (manifest.Object, error)
}

type Reader struct {
	catalog Catalog
	srcMu   sync.RWMutex
	sources []Source
	hook    Hook
}

func New(catalog Catalog, sources []Source, hook Hook) (*Reader, error) {
	if catalog == nil {
		return nil, errors.New("nil manifest catalog")
	}
	if len(sources) == 0 {
		return nil, errors.New("at least one block source is required")
	}
	for _, source := range sources {
		if source == nil {
			return nil, errors.New("nil block source")
		}
	}
	if hook == nil {
		hook = NoopHook{}
	}
	return &Reader{catalog: catalog, sources: append([]Source(nil), sources...), hook: hook}, nil
}

// ReplaceSources atomically swaps the ordered block-source list used by every
// subsequent read. Handles already opened against this Reader keep using the
// same Reader; each block lookup takes a fresh snapshot, so a migration switch
// takes effect for active handles without restarting readers.
func (r *Reader) ReplaceSources(sources ...Source) error {
	if len(sources) == 0 {
		return errors.New("at least one block source is required")
	}
	copied := make([]Source, 0, len(sources))
	for _, source := range sources {
		if source == nil {
			return errors.New("nil block source")
		}
		copied = append(copied, source)
	}
	r.srcMu.Lock()
	r.sources = copied
	r.srcMu.Unlock()
	return nil
}

func (r *Reader) snapshotSources() []Source {
	r.srcMu.RLock()
	defer r.srcMu.RUnlock()
	return append([]Source(nil), r.sources...)
}

func (r *Reader) Open(key string, generation manifest.Generation) (*Handle, error) {
	object, err := r.catalog.Get(key, generation)
	if err != nil {
		return nil, err
	}
	if object.Deleted {
		return nil, fmt.Errorf("%w: object deleted", manifest.ErrNotFound)
	}
	return &Handle{reader: r, object: object}, nil
}

type Handle struct {
	reader *Reader
	object manifest.Object
}

func (h *Handle) Object() manifest.Object { return h.object }

func (h *Handle) ReadAll() ([]byte, Receipt, error) {
	return h.ReadRange(0, h.object.Length)
}

func (h *Handle) ReadRange(offset, length int64) ([]byte, Receipt, error) {
	receipt := Receipt{Key: h.object.Key, Generation: h.object.Generation, Offset: offset, Length: length}
	if offset < 0 || length < 0 || offset > h.object.Length || length > h.object.Length-offset {
		return nil, receipt, errors.New("invalid object range")
	}
	if length == 0 {
		return []byte{}, receipt, nil
	}
	end := offset + length
	var output bytes.Buffer
	output.Grow(int(length))
	for _, ref := range h.object.Chunks {
		chunkEnd := ref.Offset + ref.Length
		if chunkEnd <= offset || ref.Offset >= end {
			continue
		}
		if err := h.reader.hook.BeforeBlock(h.object, ref); err != nil {
			return nil, receipt, err
		}
		plain, attempts, err := h.reader.readBlock(ref.BlockID)
		receipt.Attempts = append(receipt.Attempts, attempts...)
		if err != nil {
			return nil, receipt, err
		}
		if int64(len(plain)) != ref.Length {
			return nil, receipt, fmt.Errorf("block %s length differs from manifest", ref.BlockID)
		}
		from := max64(offset, ref.Offset) - ref.Offset
		to := min64(end, chunkEnd) - ref.Offset
		output.Write(plain[from:to])
	}
	if int64(output.Len()) != length {
		return nil, receipt, errors.New("manifest range contains a gap")
	}
	return output.Bytes(), receipt, nil
}

func (r *Reader) readBlock(id blockstore.ID) ([]byte, []Attempt, error) {
	var attempts []Attempt
	var failures []error
	for index, source := range r.snapshotSources() {
		plain, err := source.Get(id)
		if err == nil {
			attempts = append(attempts, Attempt{Source: source.Name(), BlockID: id, Success: true})
			return plain, attempts, nil
		}
		attempts = append(attempts, Attempt{Source: source.Name(), BlockID: id, Class: blockstore.Classify(err)})
		failures = append(failures, fmt.Errorf("%s: %w", source.Name(), err))
		if index == 0 && !blockstore.FallbackAllowed(err) {
			break
		}
	}
	return nil, attempts, errors.Join(failures...)
}

// WriteFileAtomic preserves an existing destination unless the complete range succeeds.
func (h *Handle) WriteFileAtomic(path string, offset, length int64) (Receipt, error) {
	data, receipt, err := h.ReadRange(offset, length)
	if err != nil {
		return receipt, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return receipt, err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".object-*.tmp")
	if err != nil {
		return receipt, err
	}
	name := temporary.Name()
	defer os.Remove(name)
	if _, err := io.Copy(temporary, bytes.NewReader(data)); err != nil {
		temporary.Close()
		return receipt, err
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return receipt, err
	}
	if err := temporary.Close(); err != nil {
		return receipt, err
	}
	return receipt, os.Rename(name, path)
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
