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
	Detail  string                  `json:"detail,omitempty"`
	Success bool                    `json:"success"`
}

type Catalog interface {
	Get(key string, generation manifest.Generation) (manifest.Object, error)
}

type Reader struct {
	catalog Catalog
	sources []Source
	hook    Hook

	sinkMu sync.RWMutex
	sink   ReceiptSink
}

func New(catalog Catalog, sources []Source, hook Hook) (*Reader, error) {
	return NewWithReceiptSink(catalog, sources, hook, nil)
}

// NewWithReceiptSink constructs a Reader that delivers every assembled receipt
// to sink. A nil sink keeps receipts in the returned value only.
func NewWithReceiptSink(catalog Catalog, sources []Source, hook Hook, sink ReceiptSink) (*Reader, error) {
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
	return &Reader{catalog: catalog, sources: append([]Source(nil), sources...), hook: hook, sink: sink}, nil
}

// SetReceiptSink replaces the receipt sink for subsequent reads. It is safe
// for concurrent use.
func (r *Reader) SetReceiptSink(sink ReceiptSink) {
	r.sinkMu.Lock()
	defer r.sinkMu.Unlock()
	r.sink = sink
}

// ReceiptSink returns the currently configured sink.
func (r *Reader) ReceiptSink() ReceiptSink {
	r.sinkMu.RLock()
	defer r.sinkMu.RUnlock()
	return r.sink
}

// Sources returns a copy of the ordered block sources used by this reader.
func (r *Reader) Sources() []Source {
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
	builder := newReceiptBuilder(h.object.Key, h.object.Generation, offset, length)
	end := offset + length
	var output bytes.Buffer
	output.Grow(int(length))
	// A block may be referenced by several chunk refs (repeated identical
	// chunks); fetch each distinct block once so its attempt aggregation and
	// root cause are recorded exactly once while every span keeps its interval.
	cache := make(map[blockstore.ID]fetchedBlock)
	for _, ref := range h.object.Chunks {
		chunkEnd := ref.Offset + ref.Length
		if chunkEnd <= offset || ref.Offset >= end {
			continue
		}
		if err := h.reader.hook.BeforeBlock(h.object, ref); err != nil {
			receipt = builder.finish()
			h.reader.deliverReceipt(&receipt)
			return nil, receipt, err
		}
		spanStart := max64(offset, ref.Offset)
		spanStop := min64(end, chunkEnd)
		outputStart := spanStart - offset
		interval := OutputInterval{
			Start:       outputStart,
			End:         outputStart + (spanStop - spanStart),
			ObjectStart: spanStart,
			ObjectEnd:   spanStop,
		}
		fetched := h.reader.fetchBlock(cache, ref.BlockID)
		location := h.reader.describeLocation(fetched.attempts, ref.BlockID)
		builder.observe(ref.BlockID, interval, fetched, location)
		if fetched.err != nil {
			receipt = builder.finish()
			h.reader.deliverReceipt(&receipt)
			return nil, receipt, fetched.err
		}
		if int64(len(fetched.plain)) != ref.Length {
			err := fmt.Errorf("block %s length differs from manifest", ref.BlockID)
			receipt = builder.finish()
			h.reader.deliverReceipt(&receipt)
			return nil, receipt, err
		}
		from := spanStart - ref.Offset
		to := spanStop - ref.Offset
		output.Write(fetched.plain[from:to])
	}
	if int64(output.Len()) != length {
		receipt = builder.finish()
		h.reader.deliverReceipt(&receipt)
		return nil, receipt, errors.New("manifest range contains a gap")
	}
	receipt = builder.finish()
	h.reader.deliverReceipt(&receipt)
	return output.Bytes(), receipt, nil
}

func (r *Reader) fetchBlock(cache map[blockstore.ID]fetchedBlock, id blockstore.ID) fetchedBlock {
	if cached, ok := cache[id]; ok {
		return cached
	}
	plain, attempts, err := r.readBlock(id)
	fetched := fetchedBlock{plain: plain, attempts: attempts, err: err}
	cache[id] = fetched
	return fetched
}

// deliverReceipt persists the receipt through the configured sink. A sink
// failure is attached to the receipt and never overrides the read result.
func (r *Reader) deliverReceipt(receipt *Receipt) {
	r.sinkMu.RLock()
	sink := r.sink
	r.sinkMu.RUnlock()
	if sink == nil {
		return
	}
	if receipt.RecordedAt.IsZero() {
		receipt.RecordedAt = time.Now().UTC()
	}
	if err := sink.WriteReceipt(*receipt); err != nil {
		receipt.SinkError = err.Error()
	}
}

// describeLocation resolves the physical location descriptor of the source
// that produced the primary (first) attempt, when that source exposes one.
func (r *Reader) describeLocation(attempts []Attempt, id blockstore.ID) string {
	if len(attempts) == 0 {
		return ""
	}
	primaryName := attempts[0].Source
	for _, source := range r.sources {
		if source.Name() != primaryName {
			continue
		}
		locator, ok := source.(LocationSource)
		if !ok {
			return primaryName
		}
		location, err := locator.Location(id)
		if err != nil {
			return primaryName
		}
		if location.Kind == blockstore.LocationPack && location.RecordOffset > 0 {
			return fmt.Sprintf("%s#record@%d", location.Name, location.RecordOffset)
		}
		if location.Path != "" {
			return location.Path
		}
		return string(location.Kind) + ":" + location.Name
	}
	return primaryName
}

func (r *Reader) readBlock(id blockstore.ID) ([]byte, []Attempt, error) {
	var attempts []Attempt
	var failures []error
	for index, source := range r.sources {
		plain, err := source.Get(id)
		if err == nil {
			attempts = append(attempts, Attempt{Source: source.Name(), BlockID: id, Success: true})
			return plain, attempts, nil
		}
		class := blockstore.Classify(err)
		attempts = append(attempts, Attempt{
			Source:  source.Name(),
			BlockID: id,
			Class:   class,
			Detail:  err.Error(),
		})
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
