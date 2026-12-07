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

// ErrLeaseLost reports a pinned read whose lease protection lapsed before the
// read completed: the renewal loop observed a failure, or the lease deadline
// passed without a successful renewal. Reads failing with this error never
// ran outside lease protection silently.
var ErrLeaseLost = errors.New("pinned read lost lease protection")

// PinnedHandle reads one immutable generation while a background loop keeps
// its read lease renewed past the original ttl. Only this handle's ownership
// token can renew or release the lease; if the process dies the lease simply
// stops being renewed and expires at its last absolute deadline.
type PinnedHandle struct {
	handle *readpath.Handle
	ledger *refs.Ledger
	clock  refs.Clock
	ttl    time.Duration

	mu       sync.Mutex
	lease    refs.Lease
	renewErr error
	stop     chan struct{}
	done     chan struct{}
}

// PinObject opens an immutable generation and records a durable lease before
// GC can plan deletion. The lease is renewed in the background at a fraction
// of the ttl until the returned release function is called; renewal is
// atomic, so a concurrent GC planner either goes stale or observes the
// extended lease. The release function is idempotent.
func (r *Repository) PinObject(key string, generation manifest.Generation, leaseID string, ttl time.Duration) (*PinnedHandle, func() error, error) {
	handle, err := r.reader.Open(key, generation)
	if err != nil {
		return nil, nil, err
	}
	lease, err := r.refs.Acquire(leaseID, key, handle.Object(), ttl)
	if err != nil {
		return nil, nil, err
	}
	pinned := &PinnedHandle{
		handle: handle, ledger: r.refs, clock: r.options.Clock, ttl: ttl,
		lease: lease, stop: make(chan struct{}), done: make(chan struct{}),
	}
	go pinned.renewLoop()
	var once sync.Once
	var releaseErr error
	release := func() error {
		once.Do(func() { releaseErr = pinned.close() })
		return releaseErr
	}
	return pinned, release, nil
}

func (p *PinnedHandle) renewLoop() {
	defer close(p.done)
	interval := p.ttl / 3
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-timer.C:
			p.mu.Lock()
			id, owner := p.lease.ID, p.lease.Owner
			p.mu.Unlock()
			lease, err := p.ledger.Renew(id, owner, p.ttl)
			p.mu.Lock()
			if err != nil {
				p.renewErr = err
				p.mu.Unlock()
				return
			}
			p.lease = lease
			p.mu.Unlock()
			timer.Reset(interval)
		}
	}
}

func (p *PinnedHandle) close() error {
	close(p.stop)
	<-p.done
	p.mu.Lock()
	id, owner := p.lease.ID, p.lease.Owner
	p.mu.Unlock()
	return p.ledger.Release(id, owner)
}

// protection fails closed: a read may only proceed while the lease is known
// live and renewal is healthy, so a read never silently continues across a
// protection gap.
func (p *PinnedHandle) protection() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.renewErr != nil {
		return fmt.Errorf("%w: renewal failed: %w", ErrLeaseLost, p.renewErr)
	}
	if !p.clock.Now().Before(p.lease.ExpiresAt) {
		return fmt.Errorf("%w: lease %s expired before renewal completed", ErrLeaseLost, p.lease.ID)
	}
	return nil
}

func (p *PinnedHandle) Object() manifest.Object { return p.handle.Object() }

// Lease returns the lease state last confirmed by the renewal loop.
func (p *PinnedHandle) Lease() refs.Lease {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lease
}

func (p *PinnedHandle) ReadAll() ([]byte, readpath.Receipt, error) {
	return p.ReadRange(0, p.handle.Object().Length)
}

func (p *PinnedHandle) ReadRange(offset, length int64) ([]byte, readpath.Receipt, error) {
	if err := p.protection(); err != nil {
		return nil, readpath.Receipt{Key: p.handle.Object().Key, Generation: p.handle.Object().Generation, Offset: offset, Length: length}, err
	}
	data, receipt, err := p.handle.ReadRange(offset, length)
	if err != nil {
		return nil, receipt, err
	}
	if err := p.protection(); err != nil {
		return nil, receipt, err
	}
	return data, receipt, nil
}

// WriteFileAtomic preserves an existing destination unless the complete range
// succeeds under lease protection.
func (p *PinnedHandle) WriteFileAtomic(path string, offset, length int64) (readpath.Receipt, error) {
	if err := p.protection(); err != nil {
		return readpath.Receipt{}, err
	}
	receipt, err := p.handle.WriteFileAtomic(path, offset, length)
	if err != nil {
		return receipt, err
	}
	if err := p.protection(); err != nil {
		return receipt, err
	}
	return receipt, nil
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

// Collect plans and sweeps unreferenced, unleased blocks. A lease renewal or
// publish landing between plan and sweep makes the plan stale; that is the
// safety mechanism working, so Collect re-plans from fresh state a bounded
// number of times before reporting ErrStalePlan to the caller.
func (r *Repository) Collect() (refs.SweepReceipt, error) {
	for attempt := 0; ; attempt++ {
		ids, err := r.blocks.IDs()
		if err != nil {
			return refs.SweepReceipt{}, err
		}
		receipt, err := r.refs.Sweep(r.refs.Plan(ids), r.blocks)
		if !errors.Is(err, refs.ErrStalePlan) || attempt >= 4 {
			return receipt, err
		}
	}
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
