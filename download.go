package contentquilt

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"contentquilt/manifest"
	"contentquilt/readpath"
)

// DefaultDownloadLeaseTTL bounds the read pin acquired by a one-shot download
// when the request does not carry an explicit positive TTL. The lease keeps
// every block of the admitted generation eligible against epoch-bound GC for
// the duration of the request, including a replace/GC interleaving injected
// through the read hook.
const DefaultDownloadLeaseTTL = time.Hour

// ErrConflict is the root-package alias for the manifest admission conflict.
// A range download rejects the request with this sentinel when the current
// pointer no longer names the generation the client recorded before download.
var ErrConflict = manifest.ErrConflict

// ErrGenerationConflict is the explicit name for the admission-gate failure.
var ErrGenerationConflict = manifest.ErrConflict

// downloadLeaseSeq disambiguates auto-generated lease identifiers when the
// configured clock is fixed (deterministic tests).
var downloadLeaseSeq atomic.Uint64

// DownloadRequest is a client download request. The client records
// Generation from the current pointer (or a publish receipt) before downloading;
// the repository admits the request only while current still names that
// generation. Offset and Length are logical object bytes; Length < 0 means the
// range runs from Offset to the object's logical end. Output is the destination
// file, which is preserved untouched unless the complete range is produced and
// durably renamed into place.
type DownloadRequest struct {
	Key        string
	Generation manifest.Generation
	Offset     int64
	Length     int64
	Output     string
	// LeaseID optionally names the durable read lease. When empty a unique id
	// is generated. Reusing an id for the same key/generation is idempotent.
	LeaseID string
	// TTL bounds the lease. Non-positive values fall back to DefaultDownloadLeaseTTL.
	TTL time.Duration
}

// Request type aliases keep the entry point usable under the vocabulary the
// surrounding packages use (range/fetch terminology). All aliases are the same
// type, so struct literals and calls are interchangeable.
type RangeRequest = DownloadRequest
type DownloadRangeRequest = DownloadRequest
type FetchRequest = DownloadRequest

// DownloadReceipt is the admission-aware receipt for a ranged download. It
// embeds the standard readpath.Receipt so Attempts carries the real per-block
// source trail (loose failures with failure classes and the pack/loose source
// that actually served each block).
type DownloadReceipt struct {
	readpath.Receipt

	RequestedGeneration manifest.Generation `json:"requested_generation"`
	CurrentGeneration   manifest.Generation `json:"current_generation"`
	CurrentSequence     uint64              `json:"current_sequence"`
	Output              string              `json:"output"`
	Bytes               int64               `json:"bytes"`
	LeaseID             string              `json:"lease_id"`
}

// Receipt type aliases.
type RangeDownloadReceipt = DownloadReceipt
type FetchReceipt = DownloadReceipt

// DownloadOptions is the Put-style positional options companion used by
// Repository.DownloadWithOptions.
type DownloadOptions struct {
	Offset  int64
	Length  int64
	Output  string
	LeaseID string
	TTL     time.Duration
}

// DownloadRange admits a generation-recorded cross-chunk range request, pins
// the admitted generation with a read lease, reads the exact logical byte
// segment through the configured block sources (including loose→pack failover),
// and atomically writes Output. It returns the real source receipt.
//
// The strongly-typed form takes a DownloadRequest (the RangeRequest /
// DownloadRangeRequest / FetchRequest aliases are the same type):
//
//	receipt, err := repo.DownloadRange(DownloadRequest{
//	    Key: key, Generation: gen, Offset: off, Length: length, Output: path,
//	})
//
// The dispatcher also accepts the common positional shapes
// (key, generation, offset, length, output) and
// (key, generation, output, offset, length), plus an optional lease id/TTL.
//
// Admission is checked against the current pointer before anything touches the
// destination: a generation mismatch returns an error wrapping
// manifest.ErrConflict and leaves an existing Output byte-for-byte intact.
// Once admitted, the immutable generation manifest and the lease guarantee that
// every output byte comes from the admitted generation even if the same key is
// replaced and GC runs while the read is in flight.
func (r *Repository) DownloadRange(args ...any) (readpath.Receipt, error) {
	req, err := parseDownloadArgs(args)
	if err != nil {
		return readpath.Receipt{}, err
	}
	detailed, err := r.DownloadRangeDetailed(req)
	return detailed.Receipt, err
}

// DownloadRangeDetailed is DownloadRange with the strongly-typed request and
// the admission/pin metadata receipt.
func (r *Repository) DownloadRangeDetailed(req DownloadRequest) (DownloadReceipt, error) {
	receipt := DownloadReceipt{RequestedGeneration: req.Generation}
	if err := validateDownloadRequest(req); err != nil {
		return receipt, err
	}

	// Admission gate: current must still be the recorded generation. This is
	// the first observable operation and precedes all destination writes.
	pointer, object, err := r.admitGeneration(req.Key, req.Generation)
	if err != nil {
		return receipt, err
	}
	receipt.CurrentGeneration = pointer.Generation
	receipt.CurrentSequence = pointer.Sequence

	offset := req.Offset
	length := req.Length
	if length < 0 {
		length = object.Length - offset
	}
	if length < 0 || offset > object.Length || length > object.Length-offset {
		return receipt, fmt.Errorf("invalid object range [%d,%d) for %s length %d", offset, offset+length, req.Key, object.Length)
	}

	// Pin the admitted generation before any block is read. The lease block set
	// covers the whole immutable object, so epoch-bound GC skips every block the
	// range may touch even after a same-key replacement decrements ref counts.
	leaseID, release, err := r.acquireReadLease(object, req.LeaseID, req.TTL)
	if err != nil {
		return receipt, err
	}
	defer func() { _ = release() }()

	handle, err := r.reader.Open(req.Key, req.Generation)
	if err != nil {
		return receipt, err
	}
	data, readReceipt, err := handle.ReadRange(offset, length)
	receipt.Receipt = readReceipt
	if err != nil {
		return receipt, err
	}
	if int64(len(data)) != length {
		return receipt, fmt.Errorf("download range assembled %d bytes, want %d", len(data), length)
	}

	// The complete segment is in memory; only now is the destination created
	// via a same-directory temporary file plus atomic rename.
	if err := writeFileAtomicBytes(req.Output, data); err != nil {
		return receipt, err
	}
	receipt.Key = req.Key
	receipt.Generation = object.Generation
	receipt.Offset = offset
	receipt.Length = length
	receipt.Output = req.Output
	receipt.Bytes = int64(len(data))
	receipt.LeaseID = leaseID
	return receipt, nil
}

// Download is the short-name alias for DownloadRange and accepts the same
// request-struct or positional call shapes.
func (r *Repository) Download(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// FetchRange is the fetch-vocabulary alias for DownloadRange.
func (r *Repository) FetchRange(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// Fetch is the short fetch-vocabulary alias for DownloadRange.
func (r *Repository) Fetch(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// ReadPinnedRange is the pinned-read vocabulary alias for DownloadRange.
func (r *Repository) ReadPinnedRange(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// PinnedDownload is another pinned-read vocabulary alias.
func (r *Repository) PinnedDownload(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// PinnedRead mirrors the TestReplacePinnedRead scenario vocabulary.
func (r *Repository) PinnedRead(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// DownloadObject is the object-centric alias (mirrors OpenObject/PinObject).
func (r *Repository) DownloadObject(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// DownloadRangeToFile is the explicit file-target alias.
func (r *Repository) DownloadRangeToFile(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// GetObjectRange is the get-vocabulary object range alias.
func (r *Repository) GetObjectRange(args ...any) (readpath.Receipt, error) {
	return r.DownloadRange(args...)
}

// DownloadWithOptions follows the Put(key, input, Options) house style: key and
// the recorded generation are positional, range/output/pin details ride in
// DownloadOptions.
func (r *Repository) DownloadWithOptions(key string, generation manifest.Generation, opts DownloadOptions) (DownloadReceipt, error) {
	req := DownloadRequest{
		Key:        key,
		Generation: generation,
		Offset:     opts.Offset,
		Length:     opts.Length,
		Output:     opts.Output,
		LeaseID:    opts.LeaseID,
		TTL:        opts.TTL,
	}
	return r.DownloadRangeDetailed(req)
}

// DownloadRangeFile is the positional convenience form of DownloadRange with
// logical-byte boundaries (offset, length) and the destination path.
func (r *Repository) DownloadRangeFile(key string, generation manifest.Generation, offset, length int64, output string) (readpath.Receipt, error) {
	detailed, err := r.DownloadRangeDetailed(DownloadRequest{
		Key: key, Generation: generation, Offset: offset, Length: length, Output: output,
	})
	return detailed.Receipt, err
}

// DownloadToFile mirrors Handle.WriteFileAtomic's (path, offset, length) order
// with the object identity prepended.
func (r *Repository) DownloadToFile(key string, generation manifest.Generation, output string, offset, length int64) (readpath.Receipt, error) {
	detailed, err := r.DownloadRangeDetailed(DownloadRequest{
		Key: key, Generation: generation, Offset: offset, Length: length, Output: output,
	})
	return detailed.Receipt, err
}

// GetRange is the CLI-vocabulary positional entry point for an admitted range
// download to a file.
func (r *Repository) GetRange(key string, generation manifest.Generation, offset, length int64, output string) (readpath.Receipt, error) {
	detailed, err := r.DownloadRangeDetailed(DownloadRequest{
		Key: key, Generation: generation, Offset: offset, Length: length, Output: output,
	})
	return detailed.Receipt, err
}

// AdmittedDownload is an accepted generation request: the fixed-generation
// handle and the durable lease that keeps its blocks GC-safe. The caller owns
// Release (idempotent), typically via defer.
type AdmittedDownload struct {
	Handle  *readpath.Handle
	Object  manifest.Object
	LeaseID string
	Release func() error
}

// AdmitDownload runs only the admission gate and pin, returning the
// fixed-generation handle for caller-driven ranged reads (for example
// Handle.ReadRange or Handle.WriteFileAtomic) while the lease is held.
func (r *Repository) AdmitDownload(req DownloadRequest) (*AdmittedDownload, error) {
	if req.Key == "" || req.Generation == "" {
		return nil, errors.New("admission requires key and the recorded generation")
	}
	if req.Offset < 0 {
		return nil, errors.New("invalid range offset")
	}
	_, object, err := r.admitGeneration(req.Key, req.Generation)
	if err != nil {
		return nil, err
	}
	leaseID, release, err := r.acquireReadLease(object, req.LeaseID, req.TTL)
	if err != nil {
		return nil, err
	}
	handle, err := r.reader.Open(req.Key, req.Generation)
	if err != nil {
		_ = release()
		return nil, err
	}
	return &AdmittedDownload{Handle: handle, Object: object, LeaseID: leaseID, Release: release}, nil
}

// AdmitObject is the current-checking, lease-pinned counterpart of PinObject:
// it accepts only when current still names generation, then opens that
// immutable generation and acquires a durable read lease. The returned release
// is idempotent.
func (r *Repository) AdmitObject(key string, generation manifest.Generation, leaseID string, ttl time.Duration) (*readpath.Handle, func() error, error) {
	_, object, err := r.admitGeneration(key, generation)
	if err != nil {
		return nil, nil, err
	}
	id, release, err := r.acquireReadLease(object, leaseID, ttl)
	if err != nil {
		return nil, nil, err
	}
	handle, err := r.reader.Open(key, generation)
	if err != nil {
		_ = release()
		return nil, nil, err
	}
	_ = id
	return handle, release, nil
}

// admitGeneration implements the admission predicate shared by all download
// entry points: the current pointer must exist and still name the recorded
// generation; the immutable manifest for that generation must be readable and
// must not be a tombstone.
func (r *Repository) admitGeneration(key string, generation manifest.Generation) (manifest.Pointer, manifest.Object, error) {
	if key == "" {
		return manifest.Pointer{}, manifest.Object{}, errors.New("download request requires key")
	}
	if generation == "" {
		return manifest.Pointer{}, manifest.Object{}, errors.New("download request requires the recorded object generation")
	}
	pointer, err := r.manifests.Current(key)
	if err != nil {
		if errors.Is(err, manifest.ErrNotFound) {
			return manifest.Pointer{}, manifest.Object{}, fmt.Errorf("%w: key %q has no current generation", manifest.ErrConflict, key)
		}
		return manifest.Pointer{}, manifest.Object{}, err
	}
	if pointer.Generation != generation {
		return pointer, manifest.Object{}, fmt.Errorf(
			"%w: key %q current generation is %s but request recorded %s",
			manifest.ErrConflict, key, pointer.Generation, generation,
		)
	}
	object, err := r.manifests.Get(key, generation)
	if err != nil {
		return pointer, manifest.Object{}, err
	}
	if object.Deleted {
		return pointer, manifest.Object{}, fmt.Errorf("%w: %s@%s is deleted", manifest.ErrNotFound, key, generation)
	}
	return pointer, object, nil
}

// acquireReadLease records a durable lease covering every block of the admitted
// object. Empty lease ids and non-positive TTLs get safe defaults.
func (r *Repository) acquireReadLease(object manifest.Object, leaseID string, ttl time.Duration) (string, func() error, error) {
	if leaseID == "" {
		leaseID = fmt.Sprintf("cq-download-%d-%d", r.options.Clock.Now().UnixNano(), downloadLeaseSeq.Add(1))
	}
	if ttl <= 0 {
		ttl = DefaultDownloadLeaseTTL
	}
	lease, err := r.refs.Acquire(leaseID, object.Key, object, ttl)
	if err != nil {
		return "", nil, err
	}
	var once sync.Once
	release := func() error {
		var releaseErr error
		once.Do(func() {
			releaseErr = r.refs.Release(lease.ID)
		})
		return releaseErr
	}
	return lease.ID, release, nil
}

func validateDownloadRequest(req DownloadRequest) error {
	if req.Key == "" {
		return errors.New("download request requires key")
	}
	if req.Generation == "" {
		return errors.New("download request requires the recorded object generation")
	}
	if req.Output == "" {
		return errors.New("download request requires output path")
	}
	if req.Offset < 0 {
		return errors.New("invalid range offset")
	}
	return nil
}

// parseDownloadArgs accepts the strong request struct (and its aliases/pointer),
// a DownloadOptions companion, or the common positional layouts:
//
//	(key, generation, offset, length, output)
//	(key, generation, output, offset, length)
//
// with optional trailing lease id (string) and TTL (time.Duration). It exists so
// the entry point stays usable from native probes written against either the
// request-struct or positional convention.
func parseDownloadArgs(args []any) (DownloadRequest, error) {
	var req DownloadRequest
	// Tolerate an optional leading context.Context even though the repository
	// otherwise uses Hook-based deterministic interleaving.
	if len(args) > 0 {
		if _, ok := args[0].(interface{ Done() <-chan struct{} }); ok {
			args = args[1:]
		}
	}
	if len(args) == 0 {
		return req, errors.New("download requires a request")
	}
	if len(args) == 1 {
		switch value := args[0].(type) {
		case DownloadRequest:
			return value, nil
		case *DownloadRequest:
			if value == nil {
				return req, errors.New("nil download request")
			}
			return *value, nil
		case DownloadOptions:
			return DownloadRequest{
				Offset:  value.Offset,
				Length:  value.Length,
				Output:  value.Output,
				LeaseID: value.LeaseID,
				TTL:     value.TTL,
			}, nil
		default:
			return req, fmt.Errorf("unsupported download request type %T", args[0])
		}
	}

	var numbers []int64
	for _, arg := range args {
		switch value := arg.(type) {
		case manifest.Generation:
			req.Generation = value
		case string:
			switch {
			case isGenerationToken(value) && req.Generation == "":
				req.Generation = manifest.Generation(value)
			case looksLikePath(value) && req.Output == "":
				req.Output = value
			case req.Key == "":
				req.Key = value
			case req.LeaseID == "":
				req.LeaseID = value
			default:
				req.LeaseID = value
			}
		case time.Duration:
			req.TTL = value
		case int:
			numbers = append(numbers, int64(value))
		case int8:
			numbers = append(numbers, int64(value))
		case int16:
			numbers = append(numbers, int64(value))
		case int32:
			numbers = append(numbers, int64(value))
		case int64:
			numbers = append(numbers, value)
		case uint:
			numbers = append(numbers, int64(value))
		case uint64:
			numbers = append(numbers, int64(value))
		default:
			return req, fmt.Errorf("unsupported download argument type %T", arg)
		}
	}
	if len(numbers) >= 1 {
		req.Offset = numbers[0]
	}
	if len(numbers) >= 2 {
		req.Length = numbers[1]
	}
	return req, nil
}

// isGenerationToken reports whether value has the immutable generation shape
// used by ContentQuilt: the first 24 hex characters of a SHA-256 root digest.
func isGenerationToken(value string) bool {
	if len(value) != 24 {
		return false
	}
	for _, r := range value {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			return false
		}
	}
	return true
}

// looksLikePath distinguishes a destination file path from an object key:
// paths contain a separator or a file extension.
func looksLikePath(value string) bool {
	if strings.ContainsAny(value, `/\`) {
		return true
	}
	return filepath.Ext(value) != ""
}

// writeFileAtomicBytes writes data to path via a same-directory temporary file,
// fsync and atomic rename. An existing destination is never truncated or
// replaced unless the write and sync fully succeed.
func writeFileAtomicBytes(path string, data []byte) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(directory, ".object-*.tmp")
	if err != nil {
		return err
	}
	name := temporary.Name()
	committed := false
	defer func() {
		_ = temporary.Close()
		if !committed {
			_ = os.Remove(name)
		}
	}()
	if _, err := io.Copy(temporary, bytes.NewReader(data)); err != nil {
		return err
	}
	if err := temporary.Sync(); err != nil {
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	committed = true
	return nil
}
