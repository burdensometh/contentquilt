// Publish-receipt journal and receipt-driven reference-ledger reconstruction.
//
// The reference ledger (ledger.json) is a derived cache of block reference
// counts plus read leases. When it is lost, the durable object-publish
// receipts under refs/receipts/ are enough to rebuild the counts incrementally:
// each receipt is self-contained (it carries the generation's chunk references),
// and replaying the explicit, order-normalized receipt directory sequence
// yields exactly the generations the GC policy must protect.
package refs

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"contentquilt/blockstore"
	"contentquilt/manifest"
)

// ReceiptFormatVersion is the persisted receipt journal format version.
const ReceiptFormatVersion = 1

// Receipt is one durable object-publish receipt. Unlike
// manifest.PublishReceipt, it is self-contained: it records the block
// references of the published generation so a ledger rebuild never has to walk
// the full historical manifest tree.
type Receipt struct {
	FormatVersion   int                 `json:"format_version"`
	JournalSequence uint64              `json:"journal_sequence,omitempty"`
	Key             string              `json:"key"`
	Generation      manifest.Generation `json:"generation"`
	Previous        manifest.Generation `json:"previous,omitempty"`
	// Sequence is the per-key current-pointer sequence (manifest.Pointer.Sequence).
	Sequence uint64 `json:"sequence,omitempty"`
	Deleted  bool   `json:"deleted,omitempty"`
	// PublishedAt is when the receipt was durably recorded.
	PublishedAt time.Time           `json:"published_at"`
	Chunks      []manifest.ChunkRef `json:"chunks,omitempty"`
	// BlockIDs is the minimal form used by externally crafted receipts.
	BlockIDs []blockstore.ID `json:"block_ids,omitempty"`

	// FileOrder is the record's position in the enumerated directory sequence
	// (and within a JSONL file). It is an in-memory tie-breaker only.
	FileOrder int `json:"-"`
}

// ReceiptHook observes deterministic receipt-scan boundaries. Native tests use
// it to inject a concurrent publish exactly after the directory sequence is
// enumerated and before its records are decoded.
type ReceiptHook interface {
	AfterReceiptDirectoryEnumerated(dir string, names []string) error
}

// ReceiptHookFunc adapts a function to a ReceiptHook.
type ReceiptHookFunc func(dir string, names []string) error

// AfterReceiptDirectoryEnumerated implements ReceiptHook.
func (f ReceiptHookFunc) AfterReceiptDirectoryEnumerated(dir string, names []string) error {
	return f(dir, names)
}

// NoopReceiptHook is the default scan hook.
type NoopReceiptHook struct{}

// AfterReceiptDirectoryEnumerated implements ReceiptHook.
func (NoopReceiptHook) AfterReceiptDirectoryEnumerated(string, []string) error { return nil }

// ReceiptJournal appends ordered receipt files to a directory. File names carry
// a zero-padded global journal sequence so plain directory listing order is
// the journal order; content sequence fields remain the authority for per-key
// generation ordering.
type ReceiptJournal struct {
	dir   string
	clock Clock
	mu    sync.Mutex
}

// OpenReceiptJournal opens (and creates) the receipt directory.
func OpenReceiptJournal(dir string, clock Clock) (*ReceiptJournal, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("empty receipt journal directory")
	}
	if clock == nil {
		clock = RealClock{}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &ReceiptJournal{dir: dir, clock: clock}, nil
}

// Dir returns the journal directory path.
func (j *ReceiptJournal) Dir() string { return j.dir }

// ReceiptFileName builds the deterministic ordered file name for a receipt.
func ReceiptFileName(sequence uint64, key string, generation manifest.Generation) string {
	token := base64.RawURLEncoding.EncodeToString([]byte(key))
	gen := string(generation)
	if len(gen) > 12 {
		gen = gen[:12]
	}
	return fmt.Sprintf("%020d-%s-%s.json", sequence, token, gen)
}

// Append durably records one publish receipt as the next ordered directory
// entry. The write is temp-file plus atomic rename, so a scanner never observes
// a partially written journal file produced by this implementation.
func (j *ReceiptJournal) Append(object manifest.Object, published manifest.PublishReceipt) (Receipt, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	sequence, err := j.nextSequenceLocked()
	if err != nil {
		return Receipt{}, err
	}
	rec := Receipt{
		FormatVersion:   ReceiptFormatVersion,
		JournalSequence: sequence,
		Key:             object.Key,
		Generation:      object.Generation,
		Previous:        object.Previous,
		Sequence:        published.Sequence,
		Deleted:         object.Deleted,
		PublishedAt:     j.clock.Now().UTC(),
		Chunks:          append([]manifest.ChunkRef(nil), object.Chunks...),
	}
	if published.Previous != "" {
		rec.Previous = published.Previous
	}
	path := filepath.Join(j.dir, ReceiptFileName(sequence, object.Key, object.Generation))
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return Receipt{}, err
	}
	if err := atomicReceiptWrite(path, b); err != nil {
		return Receipt{}, err
	}
	return rec, nil
}

func (j *ReceiptJournal) nextSequenceLocked() (uint64, error) {
	entries, err := os.ReadDir(j.dir)
	if err != nil {
		return 0, err
	}
	var maximum uint64
	for _, entry := range entries {
		name := entry.Name()
		if dash := strings.IndexByte(name, '-'); dash > 0 {
			if n, parseErr := strconv.ParseUint(name[:dash], 10, 64); parseErr == nil && n > maximum {
				maximum = n
			}
		}
	}
	return maximum + 1, nil
}

func atomicReceiptWrite(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".receipt-*.tmp")
	if err != nil {
		return err
	}
	name := temp.Name()
	committed := false
	defer func() {
		_ = temp.Close()
		if !committed {
			_ = os.Remove(name)
		}
	}()
	if _, err := temp.Write(data); err != nil {
		return err
	}
	if err := temp.Sync(); err != nil {
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	committed = true
	return nil
}

// ReceiptScanReport describes the exact directory sequence a rebuild consumed.
type ReceiptScanReport struct {
	Directory         string   `json:"directory"`
	FileNames         []string `json:"file_names"`
	FilesSeen         int      `json:"files_seen"`
	Records           int      `json:"records"`
	DuplicatesIgnored int      `json:"duplicates_ignored"`
	TruncatedFiles    []string `json:"truncated_files,omitempty"`
	BoundarySequence  uint64   `json:"boundary_sequence"`
	DirectoryDigest   string   `json:"directory_digest"`
	// SequenceToken names the captured sequence: a digest of the enumerated
	// file names plus the highest journal sequence observed. Every rebuild
	// result is reproducible from this token.
	SequenceToken string `json:"sequence_token"`
}

// ReceiptScan is the deterministic result of one directory enumeration.
type ReceiptScan struct {
	Report  ReceiptScanReport
	Records []Receipt
}

// ScanReceiptDirectory enumerates the receipt directory exactly once and
// returns the deduplicated, order-normalized records. Duplicate identities
// collapse; out-of-order file names are normalized by record sequence; torn
// (truncated) records are reported and skipped rather than corrupting counts.
func ScanReceiptDirectory(dir string) (ReceiptScan, error) {
	return scanReceiptDirectory(dir, nil)
}

// ScanReceiptDirectoryWithHook is ScanReceiptDirectory with an enumeration hook.
func ScanReceiptDirectoryWithHook(dir string, hook ReceiptHook) (ReceiptScan, error) {
	return scanReceiptDirectory(dir, hook)
}

// ReadReceipts is a convenience wrapper returning the canonical records.
func ReadReceipts(dir string) ([]Receipt, ReceiptScanReport, error) {
	scan, err := ScanReceiptDirectory(dir)
	if err != nil {
		return nil, ReceiptScanReport{}, err
	}
	return scan.Records, scan.Report, nil
}

func scanReceiptDirectory(dir string, hook ReceiptHook) (ReceiptScan, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return ReceiptScan{}, err
	}
	// os.ReadDir returns entries sorted by file name. This one listing is the
	// explicit directory sequence boundary: files created later by concurrent
	// publishers are not part of this scan's input set.
	names := make([]string, 0, len(entries))
	digest := sha256.New()
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".") {
			continue // atomic-write temp files
		}
		names = append(names, name)
		_, _ = digest.Write([]byte(name))
		_, _ = digest.Write([]byte{'\n'})
	}
	sort.Strings(names)
	if hook != nil {
		if err := hook.AfterReceiptDirectoryEnumerated(dir, append([]string(nil), names...)); err != nil {
			return ReceiptScan{}, err
		}
	}
	digestHex := hex.EncodeToString(digest.Sum(nil))
	scan := ReceiptScan{Report: ReceiptScanReport{
		Directory:       dir,
		FileNames:       names,
		FilesSeen:       len(names),
		DirectoryDigest: digestHex,
	}}

	var raw []Receipt
	fileOrder := 0
	for _, name := range names {
		b, readErr := os.ReadFile(filepath.Join(dir, name))
		if readErr != nil {
			return scan, fmt.Errorf("read receipt %s: %w", name, readErr)
		}
		records, truncated, decodeErr := decodeReceiptBytes(b)
		if decodeErr != nil {
			return scan, fmt.Errorf("decode receipt %s: %w", name, decodeErr)
		}
		if truncated {
			scan.Report.TruncatedFiles = append(scan.Report.TruncatedFiles, name)
		}
		for i := range records {
			records[i].FileOrder = fileOrder
			fileOrder++
		}
		raw = append(raw, records...)
	}

	canonical, duplicates := canonicalizeReceipts(raw)
	scan.Report.DuplicatesIgnored = duplicates
	scan.Report.Records = len(canonical)
	var boundary uint64
	for _, rec := range canonical {
		if rec.JournalSequence > boundary {
			boundary = rec.JournalSequence
		}
	}
	scan.Report.BoundarySequence = boundary
	scan.Report.SequenceToken = fmt.Sprintf("receipt-dir:%s:boundary=%d:files=%d", digestHex[:24], boundary, len(names))
	scan.Records = canonical
	return scan, nil
}

// receiptWire is the tolerant decoding shape. It accepts the canonical Receipt
// encoding, manifest.Object-shaped receipts, minimal block-id receipts,
// embedded publish receipts (where "chunks" is a count), JSON arrays, and
// JSONL streams.
type receiptWire struct {
	FormatVersion   int                 `json:"format_version"`
	JournalSequence uint64              `json:"journal_sequence"`
	Sequence        uint64              `json:"sequence"`
	Key             string              `json:"key"`
	Generation      manifest.Generation `json:"generation"`
	Previous        manifest.Generation `json:"previous"`
	Deleted         bool                `json:"deleted"`
	PublishedAt     time.Time           `json:"published_at"`
	CreatedAt       time.Time           `json:"created_at"`
	ChunkRefs       []manifest.ChunkRef `json:"chunk_refs"`
	Chunks          json.RawMessage     `json:"chunks"`
	BlockIDs        []blockstore.ID     `json:"block_ids"`
	Object          json.RawMessage     `json:"object"`
}

func (w receiptWire) toReceipt() (Receipt, error) {
	rec := Receipt{
		FormatVersion:   w.FormatVersion,
		JournalSequence: w.JournalSequence,
		Sequence:        w.Sequence,
		Key:             w.Key,
		Generation:      w.Generation,
		Previous:        w.Previous,
		Deleted:         w.Deleted,
		PublishedAt:     w.PublishedAt,
		BlockIDs:        append([]blockstore.ID(nil), w.BlockIDs...),
	}
	if rec.PublishedAt.IsZero() {
		rec.PublishedAt = w.CreatedAt
	}
	if len(w.ChunkRefs) > 0 {
		rec.Chunks = append([]manifest.ChunkRef(nil), w.ChunkRefs...)
	}
	if len(w.Chunks) > 0 {
		raw := bytes.TrimSpace(w.Chunks)
		if len(raw) > 0 && raw[0] == '[' {
			var refs []manifest.ChunkRef
			if err := json.Unmarshal(raw, &refs); err != nil {
				return Receipt{}, fmt.Errorf("decode receipt chunk refs: %w", err)
			}
			rec.Chunks = refs
		}
	}
	if len(w.Object) > 0 {
		var object manifest.Object
		if err := json.Unmarshal(w.Object, &object); err == nil {
			if rec.Key == "" {
				rec.Key = object.Key
			}
			if rec.Generation == "" {
				rec.Generation = object.Generation
			}
			if rec.Previous == "" {
				rec.Previous = object.Previous
			}
			rec.Deleted = object.Deleted
			if len(rec.Chunks) == 0 {
				rec.Chunks = append([]manifest.ChunkRef(nil), object.Chunks...)
			}
			if rec.PublishedAt.IsZero() {
				rec.PublishedAt = object.CreatedAt
			}
		}
	}
	return rec, nil
}

func decodeReceiptBytes(b []byte) ([]Receipt, bool, error) {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 {
		return nil, false, nil
	}
	// Canonical JSON array of receipts.
	var array []Receipt
	if err := json.Unmarshal(trimmed, &array); err == nil && len(array) > 0 {
		return array, false, nil
	}
	// Single tolerant object.
	var wire receiptWire
	if err := json.Unmarshal(trimmed, &wire); err == nil {
		rec, convErr := wire.toReceipt()
		if convErr != nil {
			return nil, false, convErr
		}
		return []Receipt{rec}, false, nil
	} else if isTruncatedJSONError(err) {
		// A torn/tail-truncated receipt is a known fault: exclude it and let
		// the caller anchor recovery to pointers/manifests where needed.
		return nil, true, nil
	}
	// JSONL / NDJSON stream with one receipt per line.
	var records []Receipt
	truncated := false
	parsedAny := false
	for _, line := range bytes.Split(trimmed, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var lineWire receiptWire
		if err := json.Unmarshal(line, &lineWire); err != nil {
			if isTruncatedJSONError(err) {
				truncated = true
				continue
			}
			return nil, false, err
		}
		rec, convErr := lineWire.toReceipt()
		if convErr != nil {
			return nil, false, convErr
		}
		records = append(records, rec)
		parsedAny = true
	}
	if parsedAny || truncated {
		return records, truncated, nil
	}
	return nil, false, errors.New("unrecognized receipt encoding")
}

func isTruncatedJSONError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var syntaxErr *json.SyntaxError
	if errors.As(err, &syntaxErr) {
		msg := err.Error()
		return strings.Contains(msg, "unexpected end of JSON input") || strings.Contains(msg, "unexpected EOF")
	}
	return strings.Contains(err.Error(), "unexpected end of JSON")
}

func receiptIdentity(rec Receipt) string {
	if rec.Key == "" || rec.Generation == "" {
		return ""
	}
	return rec.Key + "\x00" + string(rec.Generation)
}

func receiptCompleteness(rec Receipt) int {
	score := len(rec.Chunks)*2 + len(rec.BlockIDs)
	if rec.JournalSequence != 0 {
		score++
	}
	return score
}

// canonicalizeReceipts collapses duplicate (key, generation) deliveries and
// returns records in a stable canonical order. Duplicate exact receipts never
// contribute twice to the counts.
func canonicalizeReceipts(in []Receipt) ([]Receipt, int) {
	byIdentity := make(map[string]Receipt)
	var order []string
	duplicates := 0
	for _, rec := range in {
		id := receiptIdentity(rec)
		if id == "" {
			id = fmt.Sprintf("\x00anonymous-file-order-%d", rec.FileOrder)
		}
		existing, ok := byIdentity[id]
		if !ok {
			byIdentity[id] = rec
			order = append(order, id)
			continue
		}
		duplicates++
		if receiptCompleteness(rec) > receiptCompleteness(existing) {
			byIdentity[id] = rec
		}
	}
	out := make([]Receipt, 0, len(order))
	for _, id := range order {
		out = append(out, byIdentity[id])
	}
	sortReceipts(out)
	return out, duplicates
}

func sortReceipts(records []Receipt) {
	sort.SliceStable(records, func(i, j int) bool {
		a, b := records[i], records[j]
		if a.Key != b.Key {
			return a.Key < b.Key
		}
		if a.Sequence != b.Sequence {
			return a.Sequence < b.Sequence
		}
		if a.JournalSequence != b.JournalSequence {
			return a.JournalSequence < b.JournalSequence
		}
		if a.FileOrder != b.FileOrder {
			return a.FileOrder < b.FileOrder
		}
		return a.Generation < b.Generation
	})
}

func receiptAfter(a, b Receipt) bool {
	if a.Sequence != b.Sequence {
		return a.Sequence > b.Sequence
	}
	if a.JournalSequence != b.JournalSequence {
		return a.JournalSequence > b.JournalSequence
	}
	return a.FileOrder > b.FileOrder
}

// chainTip returns the tip of the per-key Previous chain when the receipt
// group forms exactly one connected chain covering every record. Otherwise it
// returns false so the caller falls back to sequence/directory ordering.
func chainTip(group []Receipt) (Receipt, bool) {
	byGeneration := make(map[manifest.Generation]Receipt, len(group))
	children := make(map[manifest.Generation][]manifest.Generation)
	var roots []manifest.Generation
	for _, rec := range group {
		if _, exists := byGeneration[rec.Generation]; exists {
			return Receipt{}, false
		}
		byGeneration[rec.Generation] = rec
		if rec.Previous == "" {
			roots = append(roots, rec.Generation)
		} else {
			children[rec.Previous] = append(children[rec.Previous], rec.Generation)
		}
	}
	if len(roots) != 1 {
		return Receipt{}, false
	}
	current := roots[0]
	visited := 0
	for {
		rec, ok := byGeneration[current]
		if !ok {
			return Receipt{}, false
		}
		visited++
		next := children[current]
		if len(next) == 0 {
			if visited != len(group) {
				return Receipt{}, false
			}
			return rec, true
		}
		if len(next) != 1 {
			return Receipt{}, false
		}
		current = next[0]
	}
}

// chooseCurrent selects the current-generation receipt for one key from an
// observed sequence. The result is independent of the order files were read.
func chooseCurrent(group []Receipt) Receipt {
	if tip, ok := chainTip(group); ok {
		return tip
	}
	best := group[0]
	for _, rec := range group[1:] {
		if receiptAfter(rec, best) {
			best = rec
		}
	}
	return best
}

// CurrentReceipts returns the winning current receipt for every key.
func CurrentReceipts(records []Receipt) map[string]Receipt {
	groups := make(map[string][]Receipt)
	for _, rec := range records {
		if rec.Key == "" {
			continue
		}
		groups[rec.Key] = append(groups[rec.Key], rec)
	}
	current := make(map[string]Receipt, len(groups))
	for key, group := range groups {
		current[key] = chooseCurrent(group)
	}
	return current
}

// ReceiptLookup loads an immutable generation manifest on targeted demand
// (used only when a receipt lacks block references or is unavailable).
type ReceiptLookup func(key string, generation manifest.Generation) (manifest.Object, error)

// CurrentAnchor is an authoritative current-generation marker taken from a
// catalog current pointer. Anchors let a rebuild recover the exact current
// generation even when the matching receipt was truncated or is absent from
// the captured directory sequence.
type CurrentAnchor struct {
	Key        string
	Generation manifest.Generation
	Deleted    bool
	Object     *manifest.Object
}

// CurrentAnchorsFromPointers converts catalog pointers into rebuild anchors.
func CurrentAnchorsFromPointers(pointers []manifest.Pointer) []CurrentAnchor {
	anchors := make([]CurrentAnchor, 0, len(pointers))
	for _, pointer := range pointers {
		anchors = append(anchors, CurrentAnchor{
			Key:        pointer.Key,
			Generation: pointer.Generation,
			Deleted:    pointer.Deleted,
		})
	}
	return anchors
}

// ReceiptBuildOptions parameterizes the deterministic count fold.
type ReceiptBuildOptions struct {
	// Currents optionally supplies authoritative current anchors. When empty,
	// current generations are derived from the receipt sequence itself.
	Currents []CurrentAnchor
	// Leases are the live read leases whose noncurrent generations are counted.
	Leases []Lease
	// Lookup recovers block lists for receipts/anchors without embedded refs.
	Lookup ReceiptLookup
}

// ReceiptDerivation is the pure result of replaying a receipt sequence.
type ReceiptDerivation struct {
	Counts              map[blockstore.ID]int64
	CurrentGenerations  map[string]manifest.Generation
	CurrentKeys         int
	TombstoneKeys       int
	LeasedGenerations   int
	DistinctBlocks      int
	ReferenceTotal      int64
	ReceiptGenerations  int
	ManifestGenerations int
}

func receiptBlockIDs(rec Receipt) []blockstore.ID {
	if len(rec.Chunks) > 0 {
		ids := make([]blockstore.ID, 0, len(rec.Chunks))
		for _, ref := range rec.Chunks {
			ids = append(ids, ref.BlockID)
		}
		return ids
	}
	return rec.BlockIDs
}

func receiptKeyGen(key string, generation manifest.Generation) string {
	return key + "\x00" + string(generation)
}

// BuildCountsFromReceipts folds a deduplicated receipt sequence into chunk
// reference multiplicities: every current (non-tombstone) generation and every
// distinct live leased noncurrent generation contributes one increment per
// chunk reference. Tombstones contribute nothing.
func BuildCountsFromReceipts(records []Receipt, options ReceiptBuildOptions) (map[blockstore.ID]int64, ReceiptDerivation, error) {
	derivation := ReceiptDerivation{
		Counts:             make(map[blockstore.ID]int64),
		CurrentGenerations: make(map[string]manifest.Generation),
	}
	byGeneration := make(map[string]Receipt, len(records))
	for _, rec := range records {
		if rec.Key != "" && rec.Generation != "" {
			byGeneration[receiptKeyGen(rec.Key, rec.Generation)] = rec
		}
	}
	currentGeneration := make(map[string]manifest.Generation)

	addIDs := func(ids []blockstore.ID) {
		for _, id := range ids {
			derivation.Counts[id]++
		}
	}
	addObject := func(object manifest.Object) {
		for _, ref := range object.Chunks {
			derivation.Counts[ref.BlockID]++
		}
	}
	// countGeneration resolves one protected generation to its block ids,
	// preferring the self-contained receipt and falling back to a targeted
	// immutable manifest lookup.
	countGeneration := func(key string, generation manifest.Generation) error {
		if rec, ok := byGeneration[receiptKeyGen(key, generation)]; ok && !rec.Deleted {
			if ids := receiptBlockIDs(rec); len(ids) > 0 {
				addIDs(ids)
				derivation.ReceiptGenerations++
				return nil
			}
		}
		if options.Lookup != nil {
			object, err := options.Lookup(key, generation)
			if err != nil {
				return fmt.Errorf("load generation %s@%s for receipt rebuild: %w", key, generation, err)
			}
			if !object.Deleted {
				addObject(object)
			}
			derivation.ManifestGenerations++
			return nil
		}
		if rec, ok := byGeneration[receiptKeyGen(key, generation)]; ok {
			if len(rec.BlockIDs) > 0 {
				addIDs(rec.BlockIDs)
				derivation.ReceiptGenerations++
				return nil
			}
		}
		return fmt.Errorf("generation %s@%s has no usable receipt block references and no manifest lookup", key, generation)
	}

	if len(options.Currents) > 0 {
		for _, anchor := range options.Currents {
			currentGeneration[anchor.Key] = anchor.Generation
			derivation.CurrentGenerations[anchor.Key] = anchor.Generation
			if anchor.Deleted {
				derivation.TombstoneKeys++
				continue
			}
			derivation.CurrentKeys++
			if anchor.Object != nil && len(anchor.Object.Chunks) > 0 {
				addObject(*anchor.Object)
				derivation.ManifestGenerations++
				continue
			}
			if err := countGeneration(anchor.Key, anchor.Generation); err != nil {
				return nil, derivation, err
			}
		}
	} else {
		for key, rec := range CurrentReceipts(records) {
			currentGeneration[key] = rec.Generation
			derivation.CurrentGenerations[key] = rec.Generation
			if rec.Deleted {
				derivation.TombstoneKeys++
				continue
			}
			derivation.CurrentKeys++
			if err := countGeneration(key, rec.Generation); err != nil {
				return nil, derivation, err
			}
		}
	}

	// Live leases protect old (noncurrent) generations. Multiple lease ids on
	// the same key+generation count that generation exactly once, matching
	// Reconcile's semantics.
	seenLeased := make(map[string]struct{})
	for _, lease := range options.Leases {
		if currentGeneration[lease.Key] == lease.Generation {
			continue
		}
		identity := receiptKeyGen(lease.Key, lease.Generation)
		if _, seen := seenLeased[identity]; seen {
			continue
		}
		seenLeased[identity] = struct{}{}
		derivation.LeasedGenerations++
		if err := countGeneration(lease.Key, lease.Generation); err != nil {
			// A lease always carries a BlockIDs snapshot; use it as a last
			// resort before failing.
			if len(lease.BlockIDs) > 0 {
				addIDs(lease.BlockIDs)
				derivation.ReceiptGenerations++
				continue
			}
			return nil, derivation, err
		}
	}

	for _, count := range derivation.Counts {
		derivation.ReferenceTotal += count
	}
	derivation.DistinctBlocks = len(derivation.Counts)
	return derivation.Counts, derivation, nil
}

// ReceiptRebuildReport is the durable result of a ledger rebuild.
type ReceiptRebuildReport struct {
	BeforeEpoch         uint64            `json:"before_epoch"`
	AfterEpoch          uint64            `json:"after_epoch"`
	SequenceToken       string            `json:"sequence_token"`
	Directory           ReceiptScanReport `json:"directory"`
	CurrentKeys         int               `json:"current_keys"`
	TombstoneKeys       int               `json:"tombstone_keys"`
	LeasedGenerations   int               `json:"leased_generations"`
	DistinctBlocks      int               `json:"distinct_blocks"`
	ReferenceTotal      int64             `json:"reference_total"`
	ReceiptGenerations  int               `json:"receipt_generations"`
	ManifestGenerations int               `json:"manifest_generations"`
}

// RebuildOption configures a receipt rebuild.
type RebuildOption func(*rebuildConfig)

type rebuildConfig struct {
	anchors        []CurrentAnchor
	anchorProvider AnchorProvider
}

// AnchorProvider resolves authoritative current anchors after the receipt
// directory sequence has been enumerated. It lets a rebuild observe current
// switches that landed while the scan was running while still binding the
// receipt replay to the captured sequence.
type AnchorProvider func() ([]CurrentAnchor, error)

// WithCurrentAnchors supplies authoritative current-pointer anchors.
func WithCurrentAnchors(anchors []CurrentAnchor) RebuildOption {
	return func(config *rebuildConfig) { config.anchors = append([]CurrentAnchor(nil), anchors...) }
}

// WithCurrentPointers supplies catalog current pointers as anchors.
func WithCurrentPointers(pointers []manifest.Pointer) RebuildOption {
	return WithCurrentAnchors(CurrentAnchorsFromPointers(pointers))
}

// WithAnchorProvider supplies anchors lazily after the scan boundary.
func WithAnchorProvider(provider AnchorProvider) RebuildOption {
	return func(config *rebuildConfig) { config.anchorProvider = provider }
}

// SetReceiptHook installs (or clears with nil) the scan-boundary hook.
func (l *Ledger) SetReceiptHook(hook ReceiptHook) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.receiptHook = hook
}

// RebuildFromReceiptDirectory scans the receipt directory named by dir and
// replaces the ledger Counts with the folded sequence. The ledger's live leases
// are preserved and their noncurrent generations are counted. lookup is used
// for targeted manifest recovery when a receipt lacks block references.
func (l *Ledger) RebuildFromReceiptDirectory(dir string, lookup ReceiptLookup, options ...RebuildOption) (ReceiptRebuildReport, error) {
	config := &rebuildConfig{}
	for _, option := range options {
		option(config)
	}
	l.mu.Lock()
	hook := l.receiptHook
	l.mu.Unlock()
	scan, err := scanReceiptDirectory(dir, hook)
	if err != nil {
		return ReceiptRebuildReport{}, err
	}
	anchors := config.anchors
	if config.anchorProvider != nil {
		anchors, err = config.anchorProvider()
		if err != nil {
			return ReceiptRebuildReport{Directory: scan.Report}, err
		}
	}
	return l.commitReceiptScan(scan, lookup, anchors)
}

// RebuildFromReceipts is the tolerant entry point used by recovery tooling
// and tests. It accepts either a receipt directory string or an in-memory
// []Receipt / ReceiptScan as its first argument, followed by an optional
// ReceiptLookup (or matching function) and/or RebuildOption values.
func (l *Ledger) RebuildFromReceipts(args ...any) (ReceiptRebuildReport, error) {
	var dir string
	var records []Receipt
	var scan *ReceiptScan
	var lookup ReceiptLookup
	var options []RebuildOption
	for _, arg := range args {
		switch value := arg.(type) {
		case nil:
			// no lookup supplied
		case string:
			dir = value
		case ReceiptLookup:
			lookup = value
		case func(string, manifest.Generation) (manifest.Object, error):
			lookup = ReceiptLookup(value)
		case []Receipt:
			records = value
		case ReceiptScan:
			scan = &value
		case *ReceiptScan:
			scan = value
		case RebuildOption:
			options = append(options, value)
		default:
			return ReceiptRebuildReport{}, fmt.Errorf("unsupported RebuildFromReceipts argument %T", arg)
		}
	}
	if scan != nil {
		return l.commitReceiptScan(*scan, lookup, nil)
	}
	if records != nil {
		return l.RebuildFromRecords(records, lookup, options...)
	}
	return l.RebuildFromReceiptDirectory(dir, lookup, options...)
}

// ReceiptLog is an alias for ReceiptJournal for callers that prefer the log
// terminology.
type ReceiptLog = ReceiptJournal

// NewReceiptLog opens (and creates) a publish-receipt log directory.
func NewReceiptLog(dir string, clock Clock) (*ReceiptJournal, error) {
	return OpenReceiptJournal(dir, clock)
}

// OpenReceiptLog is an alias for OpenReceiptJournal.
func OpenReceiptLog(dir string, clock Clock) (*ReceiptJournal, error) {
	return OpenReceiptJournal(dir, clock)
}

// RebuildLedgerFromReceipts is a Ledger-level alias for the tolerant
// RebuildFromReceipts entry point.
func (l *Ledger) RebuildLedgerFromReceipts(args ...any) (ReceiptRebuildReport, error) {
	return l.RebuildFromReceipts(args...)
}

// RecoverFromReceipts is a Ledger-level alias for RebuildFromReceipts.
func (l *Ledger) RecoverFromReceipts(args ...any) (ReceiptRebuildReport, error) {
	return l.RebuildFromReceipts(args...)
}

// RebuildFromRecords rebuilds from an in-memory canonical record set (useful for
// callers that obtained records through another source).
func (l *Ledger) RebuildFromRecords(records []Receipt, lookup ReceiptLookup, options ...RebuildOption) (ReceiptRebuildReport, error) {
	config := &rebuildConfig{}
	for _, option := range options {
		option(config)
	}
	canonical, duplicates := canonicalizeReceipts(records)
	scan := ReceiptScan{Records: canonical}
	scan.Report.Records = len(canonical)
	scan.Report.DuplicatesIgnored = duplicates
	scan.Report.SequenceToken = "receipt-records:in-memory"
	for _, rec := range canonical {
		if rec.JournalSequence > scan.Report.BoundarySequence {
			scan.Report.BoundarySequence = rec.JournalSequence
		}
	}
	return l.commitReceiptScan(scan, lookup, config.anchors)
}

func (l *Ledger) commitReceiptScan(scan ReceiptScan, lookup ReceiptLookup, anchors []CurrentAnchor) (ReceiptRebuildReport, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropExpiredLocked()
	beforeEpoch := l.state.Epoch
	leases := make([]Lease, 0, len(l.state.Leases))
	for _, lease := range l.state.Leases {
		leases = append(leases, lease)
	}
	counts, derivation, err := BuildCountsFromReceipts(scan.Records, ReceiptBuildOptions{
		Currents: anchors,
		Leases:   leases,
		Lookup:   lookup,
	})
	if err != nil {
		return ReceiptRebuildReport{BeforeEpoch: beforeEpoch, Directory: scan.Report}, err
	}
	next := cloneSnapshot(l.state)
	next.Counts = counts
	next.Epoch++
	next.UpdatedAt = l.clock.Now()
	if err := l.persistSnapshot(next); err != nil {
		return ReceiptRebuildReport{BeforeEpoch: beforeEpoch}, err
	}
	l.state = next
	return ReceiptRebuildReport{
		BeforeEpoch:         beforeEpoch,
		AfterEpoch:          next.Epoch,
		SequenceToken:       scan.Report.SequenceToken,
		Directory:           scan.Report,
		CurrentKeys:         derivation.CurrentKeys,
		TombstoneKeys:       derivation.TombstoneKeys,
		LeasedGenerations:   derivation.LeasedGenerations,
		DistinctBlocks:      derivation.DistinctBlocks,
		ReferenceTotal:      derivation.ReferenceTotal,
		ReceiptGenerations:  derivation.ReceiptGenerations,
		ManifestGenerations: derivation.ManifestGenerations,
	}, nil
}
