package readpath_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"contentquilt/blockstore"
	"contentquilt/manifest"
	"contentquilt/readpath"
)

type cq10Catalog struct{ object manifest.Object }

func (c cq10Catalog) Get(string, manifest.Generation) (manifest.Object, error) {
	return c.object, nil
}

type cq10Source struct {
	name string
	data map[blockstore.ID][]byte
	errs map[blockstore.ID]error
	mu   sync.Mutex
	gets map[blockstore.ID]int
}

func newCQ10Source(name string) *cq10Source {
	return &cq10Source{name: name, data: map[blockstore.ID][]byte{}, errs: map[blockstore.ID]error{}, gets: map[blockstore.ID]int{}}
}

func (s *cq10Source) Name() string { return s.name }

func (s *cq10Source) Get(id blockstore.ID) ([]byte, error) {
	s.mu.Lock()
	s.gets[id]++
	err := s.errs[id]
	data := s.data[id]
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if data != nil {
		return append([]byte(nil), data...), nil
	}
	return nil, fmt.Errorf("%w: %s", blockstore.ErrMissing, id)
}

func (s *cq10Source) GetCount(id blockstore.ID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets[id]
}

func cq10DuplicateObject(key string, id blockstore.ID, chunkLen int64, copies int) manifest.Object {
	chunks := make([]manifest.ChunkRef, 0, copies)
	for i := 0; i < copies; i++ {
		chunks = append(chunks, manifest.ChunkRef{
			Ordinal:      i,
			Offset:       int64(i) * chunkLen,
			Length:       chunkLen,
			BlockID:      id,
			StoredLength: chunkLen,
			Codec:        blockstore.CodecRaw,
		})
	}
	return manifest.Object{Key: key, Generation: manifest.Generation("gen-dup"), Length: int64(copies) * chunkLen, Chunks: chunks}
}

func cq10OpenHandle(t *testing.T, object manifest.Object, sources []readpath.Source, sink readpath.ReceiptSink) *readpath.Handle {
	t.Helper()
	reader, err := readpath.NewWithReceiptSink(cq10Catalog{object: object}, sources, readpath.NoopHook{}, sink)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := reader.Open(object.Key, "")
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

// The core scenario: one physical fault (corrupt primary loose block) is
// observed through three chunk refs that share the same block. The read is
// served by the pack fallback; the receipt must aggregate per block and emit
// exactly one root cause carrying all three output intervals.
func TestCQ10ReceiptAggregatesBlockAndDedupsRootCause(t *testing.T) {
	payload := bytes.Repeat([]byte("duplicate-block-fault-payload/"), 6)
	id := blockstore.Sum(payload)
	chunkLen := int64(len(payload))
	object := cq10DuplicateObject("dup", id, chunkLen, 3)

	primary := newCQ10Source("loose")
	primary.errs[id] = fmt.Errorf("%w: crc mismatch", blockstore.ErrCorruptStored)
	fallback := newCQ10Source("pack:backup.cqpack")
	fallback.data[id] = payload
	sink := readpath.NewMemoryReceiptSink()

	handle := cq10OpenHandle(t, object, []readpath.Source{primary, fallback}, sink)
	got, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("fallback read must succeed: %v", err)
	}
	if want := bytes.Repeat(payload, 3); !bytes.Equal(got, want) {
		t.Fatal("assembled bytes differ from repeated block payload")
	}

	if len(receipt.Blocks) != 1 {
		t.Fatalf("want 1 aggregated block, got %d: %+v", len(receipt.Blocks), receipt.Blocks)
	}
	block := receipt.Blocks[0]
	if block.BlockID != id || !block.Succeeded || !block.Degraded {
		t.Fatalf("unexpected block aggregation: %+v", block)
	}
	if block.FinalSource != "pack:backup.cqpack" {
		t.Fatalf("final source = %q", block.FinalSource)
	}
	if block.Class != blockstore.FailureStoredPayload {
		t.Fatalf("primary class = %q", block.Class)
	}
	if len(block.Attempts) != 2 {
		t.Fatalf("want 2 attempts per block, got %d", len(block.Attempts))
	}
	if block.Attempts[0].Source != "loose" || block.Attempts[0].Success || block.Attempts[0].Class != blockstore.FailureStoredPayload || block.Attempts[0].Detail == "" {
		t.Fatalf("primary attempt not classified with detail: %+v", block.Attempts[0])
	}
	if block.Attempts[1].Source != "pack:backup.cqpack" || !block.Attempts[1].Success {
		t.Fatalf("fallback attempt wrong: %+v", block.Attempts[1])
	}
	if block.References != 3 || len(block.Intervals) != 3 {
		t.Fatalf("want 3 references/intervals, refs=%d intervals=%d", block.References, len(block.Intervals))
	}
	wantIntervals := []readpath.OutputInterval{
		{Start: 0, End: chunkLen, ObjectStart: 0, ObjectEnd: chunkLen},
		{Start: chunkLen, End: 2 * chunkLen, ObjectStart: chunkLen, ObjectEnd: 2 * chunkLen},
		{Start: 2 * chunkLen, End: 3 * chunkLen, ObjectStart: 2 * chunkLen, ObjectEnd: 3 * chunkLen},
	}
	for i, want := range wantIntervals {
		if block.Intervals[i] != want {
			t.Errorf("block interval %d = %+v want %+v", i, block.Intervals[i], want)
		}
	}

	if len(receipt.RootCauses) != 1 {
		t.Fatalf("want exactly 1 root cause, got %d: %+v", len(receipt.RootCauses), receipt.RootCauses)
	}
	cause := receipt.RootCauses[0]
	if cause.BlockID != id || cause.FailedSource != "loose" || cause.Class != blockstore.FailureStoredPayload {
		t.Fatalf("root cause identity wrong: %+v", cause)
	}
	if cause.FallbackSource != "pack:backup.cqpack" || cause.Occurrences != 3 {
		t.Fatalf("root cause fallback/occurrences wrong: %+v", cause)
	}
	if len(cause.Intervals) != 3 {
		t.Fatalf("root cause must retain all 3 affected intervals, got %d", len(cause.Intervals))
	}
	for i, want := range wantIntervals {
		if cause.Intervals[i] != want {
			t.Errorf("cause interval %d = %+v want %+v", i, cause.Intervals[i], want)
		}
	}

	// Backward-compatible flat attempt list remains available and ordered.
	if len(receipt.Attempts) != 2 {
		t.Fatalf("flat attempts = %d, want 2", len(receipt.Attempts))
	}
	// Each distinct block is fetched once per read despite three references.
	if primary.GetCount(id) != 1 || fallback.GetCount(id) != 1 {
		t.Fatalf("block fetch counts primary=%d fallback=%d, want 1/1", primary.GetCount(id), fallback.GetCount(id))
	}
	// The sink received the same enriched receipt.
	recorded := sink.Receipts()
	if len(recorded) != 1 || len(recorded[0].RootCauses) != 1 {
		t.Fatalf("memory sink did not record enriched receipt: %+v", recorded)
	}
}

// A healthy primary read produces block aggregation and a final source but no
// root cause.
func TestCQ10ReceiptHealthyPrimaryHasNoRootCause(t *testing.T) {
	payload := []byte("healthy-block-content")
	id := blockstore.Sum(payload)
	object := cq10DuplicateObject("healthy", id, int64(len(payload)), 2)
	primary := newCQ10Source("loose")
	primary.data[id] = payload
	handle := cq10OpenHandle(t, object, []readpath.Source{primary}, readpath.NewMemoryReceiptSink())

	got, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.Repeat(payload, 2)) {
		t.Fatal("bytes differ")
	}
	if len(receipt.RootCauses) != 0 {
		t.Fatalf("healthy read must not emit root causes: %+v", receipt.RootCauses)
	}
	if len(receipt.Blocks) != 1 || !receipt.Blocks[0].Succeeded || receipt.Blocks[0].Degraded {
		t.Fatalf("unexpected block receipt: %+v", receipt.Blocks)
	}
	if receipt.Blocks[0].FinalSource != "loose" {
		t.Fatalf("final source = %q want loose", receipt.Blocks[0].FinalSource)
	}
	if len(receipt.Blocks[0].Intervals) != 2 {
		t.Fatalf("want both intervals retained, got %d", len(receipt.Blocks[0].Intervals))
	}
}

// Receipt persistence failure must be reported on the receipt but the read
// result stays successful with correct bytes and a nil error.
func TestCQ10ReceiptSinkFailureDoesNotFailRead(t *testing.T) {
	payload := []byte("sink-failure-payload")
	id := blockstore.Sum(payload)
	object := cq10DuplicateObject("sinkfail", id, int64(len(payload)), 1)
	primary := newCQ10Source("loose")
	primary.errs[id] = fmt.Errorf("%w: bad", blockstore.ErrCorruptStored)
	fallback := newCQ10Source("pack:x")
	fallback.data[id] = payload

	sinkErr := errors.New("receipt disk full")
	sink := readpath.ReceiptSinkFunc(func(readpath.Receipt) error { return sinkErr })
	handle := cq10OpenHandle(t, object, []readpath.Source{primary, fallback}, sink)

	got, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatalf("receipt write failure must not fail the read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("read bytes wrong after sink failure")
	}
	if receipt.SinkError == "" || !strings.Contains(receipt.SinkError, "receipt disk full") {
		t.Fatalf("receipt must carry sink error, got %q", receipt.SinkError)
	}
	if len(receipt.RootCauses) != 1 {
		t.Fatal("the fault aggregation must still be present on the returned receipt")
	}

	// MemorySink.SetError exercises the same containment through a concrete sink.
	mem := readpath.NewMemoryReceiptSink()
	mem.SetError(sinkErr)
	handle2 := cq10OpenHandle(t, object, []readpath.Source{primary, fallback}, mem)
	got2, receipt2, err := handle2.ReadAll()
	if err != nil || !bytes.Equal(got2, payload) {
		t.Fatalf("memory sink failure changed read outcome: err=%v bytes=%d", err, len(got2))
	}
	if !strings.Contains(receipt2.SinkError, "receipt disk full") {
		t.Fatalf("SinkError not recorded: %q", receipt2.SinkError)
	}
	if mem.Len() != 0 {
		t.Fatal("failed sink must not retain a receipt")
	}
}

// When every source fails the read returns an error at the first failing span,
// but the receipt still aggregates the block, its classification and the
// unresolved root cause, and the sink still receives it.
func TestCQ10ReceiptTotalFailureStillAggregatedAndDelivered(t *testing.T) {
	payload := []byte("unrecoverable")
	id := blockstore.Sum(payload)
	object := cq10DuplicateObject("lost", id, int64(len(payload)), 1)
	primary := newCQ10Source("loose")
	primary.errs[id] = fmt.Errorf("%w: gone", blockstore.ErrMissing)
	sink := readpath.NewMemoryReceiptSink()
	handle := cq10OpenHandle(t, object, []readpath.Source{primary}, sink)

	got, receipt, err := handle.ReadAll()
	if err == nil {
		t.Fatal("expected read failure when all sources fail")
	}
	if got != nil {
		t.Fatal("failed read must not return bytes")
	}
	if len(receipt.Blocks) != 1 || receipt.Blocks[0].Succeeded {
		t.Fatalf("block should be marked failed: %+v", receipt.Blocks)
	}
	if receipt.Blocks[0].Class != blockstore.FailureMissing {
		t.Fatalf("class = %q want missing", receipt.Blocks[0].Class)
	}
	if len(receipt.RootCauses) != 1 || receipt.RootCauses[0].FallbackSource != "" {
		t.Fatalf("unresolved root cause expected: %+v", receipt.RootCauses)
	}
	if len(receipt.RootCauses[0].Intervals) != 1 {
		t.Fatalf("the failing span interval must be retained, got %d", len(receipt.RootCauses[0].Intervals))
	}
	if sink.Len() != 1 {
		t.Fatalf("failed-read receipt should still be delivered, sink len=%d", sink.Len())
	}
}

// A sub-range read expresses intervals in output coordinates anchored at the
// request offset.
func TestCQ10ReceiptRangeIntervalCoordinates(t *testing.T) {
	payload := bytes.Repeat([]byte("abcdefghij"), 10) // 100 bytes
	id := blockstore.Sum(payload)
	chunkLen := int64(len(payload))
	object := cq10DuplicateObject("range", id, chunkLen, 3)
	primary := newCQ10Source("loose")
	primary.data[id] = payload
	handle := cq10OpenHandle(t, object, []readpath.Source{primary}, nil)

	// Read exactly the middle copy: [chunkLen, 2*chunkLen).
	got, receipt, err := handle.ReadRange(chunkLen, chunkLen)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("middle range bytes differ")
	}
	if len(receipt.Blocks) != 1 || len(receipt.Blocks[0].Intervals) != 1 {
		t.Fatalf("want one interval for the single overlapping span: %+v", receipt.Blocks)
	}
	interval := receipt.Blocks[0].Intervals[0]
	want := readpath.OutputInterval{Start: 0, End: chunkLen, ObjectStart: chunkLen, ObjectEnd: 2 * chunkLen}
	if interval != want {
		t.Fatalf("interval coordinates wrong: %+v", interval)
	}
}

// The enriched receipt is JSON-serializable with the documented field names.
func TestCQ10ReceiptJSONShape(t *testing.T) {
	payload := []byte("json-shape")
	id := blockstore.Sum(payload)
	object := cq10DuplicateObject("json", id, int64(len(payload)), 1)
	primary := newCQ10Source("loose")
	primary.errs[id] = blockstore.ErrCorruptHeader
	fallback := newCQ10Source("pack:p")
	fallback.data[id] = payload
	handle := cq10OpenHandle(t, object, []readpath.Source{primary, fallback}, nil)

	_, receipt, err := handle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"key", "generation", "offset", "length", "attempts", "blocks", "root_causes"} {
		if _, ok := raw[field]; !ok {
			t.Errorf("receipt JSON missing %q: %s", field, data)
		}
	}
	blocks := raw["blocks"].([]any)
	block := blocks[0].(map[string]any)
	for _, field := range []string{"block_id", "attempts", "final_source", "degraded", "intervals"} {
		if _, ok := block[field]; !ok {
			t.Errorf("block JSON missing %q", field)
		}
	}
	causes := raw["root_causes"].([]any)
	cause := causes[0].(map[string]any)
	for _, field := range []string{"key", "block_id", "failed_source", "class", "intervals", "occurrences"} {
		if _, ok := cause[field]; !ok {
			t.Errorf("root cause JSON missing %q", field)
		}
	}
}

// FileReceiptJournal persists, lists and archives receipts.
func TestCQ10FileReceiptJournalPendingAndAck(t *testing.T) {
	journal, err := readpath.NewFileReceiptJournal(filepath.Join(t.TempDir(), "receipts"))
	if err != nil {
		t.Fatal(err)
	}
	receipt := readpath.Receipt{
		Key:        "k",
		Generation: manifest.Generation("g"),
		Length:     3,
		RootCauses: []readpath.RootCause{{Key: "loose/x", BlockID: blockstore.ID(strings.Repeat("a", 64))}},
	}
	if err := journal.WriteReceipt(receipt); err != nil {
		t.Fatal(err)
	}
	pending, err := journal.Pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].Receipt.Key != "k" || pending[0].Receipt.ReceiptID == "" {
		t.Fatalf("pending receipt wrong: %+v", pending)
	}
	firstPath := pending[0].Path
	if err := journal.Ack(firstPath); err != nil {
		t.Fatal(err)
	}
	pending, err = journal.Pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("ack did not archive receipt: %d pending", len(pending))
	}
	consumed, err := journal.Consumed()
	if err != nil || len(consumed) != 1 {
		t.Fatalf("consumed list = %v err=%v", consumed, err)
	}
	// Ack is idempotent.
	if err := journal.Ack(firstPath); err != nil {
		t.Fatalf("second ack should be idempotent: %v", err)
	}
	if _, err := os.Stat(journal.PendingDir()); err != nil {
		t.Fatal(err)
	}
}
