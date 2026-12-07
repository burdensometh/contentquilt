package verify_test

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"contentquilt/blockstore"
	"contentquilt/readpath"
	"contentquilt/verify"
)

type cq10Primary struct {
	mu   sync.Mutex
	data map[blockstore.ID][]byte
	fail bool
}

func newCQ10Primary() *cq10Primary {
	return &cq10Primary{data: map[blockstore.ID][]byte{}}
}

func (p *cq10Primary) Get(id blockstore.ID) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail {
		return nil, fmt.Errorf("%w: loose file crc bad", blockstore.ErrCorruptStored)
	}
	if data, ok := p.data[id]; ok {
		return append([]byte(nil), data...), nil
	}
	return nil, fmt.Errorf("%w: %s", blockstore.ErrMissing, id)
}

func (p *cq10Primary) setHealthy(id blockstore.ID, data []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fail = false
	p.data[id] = append([]byte(nil), data...)
}

type cq10Alt struct {
	data map[blockstore.ID][]byte
}

func (a *cq10Alt) Get(id blockstore.ID) ([]byte, error) {
	if data, ok := a.data[id]; ok {
		return append([]byte(nil), data...), nil
	}
	return nil, fmt.Errorf("%w: %s", blockstore.ErrMissing, id)
}

func cq10NamedAlt(t *testing.T, name string, reader interface {
	Get(blockstore.ID) ([]byte, error)
}) verify.NamedReader {
	t.Helper()
	named, err := verify.NamedAlternate(name, reader)
	if err != nil {
		t.Fatal(err)
	}
	return named
}

func cq10SampleReceipt(id blockstore.ID, receiptID string, intervals ...readpath.OutputInterval) readpath.Receipt {
	return readpath.Receipt{
		Key:        "object",
		Generation: "gen-1",
		Offset:     0,
		Length:     300,
		ReceiptID:  receiptID,
		RootCauses: []readpath.RootCause{{
			Key:            "loose/" + string(id),
			BlockID:        id,
			FailedSource:   "loose",
			Class:          blockstore.FailureStoredPayload,
			Detail:         "stored-payload-corrupt: crc mismatch",
			FallbackSource: "pack:backup.cqpack",
			Intervals:      intervals,
			Occurrences:    len(intervals),
		}},
	}
}

// A receipt fault that still fails on the primary and is verifiable in a pack
// alternate produces exactly one restore-loose queue item.
func TestCQ10ConsumeReceiptsQueuesStillBrokenFault(t *testing.T) {
	payload := bytes.Repeat([]byte("audit-receipt-fault/"), 10)
	id := blockstore.Sum(payload)
	primary := newCQ10Primary()
	primary.fail = true
	alts := []verify.NamedReader{cq10NamedAlt(t, "pack:backup.cqpack", &cq10Alt{data: map[blockstore.ID][]byte{id: payload}})}

	receipt := cq10SampleReceipt(id, "r-1",
		readpath.OutputInterval{Start: 0, End: int64(len(payload)), ObjectStart: 0, ObjectEnd: int64(len(payload))},
		readpath.OutputInterval{Start: int64(len(payload)), End: 2 * int64(len(payload)), ObjectStart: int64(len(payload)), ObjectEnd: 2 * int64(len(payload))},
	)
	consumption := verify.ConsumeReceipts([]readpath.Receipt{receipt}, primary, alts)

	if consumption.ConsumedReceipts != 1 {
		t.Fatalf("consumed count = %d", consumption.ConsumedReceipts)
	}
	if len(consumption.Queued) != 1 {
		t.Fatalf("want 1 queued item, got %+v (faults=%+v)", consumption.Queued, consumption.Faults)
	}
	item := consumption.Queued[0]
	if item.BlockID != id || item.Action != verify.RepairRestoreLoose || item.From != "pack:backup.cqpack" {
		t.Fatalf("queue item wrong: %+v", item)
	}
	if len(consumption.Resolved) != 0 {
		t.Fatalf("no resolved faults expected: %+v", consumption.Resolved)
	}
	if len(consumption.Faults) != 1 || !consumption.Faults[0].StillBroken || consumption.Faults[0].CurrentClass != blockstore.FailureStoredPayload {
		t.Fatalf("fault summary wrong: %+v", consumption.Faults)
	}
	if consumption.Faults[0].VerifiedAlternate != "pack:backup.cqpack" {
		t.Fatalf("verified alternate = %q", consumption.Faults[0].VerifiedAlternate)
	}
	if len(consumption.Faults[0].Intervals) != 2 {
		t.Fatalf("all affected intervals must survive consumption, got %d", len(consumption.Faults[0].Intervals))
	}
}

// Re-verification must happen at consume time: if the primary was repaired
// between the read and the audit, the fault is resolved and never queued.
func TestCQ10ConsumeReceiptsSkipsRepairedLocation(t *testing.T) {
	payload := []byte("already-repaired-block")
	id := blockstore.Sum(payload)
	primary := newCQ10Primary()
	primary.setHealthy(id, payload) // repaired before audit
	alts := []verify.NamedReader{cq10NamedAlt(t, "pack:backup.cqpack", &cq10Alt{data: map[blockstore.ID][]byte{id: payload}})}

	receipt := cq10SampleReceipt(id, "r-old")
	consumption := verify.ConsumeReceipts([]readpath.Receipt{receipt}, primary, alts)

	if len(consumption.Queued) != 0 {
		t.Fatalf("repaired location must not be queued: %+v", consumption.Queued)
	}
	if len(consumption.Resolved) != 1 || consumption.Resolved[0].BlockID != id {
		t.Fatalf("want one resolved fault for %s: %+v", id, consumption.Resolved)
	}
	if consumption.Resolved[0].StillBroken {
		t.Fatal("resolved fault flagged still broken")
	}
	if len(consumption.Plan.Items) != 0 {
		t.Fatalf("repair plan must be empty: %+v", consumption.Plan.Items)
	}
}

// The same physical fault seen in several receipts collapses to one queue
// entry while merging intervals and receipt provenance.
func TestCQ10ConsumeReceiptsDedupsAcrossReceipts(t *testing.T) {
	payload := []byte("same-physical-fault")
	id := blockstore.Sum(payload)
	primary := newCQ10Primary()
	primary.fail = true
	alts := []verify.NamedReader{cq10NamedAlt(t, "pack:p", &cq10Alt{data: map[blockstore.ID][]byte{id: payload}})}

	r1 := cq10SampleReceipt(id, "r-1", readpath.OutputInterval{Start: 0, End: 10})
	r2 := cq10SampleReceipt(id, "r-2", readpath.OutputInterval{Start: 10, End: 20})
	consumption := verify.ConsumeReceipts([]readpath.Receipt{r1, r2}, primary, alts)

	if len(consumption.Queued) != 1 {
		t.Fatalf("same fault must queue once: %+v", consumption.Queued)
	}
	if len(consumption.Faults) != 1 {
		t.Fatalf("want one merged fault, got %d", len(consumption.Faults))
	}
	fault := consumption.Faults[0]
	if fault.Occurrences != 2 {
		t.Fatalf("occurrences = %d want 2", fault.Occurrences)
	}
	if len(fault.Intervals) != 2 {
		t.Fatalf("merged intervals = %d want 2: %+v", len(fault.Intervals), fault.Intervals)
	}
	if len(fault.ReceiptIDs) != 2 {
		t.Fatalf("receipt provenance = %v want [r-1 r-2]", fault.ReceiptIDs)
	}
	if ids := verify.ReceiptFaultBlockIDs([]readpath.Receipt{r1, r2}); len(ids) != 1 || ids[0] != id {
		t.Fatalf("ReceiptFaultBlockIDs = %v", ids)
	}
}

// A still-broken primary with no identity-verified alternate is queued as
// unrecoverable rather than restore-loose.
func TestCQ10ConsumeReceiptsNoVerifiedAlternate(t *testing.T) {
	id := blockstore.Sum([]byte("doomed"))
	primary := newCQ10Primary()
	primary.fail = true
	brokenAlt := cq10NamedAlt(t, "pack:broken", &cq10Alt{data: map[blockstore.ID][]byte{id: []byte("wrong-bytes")}})

	consumption := verify.ConsumeReceipts([]readpath.Receipt{cq10SampleReceipt(id, "r")}, primary, []verify.NamedReader{brokenAlt})
	if len(consumption.Queued) != 1 {
		t.Fatalf("want one queue item: %+v", consumption.Queued)
	}
	item := consumption.Queued[0]
	if item.Action != verify.RepairUnrecoverable || item.From != "" {
		t.Fatalf("expected unrecoverable item, got %+v", item)
	}
}

// Receipts without RootCauses (older/other producers) are still consumable via
// the per-block aggregation and flat attempts fallback.
func TestCQ10ConsumeReceiptsSynthesizesFromBlocks(t *testing.T) {
	payload := []byte("legacy-receipt")
	id := blockstore.Sum(payload)
	primary := newCQ10Primary()
	primary.fail = true
	alts := []verify.NamedReader{cq10NamedAlt(t, "pack:p", &cq10Alt{data: map[blockstore.ID][]byte{id: payload}})}

	receipt := readpath.Receipt{
		Key:        "k",
		Generation: "g",
		ReceiptID:  "legacy",
		Blocks: []readpath.BlockReceipt{{
			BlockID:   id,
			Succeeded: true,
			Degraded:  true,
			Class:     blockstore.FailureHeader,
			Attempts: []readpath.Attempt{
				{Source: "loose", BlockID: id, Class: blockstore.FailureHeader, Success: false, Detail: "bad magic"},
				{Source: "pack:p", BlockID: id, Success: true},
			},
			Intervals:  []readpath.OutputInterval{{Start: 0, End: 10}},
			References: 1,
		}},
	}
	consumption := verify.ConsumeReceipts([]readpath.Receipt{receipt}, primary, alts)
	if len(consumption.Queued) != 1 || consumption.Queued[0].BlockID != id {
		t.Fatalf("synthesized fault should queue: %+v", consumption.Queued)
	}
	if consumption.Faults[0].Class != blockstore.FailureHeader {
		t.Fatalf("class not synthesized: %+v", consumption.Faults[0])
	}
}

func TestCQ10ConsumeReceiptsEmpty(t *testing.T) {
	consumption := verify.ConsumeReceipts(nil, newCQ10Primary(), nil)
	if len(consumption.Queued) != 0 || len(consumption.Faults) != 0 || consumption.ConsumedReceipts != 0 {
		t.Fatalf("empty consumption wrong: %+v", consumption)
	}
}
