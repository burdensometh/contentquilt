package readpath

import (
	"sort"
	"time"

	"contentquilt/blockstore"
	"contentquilt/manifest"
)

// OutputInterval is a half-open byte range [Start, End) inside the byte slice
// returned by the ReadRange/ReadAll call that produced the receipt.
// ObjectStart/ObjectEnd anchor the same interval in absolute object coordinates.
type OutputInterval struct {
	Start       int64 `json:"start"`
	End         int64 `json:"end"`
	ObjectStart int64 `json:"object_start,omitempty"`
	ObjectEnd   int64 `json:"object_end,omitempty"`
}

// BlockReceipt aggregates every source attempt for one content-addressed block
// touched by a range read, the source that finally served it, and every output
// interval the block contributed to (a block can be referenced by several
// chunk refs, e.g. repeated identical chunks).
type BlockReceipt struct {
	BlockID     blockstore.ID           `json:"block_id"`
	Attempts    []Attempt               `json:"attempts"`
	FinalSource string                  `json:"final_source,omitempty"`
	Succeeded   bool                    `json:"succeeded"`
	Degraded    bool                    `json:"degraded"`
	Class       blockstore.FailureClass `json:"class,omitempty"`
	Detail      string                  `json:"detail,omitempty"`
	Intervals   []OutputInterval        `json:"intervals"`
	References  int                     `json:"references"`
}

// RootCause is the single deduplicated record of one physical fault observed
// during one range read. Repeated observations of the same physical location
// (duplicate block references, retries) collapse into one RootCause while every
// affected output interval is retained.
type RootCause struct {
	Key            string                  `json:"key"`
	BlockID        blockstore.ID           `json:"block_id"`
	Location       string                  `json:"location,omitempty"`
	FailedSource   string                  `json:"failed_source"`
	Class          blockstore.FailureClass `json:"class"`
	Detail         string                  `json:"detail,omitempty"`
	FallbackSource string                  `json:"fallback_source,omitempty"`
	Intervals      []OutputInterval        `json:"intervals"`
	Occurrences    int                     `json:"occurrences"`
}

// Receipt is the per-range read receipt. Attempts stays as the flat ordered
// list of every source attempt for backward compatibility; Blocks groups those
// attempts per block and RootCauses deduplicates physical faults.
type Receipt struct {
	Key        string              `json:"key"`
	Generation manifest.Generation `json:"generation"`
	Offset     int64               `json:"offset"`
	Length     int64               `json:"length"`
	Attempts   []Attempt           `json:"attempts"`
	Blocks     []BlockReceipt      `json:"blocks"`
	RootCauses []RootCause         `json:"root_causes"`
	ReceiptID  string              `json:"receipt_id,omitempty"`
	RecordedAt time.Time           `json:"recorded_at,omitempty"`
	SinkError  string              `json:"sink_error,omitempty"`
}

// LocationSource is implemented by sources that can name the concrete physical
// location backing a block (a loose file or a pack record range).
type LocationSource interface {
	Location(blockstore.ID) (blockstore.Location, error)
}

// faultKey identifies one physical fault within a read: the failing source's
// physical location plus the content-addressed block record.
func faultKey(failedSource string, id blockstore.ID, location string) string {
	if location != "" && location != failedSource {
		return location + "/" + string(id)
	}
	return failedSource + "/" + string(id)
}

// intervalIdentity deduplicates exact intervals while preserving order.
func sameInterval(a, b OutputInterval) bool {
	return a.Start == b.Start && a.End == b.End && a.ObjectStart == b.ObjectStart && a.ObjectEnd == b.ObjectEnd
}

type fetchedBlock struct {
	plain    []byte
	attempts []Attempt
	err      error
}

// receiptBuilder accumulates per-block aggregates and deduplicated root causes
// for one ReadRange call.
type receiptBuilder struct {
	key        string
	generation manifest.Generation
	offset     int64
	length     int64

	blocks     map[blockstore.ID]*BlockReceipt
	blockOrder []blockstore.ID

	causes     map[string]*RootCause
	causeOrder []string
}

func newReceiptBuilder(key string, generation manifest.Generation, offset, length int64) *receiptBuilder {
	return &receiptBuilder{
		key:        key,
		generation: generation,
		offset:     offset,
		length:     length,
		blocks:     make(map[blockstore.ID]*BlockReceipt),
		causes:     make(map[string]*RootCause),
	}
}

// observe records one output span mapped to id together with the block fetch
// result (the caller fetches each distinct block at most once per read).
func (b *receiptBuilder) observe(id blockstore.ID, interval OutputInterval, fetched fetchedBlock, location string) {
	br, exists := b.blocks[id]
	if !exists {
		br = &BlockReceipt{BlockID: id}
		b.blocks[id] = br
		b.blockOrder = append(b.blockOrder, id)
		br.Attempts = append([]Attempt(nil), fetched.attempts...)
		switch {
		case fetched.err == nil:
			br.Succeeded = true
			if last := lastSuccessfulAttempt(fetched.attempts); last != nil {
				br.FinalSource = last.Source
			}
			if len(fetched.attempts) > 0 && !fetched.attempts[0].Success {
				br.Degraded = true
				br.Class = fetched.attempts[0].Class
				br.Detail = fetched.attempts[0].Detail
			}
		default:
			br.Succeeded = false
			if len(fetched.attempts) > 0 {
				br.Class = fetched.attempts[0].Class
				br.Detail = fetched.attempts[0].Detail
			}
		}
	}
	br.References++
	br.Intervals = appendInterval(br.Intervals, interval)
	b.observeCause(id, interval, fetched, location)
}

func (b *receiptBuilder) observeCause(id blockstore.ID, interval OutputInterval, fetched fetchedBlock, location string) {
	if len(fetched.attempts) == 0 || fetched.attempts[0].Success {
		return
	}
	primary := fetched.attempts[0]
	key := faultKey(primary.Source, id, location)
	cause, ok := b.causes[key]
	if !ok {
		cause = &RootCause{
			Key:          key,
			BlockID:      id,
			Location:     location,
			FailedSource: primary.Source,
			Class:        primary.Class,
			Detail:       primary.Detail,
		}
		if fallback := lastSuccessfulAttempt(fetched.attempts); fallback != nil {
			cause.FallbackSource = fallback.Source
		}
		b.causes[key] = cause
		b.causeOrder = append(b.causeOrder, key)
	}
	cause.Occurrences++
	cause.Intervals = appendInterval(cause.Intervals, interval)
}

func (b *receiptBuilder) finish() Receipt {
	receipt := Receipt{
		Key:        b.key,
		Generation: b.generation,
		Offset:     b.offset,
		Length:     b.length,
	}
	flat := make([]Attempt, 0)
	receipt.Blocks = make([]BlockReceipt, 0, len(b.blockOrder))
	for _, id := range b.blockOrder {
		br := b.blocks[id]
		sortIntervals(br.Intervals)
		receipt.Blocks = append(receipt.Blocks, *br)
		flat = append(flat, br.Attempts...)
	}
	receipt.Attempts = flat
	receipt.RootCauses = make([]RootCause, 0, len(b.causeOrder))
	for _, key := range b.causeOrder {
		cause := b.causes[key]
		sortIntervals(cause.Intervals)
		receipt.RootCauses = append(receipt.RootCauses, *cause)
	}
	return receipt
}

func appendInterval(dst []OutputInterval, interval OutputInterval) []OutputInterval {
	for _, existing := range dst {
		if sameInterval(existing, interval) {
			return dst
		}
	}
	return append(dst, interval)
}

func sortIntervals(intervals []OutputInterval) {
	sort.SliceStable(intervals, func(i, j int) bool {
		if intervals[i].Start != intervals[j].Start {
			return intervals[i].Start < intervals[j].Start
		}
		return intervals[i].End < intervals[j].End
	})
}

func lastSuccessfulAttempt(attempts []Attempt) *Attempt {
	for i := len(attempts) - 1; i >= 0; i-- {
		if attempts[i].Success {
			return &attempts[i]
		}
	}
	return nil
}

// RootCauseFor returns the deduplicated root cause for a block, or nil.
func (r Receipt) RootCauseFor(id blockstore.ID) *RootCause {
	for i := range r.RootCauses {
		if r.RootCauses[i].BlockID == id {
			return &r.RootCauses[i]
		}
	}
	return nil
}

// Block returns the per-block aggregation for id, or nil.
func (r Receipt) Block(id blockstore.ID) *BlockReceipt {
	for i := range r.Blocks {
		if r.Blocks[i].BlockID == id {
			return &r.Blocks[i]
		}
	}
	return nil
}
