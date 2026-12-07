package verify

import (
	"fmt"
	"sort"

	"contentquilt/blockstore"
	"contentquilt/readpath"
)

// FaultSummary is one deduplicated physical fault extracted from read receipts,
// augmented with the result of re-verifying the fault against live storage.
type FaultSummary struct {
	Key               string                    `json:"key"`
	BlockID           blockstore.ID             `json:"block_id"`
	Location          string                    `json:"location,omitempty"`
	FailedSource      string                    `json:"failed_source"`
	Class             blockstore.FailureClass   `json:"class"`
	Detail            string                    `json:"detail,omitempty"`
	FallbackSource    string                    `json:"fallback_source,omitempty"`
	Intervals         []readpath.OutputInterval `json:"intervals"`
	Occurrences       int                       `json:"occurrences"`
	ReceiptIDs        []string                  `json:"receipt_ids,omitempty"`
	StillBroken       bool                      `json:"still_broken"`
	CurrentClass      blockstore.FailureClass   `json:"current_class,omitempty"`
	VerifiedAlternate string                    `json:"verified_alternate,omitempty"`
}

// Consumption is the result of consuming a batch of receipts. Queued contains
// exactly the repair items whose primary fault is still present; Resolved
// lists faults that re-verified healthy and therefore must not be queued.
type Consumption struct {
	ConsumedReceipts int            `json:"consumed_receipts"`
	Faults           []FaultSummary `json:"faults"`
	Queued           []RepairItem   `json:"queued"`
	Resolved         []FaultSummary `json:"resolved"`
	Plan             RepairPlan     `json:"plan"`
	Notes            []string       `json:"notes,omitempty"`
}

// ConsumeReceipts extracts deduplicated root causes from receipts, then
// re-verifies every fault against the primary block reader. The repair plan is
// built with PlanRepair semantics: a block whose primary reads correctly with
// a verified identity is skipped, so already-repaired locations never enter the
// queue. Alternates are consulted only for blocks still failing on primary.
func ConsumeReceipts(receipts []readpath.Receipt, primary blockReader, alternates []NamedReader) Consumption {
	consumption := Consumption{
		ConsumedReceipts: len(receipts),
		Faults:           []FaultSummary{},
		Queued:           []RepairItem{},
		Resolved:         []FaultSummary{},
		Notes:            []string{},
	}
	faults := collectReceiptFaults(receipts)

	ids := make([]blockstore.ID, 0, len(faults))
	for _, fault := range faults {
		ids = append(ids, fault.BlockID)
	}
	plan := PlanRepair(ids, primary, alternates)
	consumption.Plan = plan
	if len(plan.Items) > 0 {
		consumption.Queued = append([]RepairItem(nil), plan.Items...)
	}

	queuedByBlock := make(map[blockstore.ID]RepairItem, len(plan.Items))
	for _, item := range plan.Items {
		queuedByBlock[item.BlockID] = item
	}
	for _, fault := range faults {
		summary := fault
		if item, ok := queuedByBlock[fault.BlockID]; ok {
			summary.StillBroken = true
			if _, err := primary.Get(fault.BlockID); err != nil {
				summary.CurrentClass = blockstore.Classify(err)
			}
			summary.VerifiedAlternate = item.From
			consumption.Faults = append(consumption.Faults, summary)
			continue
		}
		// PlanRepair only queues blocks whose primary Get fails. Absence here
		// means the primary is healthy again (or the block now verifies).
		summary.StillBroken = false
		consumption.Resolved = append(consumption.Resolved, summary)
		consumption.Faults = append(consumption.Faults, summary)
	}
	sort.SliceStable(consumption.Faults, func(i, j int) bool {
		return consumption.Faults[i].BlockID < consumption.Faults[j].BlockID
	})
	sort.SliceStable(consumption.Resolved, func(i, j int) bool {
		return consumption.Resolved[i].BlockID < consumption.Resolved[j].BlockID
	})
	return consumption
}

// AuditReceipts is the audit-worded alias for ConsumeReceipts. It extracts
// deduplicated root causes and re-verifies each fault against the primary.
func AuditReceipts(receipts []readpath.Receipt, primary blockReader, alternates []NamedReader) Consumption {
	return ConsumeReceipts(receipts, primary, alternates)
}

// AuditReceipts on an Auditor consumes receipts using the auditor's configured
// physical store as the primary and the supplied alternates (typically packs).
func (a *Auditor) AuditReceipts(receipts []readpath.Receipt, alternates []NamedReader) Consumption {
	return ConsumeReceipts(receipts, a.physical, alternates)
}

// ReceiptFaultBlockIDs returns the deduplicated block IDs carrying root causes
// in the given receipts, in first-seen order.
func ReceiptFaultBlockIDs(receipts []readpath.Receipt) []blockstore.ID {
	faults := collectReceiptFaults(receipts)
	ids := make([]blockstore.ID, 0, len(faults))
	for _, fault := range faults {
		ids = append(ids, fault.BlockID)
	}
	return ids
}

func collectReceiptFaults(receipts []readpath.Receipt) []FaultSummary {
	order := make([]string, 0)
	byKey := make(map[string]*FaultSummary)
	for _, receipt := range receipts {
		causes := receipt.RootCauses
		if len(causes) == 0 {
			causes = synthesizedCauses(receipt)
		}
		for _, cause := range causes {
			key := cause.Key
			if key == "" {
				key = cause.FailedSource + "/" + string(cause.BlockID)
			}
			fault, exists := byKey[key]
			if !exists {
				fault = &FaultSummary{
					Key:            key,
					BlockID:        cause.BlockID,
					Location:       cause.Location,
					FailedSource:   cause.FailedSource,
					Class:          cause.Class,
					Detail:         cause.Detail,
					FallbackSource: cause.FallbackSource,
					Intervals:      make([]readpath.OutputInterval, 0),
					ReceiptIDs:     make([]string, 0),
				}
				byKey[key] = fault
				order = append(order, key)
			}
			fault.Occurrences += cause.Occurrences
			if fault.Location == "" && cause.Location != "" {
				fault.Location = cause.Location
			}
			if fault.FallbackSource == "" && cause.FallbackSource != "" {
				fault.FallbackSource = cause.FallbackSource
			}
			for _, interval := range cause.Intervals {
				fault.Intervals = appendFaultInterval(fault.Intervals, interval)
			}
			receiptID := receipt.ReceiptID
			if receiptID == "" {
				receiptID = fmt.Sprintf("%s@%s#%d-%d", receipt.Key, receipt.Generation, receipt.Offset, receipt.Length)
			}
			if !containsString(fault.ReceiptIDs, receiptID) {
				fault.ReceiptIDs = append(fault.ReceiptIDs, receiptID)
			}
		}
	}
	faults := make([]FaultSummary, 0, len(order))
	for _, key := range order {
		faults = append(faults, *byKey[key])
	}
	sort.SliceStable(faults, func(i, j int) bool { return faults[i].BlockID < faults[j].BlockID })
	return faults
}

// synthesizedCauses reconstructs root causes from receipts that predate the
// RootCauses field or were assembled by other readers.
func synthesizedCauses(receipt readpath.Receipt) []readpath.RootCause {
	var causes []readpath.RootCause
	if len(receipt.Blocks) > 0 {
		for _, block := range receipt.Blocks {
			if len(block.Attempts) == 0 || block.Attempts[0].Success {
				continue
			}
			primary := block.Attempts[0]
			cause := readpath.RootCause{
				Key:          primary.Source + "/" + string(block.BlockID),
				BlockID:      block.BlockID,
				FailedSource: primary.Source,
				Class:        block.Class,
				Detail:       block.Detail,
				Intervals:    append([]readpath.OutputInterval(nil), block.Intervals...),
				Occurrences:  block.References,
			}
			if cause.Class == "" {
				cause.Class = primary.Class
			}
			if cause.Detail == "" {
				cause.Detail = primary.Detail
			}
			for i := len(block.Attempts) - 1; i >= 0; i-- {
				if block.Attempts[i].Success {
					cause.FallbackSource = block.Attempts[i].Source
					break
				}
			}
			causes = append(causes, cause)
		}
		return causes
	}
	// Last-resort path for a flat Attempts receipt: group failed primary
	// attempts by block ID.
	seen := make(map[blockstore.ID]struct{})
	for _, attempt := range receipt.Attempts {
		if attempt.Success {
			continue
		}
		if _, ok := seen[attempt.BlockID]; ok {
			continue
		}
		seen[attempt.BlockID] = struct{}{}
		causes = append(causes, readpath.RootCause{
			Key:          attempt.Source + "/" + string(attempt.BlockID),
			BlockID:      attempt.BlockID,
			FailedSource: attempt.Source,
			Class:        attempt.Class,
			Detail:       attempt.Detail,
			Occurrences:  1,
		})
	}
	return causes
}

func appendFaultInterval(dst []readpath.OutputInterval, interval readpath.OutputInterval) []readpath.OutputInterval {
	for _, existing := range dst {
		if existing.Start == interval.Start && existing.End == interval.End &&
			existing.ObjectStart == interval.ObjectStart && existing.ObjectEnd == interval.ObjectEnd {
			return dst
		}
	}
	return append(dst, interval)
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
