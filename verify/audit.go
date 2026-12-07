// Package verify compares manifests, logical references, physical blocks, and pack indexes.
package verify

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"contentquilt/blockstore"
	"contentquilt/manifest"
	"contentquilt/readpath"
	"contentquilt/refs"
)

type IssueKind string

const (
	IssueMissingBlock    IssueKind = "missing-block"
	IssueCorruptBlock    IssueKind = "corrupt-block"
	IssueReferenceDrift  IssueKind = "reference-drift"
	IssueManifestInvalid IssueKind = "manifest-invalid"
	IssueReadMismatch    IssueKind = "object-byte-mismatch"
	IssueIndexDrift      IssueKind = "pack-index-drift"
)

type Issue struct {
	Kind       IssueKind           `json:"kind"`
	Key        string              `json:"key,omitempty"`
	Generation manifest.Generation `json:"generation,omitempty"`
	BlockID    blockstore.ID       `json:"block_id,omitempty"`
	Detail     string              `json:"detail"`
}

type Report struct {
	Objects        int     `json:"objects"`
	BlocksExpected int     `json:"blocks_expected"`
	BlocksPhysical int     `json:"blocks_physical"`
	Issues         []Issue `json:"issues"`
}

type Physical interface {
	Get(blockstore.ID) ([]byte, error)
	IDs() ([]blockstore.ID, error)
}

type Auditor struct {
	physical Physical
	reader   *readpath.Reader
}

func New(physical Physical, reader *readpath.Reader) (*Auditor, error) {
	if physical == nil || reader == nil {
		return nil, errors.New("physical store and reader are required")
	}
	return &Auditor{physical: physical, reader: reader}, nil
}

func (a *Auditor) Audit(objects []manifest.Object, ledger refs.Snapshot, references map[manifest.Generation][]byte) (Report, error) {
	report := Report{Objects: len(objects)}
	physicalIDs, err := a.physical.IDs()
	if err != nil {
		return report, err
	}
	report.BlocksPhysical = len(physicalIDs)
	expected := make(map[blockstore.ID]int64)
	for _, object := range objects {
		if err := object.Validate(); err != nil {
			report.Issues = append(report.Issues, Issue{Kind: IssueManifestInvalid, Key: object.Key, Generation: object.Generation, Detail: err.Error()})
			continue
		}
		if object.Deleted {
			continue
		}
		for _, ref := range object.Chunks {
			expected[ref.BlockID]++
		}
		if reference, ok := references[object.Generation]; ok {
			handle, openErr := a.reader.Open(object.Key, object.Generation)
			if openErr != nil {
				report.Issues = append(report.Issues, Issue{Kind: IssueReadMismatch, Key: object.Key, Generation: object.Generation, Detail: openErr.Error()})
			} else if actual, _, readErr := handle.ReadAll(); readErr != nil || !bytes.Equal(actual, reference) {
				detail := "assembled bytes differ from independent reference"
				if readErr != nil {
					detail = readErr.Error()
				}
				report.Issues = append(report.Issues, Issue{Kind: IssueReadMismatch, Key: object.Key, Generation: object.Generation, Detail: detail})
			}
		}
	}
	report.BlocksExpected = len(expected)
	for id, count := range expected {
		if ledger.Counts[id] != count {
			report.Issues = append(report.Issues, Issue{Kind: IssueReferenceDrift, BlockID: id, Detail: fmt.Sprintf("ledger=%d expected=%d", ledger.Counts[id], count)})
		}
		if _, err := a.physical.Get(id); err != nil {
			kind := IssueCorruptBlock
			if errors.Is(err, blockstore.ErrMissing) {
				kind = IssueMissingBlock
			}
			report.Issues = append(report.Issues, Issue{Kind: kind, BlockID: id, Detail: fmt.Sprintf("%s: %v", blockstore.Classify(err), err)})
		}
	}
	for id, count := range ledger.Counts {
		if expected[id] == 0 && count != 0 {
			report.Issues = append(report.Issues, Issue{Kind: IssueReferenceDrift, BlockID: id, Detail: fmt.Sprintf("ledger retains %d references absent from active manifests", count)})
		}
	}
	sort.Slice(report.Issues, func(i, j int) bool {
		left, right := report.Issues[i], report.Issues[j]
		if left.Kind != right.Kind {
			return left.Kind < right.Kind
		}
		if left.Key != right.Key {
			return left.Key < right.Key
		}
		return left.BlockID < right.BlockID
	})
	return report, nil
}

func CompareIndexes(original, rebuilt blockstore.PackIndex) []Issue {
	var issues []Issue
	for id, expected := range original.Entries {
		actual, ok := rebuilt.Entries[id]
		if !ok {
			issues = append(issues, Issue{Kind: IssueIndexDrift, BlockID: id, Detail: "entry missing after rebuild"})
			continue
		}
		if expected.RecordOffset != actual.RecordOffset || expected.RecordLength != actual.RecordLength || expected.PlainLength != actual.PlainLength ||
			(expected.Version != 0 && expected.Version != actual.Version) {
			issues = append(issues, Issue{Kind: IssueIndexDrift, BlockID: id, Detail: "record range differs from pack scan"})
		}
	}
	for id := range rebuilt.Entries {
		if _, ok := original.Entries[id]; !ok {
			issues = append(issues, Issue{Kind: IssueIndexDrift, BlockID: id, Detail: "rebuilt entry absent from supplied index"})
		}
	}
	return issues
}
