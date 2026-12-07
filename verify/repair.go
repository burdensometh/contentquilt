package verify

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"contentquilt/blockstore"
)

type RepairAction string

const (
	RepairRestoreLoose  RepairAction = "restore-loose"
	RepairQuarantine    RepairAction = "quarantine-location"
	RepairUnrecoverable RepairAction = "unrecoverable"
)

type RepairItem struct {
	BlockID blockstore.ID `json:"block_id"`
	Action  RepairAction  `json:"action"`
	From    string        `json:"from,omitempty"`
	Reason  string        `json:"reason"`
}

type RepairPlan struct {
	CreatedAt time.Time    `json:"created_at"`
	Items     []RepairItem `json:"items"`
}

type RepairReceipt struct {
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt time.Time    `json:"finished_at"`
	Applied    []RepairItem `json:"applied"`
	Failed     []RepairItem `json:"failed"`
}

type WritableStore interface {
	Get(blockstore.ID) ([]byte, error)
	Put([]byte, blockstore.Codec) (blockstore.Receipt, error)
}

// RestorableStore can replace an existing (possibly corrupt) block file.
// The concrete loose *blockstore.Store implements it; plain WritableStore
// doubles keep using Put.
type RestorableStore interface {
	WritableStore
	Restore([]byte, blockstore.Codec) (blockstore.Receipt, error)
}

func restoreBlock(primary WritableStore, data []byte) (blockstore.Receipt, error) {
	if restorer, ok := primary.(RestorableStore); ok {
		return restorer.Restore(data, blockstore.CodecZlib)
	}
	return primary.Put(data, blockstore.CodecZlib)
}

// PlanRepair selects a verified alternate for each missing or corrupt logical block.
func PlanRepair(ids []blockstore.ID, primary blockReader, alternates []NamedReader) RepairPlan {
	plan := RepairPlan{CreatedAt: time.Now().UTC(), Items: []RepairItem{}}
	unique := make(map[blockstore.ID]struct{})
	for _, id := range ids {
		if _, seen := unique[id]; seen {
			continue
		}
		unique[id] = struct{}{}
		if _, err := primary.Get(id); err == nil {
			continue
		}
		item := RepairItem{BlockID: id, Action: RepairUnrecoverable, Reason: "no verified alternate"}
		for _, alternate := range alternates {
			data, err := alternate.Reader.Get(id)
			if err == nil && blockstore.Sum(data) == id {
				item = RepairItem{BlockID: id, Action: RepairRestoreLoose, From: alternate.Name, Reason: "primary unavailable and alternate identity verified"}
				break
			}
		}
		plan.Items = append(plan.Items, item)
	}
	sort.Slice(plan.Items, func(i, j int) bool { return plan.Items[i].BlockID < plan.Items[j].BlockID })
	return plan
}

type blockReader interface {
	Get(blockstore.ID) ([]byte, error)
}
type NamedReader struct {
	Name   string
	Reader blockReader
}

// NamedAlternate is the public constructor that prevents empty source names.
func NamedAlternate(name string, reader interface {
	Get(blockstore.ID) ([]byte, error)
}) (NamedReader, error) {
	if name == "" || reader == nil {
		return NamedReader{}, errors.New("alternate name and reader required")
	}
	return NamedReader{Name: name, Reader: reader}, nil
}

func ApplyRepair(plan RepairPlan, primary WritableStore, alternates []NamedReader) (RepairReceipt, error) {
	receipt := RepairReceipt{StartedAt: time.Now().UTC()}
	byName := make(map[string]blockReader)
	for _, alternate := range alternates {
		byName[alternate.Name] = alternate.Reader
	}
	for _, item := range plan.Items {
		if item.Action != RepairRestoreLoose {
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		alternate := byName[item.From]
		if alternate == nil {
			item.Reason = "planned alternate is unavailable"
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		data, err := alternate.Get(item.BlockID)
		if err != nil || blockstore.Sum(data) != item.BlockID {
			item.Reason = fmt.Sprintf("alternate failed verification: %v", err)
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		stored, err := restoreBlock(primary, data)
		if err != nil || stored.ID != item.BlockID {
			item.Reason = fmt.Sprintf("primary restore failed: %v", err)
			receipt.Failed = append(receipt.Failed, item)
			continue
		}
		receipt.Applied = append(receipt.Applied, item)
	}
	receipt.FinishedAt = time.Now().UTC()
	if len(receipt.Failed) > 0 {
		return receipt, fmt.Errorf("%d repair items not applied", len(receipt.Failed))
	}
	return receipt, nil
}
