package blockstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type LocationKind string

const (
	LocationLoose LocationKind = "loose"
	LocationPack  LocationKind = "pack"
)

type Location struct {
	Kind         LocationKind `json:"kind"`
	Name         string       `json:"name"`
	Path         string       `json:"path,omitempty"`
	PackPath     string       `json:"pack_path,omitempty"`
	IndexPath    string       `json:"index_path,omitempty"`
	RecordOffset int64        `json:"record_offset,omitempty"`
	RecordLength int64        `json:"record_length,omitempty"`
	VerifiedAt   time.Time    `json:"verified_at"`
	Quarantined  bool         `json:"quarantined"`
	Reason       string       `json:"reason,omitempty"`
}

type LocationCatalogState struct {
	Version   int               `json:"version"`
	Revision  uint64            `json:"revision"`
	UpdatedAt time.Time         `json:"updated_at"`
	Blocks    map[ID][]Location `json:"blocks"`
}

type LocationCatalog struct {
	path  string
	mu    sync.Mutex
	state LocationCatalogState
}

func OpenLocationCatalog(path string) (*LocationCatalog, error) {
	catalog := &LocationCatalog{path: path}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		catalog.state = LocationCatalogState{Version: 2, Blocks: make(map[ID][]Location), UpdatedAt: time.Now().UTC()}
		if err := catalog.persist(catalog.state); err != nil {
			return nil, err
		}
		return catalog, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &catalog.state); err != nil {
		return nil, err
	}
	if catalog.state.Version != 2 || catalog.state.Blocks == nil {
		return nil, errors.New("invalid location catalog")
	}
	return catalog, nil
}

func (c *LocationCatalog) RegisterLoose(ids []ID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := cloneLocationState(c.state)
	now := time.Now().UTC()
	for _, id := range ids {
		if _, err := ParseID(string(id)); err != nil {
			return err
		}
		location := Location{Kind: LocationLoose, Name: "loose", VerifiedAt: now}
		next.Blocks[id] = mergeLocation(next.Blocks[id], location)
	}
	next.Revision++
	next.UpdatedAt = now
	if err := c.persist(next); err != nil {
		return err
	}
	c.state = next
	return nil
}

func (c *LocationCatalog) RegisterPack(packPath, indexPath string, index PackIndex) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if filepath.Base(packPath) != index.Pack {
		return errors.New("pack catalog identity mismatch")
	}
	next := cloneLocationState(c.state)
	now := time.Now().UTC()
	for id, entry := range index.Entries {
		location := Location{Kind: LocationPack, Name: "pack:" + index.Pack, PackPath: packPath, IndexPath: indexPath, RecordOffset: entry.RecordOffset, RecordLength: entry.RecordLength, VerifiedAt: now}
		next.Blocks[id] = mergeLocation(next.Blocks[id], location)
	}
	next.Revision++
	next.UpdatedAt = now
	if err := c.persist(next); err != nil {
		return err
	}
	c.state = next
	return nil
}

func (c *LocationCatalog) Quarantine(id ID, name, reason string) error {
	if reason == "" {
		return errors.New("quarantine reason required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next := cloneLocationState(c.state)
	found := false
	for i := range next.Blocks[id] {
		if next.Blocks[id][i].Name == name {
			next.Blocks[id][i].Quarantined = true
			next.Blocks[id][i].Reason = reason
			found = true
		}
	}
	if !found {
		return fmt.Errorf("location %s for %s not found", name, id)
	}
	next.Revision++
	next.UpdatedAt = time.Now().UTC()
	if err := c.persist(next); err != nil {
		return err
	}
	c.state = next
	return nil
}

func (c *LocationCatalog) Locations(id ID, includeQuarantined bool) []Location {
	c.mu.Lock()
	defer c.mu.Unlock()
	var result []Location
	for _, location := range c.state.Blocks[id] {
		if !includeQuarantined && location.Quarantined {
			continue
		}
		result = append(result, location)
	}
	sort.SliceStable(result, func(i, j int) bool {
		if result[i].Kind != result[j].Kind {
			return result[i].Kind == LocationLoose
		}
		return result[i].Name < result[j].Name
	})
	return result
}

func (c *LocationCatalog) Snapshot() LocationCatalogState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneLocationState(c.state)
}

func mergeLocation(existing []Location, update Location) []Location {
	for i := range existing {
		if existing[i].Name == update.Name {
			existing[i] = update
			return existing
		}
	}
	return append(existing, update)
}

func cloneLocationState(source LocationCatalogState) LocationCatalogState {
	result := source
	result.Blocks = make(map[ID][]Location, len(source.Blocks))
	for id, locations := range source.Blocks {
		result.Blocks[id] = append([]Location(nil), locations...)
	}
	return result
}

func (c *LocationCatalog) persist(state LocationCatalogState) error {
	b, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	return atomicWrite(c.path, b, 0o644)
}
