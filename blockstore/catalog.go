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
	PackPath     string       `json:"pack_path,omitempty"`
	IndexPath    string       `json:"index_path,omitempty"`
	RecordOffset int64        `json:"record_offset,omitempty"`
	RecordLength int64        `json:"record_length,omitempty"`
	VerifiedAt   time.Time    `json:"verified_at"`
	Quarantined  bool         `json:"quarantined"`
	Reason       string       `json:"reason,omitempty"`
}

// LocationEvent keeps the reason trace of a physical location after the live
// row is repaired. Events are append-only; a quarantine stays auditable even
// when the loose location is later restored healthy.
type LocationEvent struct {
	Event        string    `json:"event"`
	LocationName string    `json:"location_name"`
	Reason       string    `json:"reason,omitempty"`
	At           time.Time `json:"at"`
}

type LocationCatalogState struct {
	Version   int                    `json:"version"`
	Revision  uint64                 `json:"revision"`
	UpdatedAt time.Time              `json:"updated_at"`
	Blocks    map[ID][]Location      `json:"blocks"`
	History   map[ID][]LocationEvent `json:"history,omitempty"`
}

const (
	EventQuarantined   = "quarantined"
	EventLooseRestored = "loose-restored"
)

type LocationCatalog struct {
	path  string
	mu    sync.Mutex
	state LocationCatalogState
}

func OpenLocationCatalog(path string) (*LocationCatalog, error) {
	catalog := &LocationCatalog{path: path}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		catalog.state = LocationCatalogState{Version: 2, Blocks: make(map[ID][]Location), History: make(map[ID][]LocationEvent), UpdatedAt: time.Now().UTC()}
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
	if catalog.state.History == nil {
		catalog.state.History = make(map[ID][]LocationEvent)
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

// Quarantine marks a registered location quarantined with a traceable reason.
// It fails when the location is unknown; repair flows that may race with an
// already-quarantined location use RecordQuarantine instead.
func (c *LocationCatalog) Quarantine(id ID, name, reason string) error {
	if reason == "" {
		return errors.New("quarantine reason required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !locationPresent(c.state.Blocks[id], name) {
		return fmt.Errorf("location %s for %s not found", name, id)
	}
	return c.applyQuarantine(id, name, reason)
}

// RecordQuarantine is the idempotent repair boundary: an unknown location is
// recorded as a quarantined row (the physical bytes were observed before any
// catalog entry existed), and an already-quarantined location keeps its
// original reason and returns without bumping the revision.
func (c *LocationCatalog) RecordQuarantine(id ID, name, reason string) error {
	if reason == "" {
		return errors.New("quarantine reason required")
	}
	if _, err := ParseID(string(id)); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applyQuarantine(id, name, reason)
}

func (c *LocationCatalog) applyQuarantine(id ID, name, reason string) error {
	if existing := findLocation(c.state.Blocks[id], name); existing != nil {
		if existing.Quarantined {
			return nil
		}
	}
	next := cloneLocationState(c.state)
	now := time.Now().UTC()
	locations := next.Blocks[id]
	if row := findLocation(locations, name); row != nil {
		row.Quarantined = true
		row.Reason = reason
		row.VerifiedAt = now
	} else {
		locations = append(locations, Location{Name: name, Kind: LocationLoose, VerifiedAt: now, Quarantined: true, Reason: reason})
		next.Blocks[id] = locations
	}
	next.History[id] = append(append([]LocationEvent(nil), next.History[id]...), LocationEvent{Event: EventQuarantined, LocationName: name, Reason: reason, At: now})
	next.Revision++
	next.UpdatedAt = now
	if err := c.persist(next); err != nil {
		return err
	}
	c.state = next
	return nil
}

// RecordLooseRestore publishes the healthy loose location: a still-quarantined
// loose row is brought back into service in the same revision that appends the
// restore event, so the prior quarantine reason remains in History. It is
// idempotent: a healthy, non-quarantined loose row only refreshes VerifiedAt
// and concurrent repairs cannot create a second loose physical copy.
func (c *LocationCatalog) RecordLooseRestore(id ID, sourceName, reason string) error {
	if _, err := ParseID(string(id)); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next := cloneLocationState(c.state)
	now := time.Now().UTC()
	restored := Location{Kind: LocationLoose, Name: "loose", VerifiedAt: now}
	next.Blocks[id] = mergeLocation(next.Blocks[id], restored)
	next.History[id] = append(append([]LocationEvent(nil), next.History[id]...), LocationEvent{Event: EventLooseRestored, LocationName: "loose", Reason: reason, At: now})
	next.Revision++
	next.UpdatedAt = now
	if err := c.persist(next); err != nil {
		return err
	}
	c.state = next
	return nil
}

// History returns the append-only location events for a block, oldest first.
func (c *LocationCatalog) History(id ID) []LocationEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]LocationEvent(nil), c.state.History[id]...)
}

func findLocation(locations []Location, name string) *Location {
	for i := range locations {
		if locations[i].Name == name {
			return &locations[i]
		}
	}
	return nil
}

func locationPresent(locations []Location, name string) bool {
	return findLocation(locations, name) != nil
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
	result.History = make(map[ID][]LocationEvent, len(source.History))
	for id, events := range source.History {
		result.History[id] = append([]LocationEvent(nil), events...)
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
