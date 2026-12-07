package history

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"contentquilt/manifest"
)

// RegistryVersion is the on-disk registry format version.
const RegistryVersion = 1

// ErrRegistrationConflict means the same registry key is bound to a
// different adoption (different target key or generation).
var ErrRegistrationConflict = errors.New("history registration conflict")

// Record is the durable, idempotent outcome of one successful adoption.
// Repeat imports with the same registry key return this record's original
// publish receipt instead of creating another generation.
type Record struct {
	Key            string                  `json:"key"`
	Fingerprint    string                  `json:"fingerprint,omitempty"`
	ImportID       string                  `json:"import_id,omitempty"`
	TargetKey      string                  `json:"target_key"`
	SourceKey      string                  `json:"source_key,omitempty"`
	Receipt        manifest.PublishReceipt `json:"receipt"`
	ChunkProfileID string                  `json:"chunk_profile_id,omitempty"`
	Bytes          int64                   `json:"bytes"`
	Chunks         int                     `json:"chunks"`
	NewBlocks      int                     `json:"new_blocks"`
	ReusedBlocks   int                     `json:"reused_blocks"`
	CreatedAt      time.Time               `json:"created_at"`
}

// State is the persisted registry document.
type State struct {
	Version   int               `json:"version"`
	Records   map[string]Record `json:"records"`
	UpdatedAt time.Time         `json:"updated_at"`
}

// Registry is a durable mutex-protected map of import registrations.
type Registry struct {
	path  string
	mu    sync.Mutex
	state State
}

// OpenRegistry loads the registry from path, creating an empty one.
func OpenRegistry(path string) (*Registry, error) {
	registry := &Registry{path: path}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		registry.state = State{Version: RegistryVersion, Records: make(map[string]Record), UpdatedAt: time.Now().UTC()}
		if err := registry.persist(); err != nil {
			return nil, err
		}
		return registry, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &registry.state); err != nil {
		return nil, fmt.Errorf("decode history registry: %w", err)
	}
	if registry.state.Version != RegistryVersion {
		return nil, fmt.Errorf("unsupported history registry version %d", registry.state.Version)
	}
	if registry.state.Records == nil {
		registry.state.Records = make(map[string]Record)
	}
	return registry, nil
}

// Path returns the backing file path.
func (r *Registry) Path() string { return r.path }

// Get returns the record for key.
func (r *Registry) Get(key string) (Record, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	record, ok := r.state.Records[key]
	return record, ok
}

// Put records a successful adoption. A repeated Put with the same key and
// the same target/generation is a no-op; a divergent binding is rejected.
func (r *Registry) Put(record Record) error {
	if record.Key == "" {
		return errors.New("registry record requires a key")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.state.Records[record.Key]; ok {
		if existing.TargetKey != record.TargetKey || existing.Receipt.Generation != record.Receipt.Generation {
			return fmt.Errorf("%w: key %s already bound to %s@%s",
				ErrRegistrationConflict, record.Key, existing.TargetKey, existing.Receipt.Generation)
		}
		// Convergent re-registration (for example after a lost in-memory view):
		// keep the original creation timestamp and receipt.
		record.CreatedAt = existing.CreatedAt
		r.state.Records[record.Key] = record
		return r.persistLocked()
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = time.Now().UTC()
	}
	r.state.Records[record.Key] = record
	r.state.UpdatedAt = time.Now().UTC()
	return r.persistLocked()
}

// List returns all records sorted by registry key.
func (r *Registry) List() []Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	records := make([]Record, 0, len(r.state.Records))
	for _, record := range r.state.Records {
		records = append(records, record)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Key < records[j].Key })
	return records
}

func (r *Registry) persist() error {
	r.state.UpdatedAt = time.Now().UTC()
	return r.persistLocked()
}

func (r *Registry) persistLocked() error {
	b, err := json.MarshalIndent(r.state, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(r.path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(r.path), ".history-registry-*.tmp")
	if err != nil {
		return err
	}
	name := temp.Name()
	defer os.Remove(name)
	if _, err := temp.Write(b); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(name, r.path)
}
