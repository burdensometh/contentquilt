// Package commit persists the durable intent and state machine of a generation
// commit.
//
// A Record is the write-ahead log of one logical submission: it carries the
// conditional-write contract, the new immutable generation (and the old one for
// the reference delta), and the progress state. Every transition is persisted
// atomically before the next side effect is attempted, so a process crash or a
// injected failure leaves a state that reopening can either drive to completion
// or deterministically abort.
//
// Records are keyed by a caller-supplied commit id or by a deterministic
// key+profile+content fingerprint. Re-driving the same id never applies the
// reference delta twice: the refs ledger keeps a commit marker atomically with
// its counts.
package commit

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"contentquilt/manifest"
)

// ErrNotFound reports that no record exists for the requested commit id.
var ErrNotFound = errors.New("commit record not found")

// State is the durable progress of a commit record. States advance monotonically
// for a commit that wins its conditional write; StateAborted is terminal.
type State string

const (
	// StatePrepared means the intent is durable; the manifest object may not
	// have been written yet.
	StatePrepared State = "prepared"
	// StateManifest means the immutable generation manifest is on disk.
	StateManifest State = "manifest"
	// StatePointer means the current pointer names the record's generation.
	StatePointer State = "pointer"
	// StateDone means the reference ledger delta (with its exactly-once marker)
	// is durable and the commit is fully visible.
	StateDone State = "done"
	// StateAborted means the commit lost its conditional write or its
	// precondition can no longer hold; its generation must not be referenced.
	StateAborted State = "aborted"
)

// Kind distinguishes object writes from tombstones.
type Kind string

const (
	KindPut    Kind = "put"
	KindDelete Kind = "delete"
)

// Stats carries the put accounting returned to callers so a replayed or
// recovered receipt is identical to the original one.
type Stats struct {
	Bytes        int64 `json:"bytes"`
	Chunks       int   `json:"chunks"`
	NewBlocks    int   `json:"new_blocks"`
	ReusedBlocks int   `json:"reused_blocks"`
}

// Record is the durable commit intent and progress.
type Record struct {
	FormatVersion int                       `json:"format_version"`
	ID            string                    `json:"id"`
	Kind          Kind                      `json:"kind"`
	Key           string                    `json:"key"`
	State         State                     `json:"state"`
	Condition     manifest.PublishCondition `json:"condition"`
	// ContentHash is the plaintext SHA-256 of the submission; it binds a
	// caller-supplied id to its payload and is empty for delete records.
	ContentHash string `json:"content_hash,omitempty"`
	// New is the generation being committed (object or tombstone).
	New manifest.Object `json:"new"`
	// Old is the generation the submission was based on; nil when the key was
	// absent. It drives the reference-count delta.
	Old *manifest.Object `json:"old,omitempty"`
	// Receipt is the manifest publish receipt once the pointer advanced.
	Receipt *manifest.PublishReceipt `json:"receipt,omitempty"`
	Stats   Stats                    `json:"stats"`
	Reason  string                   `json:"reason,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Outcome describes what a drive/recovery pass did with one record.
type Outcome struct {
	ID         string                   `json:"commit_id"`
	Key        string                   `json:"key"`
	Kind       Kind                     `json:"kind"`
	State      State                    `json:"state"`
	Action     string                   `json:"action"`
	Generation manifest.Generation      `json:"generation"`
	Reason     string                   `json:"reason,omitempty"`
	Receipt    *manifest.PublishReceipt `json:"receipt,omitempty"`
}

// Journal stores one JSON record per commit under its root directory.
type Journal struct {
	root string
	now  func() time.Time
	mu   sync.Mutex
}

// Open creates or opens the commit journal directory. A nil clock uses UTC
// wall time.
func Open(root string, now func() time.Time) (*Journal, error) {
	if root == "" {
		return nil, errors.New("empty commit journal root")
	}
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &Journal{root: root, now: now}, nil
}

// Root returns the journal directory.
func (j *Journal) Root() string { return j.root }

// Token maps an arbitrary commit id to a safe file-name token. Safe ids keep
// their literal form (derived ids are 64 hex chars); anything else is hashed so
// path separators and weird characters cannot escape the journal directory.
func Token(id string) string {
	if id != "" && len(id) <= 128 {
		safe := true
		for _, r := range id {
			switch {
			case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			case r == '-', r == '_', r == '.':
			default:
				safe = false
			}
		}
		if safe && id != "." && id != ".." {
			return id
		}
	}
	sum := sha256.Sum256([]byte(id))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func (j *Journal) path(id string) string {
	return filepath.Join(j.root, Token(id)+".json")
}

// Save atomically persists the record (temp file, fsync, rename, directory
// fsync). It is safe for concurrent callers; the coordinator additionally
// serializes per key.
func (j *Journal) Save(rec Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if rec.ID == "" {
		return errors.New("commit record missing id")
	}
	rec.FormatVersion = 1
	rec.UpdatedAt = j.now().UTC()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = rec.UpdatedAt
	}
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	final := j.path(rec.ID)
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(final), ".commit-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, final); err != nil {
		return err
	}
	syncDir(filepath.Dir(final))
	return nil
}

// Load returns the record for id.
func (j *Journal) Load(id string) (Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	data, err := os.ReadFile(j.path(id))
	if errors.Is(err, os.ErrNotExist) {
		return Record{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err != nil {
		return Record{}, err
	}
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return Record{}, fmt.Errorf("decode commit record: %w", err)
	}
	if rec.ID != id {
		return Record{}, errors.New("commit record identity mismatch")
	}
	return rec, nil
}

// List returns all records in deterministic creation/id order. Temporary files
// and non-JSON entries are ignored.
func (j *Journal) List() ([]Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	entries, err := os.ReadDir(j.root)
	if err != nil {
		return nil, err
	}
	var records []Record
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(j.root, name))
		if err != nil {
			return nil, err
		}
		var rec Record
		if err := json.Unmarshal(data, &rec); err != nil {
			return nil, fmt.Errorf("decode commit record %s: %w", name, err)
		}
		records = append(records, rec)
	}
	sort.Slice(records, func(i, k int) bool {
		if records[i].CreatedAt.Equal(records[k].CreatedAt) {
			return records[i].ID < records[k].ID
		}
		return records[i].CreatedAt.Before(records[k].CreatedAt)
	})
	return records, nil
}

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	defer d.Close()
	_ = d.Sync()
}
