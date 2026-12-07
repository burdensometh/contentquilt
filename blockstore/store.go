package blockstore

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// Hook exposes deterministic failure boundaries without embedding author-only probes.
type Hook interface {
	BeforeBlockRename(id ID, temporary, final string) error
	BeforeBlockDelete(id ID, path string) error
}

type NoopHook struct{}

func (NoopHook) BeforeBlockRename(ID, string, string) error { return nil }
func (NoopHook) BeforeBlockDelete(ID, string) error         { return nil }

// Store is a loose-block repository. It is safe for concurrent callers in one process.
type Store struct {
	root string
	hook Hook
	mu   sync.RWMutex
}

func Open(root string, hook Hook) (*Store, error) {
	if root == "" {
		return nil, errors.New("empty block store root")
	}
	if hook == nil {
		hook = NoopHook{}
	}
	if err := os.MkdirAll(filepath.Join(root, "blocks"), 0o755); err != nil {
		return nil, fmt.Errorf("create block store: %w", err)
	}
	return &Store{root: root, hook: hook}, nil
}

func (s *Store) Name() string { return "loose" }

func (s *Store) Root() string { return s.root }

func (s *Store) path(id ID) (string, error) {
	if _, err := ParseID(string(id)); err != nil {
		return "", err
	}
	return filepath.Join(s.root, "blocks", string(id)[:2], string(id)[2:]+".cqb"), nil
}

func (s *Store) Put(data []byte, codec Codec) (Receipt, error) {
	encoded, meta, err := Encode(data, codec)
	if err != nil {
		return Receipt{}, err
	}
	path, _ := s.path(meta.ID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, readErr := os.ReadFile(path); readErr == nil {
		_, existingMeta, decodeErr := Decode(existing, meta.ID)
		if decodeErr != nil {
			return Receipt{}, fmt.Errorf("existing block invalid: %w", decodeErr)
		}
		// Report the record actually on disk; an existing legacy block is not
		// rewritten just because a newer writer asked to store the same bytes.
		return Receipt{Metadata: existingMeta, Created: false, Path: path}, nil
	} else if !errors.Is(readErr, fs.ErrNotExist) {
		return Receipt{}, readErr
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return Receipt{}, err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".block-*.tmp")
	if err != nil {
		return Receipt{}, err
	}
	temporaryName := temporary.Name()
	committed := false
	defer func() {
		_ = temporary.Close()
		if !committed {
			_ = os.Remove(temporaryName)
		}
	}()
	if _, err := temporary.Write(encoded); err != nil {
		return Receipt{}, err
	}
	if err := temporary.Sync(); err != nil {
		return Receipt{}, err
	}
	if err := temporary.Close(); err != nil {
		return Receipt{}, err
	}
	if err := s.hook.BeforeBlockRename(meta.ID, temporaryName, path); err != nil {
		return Receipt{}, err
	}
	if err := os.Rename(temporaryName, path); err != nil {
		if _, statErr := os.Stat(path); statErr == nil {
			existing, readErr := os.ReadFile(path)
			if readErr == nil {
				if _, existingMeta, decodeErr := Decode(existing, meta.ID); decodeErr == nil {
					return Receipt{Metadata: existingMeta, Created: false, Path: path}, nil
				}
			}
		}
		return Receipt{}, err
	}
	committed = true
	return Receipt{Metadata: meta, Created: true, Path: path}, nil
}

func (s *Store) Get(id ID) ([]byte, error) {
	path, err := s.path(id)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	encoded, err := os.ReadFile(path)
	s.mu.RUnlock()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", ErrMissing, id)
	}
	if err != nil {
		return nil, err
	}
	plain, _, err := Decode(encoded, id)
	return plain, err
}

func (s *Store) Inspect(id ID) (Metadata, error) {
	encoded, err := s.Encoded(id)
	if err != nil {
		return Metadata{}, err
	}
	_, meta, err := Decode(encoded, id)
	return meta, err
}

// Encoded returns the raw on-disk record for an id without decoding it. It is
// used by migration to preserve a block's physical identity while changing only
// its encoding version.
func (s *Store) Encoded(id ID) ([]byte, error) {
	path, err := s.path(id)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	encoded, err := os.ReadFile(path)
	s.mu.RUnlock()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", ErrMissing, id)
	}
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

// FormatVersion reports which persisted block version a loose record uses.
func (s *Store) FormatVersion(id ID) (uint8, error) {
	encoded, err := s.Encoded(id)
	if err != nil {
		return 0, err
	}
	version, ok := EncodedVersion(encoded)
	if !ok {
		return 0, fmt.Errorf("%w: %s", ErrUnsupported, id)
	}
	return version, nil
}

func (s *Store) Delete(id ID) error {
	path, err := s.path(id)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.hook.BeforeBlockDelete(id, path); err != nil {
		return err
	}
	err = os.Remove(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (s *Store) IDs() ([]ID, error) {
	root := filepath.Join(s.root, "blocks")
	var ids []ID
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".cqb") {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		parts := strings.Split(filepath.ToSlash(relative), "/")
		if len(parts) != 2 {
			return fmt.Errorf("unexpected loose block path %s", relative)
		}
		value := parts[0] + strings.TrimSuffix(parts[1], ".cqb")
		id, err := ParseID(value)
		if err != nil {
			return err
		}
		ids = append(ids, id)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}
