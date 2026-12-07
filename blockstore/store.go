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

// QuarantineHook injects failures around the atomic move that preserves a
// corrupt loose file for forensics. It is intentionally separate from Hook so
// existing Hook implementations keep compiling.
type QuarantineHook interface {
	BeforeQuarantineMove(id ID, source, destination string) error
}

type NoopQuarantineHook struct{}

func (NoopQuarantineHook) BeforeQuarantineMove(ID, string, string) error { return nil }

// Store is a loose-block repository. It is safe for concurrent callers in one process.
type Store struct {
	root           string
	hook           Hook
	quarantineHook QuarantineHook
	mu             sync.RWMutex
}

// SetQuarantineHook installs the failure hook used by QuarantineFile. A nil
// hook restores the no-op default.
func (s *Store) SetQuarantineHook(hook QuarantineHook) {
	if hook == nil {
		hook = NoopQuarantineHook{}
	}
	s.quarantineHook = hook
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
	return &Store{root: root, hook: hook, quarantineHook: NoopQuarantineHook{}}, nil
}

func (s *Store) Name() string { return "loose" }

func (s *Store) Root() string { return s.root }

// LoosePath reports the on-disk path of a loose block without requiring the
// block to exist. Repair uses it to move corrupt bytes aside before republishing.
func (s *Store) LoosePath(id ID) (string, error) { return s.path(id) }

// QuarantinePath is the forensic destination for a quarantined loose block.
func (s *Store) QuarantinePath(id ID) (string, error) {
	if _, err := s.path(id); err != nil {
		return "", err
	}
	return filepath.Join(s.root, "quarantine", string(id)+".cqb"), nil
}

// QuarantineFile atomically moves a corrupt loose block under quarantine/ so
// the failure remains inspectable while the logical id is republished from a
// verified replica. A missing source is treated as success so retries after a
// crash converge. The hook fires before the move and never hides a real
// filesystem error.
func (s *Store) QuarantineFile(id ID) (string, error) {
	source, err := s.path(id)
	if err != nil {
		return "", err
	}
	destination, err := s.QuarantinePath(id)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, statErr := os.Stat(source); errors.Is(statErr, fs.ErrNotExist) {
		return destination, nil
	} else if statErr != nil {
		return "", statErr
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
		return "", err
	}
	target := destination
	for attempt := 1; ; attempt++ {
		if _, statErr := os.Stat(target); errors.Is(statErr, fs.ErrNotExist) {
			break
		} else if statErr != nil {
			return "", statErr
		}
		target = fmt.Sprintf("%s.%d", destination, attempt)
	}
	if err := s.quarantineHook.BeforeQuarantineMove(id, source, target); err != nil {
		return "", err
	}
	if err := os.Rename(source, target); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return target, nil
		}
		return "", err
	}
	return target, nil
}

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
		if _, _, decodeErr := Decode(existing, meta.ID); decodeErr != nil {
			return Receipt{}, fmt.Errorf("existing block invalid: %w", decodeErr)
		}
		return Receipt{Metadata: meta, Created: false, Path: path}, nil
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
				if _, _, decodeErr := Decode(existing, meta.ID); decodeErr == nil {
					return Receipt{Metadata: meta, Created: false, Path: path}, nil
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
	path, err := s.path(id)
	if err != nil {
		return Metadata{}, err
	}
	encoded, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return Metadata{}, fmt.Errorf("%w: %s", ErrMissing, id)
	}
	if err != nil {
		return Metadata{}, err
	}
	_, meta, err := Decode(encoded, id)
	return meta, err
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
