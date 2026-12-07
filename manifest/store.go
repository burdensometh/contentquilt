package manifest

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

var (
	ErrNotFound = errors.New("object not found")
	ErrConflict = errors.New("object publish conflict")
)

type Hook interface {
	AfterManifestWrite(Object) error
	BeforePointerRename(Object, string, string) error
}

type NoopHook struct{}

func (NoopHook) AfterManifestWrite(Object) error                  { return nil }
func (NoopHook) BeforePointerRename(Object, string, string) error { return nil }

type Store struct {
	root string
	hook Hook
	mu   sync.RWMutex
}

func Open(root string, hook Hook) (*Store, error) {
	if root == "" {
		return nil, errors.New("empty manifest root")
	}
	if hook == nil {
		hook = NoopHook{}
	}
	for _, dir := range []string{"objects", "current"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			return nil, err
		}
	}
	return &Store{root: root, hook: hook}, nil
}

func keyToken(key string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(key))
}

func (s *Store) objectPath(key string, generation Generation) string {
	return filepath.Join(s.root, "objects", keyToken(key), string(generation)+".json")
}

func (s *Store) pointerPath(key string) string {
	return filepath.Join(s.root, "current", keyToken(key)+".json")
}

func (s *Store) Current(key string) (Pointer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentUnlocked(key)
}

// ListPointers reads only the small current-pointer files. It is the cheap
// authority for the current-generation set used by receipt-driven rebuilds;
// it never walks the immutable object tree.
func (s *Store) ListPointers() ([]Pointer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entries, err := os.ReadDir(filepath.Join(s.root, "current"))
	if err != nil {
		return nil, err
	}
	pointers := make([]Pointer, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(s.root, "current", entry.Name()))
		if err != nil {
			return nil, err
		}
		var pointer Pointer
		if err := json.Unmarshal(b, &pointer); err != nil {
			return nil, fmt.Errorf("decode current pointer %s: %w", entry.Name(), err)
		}
		if pointer.Key == "" || pointer.Generation == "" {
			return nil, errors.New("current pointer identity mismatch")
		}
		pointers = append(pointers, pointer)
	}
	sort.Slice(pointers, func(i, j int) bool { return pointers[i].Key < pointers[j].Key })
	return pointers, nil
}

func (s *Store) currentUnlocked(key string) (Pointer, error) {
	b, err := os.ReadFile(s.pointerPath(key))
	if errors.Is(err, fs.ErrNotExist) {
		return Pointer{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if err != nil {
		return Pointer{}, err
	}
	var pointer Pointer
	if err := json.Unmarshal(b, &pointer); err != nil {
		return Pointer{}, fmt.Errorf("decode current pointer: %w", err)
	}
	if pointer.Key != key || pointer.Generation == "" {
		return Pointer{}, errors.New("current pointer identity mismatch")
	}
	return pointer, nil
}

func (s *Store) Get(key string, generation Generation) (Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if generation == "" {
		pointer, err := s.currentUnlocked(key)
		if err != nil {
			return Object{}, err
		}
		generation = pointer.Generation
	}
	return s.getUnlocked(key, generation)
}

func (s *Store) getUnlocked(key string, generation Generation) (Object, error) {
	b, err := os.ReadFile(s.objectPath(key, generation))
	if errors.Is(err, fs.ErrNotExist) {
		return Object{}, fmt.Errorf("%w: %s@%s", ErrNotFound, key, generation)
	}
	if err != nil {
		return Object{}, err
	}
	var object Object
	if err := json.Unmarshal(b, &object); err != nil {
		return Object{}, fmt.Errorf("decode manifest: %w", err)
	}
	if object.Key != key || object.Generation != generation {
		return Object{}, errors.New("manifest path identity mismatch")
	}
	if err := object.Validate(); err != nil {
		return Object{}, err
	}
	return object, nil
}

func (s *Store) Publish(object Object, condition PublishCondition) (PublishReceipt, error) {
	if err := object.Validate(); err != nil {
		return PublishReceipt{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, currentErr := s.currentUnlocked(object.Key)
	missing := errors.Is(currentErr, ErrNotFound)
	if currentErr != nil && !missing {
		return PublishReceipt{}, currentErr
	}
	if condition.RequireMissing && !missing {
		return PublishReceipt{}, ErrConflict
	}
	if condition.ExpectedCurrent != "" && (missing || current.Generation != condition.ExpectedCurrent) {
		return PublishReceipt{}, ErrConflict
	}
	if object.Previous != "" && (missing || object.Previous != current.Generation) {
		return PublishReceipt{}, ErrConflict
	}
	manifestPath := s.objectPath(object.Key, object.Generation)
	manifestBytes, _ := json.MarshalIndent(object, "", "  ")
	if err := atomicWriteExclusive(manifestPath, manifestBytes); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return PublishReceipt{}, err
		}
		existing, readErr := s.getUnlocked(object.Key, object.Generation)
		if readErr != nil || existing.RootDigest != object.RootDigest {
			return PublishReceipt{}, errors.New("generation collision")
		}
	}
	if err := s.hook.AfterManifestWrite(object); err != nil {
		return PublishReceipt{}, err
	}
	sequence := uint64(1)
	if !missing {
		sequence = current.Sequence + 1
	}
	pointer := Pointer{Key: object.Key, Generation: object.Generation, Sequence: sequence, Deleted: object.Deleted}
	pointerBytes, _ := json.MarshalIndent(pointer, "", "  ")
	final := s.pointerPath(object.Key)
	temporary, err := writeTemporary(final, pointerBytes)
	if err != nil {
		return PublishReceipt{}, err
	}
	defer os.Remove(temporary)
	if err := s.hook.BeforePointerRename(object, temporary, final); err != nil {
		return PublishReceipt{}, err
	}
	if err := os.Rename(temporary, final); err != nil {
		return PublishReceipt{}, err
	}
	return PublishReceipt{Key: object.Key, Generation: object.Generation, Previous: object.Previous, Sequence: sequence, Deleted: object.Deleted}, nil
}

func (s *Store) ListAll() ([]Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	root := filepath.Join(s.root, "objects")
	var objects []Object
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var object Object
		if err := json.Unmarshal(b, &object); err != nil {
			return err
		}
		if err := object.Validate(); err != nil {
			return err
		}
		objects = append(objects, object)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(objects, func(i, j int) bool {
		if objects[i].Key == objects[j].Key {
			return objects[i].CreatedAt.Before(objects[j].CreatedAt)
		}
		return objects[i].Key < objects[j].Key
	})
	return objects, nil
}

func atomicWriteExclusive(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	name := file.Name()
	if _, err := file.Write(data); err != nil {
		file.Close()
		os.Remove(name)
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(name)
		return err
	}
	return file.Close()
}

func writeTemporary(final string, data []byte) (string, error) {
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return "", err
	}
	file, err := os.CreateTemp(filepath.Dir(final), ".pointer-*.tmp")
	if err != nil {
		return "", err
	}
	name := file.Name()
	if _, err := file.Write(data); err != nil {
		file.Close()
		os.Remove(name)
		return "", err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(name)
		return "", err
	}
	if err := file.Close(); err != nil {
		os.Remove(name)
		return "", err
	}
	return name, nil
}
