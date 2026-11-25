package readpath

import (
	"errors"
	"sync"

	"contentquilt/blockstore"
)

// SourceSet provides atomic source-list replacement for long-running readers.
type SourceSet struct {
	mu      sync.RWMutex
	sources []Source
}

func NewSourceSet(sources ...Source) (*SourceSet, error) {
	set := &SourceSet{}
	if err := set.Replace(sources...); err != nil {
		return nil, err
	}
	return set, nil
}

func (s *SourceSet) Replace(sources ...Source) error {
	if len(sources) == 0 {
		return errors.New("source set cannot be empty")
	}
	seen := make(map[string]struct{})
	copySources := make([]Source, 0, len(sources))
	for _, source := range sources {
		if source == nil || source.Name() == "" {
			return errors.New("source and name required")
		}
		if _, exists := seen[source.Name()]; exists {
			return errors.New("duplicate source name")
		}
		seen[source.Name()] = struct{}{}
		copySources = append(copySources, source)
	}
	s.mu.Lock()
	s.sources = copySources
	s.mu.Unlock()
	return nil
}

func (s *SourceSet) Snapshot() []Source {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]Source(nil), s.sources...)
}

func (s *SourceSet) Name() string { return "source-set" }

func (s *SourceSet) Get(id blockstore.ID) ([]byte, error) {
	sources := s.Snapshot()
	var failures []error
	for index, source := range sources {
		data, err := source.Get(id)
		if err == nil {
			return data, nil
		}
		failures = append(failures, err)
		if index == 0 && !blockstore.FallbackAllowed(err) {
			break
		}
	}
	return nil, errors.Join(failures...)
}
