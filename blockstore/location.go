package blockstore

import "fmt"

// PackPath returns the immutable pack file path.
func (p *PackSource) PackPath() string { return p.path }

// IndexPath returns the pack index path loaded for this source.
func (p *PackSource) IndexPath() string { return p.indexPath }

// Path returns the on-disk loose block path for an ID.
func (s *Store) Path(id ID) (string, error) {
	return s.path(id)
}

// Location describes the concrete physical location of a loose block. It is a
// pure descriptor: it does not verify the bytes at the location.
func (s *Store) Location(id ID) (Location, error) {
	path, err := s.path(id)
	if err != nil {
		return Location{}, err
	}
	return Location{Kind: LocationLoose, Name: s.Name(), Path: path}, nil
}

// Location describes the pack record backing an ID, including the physical
// record range inside the immutable pack file.
func (p *PackSource) Location(id ID) (Location, error) {
	entry, ok := p.index.Entries[id]
	if !ok {
		return Location{}, fmt.Errorf("%w: %s", ErrMissing, id)
	}
	return Location{
		Kind:         LocationPack,
		Name:         p.Name(),
		Path:         p.path,
		PackPath:     p.path,
		IndexPath:    p.indexPath,
		RecordOffset: entry.RecordOffset,
		RecordLength: entry.RecordLength,
	}, nil
}
