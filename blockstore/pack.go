package blockstore

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
)

var packMagic = [8]byte{'C', 'Q', 'P', 'A', 'C', 'K', '2', '\n'}

// Pack index format versions. Index version 2 is the historical CQB2-era
// layout; version 3 records the per-record block format so mixed-version packs
// can be verified without guessing.
const (
	packIndexVersionLegacy  = 2
	packIndexVersionCurrent = 3
)

type PackEntry struct {
	ID           ID    `json:"id"`
	Version      uint8 `json:"version,omitempty"`
	RecordOffset int64 `json:"record_offset"`
	RecordLength int64 `json:"record_length"`
	PlainLength  int64 `json:"plain_length"`
}

type PackIndex struct {
	Version int              `json:"version"`
	Pack    string           `json:"pack"`
	Entries map[ID]PackEntry `json:"entries"`
}

// BuildPack creates an immutable pack of current-version records from verified
// loose blocks and writes its index last.
func BuildPack(path string, source *Store, ids []ID) (PackIndex, error) {
	if source == nil {
		return PackIndex{}, errors.New("nil pack source")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return PackIndex{}, err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".pack-*.tmp")
	if err != nil {
		return PackIndex{}, err
	}
	temporaryName := temporary.Name()
	committed := false
	defer func() {
		_ = temporary.Close()
		if !committed {
			_ = os.Remove(temporaryName)
		}
	}()
	if _, err := temporary.Write(packMagic[:]); err != nil {
		return PackIndex{}, err
	}
	unique := make(map[ID]struct{})
	ordered := make([]ID, 0, len(ids))
	for _, id := range ids {
		if _, seen := unique[id]; seen {
			continue
		}
		unique[id] = struct{}{}
		ordered = append(ordered, id)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	index := PackIndex{Version: packIndexVersionCurrent, Pack: filepath.Base(path), Entries: make(map[ID]PackEntry)}
	for _, id := range ordered {
		plain, err := source.Get(id)
		if err != nil {
			return PackIndex{}, fmt.Errorf("read %s for pack: %w", id, err)
		}
		encoded, meta, err := Encode(plain, CodecZlib)
		if err != nil {
			return PackIndex{}, err
		}
		offset, _ := temporary.Seek(0, io.SeekCurrent)
		var lengthPrefix [8]byte
		binary.BigEndian.PutUint64(lengthPrefix[:], uint64(len(encoded)))
		if _, err := temporary.Write(lengthPrefix[:]); err != nil {
			return PackIndex{}, err
		}
		if _, err := temporary.Write(encoded); err != nil {
			return PackIndex{}, err
		}
		index.Entries[id] = PackEntry{ID: id, Version: meta.Version, RecordOffset: offset, RecordLength: int64(8 + len(encoded)), PlainLength: meta.PlainLength}
	}
	if err := temporary.Sync(); err != nil {
		return PackIndex{}, err
	}
	if err := temporary.Close(); err != nil {
		return PackIndex{}, err
	}
	if err := os.Rename(temporaryName, path); err != nil {
		return PackIndex{}, err
	}
	committed = true
	indexBytes, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return PackIndex{}, err
	}
	if err := atomicWrite(path+".index.json", indexBytes, 0o644); err != nil {
		return PackIndex{}, err
	}
	return index, nil
}

type PackSource struct {
	path  string
	index PackIndex
}

func OpenPack(path, indexPath string) (*PackSource, error) {
	data, err := os.ReadFile(indexPath)
	if err != nil {
		return nil, err
	}
	var index PackIndex
	if err := json.Unmarshal(data, &index); err != nil {
		return nil, fmt.Errorf("decode pack index: %w", err)
	}
	if (index.Version != packIndexVersionLegacy && index.Version != packIndexVersionCurrent) || index.Pack != filepath.Base(path) {
		return nil, fmt.Errorf("pack index identity mismatch")
	}
	return &PackSource{path: path, index: index}, nil
}

func (p *PackSource) Name() string { return "pack:" + filepath.Base(p.path) }

func (p *PackSource) Get(id ID) ([]byte, error) {
	entry, ok := p.index.Entries[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrMissing, id)
	}
	file, err := os.Open(p.path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: pack unavailable", ErrMissing)
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if entry.RecordOffset < int64(len(packMagic)) || entry.RecordLength < int64(8+minimumEncodedLength) {
		return nil, fmt.Errorf("%w: invalid index range", ErrCorruptHeader)
	}
	record := make([]byte, entry.RecordLength)
	if _, err := file.ReadAt(record, entry.RecordOffset); err != nil {
		return nil, fmt.Errorf("%w: indexed record unavailable: %v", ErrCorruptStored, err)
	}
	encodedLength := binary.BigEndian.Uint64(record[:8])
	if encodedLength != uint64(len(record)-8) {
		return nil, fmt.Errorf("%w: indexed record length mismatch", ErrCorruptHeader)
	}
	encoded := record[8:]
	if version, ok := EncodedVersion(encoded); !ok {
		return nil, fmt.Errorf("%w: unknown record encoding", ErrUnsupported)
	} else if entry.Version != 0 && version != entry.Version {
		return nil, fmt.Errorf("%w: index version %d record version %d", ErrCorruptHeader, entry.Version, version)
	}
	plain, _, err := Decode(encoded, id)
	return plain, err
}

// RebuildPackIndex scans record bytes and derives boundaries from each record
// itself, so CQB1, CQB2 and CQB3 records in one pack all resolve exactly.
// Duplicate IDs whose physical ranges differ are refused rather than silently
// choosing one copy.
func RebuildPackIndex(path string) (PackIndex, error) {
	file, err := os.Open(path)
	if err != nil {
		return PackIndex{}, err
	}
	defer file.Close()
	magic := make([]byte, len(packMagic))
	if _, err := io.ReadFull(file, magic); err != nil || string(magic) != string(packMagic[:]) {
		return PackIndex{}, fmt.Errorf("%w: invalid pack magic", ErrCorruptHeader)
	}
	index := PackIndex{Version: packIndexVersionCurrent, Pack: filepath.Base(path), Entries: make(map[ID]PackEntry)}
	offset := int64(len(packMagic))
	for {
		var prefix [8]byte
		_, err := io.ReadFull(file, prefix[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return PackIndex{}, fmt.Errorf("%w: partial pack prefix", ErrCorruptStored)
		}
		length := binary.BigEndian.Uint64(prefix[:])
		if length < minimumEncodedLength || length > maximumEncodedLength {
			return PackIndex{}, fmt.Errorf("%w: unreasonable pack record", ErrCorruptHeader)
		}
		encoded := make([]byte, length)
		if _, err := io.ReadFull(file, encoded); err != nil {
			return PackIndex{}, fmt.Errorf("%w: partial pack record", ErrCorruptStored)
		}
		plain, meta, err := Decode(encoded, "")
		if err != nil {
			return PackIndex{}, err
		}
		if int64(len(plain)) != meta.PlainLength {
			return PackIndex{}, ErrCorruptPlain
		}
		entry := PackEntry{ID: meta.ID, Version: meta.Version, RecordOffset: offset, RecordLength: int64(8 + length), PlainLength: meta.PlainLength}
		if prior, exists := index.Entries[meta.ID]; exists && (prior.RecordOffset != entry.RecordOffset || prior.RecordLength != entry.RecordLength) {
			return PackIndex{}, fmt.Errorf("%w: conflicting duplicate id %s", ErrCorruptHeader, meta.ID)
		}
		index.Entries[meta.ID] = entry
		offset += int64(8 + length)
	}
	return index, nil
}

func atomicWrite(path string, data []byte, mode fs.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".atomic-*.tmp")
	if err != nil {
		return err
	}
	name := temporary.Name()
	defer os.Remove(name)
	if _, err := temporary.Write(data); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Chmod(mode); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
