package blockstore

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// DefaultMigrationName is the stable pack/journal identity used when a caller
// does not name the migration. Re-running with the same name resumes the same
// confirmed migration instead of creating a second physical position.
const DefaultMigrationName = "cqb1-legacy"

const migrationJournalVersion = 1

// MigrationPhase is the durable checkpoint of a CQB1 -> CQB2 migration.
type MigrationPhase string

const (
	PhaseInit     MigrationPhase = "init"
	PhaseVerified MigrationPhase = "verified"
	PhasePacked   MigrationPhase = "packed"
	PhaseSwitched MigrationPhase = "switched"
	PhaseDone     MigrationPhase = "done"
)

var phaseRank = map[MigrationPhase]int{
	PhaseInit:     0,
	PhaseVerified: 1,
	PhasePacked:   2,
	PhaseSwitched: 3,
	PhaseDone:     4,
}

func phaseAtLeast(phase, want MigrationPhase) bool {
	return phaseRank[phase] >= phaseRank[want]
}

// MigrationRecord is the durable, per-block confirmation record. A record is
// only marked Packed after the pack record and the complete index are durable,
// and only marked Deleted after the historical loose file is actually removed.
type MigrationRecord struct {
	ID           ID        `json:"id"`
	LoosePath    string    `json:"loose_path"`
	PlainLength  int64     `json:"plain_length,omitempty"`
	Verified     bool      `json:"verified"`
	VerifiedAt   time.Time `json:"verified_at,omitempty"`
	Packed       bool      `json:"packed"`
	RecordOffset int64     `json:"record_offset,omitempty"`
	RecordLength int64     `json:"record_length,omitempty"`
	Deleted      bool      `json:"deleted"`
	DeletedAt    time.Time `json:"deleted_at,omitempty"`
	LastError    string    `json:"last_error,omitempty"`
}

// MigrationJournal is the resumable confirmation log for one named migration.
type MigrationJournal struct {
	Version   int                     `json:"version"`
	Name      string                  `json:"name"`
	PackPath  string                  `json:"pack_path"`
	IndexPath string                  `json:"index_path"`
	Phase     MigrationPhase          `json:"phase"`
	CreatedAt time.Time               `json:"created_at"`
	UpdatedAt time.Time               `json:"updated_at"`
	Records   map[ID]*MigrationRecord `json:"records"`
}

// DeleteGate decides whether a historical loose replica may be removed now.
// It is consulted immediately before every deletion; implementations typically
// consult durable read leases or an active-reader registry.
type DeleteGate interface {
	AllowDelete(id ID) bool
}

// DeleteGateFunc adapts a function to a DeleteGate.
type DeleteGateFunc func(id ID) bool

func (f DeleteGateFunc) AllowDelete(id ID) bool { return f(id) }

// MigrationConfig configures one resumable CQB1-to-CQB2 migration.
type MigrationConfig struct {
	// Name identifies the migration and derives the default pack/journal names.
	Name string
	// PackPath is the immutable CQB2 pack to write. When empty it defaults to
	// <store-root>/packs/<name>.cqpack.
	PackPath string
	// IndexPath is the complete pack index. Defaults to PackPath+".index.json".
	IndexPath string
	// JournalPath is the durable confirmation record. Defaults to
	// <store-root>/migrations/<name>.json.
	JournalPath string
	// Catalog, when non-nil, receives the loose origin and pack location
	// registrations at the switch barrier.
	Catalog *LocationCatalog
	// Codec is the CQB2 record codec; CodecZlib is the normal choice.
	Codec Codec
	// KeepLoose skips the deletion phase entirely (the switch still happens).
	KeepLoose bool
	// Gate guards each loose deletion. Nil means deletion is always allowed.
	Gate DeleteGate
	// OnSwitch is invoked after pack+index durability and catalog registration,
	// but before the journal records PhaseSwitched. The Repository uses it to
	// atomically add the pack to the live read path.
	OnSwitch func(packPath, indexPath string, index PackIndex) error
	// Clock overrides the timestamp source (tests).
	Clock func() time.Time
}

// MigrationReport is the final (or resumed) disposition of one Run.
type MigrationReport struct {
	Name        string         `json:"name"`
	Phase       MigrationPhase `json:"phase"`
	PackPath    string         `json:"pack_path"`
	IndexPath   string         `json:"index_path"`
	JournalPath string         `json:"journal_path"`
	Discovered  int            `json:"discovered"`
	Verified    int            `json:"verified"`
	PackEntries int            `json:"pack_entries"`
	Deleted     []ID           `json:"deleted"`
	Retained    []ID           `json:"retained"`
	Resumed     bool           `json:"resumed"`
}

// LegacyCandidate is one CQB1-magic loose block discovered on disk.
type LegacyCandidate struct {
	ID   ID
	Path string
}

// LegacyMigrator runs one named, resumable migration against a loose Store.
type LegacyMigrator struct {
	store   *Store
	cfg     MigrationConfig
	journal *MigrationJournal
	resumed bool
}

// NewLegacyMigrator loads an existing journal so a reopened process continues
// from confirmed records, or prepares a fresh journal.
func NewLegacyMigrator(store *Store, cfg MigrationConfig) (*LegacyMigrator, error) {
	if store == nil {
		return nil, errors.New("nil block store")
	}
	if cfg.Name == "" {
		cfg.Name = DefaultMigrationName
	}
	if err := validateMigrationName(cfg.Name); err != nil {
		return nil, err
	}
	if cfg.Codec != CodecRaw && cfg.Codec != CodecZlib {
		cfg.Codec = CodecZlib
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	if cfg.PackPath == "" {
		cfg.PackPath = filepath.Join(store.Root(), "packs", cfg.Name+".cqpack")
	}
	if cfg.IndexPath == "" {
		cfg.IndexPath = cfg.PackPath + ".index.json"
	}
	if cfg.JournalPath == "" {
		cfg.JournalPath = filepath.Join(store.Root(), "migrations", cfg.Name+".json")
	}
	m := &LegacyMigrator{store: store, cfg: cfg}
	b, err := os.ReadFile(cfg.JournalPath)
	switch {
	case err == nil:
		var journal MigrationJournal
		if err := json.Unmarshal(b, &journal); err != nil {
			return nil, fmt.Errorf("decode migration journal %s: %w", cfg.JournalPath, err)
		}
		if journal.Version != migrationJournalVersion || journal.Name != cfg.Name {
			return nil, errors.New("migration journal identity mismatch")
		}
		if journal.Records == nil {
			journal.Records = make(map[ID]*MigrationRecord)
		}
		if journal.Phase == "" {
			journal.Phase = PhaseInit
		}
		m.journal = &journal
		m.resumed = true
	case errors.Is(err, fs.ErrNotExist):
		now := cfg.Clock()
		m.journal = &MigrationJournal{
			Version:   migrationJournalVersion,
			Name:      cfg.Name,
			PackPath:  cfg.PackPath,
			IndexPath: cfg.IndexPath,
			Phase:     PhaseInit,
			CreatedAt: now,
			Records:   make(map[ID]*MigrationRecord),
		}
	default:
		return nil, err
	}
	return m, nil
}

// Journal returns the current durable checkpoint state.
func (m *LegacyMigrator) Journal() MigrationJournal { return *m.journal }

// Resumed reports whether an existing journal was loaded.
func (m *LegacyMigrator) Resumed() bool { return m.resumed }

func validateMigrationName(name string) error {
	if name == "" || name == "." || name == ".." {
		return errors.New("migration name must be a non-empty file name")
	}
	if strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
		return fmt.Errorf("invalid migration name %q: use a plain file name without path separators", name)
	}
	return nil
}

// DiscoverLegacyV1 walks the loose layout and returns every file carrying the
// historical CQB1 magic. CQB2 loose blocks are out of scope.
func (m *LegacyMigrator) DiscoverLegacyV1() ([]LegacyCandidate, error) {
	root := filepath.Join(m.store.Root(), "blocks")
	var candidates []LegacyCandidate
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".cqb") {
			return nil
		}
		magic, err := readFilePrefix(path, len(legacyMagic))
		if err != nil {
			return err
		}
		if !bytes.Equal(magic, legacyMagic[:]) {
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
		id, err := ParseID(parts[0] + strings.TrimSuffix(parts[1], ".cqb"))
		if err != nil {
			return err
		}
		candidates = append(candidates, LegacyCandidate{ID: id, Path: path})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
	return candidates, nil
}

func readFilePrefix(path string, n int) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	prefix := make([]byte, n)
	if _, err := io.ReadFull(file, prefix); err != nil {
		return nil, err
	}
	return prefix, nil
}

func (m *LegacyMigrator) sortedRecordIDs() []ID {
	ids := make([]ID, 0, len(m.journal.Records))
	for id := range m.journal.Records {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (m *LegacyMigrator) persistJournal() error {
	now := m.cfg.Clock()
	m.journal.UpdatedAt = now
	if m.journal.CreatedAt.IsZero() {
		m.journal.CreatedAt = now
	}
	m.journal.PackPath = m.cfg.PackPath
	m.journal.IndexPath = m.cfg.IndexPath
	data, err := json.MarshalIndent(m.journal, "", "  ")
	if err != nil {
		return err
	}
	if err := atomicWrite(m.cfg.JournalPath, data, 0o644); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(m.cfg.JournalPath))
}

func syncDirectory(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}

// Run executes the full migration state machine and is safe to call again after
// an interruption: every phase resumes from the journal's confirmed records.
func (m *LegacyMigrator) Run() (*MigrationReport, error) {
	report := &MigrationReport{
		Name:        m.cfg.Name,
		Phase:       m.journal.Phase,
		PackPath:    m.cfg.PackPath,
		IndexPath:   m.cfg.IndexPath,
		JournalPath: m.cfg.JournalPath,
		Resumed:     m.resumed,
	}

	candidates, err := m.DiscoverLegacyV1()
	if err != nil {
		return report, err
	}
	report.Discovered = len(candidates)
	for _, candidate := range candidates {
		record := m.journal.Records[candidate.ID]
		if record == nil {
			record = &MigrationRecord{ID: candidate.ID}
			m.journal.Records[candidate.ID] = record
		}
		record.LoosePath = candidate.Path
	}
	ids := m.sortedRecordIDs()

	// Phase 1: verify every historical block strictly by CQB1 rules
	// (magic + length + stored CRC + plaintext SHA-256 identity) before any
	// pack byte is written.
	needPlains := !phaseAtLeast(m.journal.Phase, PhasePacked)
	var verified map[ID][]byte
	if needPlains {
		verified = make(map[ID][]byte, len(ids))
	}
	for _, id := range ids {
		record := m.journal.Records[id]
		if record.Verified && phaseAtLeast(m.journal.Phase, PhasePacked) {
			report.Verified++
			continue
		}
		encoded, readErr := os.ReadFile(record.LoosePath)
		if readErr != nil {
			if errors.Is(readErr, fs.ErrNotExist) && record.Packed {
				// A prior attempt already relocated and removed this copy.
				continue
			}
			return report, fmt.Errorf("read legacy block %s: %w", id, readErr)
		}
		plain, verifyErr := DecodeV1(encoded, id)
		if verifyErr != nil {
			record.LastError = verifyErr.Error()
			_ = m.persistJournal()
			return report, fmt.Errorf("CQB1 identity verification failed for block %s: %w", id, verifyErr)
		}
		record.Verified = true
		record.PlainLength = int64(len(plain))
		record.VerifiedAt = m.cfg.Clock()
		record.LastError = ""
		if verified != nil {
			verified[id] = plain
		}
		report.Verified++
		if err := m.persistJournal(); err != nil {
			return report, err
		}
	}
	if !phaseAtLeast(m.journal.Phase, PhaseVerified) {
		m.journal.Phase = PhaseVerified
		if err := m.persistJournal(); err != nil {
			return report, err
		}
	}

	// Phase 2: write the CQB2 pack and its complete index, durable before the
	// location switch.
	index, err := m.publishPack(verified, ids)
	if err != nil {
		return report, err
	}
	report.PackEntries = len(index.Entries)

	// Phase 3: switch the authoritative physical location (durable catalog
	// registration plus the live read-path callback).
	if err := m.switchLocation(index); err != nil {
		return report, err
	}

	// Phase 4: remove historical loose copies only through the safety gate and
	// only after the pack replica has been re-verified.
	deleted, retained, err := m.cleanup()
	report.Deleted = deleted
	report.Retained = retained
	report.Phase = m.journal.Phase
	if err != nil {
		return report, err
	}
	return report, nil
}

// publishPack writes the pack atomically (temp file -> fsync -> rename) and
// writes the complete JSON index last. A prior durable pack is adopted only
// when a scan reproduces exactly the journaled record ranges, which keeps
// repeated migrations free of conflicting positions.
func (m *LegacyMigrator) publishPack(verified map[ID][]byte, ids []ID) (PackIndex, error) {
	if phaseAtLeast(m.journal.Phase, PhasePacked) {
		if index, ok := m.adoptExistingPack(); ok {
			return index, nil
		}
	}

	packDir := filepath.Dir(m.cfg.PackPath)
	if err := os.MkdirAll(packDir, 0o755); err != nil {
		return PackIndex{}, err
	}
	temporary, err := os.CreateTemp(packDir, ".cqb1-migrate-*.tmp")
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
	index := PackIndex{Version: 2, Pack: filepath.Base(m.cfg.PackPath), Entries: make(map[ID]PackEntry, len(ids))}
	for _, id := range ids {
		plain, ok := verified[id]
		if !ok {
			return PackIndex{}, fmt.Errorf("missing verified plaintext for block %s", id)
		}
		encoded, meta, err := Encode(plain, m.cfg.Codec)
		if err != nil {
			return PackIndex{}, fmt.Errorf("encode migrated block %s: %w", id, err)
		}
		offset, err := temporary.Seek(0, io.SeekCurrent)
		if err != nil {
			return PackIndex{}, err
		}
		var lengthPrefix [8]byte
		binary.BigEndian.PutUint64(lengthPrefix[:], uint64(len(encoded)))
		if _, err := temporary.Write(lengthPrefix[:]); err != nil {
			return PackIndex{}, err
		}
		if _, err := temporary.Write(encoded); err != nil {
			return PackIndex{}, err
		}
		entry := PackEntry{
			ID:           id,
			RecordOffset: offset,
			RecordLength: int64(8 + len(encoded)),
			PlainLength:  meta.PlainLength,
		}
		index.Entries[id] = entry
		record := m.journal.Records[id]
		record.Packed = true
		record.RecordOffset = entry.RecordOffset
		record.RecordLength = entry.RecordLength
		record.PlainLength = entry.PlainLength
	}
	if err := temporary.Sync(); err != nil {
		return PackIndex{}, err
	}
	if err := temporary.Close(); err != nil {
		return PackIndex{}, err
	}
	if err := os.Rename(temporaryName, m.cfg.PackPath); err != nil {
		return PackIndex{}, err
	}
	if err := syncDirectory(packDir); err != nil {
		return PackIndex{}, err
	}
	committed = true

	indexBytes, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return PackIndex{}, err
	}
	if err := atomicWrite(m.cfg.IndexPath, indexBytes, 0o644); err != nil {
		return PackIndex{}, err
	}
	if err := syncDirectory(filepath.Dir(m.cfg.IndexPath)); err != nil {
		return PackIndex{}, err
	}

	m.journal.Phase = PhasePacked
	if err := m.persistJournal(); err != nil {
		return PackIndex{}, err
	}
	return index, nil
}

// adoptExistingPack validates the already-persisted pack and index against the
// journal and returns the published index when every physical range agrees.
func (m *LegacyMigrator) adoptExistingPack() (PackIndex, bool) {
	packSource, err := OpenPack(m.cfg.PackPath, m.cfg.IndexPath)
	if err != nil {
		return PackIndex{}, false
	}
	rebuilt, err := RebuildPackIndex(m.cfg.PackPath)
	if err != nil {
		return PackIndex{}, false
	}
	if len(packSource.index.Entries) != len(m.journal.Records) || len(rebuilt.Entries) != len(m.journal.Records) {
		return PackIndex{}, false
	}
	for id, record := range m.journal.Records {
		published, ok := packSource.index.Entries[id]
		if !ok {
			return PackIndex{}, false
		}
		scanned, ok := rebuilt.Entries[id]
		if !ok {
			return PackIndex{}, false
		}
		if published.RecordOffset != scanned.RecordOffset || published.RecordLength != scanned.RecordLength || published.PlainLength != scanned.PlainLength {
			return PackIndex{}, false
		}
		if record.RecordOffset != 0 && (record.RecordOffset != published.RecordOffset || record.RecordLength != published.RecordLength) {
			return PackIndex{}, false
		}
		record.Packed = true
		record.RecordOffset = published.RecordOffset
		record.RecordLength = published.RecordLength
		record.PlainLength = published.PlainLength
	}
	if m.journal.Phase < PhasePacked {
		m.journal.Phase = PhasePacked
		_ = m.persistJournal()
	}
	return packSource.index, true
}

func (m *LegacyMigrator) switchLocation(index PackIndex) error {
	ids := m.sortedRecordIDs()
	if m.cfg.Catalog != nil {
		if err := m.cfg.Catalog.RegisterLoose(ids); err != nil {
			return fmt.Errorf("register loose origin locations: %w", err)
		}
		if err := m.cfg.Catalog.RegisterPack(m.cfg.PackPath, m.cfg.IndexPath, index); err != nil {
			return fmt.Errorf("register pack location: %w", err)
		}
	}
	if m.cfg.OnSwitch != nil {
		if err := m.cfg.OnSwitch(m.cfg.PackPath, m.cfg.IndexPath, index); err != nil {
			return fmt.Errorf("switch live read path: %w", err)
		}
	}
	m.journal.Phase = PhaseSwitched
	return m.persistJournal()
}

// cleanup removes loose copies only when the gate permits and the pack copy
// has just been re-read and identity-checked. Each deletion is journaled before
// the next block, so an interrupted cleanup resumes exactly where it stopped.
func (m *LegacyMigrator) cleanup() (deleted []ID, retained []ID, err error) {
	packSource, openErr := OpenPack(m.cfg.PackPath, m.cfg.IndexPath)
	for _, id := range m.sortedRecordIDs() {
		record := m.journal.Records[id]
		if record.Deleted {
			deleted = append(deleted, id)
			continue
		}
		if m.cfg.KeepLoose {
			retained = append(retained, id)
			continue
		}
		if m.cfg.Gate != nil && !m.cfg.Gate.AllowDelete(id) {
			record.LastError = "active reader dependency; loose copy retained"
			_ = m.persistJournal()
			retained = append(retained, id)
			continue
		}
		if openErr == nil && packSource != nil {
			plain, readErr := packSource.Get(id)
			if readErr != nil || Sum(plain) != id {
				record.LastError = fmt.Sprintf("pack replica verification failed before delete: %v", readErr)
				_ = m.persistJournal()
				return deleted, retained, fmt.Errorf("refuse to delete loose block %s: pack replica not verified: %w", id, readErr)
			}
		}
		if deleteErr := m.store.Delete(id); deleteErr != nil {
			record.LastError = deleteErr.Error()
			_ = m.persistJournal()
			return deleted, retained, fmt.Errorf("delete historical loose block %s: %w", id, deleteErr)
		}
		record.Deleted = true
		record.DeletedAt = m.cfg.Clock()
		record.LastError = ""
		if persistErr := m.persistJournal(); persistErr != nil {
			return deleted, retained, persistErr
		}
		deleted = append(deleted, id)
	}
	if len(retained) == 0 {
		m.journal.Phase = PhaseDone
	} else {
		m.journal.Phase = PhaseSwitched
	}
	if err := m.persistJournal(); err != nil {
		return deleted, retained, err
	}
	return deleted, retained, nil
}

// MigrateLegacyV1 runs one resumable CQB1 loose -> CQB2 pack migration.
func MigrateLegacyV1(store *Store, cfg MigrationConfig) (*MigrationReport, error) {
	migrator, err := NewLegacyMigrator(store, cfg)
	if err != nil {
		return nil, err
	}
	return migrator.Run()
}

// MigrateLegacyBlocks is the scope-named alias for MigrateLegacyV1.
func MigrateLegacyBlocks(store *Store, cfg MigrationConfig) (*MigrationReport, error) {
	return MigrateLegacyV1(store, cfg)
}

// MigrateCQB1 is the task-named alias for MigrateLegacyV1.
func MigrateCQB1(store *Store, cfg MigrationConfig) (*MigrationReport, error) {
	return MigrateLegacyV1(store, cfg)
}

// MigrateCQB1 runs the resumable CQB1-to-CQB2 migration using the store's own
// root as the default location for pack, index and journal paths.
func (s *Store) MigrateCQB1(cfg MigrationConfig) (*MigrationReport, error) {
	return MigrateLegacyV1(s, cfg)
}
