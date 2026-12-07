package blockstore

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// UpgradeFailure records one loose block that migration could not move to the
// current encoding. The original record is left untouched so a later run can
// retry it.
type UpgradeFailure struct {
	BlockID ID     `json:"block_id"`
	Version uint8  `json:"version"`
	Reason  string `json:"reason"`
}

// UpgradeReport is the result of a loose-block migration pass. Migration is
// resumable: blocks already in the current version are reported as current, and
// any failure leaves the old record intact for the next pass.
type UpgradeReport struct {
	Scanned        int              `json:"scanned"`
	AlreadyCurrent []ID             `json:"already_current"`
	Upgraded       []ID             `json:"upgraded"`
	Failed         []UpgradeFailure `json:"failed"`
	Interrupted    bool             `json:"interrupted"`
}

// UpgradeLoose rewrites supported legacy loose blocks as CQB3 records. The
// plaintext identity (and therefore the block ID), the object manifests and the
// published object bytes are all unchanged; only the on-disk encoding version
// moves. An empty ids slice migrates every loose block in the store.
func (s *Store) UpgradeLoose(ids []ID) (UpgradeReport, error) {
	report := UpgradeReport{}
	if len(ids) == 0 {
		enumerated, err := s.IDs()
		if err != nil {
			return report, err
		}
		ids = enumerated
	}
	for _, id := range ids {
		report.Scanned++
		_, changed, failure, err := s.upgradeOne(id)
		if err != nil {
			report.Interrupted = true
			return report, err
		}
		if failure != nil {
			report.Failed = append(report.Failed, *failure)
			continue
		}
		if changed {
			report.Upgraded = append(report.Upgraded, id)
		} else {
			report.AlreadyCurrent = append(report.AlreadyCurrent, id)
		}
	}
	return report, nil
}

func (s *Store) upgradeOne(id ID) (uint8, bool, *UpgradeFailure, error) {
	encoded, err := s.Encoded(id)
	if errors.Is(err, ErrMissing) {
		return 0, false, &UpgradeFailure{BlockID: id, Reason: err.Error()}, nil
	}
	if err != nil {
		return 0, false, nil, err
	}
	version, known := EncodedVersion(encoded)
	if !known {
		// Unknown encodings are not silently rewritten or downgraded; a newer
		// reader may own them.
		return 0, false, &UpgradeFailure{BlockID: id, Reason: "unknown block encoding"}, nil
	}
	stored, meta, _, err := Stored(encoded)
	if err != nil {
		return version, false, &UpgradeFailure{BlockID: id, Version: version, Reason: fmt.Sprintf("record framing invalid: %v", err)}, nil
	}
	if meta.ID != id {
		return version, false, &UpgradeFailure{BlockID: id, Version: version, Reason: "header identity differs"}, nil
	}
	if version == CurrentBlockVersion {
		return version, false, nil, nil
	}
	// Only the framing changes: the validated stored bytes are wrapped in a CQB3
	// header, so stored length, storage CRC and block ID are preserved exactly.
	replacement, replacementMeta, err := EncodeV3WithStored(stored, meta.Codec, id, meta.PlainLength)
	if err != nil {
		return version, false, nil, err
	}
	if replacementMeta.ID != id {
		return version, false, &UpgradeFailure{BlockID: id, Version: version, Reason: "re-encoded identity differs"}, nil
	}
	// Confirm the rewritten record decodes to the same plaintext before any
	// rename, so a migration can never publish bytes with a different identity.
	beforePlain, _, beforeErr := Decode(encoded, id)
	afterPlain, _, afterErr := Decode(replacement, id)
	if beforeErr != nil || afterErr != nil || !bytes.Equal(beforePlain, afterPlain) {
		return version, false, &UpgradeFailure{BlockID: id, Version: version, Reason: "migrated record failed verification"}, nil
	}
	path, err := s.path(id)
	if err != nil {
		return version, false, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Dir(path)
	temporary, err := os.CreateTemp(dir, ".block-*.tmp")
	if err != nil {
		return version, false, nil, err
	}
	temporaryName := temporary.Name()
	committed := false
	defer func() {
		_ = temporary.Close()
		if !committed {
			_ = os.Remove(temporaryName)
		}
	}()
	if _, err := temporary.Write(replacement); err != nil {
		return version, false, nil, err
	}
	if err := temporary.Sync(); err != nil {
		return version, false, nil, err
	}
	if err := temporary.Close(); err != nil {
		return version, false, nil, err
	}
	if err := s.hook.BeforeBlockRename(id, temporaryName, path); err != nil {
		return version, false, nil, err
	}
	if err := os.Rename(temporaryName, path); err != nil {
		return version, false, nil, err
	}
	committed = true
	return version, true, nil, nil
}

// LooseVersions summarizes which encoding versions physical loose records use.
func (s *Store) LooseVersions() (map[uint8][]ID, []ID, error) {
	ids, err := s.IDs()
	if err != nil {
		return nil, nil, err
	}
	versions := make(map[uint8][]ID)
	var unknown []ID
	for _, id := range ids {
		encoded, err := s.Encoded(id)
		if err != nil {
			return nil, nil, err
		}
		version, known := EncodedVersion(encoded)
		if !known {
			unknown = append(unknown, id)
			continue
		}
		versions[version] = append(versions[version], id)
	}
	return versions, unknown, nil
}
