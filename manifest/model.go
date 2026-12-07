// Package manifest persists immutable object generations and small mutable key pointers.
package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
)

type Generation string

type ChunkRef struct {
	Ordinal      int              `json:"ordinal"`
	Offset       int64            `json:"offset"`
	Length       int64            `json:"length"`
	BlockID      blockstore.ID    `json:"block_id"`
	StoredLength int64            `json:"stored_length"`
	Codec        blockstore.Codec `json:"codec"`
}

type Object struct {
	FormatVersion  int            `json:"format_version"`
	Key            string         `json:"key"`
	Generation     Generation     `json:"generation"`
	CreatedAt      time.Time      `json:"created_at"`
	Length         int64          `json:"length"`
	RootDigest     string         `json:"root_digest"`
	ChunkProfile   chunker.Config `json:"chunk_profile"`
	ChunkProfileID string         `json:"chunk_profile_id"`
	Chunks         []ChunkRef     `json:"chunks"`
	Deleted        bool           `json:"deleted"`
	Previous       Generation     `json:"previous,omitempty"`
	// ReadOnly marks a registered replica (for example a historical-list import)
	// that must not be replaced or deleted through the normal key mutation path.
	// It is provenance metadata and is intentionally excluded from RootDigest so
	// the content identity of the generation stays stable.
	ReadOnly bool `json:"read_only,omitempty"`
	// Origin records where a non-native generation came from. It is informational
	// and excluded from RootDigest for the same reason as ReadOnly.
	Origin *Origin `json:"origin,omitempty"`
}

// Origin describes the external provenance of a registered replica.
type Origin struct {
	Kind             string     `json:"kind"`                        // e.g. "historical-list"
	SourceKey        string     `json:"source_key,omitempty"`        // key of the original object, if known
	SourceGeneration Generation `json:"source_generation,omitempty"` // generation named by the external list
	ImportID         string     `json:"import_id,omitempty"`         // stable external list identity
	Fingerprint      string     `json:"fingerprint,omitempty"`       // canonical fingerprint of the list
}

func NewObject(key string, previous Generation, profile chunker.Config, chunks []ChunkRef, createdAt time.Time) (Object, error) {
	if strings.TrimSpace(key) == "" {
		return Object{}, errors.New("empty object key")
	}
	profileID, err := chunker.ProfileID(profile)
	if err != nil {
		return Object{}, err
	}
	object := Object{
		FormatVersion: 2, Key: key, Previous: previous, CreatedAt: createdAt.UTC(),
		ChunkProfile: profile, ChunkProfileID: profileID, Chunks: append([]ChunkRef(nil), chunks...),
	}
	if err := object.normalizeAndValidate(); err != nil {
		return Object{}, err
	}
	object.RootDigest = object.computeRoot()
	object.Generation = Generation(object.RootDigest[:24])
	return object, nil
}

func NewTombstone(key string, previous Generation, createdAt time.Time) (Object, error) {
	object := Object{FormatVersion: 2, Key: key, Previous: previous, CreatedAt: createdAt.UTC(), Deleted: true}
	object.RootDigest = object.computeRoot()
	object.Generation = Generation(object.RootDigest[:24])
	return object, nil
}

func (o *Object) normalizeAndValidate() error {
	if o.FormatVersion != 2 {
		return fmt.Errorf("unsupported manifest format %d", o.FormatVersion)
	}
	if strings.TrimSpace(o.Key) == "" {
		return errors.New("empty object key")
	}
	if o.Deleted {
		if len(o.Chunks) != 0 || o.Length != 0 {
			return errors.New("tombstone cannot contain chunks")
		}
		return nil
	}
	if err := o.ChunkProfile.Validate(); err != nil {
		return err
	}
	profileID, err := chunker.ProfileID(o.ChunkProfile)
	if err != nil || profileID != o.ChunkProfileID {
		return errors.New("chunk profile identity mismatch")
	}
	var expected int64
	for i, ref := range o.Chunks {
		if ref.Ordinal != i || ref.Offset != expected || ref.Length <= 0 {
			return fmt.Errorf("invalid chunk sequence at ordinal %d", i)
		}
		if _, err := blockstore.ParseID(string(ref.BlockID)); err != nil {
			return err
		}
		expected += ref.Length
	}
	o.Length = expected
	return nil
}

func (o Object) Validate() error {
	copy := o
	if err := copy.normalizeAndValidate(); err != nil {
		return err
	}
	if o.RootDigest != o.computeRoot() {
		return errors.New("manifest root digest mismatch")
	}
	if Generation(o.RootDigest[:24]) != o.Generation {
		return errors.New("manifest generation mismatch")
	}
	return nil
}

func (o Object) computeRoot() string {
	view := struct {
		FormatVersion int            `json:"format_version"`
		Key           string         `json:"key"`
		Previous      Generation     `json:"previous"`
		CreatedAt     time.Time      `json:"created_at"`
		ChunkProfile  chunker.Config `json:"chunk_profile"`
		Chunks        []ChunkRef     `json:"chunks"`
		Deleted       bool           `json:"deleted"`
	}{o.FormatVersion, o.Key, o.Previous, o.CreatedAt.UTC(), o.ChunkProfile, o.Chunks, o.Deleted}
	b, _ := json.Marshal(view)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type Pointer struct {
	Key        string     `json:"key"`
	Generation Generation `json:"generation"`
	Sequence   uint64     `json:"sequence"`
	Deleted    bool       `json:"deleted"`
}

type PublishCondition struct {
	ExpectedCurrent Generation
	RequireMissing  bool
}

type PublishReceipt struct {
	Key        string     `json:"key"`
	Generation Generation `json:"generation"`
	Previous   Generation `json:"previous,omitempty"`
	Sequence   uint64     `json:"sequence"`
	Deleted    bool       `json:"deleted"`
}
