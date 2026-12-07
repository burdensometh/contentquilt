// Package history defines the contract for an externally retained historical
// object list and the proof/registration machinery used to adopt it as a
// read-only replica under a new key.
//
// A list is a self-describing JSON document: each entry claims the plaintext
// identity (SHA-256 of the logical block) and the logical plaintext length,
// and may carry the historical encoded block bytes (CQB1/CQB2/raw base64) or
// omit the payload when the block is already present in the local content
// store. Adoption proves every block before the replica manifest becomes
// visible, so a single defective entry makes the whole copy invisible.
package history

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
)

// FormatV1 is the canonical envelope format for a historical object list.
const FormatV1 = "contentquilt.history-list/v1"

// SingleBlockSampleFormat is the format marker used by the shipped CQB1
// sample wrapper (samples/v1-block.sample.json).
const SingleBlockSampleFormat = "CQB1"

// Encoding labels accepted on block entries.
const (
	EncodingAuto      = ""          // sniff CQB1/CQB2 magic, otherwise raw
	EncodingCQB1      = "CQB1"      // real historical writer format
	EncodingCQB2      = "CQB2"      // current ContentQuilt block encoding
	EncodingRaw       = "raw"       // payload is the plaintext itself
	EncodingReference = "reference" // no payload; prove against the local store
)

// ErrNoPayload indicates that a block entry carries neither encoded nor
// plaintext bytes; the caller must verify the claimed block locally.
var ErrNoPayload = errors.New("history block entry carries no payload")

// ErrInvalidList marks a structurally invalid historical list.
var ErrInvalidList = errors.New("invalid historical list")

// Block is one listed logical chunk. BlockID is always the SHA-256 of the
// plaintext; Length is the logical plaintext length (not the encoded size).
type Block struct {
	Ordinal int           `json:"ordinal"`
	Offset  int64         `json:"offset"`
	Length  int64         `json:"length"`
	BlockID blockstore.ID `json:"block_id"`

	// Encoding selects how EncodedBase64 (or PlaintextBase64) is interpreted.
	// Empty means auto-detect from the encoded magic.
	Encoding string `json:"encoding,omitempty"`

	// EncodedBase64 carries an encoded block (CQB1/CQB2) as standard base64.
	EncodedBase64 string `json:"encoded_base64,omitempty"`
	// PlaintextBase64 carries the raw plaintext as standard base64.
	PlaintextBase64 string `json:"plaintext_base64,omitempty"`
}

// UnmarshalJSON accepts the canonical tags plus the common alias spellings
// produced by external retainers.
func (b *Block) UnmarshalJSON(data []byte) error {
	type canonical Block
	aux := struct {
		canonical
		ID            string `json:"id"`
		Digest        string `json:"digest"`
		BlockBase64   string `json:"block_base64"`
		DataBase64    string `json:"data_base64"`
		PayloadBase64 string `json:"payload_base64"`
		CipherBase64  string `json:"ciphertext_base64"`
		PlainBase64   string `json:"plain_base64"`
		Plaintext     string `json:"plaintext"`
	}{}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*b = Block(aux.canonical)
	if b.BlockID == "" && aux.ID != "" {
		b.BlockID = blockstore.ID(strings.ToLower(aux.ID))
	}
	if b.BlockID == "" && aux.Digest != "" {
		b.BlockID = blockstore.ID(strings.ToLower(aux.Digest))
	}
	if b.EncodedBase64 == "" {
		switch {
		case aux.BlockBase64 != "":
			b.EncodedBase64 = aux.BlockBase64
		case aux.DataBase64 != "":
			b.EncodedBase64 = aux.DataBase64
		case aux.PayloadBase64 != "":
			b.EncodedBase64 = aux.PayloadBase64
		case aux.CipherBase64 != "":
			b.EncodedBase64 = aux.CipherBase64
		}
	}
	if b.PlaintextBase64 == "" && aux.PlainBase64 != "" {
		b.PlaintextBase64 = aux.PlainBase64
	}
	if b.Encoding == "" {
		b.Encoding = normalizeEncodingLabel("")
	}
	return nil
}

// Document is the externally retained historical object list.
type Document struct {
	// Format is the envelope marker. Empty is accepted and treated as v1.
	Format string `json:"format,omitempty"`

	// ImportID is the stable identity of the external list. When set it is
	// the primary idempotency key for repeat imports.
	ImportID string `json:"import_id,omitempty"`

	// TargetKey optionally names the destination replica key. The Repository
	// method argument takes precedence when non-empty.
	TargetKey string `json:"target_key,omitempty"`

	// SourceKey / SourceGeneration describe the original object the list was
	// retained from; they are provenance only and never affect block identity.
	SourceKey        string              `json:"source_key,omitempty"`
	SourceGeneration manifest.Generation `json:"source_generation,omitempty"`
	CreatedAt        time.Time           `json:"created_at,omitempty"`
	ChunkProfile     chunker.Config      `json:"chunk_profile"`
	Chunks           []Block             `json:"chunks"`

	// Alias fields accepted from external producers; Normalize folds them in.
	ListID         string          `json:"list_id,omitempty"`
	ID             string          `json:"id,omitempty"`
	Key            string          `json:"key,omitempty"`
	DestinationKey string          `json:"destination_key,omitempty"`
	Profile        *chunker.Config `json:"profile,omitempty"`
	Blocks         []Block         `json:"blocks,omitempty"`

	// Single-block sample envelope (samples/v1-block.sample.json).
	SamplePlaintext string        `json:"plaintext,omitempty"`
	SampleBlockID   blockstore.ID `json:"block_id,omitempty"`
	SampleEncoded   string        `json:"encoded_base64,omitempty"`
}

// UnmarshalJSON merges alias spellings and the shipped single-block sample
// shape into the canonical Chunks/Profile fields.
func (d *Document) UnmarshalJSON(data []byte) error {
	type canonical Document
	aux := struct {
		canonical
		// The sample envelope reuses block-level field names at top level;
		// canonical already declares Sample* fields with those tags, so no
		// extra fields are needed here.
	}{}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*d = Document(aux.canonical)
	d.Normalize()
	return nil
}

// Normalize folds alias fields into the canonical representation and turns
// the single-block sample wrapper into a one-chunk document. It is idempotent.
func (d *Document) Normalize() {
	if d.ImportID == "" {
		switch {
		case d.ListID != "":
			d.ImportID = d.ListID
		case d.ID != "":
			d.ImportID = d.ID
		}
	}
	if d.TargetKey == "" {
		switch {
		case d.DestinationKey != "":
			d.TargetKey = d.DestinationKey
		case d.Key != "":
			d.TargetKey = d.Key
		}
	}
	if d.ChunkProfile.Algorithm == "" && d.Profile != nil {
		d.ChunkProfile = *d.Profile
	}
	if len(d.Chunks) == 0 && len(d.Blocks) > 0 {
		d.Chunks = d.Blocks
	}
	// Shipped CQB1 sample wrapper: {format:"CQB1", block_id, encoded_base64, plaintext}.
	if len(d.Chunks) == 0 && d.SampleEncoded != "" && d.SampleBlockID != "" {
		length := int64(len(d.SamplePlaintext))
		d.Chunks = []Block{{
			Ordinal:       0,
			Offset:        0,
			Length:        length,
			BlockID:       d.SampleBlockID,
			Encoding:      EncodingCQB1,
			EncodedBase64: d.SampleEncoded,
		}}
		if d.Format == "" {
			d.Format = SingleBlockSampleFormat
		}
		if d.ChunkProfile.Algorithm == "" {
			// The sample block is smaller than every real gear boundary; the
			// profile only records the retained contract and must validate.
			d.ChunkProfile = chunker.Config{Algorithm: chunker.FixedV1, Min: 1, Average: 64, Max: 512}
		}
	}
	for i := range d.Chunks {
		d.Chunks[i].Encoding = normalizeEncodingLabel(d.Chunks[i].Encoding)
	}
}

// Parse reads a historical list document. It accepts both the canonical
// envelope and the single-block CQB1 sample wrapper.
func Parse(r io.Reader) (*Document, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("read history list: %w", err)
	}
	var doc Document
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("%w: decode document: %v", ErrInvalidList, err)
	}
	doc.Normalize()
	return &doc, nil
}

// Validate checks the structural contract without touching block bytes:
// profile validity, block id syntax, positive declared lengths and a
// contiguous ordinal/offset sequence.
func (d *Document) Validate() error {
	if d == nil {
		return fmt.Errorf("%w: nil document", ErrInvalidList)
	}
	if err := d.ChunkProfile.Validate(); err != nil {
		return fmt.Errorf("%w: chunk profile: %v", ErrInvalidList, err)
	}
	expectedOffset := int64(0)
	for i, block := range d.Chunks {
		if block.Ordinal != i {
			return fmt.Errorf("%w: chunk %d has ordinal %d", ErrInvalidList, i, block.Ordinal)
		}
		if block.Offset != expectedOffset {
			return fmt.Errorf("%w: chunk %d offset %d does not continue at %d", ErrInvalidList, i, block.Offset, expectedOffset)
		}
		if block.Length <= 0 {
			return fmt.Errorf("%w: chunk %d has non-positive logical length %d", ErrInvalidList, i, block.Length)
		}
		if _, err := blockstore.ParseID(string(block.BlockID)); err != nil {
			return fmt.Errorf("%w: chunk %d: %v", ErrInvalidList, i, err)
		}
		if block.Encoding != EncodingAuto &&
			block.Encoding != EncodingCQB1 && block.Encoding != EncodingCQB2 &&
			block.Encoding != EncodingRaw && block.Encoding != EncodingReference {
			return fmt.Errorf("%w: chunk %d unknown encoding %q", ErrInvalidList, i, block.Encoding)
		}
		expectedOffset += block.Length
	}
	return nil
}

// CanonicalBytes returns the deterministic JSON representation used for
// fingerprinting. Alias-only fields are folded and cleared first.
func (d *Document) CanonicalBytes() ([]byte, error) {
	clone := *d
	clone.Normalize()
	clone.ListID = ""
	clone.ID = ""
	clone.Key = ""
	clone.DestinationKey = ""
	clone.Profile = nil
	clone.Blocks = nil
	// Sample wrapper fields are already folded into Chunks; keep the original
	// markers out of the canonical identity to avoid double representation.
	clone.SamplePlaintext = ""
	clone.SampleBlockID = ""
	clone.SampleEncoded = ""
	b, err := json.Marshal(&clone)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Fingerprint is the SHA-256 of the canonical document bytes.
func (d *Document) Fingerprint() (string, error) {
	b, err := d.CanonicalBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// RegistryKey binds the list identity to its destination key so the same
// list adopted under two different keys is two distinct registrations while
// repeat imports of the same adoption converge on one record.
func (d *Document) RegistryKey(targetKey string) (string, error) {
	fp, err := d.Fingerprint()
	if err != nil {
		return "", err
	}
	mix := sha256.New()
	_, _ = mix.Write([]byte(targetKey))
	_, _ = mix.Write([]byte{'\x00'})
	_, _ = mix.Write([]byte(fp))
	return "fp:" + hex.EncodeToString(mix.Sum(nil)), nil
}

// ProveBlock resolves a block entry's payload and proves that the plaintext
// matches the claimed BlockID and logical Length. It returns the verified
// plaintext. Entries without payload return ErrNoPayload so the caller can
// verify the block against the local store instead.
func ProveBlock(block Block) ([]byte, error) {
	if block.Encoding == EncodingReference || (block.EncodedBase64 == "" && block.PlaintextBase64 == "") {
		return nil, ErrNoPayload
	}
	if block.PlaintextBase64 != "" {
		plain, err := decodeBase64Loose(block.PlaintextBase64)
		if err != nil {
			return nil, fmt.Errorf("chunk %d plaintext base64: %w", block.Ordinal, err)
		}
		return provePlain(block, plain)
	}
	encoded, err := decodeBase64Loose(block.EncodedBase64)
	if err != nil {
		return nil, fmt.Errorf("chunk %d encoded base64: %w", block.Ordinal, err)
	}
	encoding := block.Encoding
	if encoding == EncodingAuto {
		encoding = sniffEncoding(encoded)
	}
	switch encoding {
	case EncodingCQB1:
		plain, err := blockstore.DecodeV1(encoded, block.BlockID)
		if err != nil {
			return nil, fmt.Errorf("chunk %d CQB1 proof failed: %w", block.Ordinal, err)
		}
		return proveLength(block, plain)
	case EncodingCQB2:
		plain, _, err := blockstore.Decode(encoded, block.BlockID)
		if err != nil {
			return nil, fmt.Errorf("chunk %d CQB2 proof failed: %w", block.Ordinal, err)
		}
		return proveLength(block, plain)
	case EncodingRaw:
		return provePlain(block, encoded)
	default:
		return nil, fmt.Errorf("chunk %d: unsupported encoding %q", block.Ordinal, encoding)
	}
}

func provePlain(block Block, plain []byte) ([]byte, error) {
	if blockstore.Sum(plain) != block.BlockID {
		return nil, fmt.Errorf("chunk %d: %w: claimed %s", block.Ordinal, blockstore.ErrCorruptPlain, block.BlockID)
	}
	return proveLength(block, plain)
}

func proveLength(block Block, plain []byte) ([]byte, error) {
	if int64(len(plain)) != block.Length {
		return nil, fmt.Errorf("chunk %d: logical length mismatch: list claims %d, plaintext is %d: %w",
			block.Ordinal, block.Length, len(plain), blockstore.ErrCorruptPlain)
	}
	return plain, nil
}

func sniffEncoding(encoded []byte) string {
	switch {
	case bytes.HasPrefix(encoded, []byte("CQB1")):
		return EncodingCQB1
	case bytes.HasPrefix(encoded, []byte("CQB2")):
		return EncodingCQB2
	default:
		return EncodingRaw
	}
}

func normalizeEncodingLabel(label string) string {
	switch strings.ToUpper(strings.TrimSpace(label)) {
	case "", "AUTO":
		return EncodingAuto
	case "CQB1", "V1":
		return EncodingCQB1
	case "CQB2", "V2":
		return EncodingCQB2
	case "RAW", "PLAIN":
		return EncodingRaw
	case "REFERENCE", "REF", "LOCAL":
		return EncodingReference
	default:
		return strings.ToUpper(strings.TrimSpace(label))
	}
}

func decodeBase64Loose(value string) ([]byte, error) {
	value = strings.TrimSpace(value)
	if decoded, err := base64.StdEncoding.DecodeString(value); err == nil {
		return decoded, nil
	}
	if decoded, err := base64.RawStdEncoding.DecodeString(value); err == nil {
		return decoded, nil
	}
	if decoded, err := base64.URLEncoding.DecodeString(value); err == nil {
		return decoded, nil
	}
	return base64.RawURLEncoding.DecodeString(value)
}

// VerifySampleFile is a small helper used by tests and tooling to prove the
// shipped sample contract before migration.
func VerifySampleFile(r io.Reader) (Block, []byte, error) {
	doc, err := Parse(r)
	if err != nil {
		return Block{}, nil, err
	}
	if err := doc.Validate(); err != nil {
		return Block{}, nil, err
	}
	block := doc.Chunks[0]
	plain, err := ProveBlock(block)
	return block, plain, err
}
