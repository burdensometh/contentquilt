// Package blockstore persists content-addressed blocks as loose files or immutable packs.
package blockstore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

type ID string

func Sum(data []byte) ID {
	sum := sha256.Sum256(data)
	return ID(hex.EncodeToString(sum[:]))
}

func ParseID(value string) (ID, error) {
	decoded, err := hex.DecodeString(value)
	if err != nil || len(decoded) != sha256.Size {
		return "", fmt.Errorf("invalid block id %q", value)
	}
	return ID(value), nil
}

type Codec uint8

const (
	CodecRaw  Codec = 0
	CodecZlib Codec = 1
)

func (c Codec) String() string {
	switch c {
	case CodecRaw:
		return "raw"
	case CodecZlib:
		return "zlib"
	default:
		return fmt.Sprintf("unknown-%d", c)
	}
}

var (
	ErrMissing       = errors.New("block missing")
	ErrCorruptHeader = errors.New("corrupt block header")
	ErrCorruptStored = errors.New("corrupt stored payload")
	ErrCorruptPlain  = errors.New("corrupt plaintext identity")
	ErrUnsupported   = errors.New("unsupported block encoding")
)

// FailureClass is stable across read paths and drives fallback policy.
type FailureClass string

const (
	FailureMissing       FailureClass = "missing"
	FailureHeader        FailureClass = "header-corrupt"
	FailureStoredPayload FailureClass = "stored-payload-corrupt"
	FailurePlainIdentity FailureClass = "plaintext-identity-mismatch"
	FailureUnsupported   FailureClass = "unsupported-encoding"
	FailureIO            FailureClass = "io"
)

func Classify(err error) FailureClass {
	switch {
	case errors.Is(err, ErrMissing):
		return FailureMissing
	case errors.Is(err, ErrCorruptHeader):
		return FailureHeader
	case errors.Is(err, ErrCorruptStored):
		return FailureStoredPayload
	case errors.Is(err, ErrCorruptPlain):
		return FailurePlainIdentity
	case errors.Is(err, ErrUnsupported):
		return FailureUnsupported
	default:
		return FailureIO
	}
}

func FallbackAllowed(err error) bool {
	class := Classify(err)
	return class == FailureMissing || class == FailureHeader || class == FailureStoredPayload || class == FailurePlainIdentity
}

type Metadata struct {
	ID           ID     `json:"id"`
	Version      uint8  `json:"version"`
	Codec        Codec  `json:"codec"`
	PlainLength  int64  `json:"plain_length"`
	StoredLength int64  `json:"stored_length"`
	StoredCRC32  uint32 `json:"stored_crc32"`
}

type Receipt struct {
	Metadata
	Created bool   `json:"created"`
	Path    string `json:"path"`
}
