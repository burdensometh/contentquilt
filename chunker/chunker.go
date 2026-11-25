// Package chunker implements the versioned content-defined boundaries used by ContentQuilt.
package chunker

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// Algorithm identifies a persisted boundary contract.
type Algorithm string

const (
	FixedV1 Algorithm = "fixed-v1"
	GearV2  Algorithm = "gear-v2"
)

// Config is stored in every object manifest. Changing it creates a new boundary profile.
type Config struct {
	Algorithm Algorithm `json:"algorithm"`
	Min       int       `json:"min"`
	Average   int       `json:"average"`
	Max       int       `json:"max"`
	Seed      uint64    `json:"seed"`
}

// DefaultConfig is intentionally small enough for deterministic demonstrations.
func DefaultConfig() Config {
	return Config{Algorithm: GearV2, Min: 4 << 10, Average: 16 << 10, Max: 64 << 10, Seed: 0x71b5d43a91e10da5}
}

// Validate rejects ambiguous profiles before any bytes are consumed.
func (c Config) Validate() error {
	if c.Algorithm != FixedV1 && c.Algorithm != GearV2 {
		return fmt.Errorf("unknown chunk algorithm %q", c.Algorithm)
	}
	if c.Min <= 0 || c.Average <= 0 || c.Max <= 0 {
		return errors.New("chunk sizes must be positive")
	}
	if c.Min > c.Average || c.Average > c.Max {
		return errors.New("chunk sizes must satisfy min <= average <= max")
	}
	if c.Max > 64<<20 {
		return errors.New("maximum chunk size exceeds 64 MiB safety limit")
	}
	return nil
}

// Chunk is one logical span from the input. Data is owned by the caller after Next returns.
type Chunk struct {
	Ordinal     int    `json:"ordinal"`
	Offset      int64  `json:"offset"`
	Data        []byte `json:"-"`
	Fingerprint uint64 `json:"fingerprint"`
}

// Splitter consumes an input exactly once and guarantees forward progress even for adversarial bytes.
type Splitter struct {
	reader  *bufio.Reader
	config  Config
	mask    uint64
	table   [256]uint64
	offset  int64
	ordinal int
	done    bool
}

// New constructs a stream splitter without reading input.
func New(r io.Reader, config Config) (*Splitter, error) {
	if r == nil {
		return nil, errors.New("nil chunk input")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Splitter{
		reader: bufio.NewReaderSize(r, min(config.Max, 64<<10)),
		config: config,
		mask:   averageMask(config.Average),
		table:  gearTable(config.Seed),
	}, nil
}

// Next returns the next chunk. io.EOF is returned only after all bytes were emitted.
func (s *Splitter) Next() (Chunk, error) {
	if s.done {
		return Chunk{}, io.EOF
	}
	data := make([]byte, 0, s.config.Max)
	var fingerprint uint64
	for len(data) < s.config.Max {
		b, err := s.reader.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				s.done = true
				break
			}
			return Chunk{}, err
		}
		data = append(data, b)
		fingerprint = (fingerprint << 1) + s.table[b]
		if s.shouldCut(len(data), fingerprint) {
			break
		}
	}
	if len(data) == 0 && s.done {
		return Chunk{}, io.EOF
	}
	chunk := Chunk{Ordinal: s.ordinal, Offset: s.offset, Data: data, Fingerprint: fingerprint}
	s.offset += int64(len(data))
	s.ordinal++
	return chunk, nil
}

func (s *Splitter) shouldCut(length int, fingerprint uint64) bool {
	if length < s.config.Min {
		return false
	}
	if length >= s.config.Max {
		return true
	}
	if s.config.Algorithm == FixedV1 {
		return length >= s.config.Average
	}
	return fingerprint&s.mask == 0
}

// SplitBytes is the convenient deterministic entry used by tests and small control-plane operations.
func SplitBytes(data []byte, config Config) ([]Chunk, error) {
	s, err := New(bytesReader(data), config)
	if err != nil {
		return nil, err
	}
	var chunks []Chunk
	for {
		chunk, nextErr := s.Next()
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return nil, nextErr
		}
		chunks = append(chunks, chunk)
	}
	return chunks, nil
}

type byteSliceReader struct {
	data []byte
	pos  int
}

func bytesReader(data []byte) *byteSliceReader { return &byteSliceReader{data: data} }

func (r *byteSliceReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func averageMask(average int) uint64 {
	power := 1
	for power < average {
		power <<= 1
	}
	return uint64(power - 1)
}

func gearTable(seed uint64) [256]uint64 {
	var table [256]uint64
	x := seed
	for i := range table {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		table[i] = z ^ (z >> 31)
	}
	return table
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
