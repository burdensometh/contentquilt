package chunker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// ProfileID returns a stable identifier for a persisted chunking contract.
func ProfileID(config Config) (string, error) {
	if err := config.Validate(); err != nil {
		return "", err
	}
	b, err := json.Marshal(config)
	if err != nil {
		return "", fmt.Errorf("marshal chunk profile: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// Stats summarizes boundaries without retaining payload bytes.
type Stats struct {
	Chunks    int     `json:"chunks"`
	Bytes     int64   `json:"bytes"`
	Smallest  int     `json:"smallest"`
	Largest   int     `json:"largest"`
	Mean      float64 `json:"mean"`
	ProfileID string  `json:"profile_id"`
}

// Summarize verifies contiguity and computes a stable overview.
func Summarize(chunks []Chunk, config Config) (Stats, error) {
	profile, err := ProfileID(config)
	if err != nil {
		return Stats{}, err
	}
	stats := Stats{Chunks: len(chunks), ProfileID: profile}
	if len(chunks) == 0 {
		return stats, nil
	}
	stats.Smallest = len(chunks[0].Data)
	var expected int64
	for i, chunk := range chunks {
		if chunk.Ordinal != i || chunk.Offset != expected {
			return Stats{}, fmt.Errorf("non-contiguous chunk sequence at ordinal %d", i)
		}
		length := len(chunk.Data)
		if length < stats.Smallest {
			stats.Smallest = length
		}
		if length > stats.Largest {
			stats.Largest = length
		}
		stats.Bytes += int64(length)
		expected += int64(length)
	}
	stats.Mean = float64(stats.Bytes) / float64(stats.Chunks)
	return stats, nil
}
