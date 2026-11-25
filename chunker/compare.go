package chunker

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// Signature describes a chunk without retaining its bytes.
type Signature struct {
	Ordinal int    `json:"ordinal"`
	Offset  int64  `json:"offset"`
	Length  int    `json:"length"`
	Digest  string `json:"digest"`
}

func Sign(chunks []Chunk) []Signature {
	result := make([]Signature, 0, len(chunks))
	for _, chunk := range chunks {
		sum := sha256.Sum256(chunk.Data)
		result = append(result, Signature{Ordinal: chunk.Ordinal, Offset: chunk.Offset, Length: len(chunk.Data), Digest: hex.EncodeToString(sum[:])})
	}
	return result
}

type ReuseReport struct {
	LeftBytes       int64 `json:"left_bytes"`
	RightBytes      int64 `json:"right_bytes"`
	SharedBlocks    int   `json:"shared_blocks"`
	SharedBytes     int64 `json:"shared_bytes"`
	LeftOnlyBlocks  int   `json:"left_only_blocks"`
	RightOnlyBlocks int   `json:"right_only_blocks"`
}

// Compare counts byte-identical chunks independent of their ordinal.
func Compare(left, right []Signature) (ReuseReport, error) {
	report := ReuseReport{}
	leftCounts := make(map[string]int)
	leftLengths := make(map[string]int)
	for _, sig := range left {
		if sig.Length <= 0 || len(sig.Digest) != sha256.Size*2 {
			return report, fmt.Errorf("invalid left signature")
		}
		report.LeftBytes += int64(sig.Length)
		leftCounts[sig.Digest]++
		leftLengths[sig.Digest] = sig.Length
	}
	rightCounts := make(map[string]int)
	for _, sig := range right {
		if sig.Length <= 0 || len(sig.Digest) != sha256.Size*2 {
			return report, fmt.Errorf("invalid right signature")
		}
		report.RightBytes += int64(sig.Length)
		rightCounts[sig.Digest]++
	}
	for digest, leftCount := range leftCounts {
		shared := leftCount
		if rightCounts[digest] < shared {
			shared = rightCounts[digest]
		}
		report.SharedBlocks += shared
		report.SharedBytes += int64(shared * leftLengths[digest])
		report.LeftOnlyBlocks += leftCount - shared
	}
	for digest, rightCount := range rightCounts {
		shared := rightCount
		if leftCounts[digest] < shared {
			shared = leftCounts[digest]
		}
		report.RightOnlyBlocks += rightCount - shared
	}
	return report, nil
}
