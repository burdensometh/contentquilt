package chunker

import (
	"bytes"
	"io"
	"testing"
)

func TestBoundariesAreDeterministicAcrossShortReads(t *testing.T) {
	data := bytes.Repeat([]byte("content-quilt-boundary-seed/"), 9000)
	config := Config{Algorithm: GearV2, Min: 128, Average: 512, Max: 2048, Seed: 17}
	whole, err := collect(bytes.NewReader(data), config)
	if err != nil {
		t.Fatal(err)
	}
	short, err := collect(&oneByteReader{data: data}, config)
	if err != nil {
		t.Fatal(err)
	}
	if len(whole) != len(short) {
		t.Fatalf("chunk count differs: %d != %d", len(whole), len(short))
	}
	for i := range whole {
		if whole[i].Offset != short[i].Offset || !bytes.Equal(whole[i].Data, short[i].Data) {
			t.Fatalf("boundary %d differs", i)
		}
	}
}

func TestMaximumBoundaryGuaranteesProgress(t *testing.T) {
	config := Config{Algorithm: GearV2, Min: 64, Average: 128, Max: 257, Seed: 99}
	chunks, err := SplitBytes(make([]byte, 4000), config)
	if err != nil {
		t.Fatal(err)
	}
	var total int
	for _, chunk := range chunks {
		if len(chunk.Data) == 0 || len(chunk.Data) > config.Max {
			t.Fatalf("invalid chunk length %d", len(chunk.Data))
		}
		total += len(chunk.Data)
	}
	if total != 4000 {
		t.Fatalf("lost bytes: %d", total)
	}
}

func collect(reader io.Reader, config Config) ([]Chunk, error) {
	s, err := New(reader, config)
	if err != nil {
		return nil, err
	}
	var chunks []Chunk
	for {
		chunk, err := s.Next()
		if err == io.EOF {
			return chunks, nil
		}
		if err != nil {
			return nil, err
		}
		chunks = append(chunks, chunk)
	}
}

type oneByteReader struct {
	data     []byte
	position int
}

func (r *oneByteReader) Read(p []byte) (int, error) {
	if r.position >= len(r.data) {
		return 0, io.EOF
	}
	p[0] = r.data[r.position]
	r.position++
	return 1, nil
}
