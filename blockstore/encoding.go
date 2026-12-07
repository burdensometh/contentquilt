package blockstore

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

var blockMagic = [4]byte{'C', 'Q', 'B', '2'}

const headerSize = 60

func Encode(data []byte, preferred Codec) ([]byte, Metadata, error) {
	id := Sum(data)
	codec := preferred
	stored := append([]byte(nil), data...)
	if preferred == CodecZlib && len(data) > 0 {
		var compressed bytes.Buffer
		zw, _ := zlib.NewWriterLevel(&compressed, zlib.BestSpeed)
		if _, err := zw.Write(data); err != nil {
			return nil, Metadata{}, fmt.Errorf("compress block: %w", err)
		}
		if err := zw.Close(); err != nil {
			return nil, Metadata{}, fmt.Errorf("finish block compression: %w", err)
		}
		if compressed.Len()+32 < len(data) {
			stored = compressed.Bytes()
		} else {
			codec = CodecRaw
		}
	}
	if codec != CodecRaw && codec != CodecZlib {
		return nil, Metadata{}, ErrUnsupported
	}
	meta := Metadata{
		ID: id, Version: 2, Codec: codec,
		PlainLength: int64(len(data)), StoredLength: int64(len(stored)),
		StoredCRC32: crc32.ChecksumIEEE(stored),
	}
	header := make([]byte, headerSize)
	copy(header[0:4], blockMagic[:])
	header[4] = meta.Version
	header[5] = byte(meta.Codec)
	binary.BigEndian.PutUint64(header[8:16], uint64(meta.PlainLength))
	binary.BigEndian.PutUint64(header[16:24], uint64(meta.StoredLength))
	binary.BigEndian.PutUint32(header[24:28], meta.StoredCRC32)
	idBytes, _ := hexBytes(string(id))
	copy(header[28:60], idBytes)
	return append(header, stored...), meta, nil
}

func Decode(encoded []byte, expected ID) ([]byte, Metadata, error) {
	if len(encoded) < headerSize {
		return nil, Metadata{}, fmt.Errorf("%w: short header", ErrCorruptHeader)
	}
	if !bytes.Equal(encoded[:4], blockMagic[:]) {
		return nil, Metadata{}, fmt.Errorf("%w: bad magic", ErrCorruptHeader)
	}
	meta := Metadata{
		Version: encoded[4], Codec: Codec(encoded[5]),
		PlainLength:  int64(binary.BigEndian.Uint64(encoded[8:16])),
		StoredLength: int64(binary.BigEndian.Uint64(encoded[16:24])),
		StoredCRC32:  binary.BigEndian.Uint32(encoded[24:28]),
		ID:           ID(fmt.Sprintf("%x", encoded[28:60])),
	}
	if meta.Version != 2 {
		return nil, meta, fmt.Errorf("%w: version %d", ErrUnsupported, meta.Version)
	}
	if meta.StoredLength < 0 || meta.PlainLength < 0 || meta.StoredLength != int64(len(encoded)-headerSize) {
		return nil, meta, fmt.Errorf("%w: stored length mismatch", ErrCorruptHeader)
	}
	if expected != "" && meta.ID != expected {
		return nil, meta, fmt.Errorf("%w: header id %s expected %s", ErrCorruptHeader, meta.ID, expected)
	}
	stored := encoded[headerSize:]
	if crc32.ChecksumIEEE(stored) != meta.StoredCRC32 {
		return nil, meta, fmt.Errorf("%w: crc mismatch", ErrCorruptStored)
	}
	plain, err := decodePayload(stored, meta.Codec)
	if err != nil {
		return nil, meta, err
	}
	if int64(len(plain)) != meta.PlainLength || Sum(plain) != meta.ID {
		return nil, meta, fmt.Errorf("%w: id or length mismatch", ErrCorruptPlain)
	}
	return plain, meta, nil
}

// DecodeAny dispatches on the persisted magic so a loose store can serve both
// current CQB2 blocks and historical CQB1 blocks. Every format is validated
// with its own identity contract: CQB1 verifies length, stored CRC and the
// plaintext SHA-256 against expected; CQB2 runs the full header/CRC/payload
// chain in Decode.
func DecodeAny(encoded []byte, expected ID) ([]byte, Metadata, error) {
	if len(encoded) >= len(legacyMagic) && bytes.Equal(encoded[:len(legacyMagic)], legacyMagic[:]) {
		plain, err := DecodeV1(encoded, expected)
		if err != nil {
			return nil, Metadata{}, err
		}
		meta := Metadata{
			ID:           Sum(plain),
			Version:      1,
			Codec:        CodecRaw,
			PlainLength:  int64(len(plain)),
			StoredLength: int64(len(encoded) - 16),
			StoredCRC32:  binary.BigEndian.Uint32(encoded[12:16]),
		}
		if expected != "" {
			meta.ID = expected
		}
		return plain, meta, nil
	}
	return Decode(encoded, expected)
}

func decodePayload(stored []byte, codec Codec) ([]byte, error) {
	switch codec {
	case CodecRaw:
		return append([]byte(nil), stored...), nil
	case CodecZlib:
		reader, err := zlib.NewReader(bytes.NewReader(stored))
		if err != nil {
			return nil, fmt.Errorf("%w: open zlib: %v", ErrCorruptStored, err)
		}
		defer reader.Close()
		plain, err := io.ReadAll(reader)
		if err != nil {
			return nil, fmt.Errorf("%w: read zlib: %v", ErrCorruptStored, err)
		}
		return plain, nil
	default:
		return nil, fmt.Errorf("%w: codec %d", ErrUnsupported, codec)
	}
}

func hexBytes(value string) ([]byte, error) {
	if len(value)%2 != 0 {
		return nil, fmt.Errorf("odd hex string")
	}
	result := make([]byte, len(value)/2)
	for i := range result {
		var high, low byte
		for j, target := range []*byte{&high, &low} {
			c := value[i*2+j]
			switch {
			case c >= '0' && c <= '9':
				*target = c - '0'
			case c >= 'a' && c <= 'f':
				*target = c - 'a' + 10
			case c >= 'A' && c <= 'F':
				*target = c - 'A' + 10
			default:
				return nil, fmt.Errorf("invalid hex")
			}
		}
		result[i] = high<<4 | low
	}
	return result, nil
}
