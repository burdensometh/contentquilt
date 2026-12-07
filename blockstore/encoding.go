package blockstore

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

// CurrentBlockVersion is the on-disk format used for every newly written block.
const CurrentBlockVersion uint8 = 3

var (
	blockMagicV2 = [4]byte{'C', 'Q', 'B', '2'}
	blockMagicV3 = [4]byte{'C', 'Q', 'B', '3'}
)

const (
	headerSizeV1 = 16
	headerSizeV2 = 60
	headerSizeV3 = 64

	// minimumEncodedLength is the smallest possible record any reader accepts.
	minimumEncodedLength = headerSizeV1
	maximumEncodedLength = 128 << 20
)

// Encode writes the current block format (CQB3). Existing CQB1/CQB2 material is
// read through Decode, never rewritten implicitly.
func Encode(data []byte, preferred Codec) ([]byte, Metadata, error) {
	return EncodeV3(data, preferred)
}

// EncodeV2 writes the historical CQB2 layout so tests and migration tooling can
// reproduce old material byte-for-byte.
func EncodeV2(data []byte, preferred Codec) ([]byte, Metadata, error) {
	stored, codec, err := encodePayload(data, preferred)
	if err != nil {
		return nil, Metadata{}, err
	}
	meta := Metadata{
		ID: Sum(data), Version: 2, Codec: codec,
		PlainLength: int64(len(data)), StoredLength: int64(len(stored)),
		StoredCRC32: crc32.ChecksumIEEE(stored),
	}
	header := make([]byte, headerSizeV2)
	copy(header[0:4], blockMagicV2[:])
	header[4] = meta.Version
	header[5] = byte(meta.Codec)
	binary.BigEndian.PutUint64(header[8:16], uint64(meta.PlainLength))
	binary.BigEndian.PutUint64(header[16:24], uint64(meta.StoredLength))
	binary.BigEndian.PutUint32(header[24:28], meta.StoredCRC32)
	idBytes, _ := hexBytes(string(meta.ID))
	copy(header[28:60], idBytes)
	return append(header, stored...), meta, nil
}

// EncodeV3 writes CQB3: the CQB2 fields plus a checksum over the complete
// header. The header checksum lets a damaged header be classified as replaceable
// corruption instead of being mistaken for an unknown encoding.
func EncodeV3(data []byte, preferred Codec) ([]byte, Metadata, error) {
	stored, codec, err := encodePayload(data, preferred)
	if err != nil {
		return nil, Metadata{}, err
	}
	meta := Metadata{
		ID: Sum(data), Version: 3, Codec: codec,
		PlainLength: int64(len(data)), StoredLength: int64(len(stored)),
		StoredCRC32: crc32.ChecksumIEEE(stored),
	}
	header := make([]byte, headerSizeV3)
	copy(header[0:4], blockMagicV3[:])
	header[4] = meta.Version
	header[5] = byte(meta.Codec)
	binary.BigEndian.PutUint64(header[8:16], uint64(meta.PlainLength))
	binary.BigEndian.PutUint64(header[16:24], uint64(meta.StoredLength))
	binary.BigEndian.PutUint32(header[24:28], meta.StoredCRC32)
	idBytes, _ := hexBytes(string(meta.ID))
	copy(header[32:64], idBytes)
	binary.BigEndian.PutUint32(header[28:32], headerChecksum(header))
	return append(header, stored...), meta, nil
}

// EncodeV3WithStored rewrites a CQB3 header around an already validated stored
// payload. Migration uses it so the compressed bytes, storage CRC and plaintext
// identity stay byte-for-byte identical while only the version framing changes.
func EncodeV3WithStored(stored []byte, codec Codec, id ID, plainLength int64) ([]byte, Metadata, error) {
	if codec != CodecRaw && codec != CodecZlib {
		return nil, Metadata{}, ErrUnsupported
	}
	if plainLength < 0 {
		return nil, Metadata{}, fmt.Errorf("%w: negative plaintext length", ErrCorruptHeader)
	}
	meta := Metadata{
		ID: id, Version: 3, Codec: codec,
		PlainLength: plainLength, StoredLength: int64(len(stored)),
		StoredCRC32: crc32.ChecksumIEEE(stored),
	}
	header := make([]byte, headerSizeV3)
	copy(header[0:4], blockMagicV3[:])
	header[4] = meta.Version
	header[5] = byte(meta.Codec)
	binary.BigEndian.PutUint64(header[8:16], uint64(meta.PlainLength))
	binary.BigEndian.PutUint64(header[16:24], uint64(meta.StoredLength))
	binary.BigEndian.PutUint32(header[24:28], meta.StoredCRC32)
	idBytes, err := hexBytes(string(meta.ID))
	if err != nil {
		return nil, Metadata{}, err
	}
	copy(header[32:64], idBytes)
	binary.BigEndian.PutUint32(header[28:32], headerChecksum(header))
	return append(header, stored...), meta, nil
}

func encodePayload(data []byte, preferred Codec) ([]byte, Codec, error) {
	if preferred != CodecRaw && preferred != CodecZlib {
		return nil, preferred, ErrUnsupported
	}
	if len(data) == 0 || preferred == CodecRaw {
		return append([]byte(nil), data...), CodecRaw, nil
	}
	var compressed bytes.Buffer
	zw, _ := zlib.NewWriterLevel(&compressed, zlib.BestSpeed)
	if _, err := zw.Write(data); err != nil {
		return nil, preferred, fmt.Errorf("compress block: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, preferred, fmt.Errorf("finish block compression: %w", err)
	}
	if compressed.Len()+32 < len(data) {
		return compressed.Bytes(), CodecZlib, nil
	}
	return append([]byte(nil), data...), CodecRaw, nil
}

func headerChecksum(header []byte) uint32 {
	scratch := append([]byte(nil), header...)
	if len(scratch) >= 32 {
		scratch[28], scratch[29], scratch[30], scratch[31] = 0, 0, 0, 0
	}
	return crc32.ChecksumIEEE(scratch)
}

// EncodedVersion reports the format family a byte slice claims to use without
// validating the rest of the record. An unrecognised magic yields (0, false).
func EncodedVersion(encoded []byte) (uint8, bool) {
	if len(encoded) < 4 {
		return 0, false
	}
	switch string(encoded[:4]) {
	case "CQB1":
		return 1, true
	case "CQB2":
		return 2, true
	case "CQB3":
		return 3, true
	default:
		return 0, false
	}
}

// Decode accepts every persisted block version. The block identity is always the
// plaintext SHA-256, independent of codec and physical layout.
func Decode(encoded []byte, expected ID) ([]byte, Metadata, error) {
	if len(encoded) < minimumEncodedLength {
		return nil, Metadata{}, fmt.Errorf("%w: short header", ErrCorruptHeader)
	}
	switch string(encoded[:4]) {
	case "CQB1":
		plain, err := DecodeV1(encoded, expected)
		if err != nil {
			return nil, Metadata{}, err
		}
		meta := Metadata{
			ID: Sum(plain), Version: 1, Codec: CodecRaw,
			PlainLength: int64(len(plain)), StoredLength: int64(len(plain)),
			StoredCRC32: crc32.ChecksumIEEE(plain),
		}
		return plain, meta, nil
	case "CQB2":
		return decodeV2(encoded, expected)
	case "CQB3":
		return decodeV3(encoded, expected)
	default:
		// A magic that no reader understands may be a newer format. Falling back
		// to another replica would hide that fact, so it is not interchangeable.
		return nil, Metadata{}, fmt.Errorf("%w: magic %q", ErrUnsupported, encoded[:4])
	}
}

func decodeV2(encoded []byte, expected ID) ([]byte, Metadata, error) {
	if len(encoded) < headerSizeV2 {
		return nil, Metadata{}, fmt.Errorf("%w: short v2 header", ErrCorruptHeader)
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
	if meta.StoredLength < 0 || meta.PlainLength < 0 || meta.StoredLength != int64(len(encoded)-headerSizeV2) {
		return nil, meta, fmt.Errorf("%w: stored length mismatch", ErrCorruptHeader)
	}
	if expected != "" && meta.ID != expected {
		return nil, meta, fmt.Errorf("%w: header id %s expected %s", ErrCorruptHeader, meta.ID, expected)
	}
	stored := encoded[headerSizeV2:]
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

func decodeV3(encoded []byte, expected ID) ([]byte, Metadata, error) {
	if len(encoded) < headerSizeV3 {
		return nil, Metadata{}, fmt.Errorf("%w: short v3 header", ErrCorruptHeader)
	}
	if encoded[4] != 3 {
		return nil, Metadata{}, fmt.Errorf("%w: version %d", ErrUnsupported, encoded[4])
	}
	if want := binary.BigEndian.Uint32(encoded[28:32]); headerChecksum(encoded[:headerSizeV3]) != want {
		return nil, Metadata{}, fmt.Errorf("%w: header checksum mismatch", ErrCorruptHeader)
	}
	meta := Metadata{
		Version: 3, Codec: Codec(encoded[5]),
		PlainLength:  int64(binary.BigEndian.Uint64(encoded[8:16])),
		StoredLength: int64(binary.BigEndian.Uint64(encoded[16:24])),
		StoredCRC32:  binary.BigEndian.Uint32(encoded[24:28]),
		ID:           ID(fmt.Sprintf("%x", encoded[32:64])),
	}
	if meta.StoredLength < 0 || meta.PlainLength < 0 || meta.StoredLength != int64(len(encoded)-headerSizeV3) {
		return nil, meta, fmt.Errorf("%w: stored length mismatch", ErrCorruptHeader)
	}
	if expected != "" && meta.ID != expected {
		return nil, meta, fmt.Errorf("%w: header id %s expected %s", ErrCorruptHeader, meta.ID, expected)
	}
	stored := encoded[headerSizeV3:]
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

// Stored returns the stored payload and its framing metadata without decoding
// the plaintext. It lets migration preserve the exact stored bytes.
func Stored(encoded []byte) (stored []byte, meta Metadata, headerLength int, err error) {
	if len(encoded) < minimumEncodedLength {
		return nil, Metadata{}, 0, fmt.Errorf("%w: short header", ErrCorruptHeader)
	}
	switch string(encoded[:4]) {
	case "CQB1":
		if len(encoded) < headerSizeV1 {
			return nil, Metadata{}, 0, fmt.Errorf("%w: short v1 header", ErrCorruptHeader)
		}
		length := binary.BigEndian.Uint64(encoded[4:12])
		if length != uint64(len(encoded)-headerSizeV1) {
			return nil, Metadata{}, 0, fmt.Errorf("%w: v1 length mismatch", ErrCorruptHeader)
		}
		plain := encoded[headerSizeV1:]
		if crc32.ChecksumIEEE(plain) != binary.BigEndian.Uint32(encoded[12:16]) {
			return nil, Metadata{}, 0, fmt.Errorf("%w: v1 crc mismatch", ErrCorruptStored)
		}
		meta := Metadata{ID: Sum(plain), Version: 1, Codec: CodecRaw, PlainLength: int64(len(plain)), StoredLength: int64(len(plain)), StoredCRC32: crc32.ChecksumIEEE(plain)}
		return plain, meta, headerSizeV1, nil
	case "CQB2":
		if len(encoded) < headerSizeV2 {
			return nil, Metadata{}, 0, fmt.Errorf("%w: short v2 header", ErrCorruptHeader)
		}
		meta = Metadata{
			Version: encoded[4], Codec: Codec(encoded[5]),
			PlainLength:  int64(binary.BigEndian.Uint64(encoded[8:16])),
			StoredLength: int64(binary.BigEndian.Uint64(encoded[16:24])),
			StoredCRC32:  binary.BigEndian.Uint32(encoded[24:28]),
			ID:           ID(fmt.Sprintf("%x", encoded[28:60])),
		}
		if meta.Version != 2 {
			return nil, meta, 0, fmt.Errorf("%w: version %d", ErrUnsupported, meta.Version)
		}
		if meta.StoredLength < 0 || meta.StoredLength != int64(len(encoded)-headerSizeV2) {
			return nil, meta, 0, fmt.Errorf("%w: stored length mismatch", ErrCorruptHeader)
		}
		stored = encoded[headerSizeV2:]
		if crc32.ChecksumIEEE(stored) != meta.StoredCRC32 {
			return nil, meta, 0, fmt.Errorf("%w: crc mismatch", ErrCorruptStored)
		}
		return stored, meta, headerSizeV2, nil
	case "CQB3":
		if len(encoded) < headerSizeV3 {
			return nil, Metadata{}, 0, fmt.Errorf("%w: short v3 header", ErrCorruptHeader)
		}
		if encoded[4] != 3 {
			return nil, Metadata{}, 0, fmt.Errorf("%w: version %d", ErrUnsupported, encoded[4])
		}
		if want := binary.BigEndian.Uint32(encoded[28:32]); headerChecksum(encoded[:headerSizeV3]) != want {
			return nil, Metadata{}, 0, fmt.Errorf("%w: header checksum mismatch", ErrCorruptHeader)
		}
		meta = Metadata{
			Version: 3, Codec: Codec(encoded[5]),
			PlainLength:  int64(binary.BigEndian.Uint64(encoded[8:16])),
			StoredLength: int64(binary.BigEndian.Uint64(encoded[16:24])),
			StoredCRC32:  binary.BigEndian.Uint32(encoded[24:28]),
			ID:           ID(fmt.Sprintf("%x", encoded[32:64])),
		}
		if meta.StoredLength < 0 || meta.StoredLength != int64(len(encoded)-headerSizeV3) {
			return nil, meta, 0, fmt.Errorf("%w: stored length mismatch", ErrCorruptHeader)
		}
		stored = encoded[headerSizeV3:]
		if crc32.ChecksumIEEE(stored) != meta.StoredCRC32 {
			return nil, meta, 0, fmt.Errorf("%w: crc mismatch", ErrCorruptStored)
		}
		return stored, meta, headerSizeV3, nil
	default:
		return nil, Metadata{}, 0, fmt.Errorf("%w: magic %q", ErrUnsupported, encoded[:4])
	}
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
