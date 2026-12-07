package blockstore

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

var legacyMagic = [4]byte{'C', 'Q', 'B', '1'}

// EncodeV1 is the real historical writer used to generate representative fixtures.
// V1 stored raw bytes with a CRC but did not repeat the plaintext identity in its header.
func EncodeV1(data []byte) ([]byte, ID) {
	header := make([]byte, 16)
	copy(header[:4], legacyMagic[:])
	binary.BigEndian.PutUint64(header[4:12], uint64(len(data)))
	binary.BigEndian.PutUint32(header[12:16], crc32.ChecksumIEEE(data))
	return append(header, data...), Sum(data)
}

func DecodeV1(encoded []byte, expected ID) ([]byte, error) {
	if len(encoded) < 16 || string(encoded[:4]) != string(legacyMagic[:]) {
		return nil, fmt.Errorf("%w: invalid v1 header", ErrCorruptHeader)
	}
	length := binary.BigEndian.Uint64(encoded[4:12])
	if length != uint64(len(encoded)-16) {
		return nil, fmt.Errorf("%w: v1 length mismatch", ErrCorruptHeader)
	}
	plain := encoded[16:]
	if crc32.ChecksumIEEE(plain) != binary.BigEndian.Uint32(encoded[12:16]) {
		return nil, fmt.Errorf("%w: v1 crc mismatch", ErrCorruptStored)
	}
	if expected != "" && Sum(plain) != expected {
		return nil, fmt.Errorf("%w: v1 identity mismatch", ErrCorruptPlain)
	}
	return append([]byte(nil), plain...), nil
}
