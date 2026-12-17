package partition

import (
	"encoding/binary"
	"hash/crc32"
	"time"
)

// Record layout on disk (all integers big-endian):
//
//	4 bytes  length      (length of everything after this field)
//	4 bytes  crc32       (checksum of offset..value, IEEE polynomial)
//	8 bytes  offset      (absolute offset of this record within the partition)
//	8 bytes  timestamp   (unix nanos, producer or broker assigned)
//	4 bytes  key length  (-1 encoded as 0xFFFFFFFF means nil key)
//	N bytes  key
//	4 bytes  value length
//	M bytes  value
const (
	lengthFieldSize = 4
	crcFieldSize    = 4
	offsetFieldSize = 8
	tsFieldSize     = 8
	keyLenSize      = 4
	valLenSize      = 4

	headerSize = lengthFieldSize + crcFieldSize // bytes preceding the CRC-covered region
)

// Record is a single message stored in a partition log.
type Record struct {
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
}

// Encode serializes the record (with the given absolute offset) into its
// on-disk representation.
func Encode(offset int64, key, value []byte) []byte {
	ts := time.Now().UnixNano()

	keyLen := int32(-1)
	if key != nil {
		keyLen = int32(len(key))
	}
	valLen := int32(len(value))

	// body = offset(8) + ts(8) + keyLen(4) + key + valLen(4) + value
	bodyLen := offsetFieldSize + tsFieldSize + keyLenSize + len(key) + valLenSize + len(value)
	buf := make([]byte, headerSize+bodyLen)

	binary.BigEndian.PutUint32(buf[0:4], uint32(bodyLen+crcFieldSize))
	// crc placeholder at [4:8], filled below

	body := buf[headerSize:]
	binary.BigEndian.PutUint64(body[0:8], uint64(offset))
	binary.BigEndian.PutUint64(body[8:16], uint64(ts))
	binary.BigEndian.PutUint32(body[16:20], uint32(keyLen))
	pos := 20
	if key != nil {
		copy(body[pos:pos+len(key)], key)
		pos += len(key)
	}
	binary.BigEndian.PutUint32(body[pos:pos+4], uint32(valLen))
	pos += 4
	copy(body[pos:pos+len(value)], value)

	crc := crc32.ChecksumIEEE(body)
	binary.BigEndian.PutUint32(buf[4:8], crc)

	return buf
}

// TotalLen returns the number of bytes Encode would produce for the given
// key/value pair, without actually allocating the buffer.
func TotalLen(key, value []byte) int {
	bodyLen := offsetFieldSize + tsFieldSize + keyLenSize + len(key) + valLenSize + len(value)
	return headerSize + bodyLen
}

// Decode reads a single record starting at buf[0]. It returns the record,
// the number of bytes consumed, and an error if the buffer is corrupt or
// too short.
func Decode(buf []byte) (Record, int, error) {
	if len(buf) < headerSize {
		return Record{}, 0, ErrShortRead
	}
	length := binary.BigEndian.Uint32(buf[0:4])
	total := headerSize + int(length) - crcFieldSize
	if len(buf) < total {
		return Record{}, 0, ErrShortRead
	}

	wantCRC := binary.BigEndian.Uint32(buf[4:8])
	body := buf[headerSize:total]
	gotCRC := crc32.ChecksumIEEE(body)
	if gotCRC != wantCRC {
		return Record{}, 0, ErrCorruptRecord
	}

	offset := int64(binary.BigEndian.Uint64(body[0:8]))
	ts := int64(binary.BigEndian.Uint64(body[8:16]))
	keyLen := int32(binary.BigEndian.Uint32(body[16:20]))
	pos := 20

	var key []byte
	if keyLen >= 0 {
		key = append([]byte(nil), body[pos:pos+int(keyLen)]...)
		pos += int(keyLen)
	}
	valLen := binary.BigEndian.Uint32(body[pos : pos+4])
	pos += 4
	value := append([]byte(nil), body[pos:pos+int(valLen)]...)

	rec := Record{
		Offset:    offset,
		Timestamp: time.Unix(0, ts),
		Key:       key,
		Value:     value,
	}
	return rec, total, nil
}
