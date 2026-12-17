package protocol

import (
	"encoding/binary"
	"hash/crc32"
)

// ApiFetchZeroCopy requests the broker stream raw on-disk record bytes
// directly from the segment file to the socket via sendfile(2), instead of
// copying them through a Go []byte buffer first (as the regular Fetch API
// does). It trades a little flexibility — the whole requested range must
// live in a single segment file — for eliminating the read()+write() user
// space copy on the broker's hot path.
const ApiFetchZeroCopy ApiKey = 9

// ZeroCopyFetchRequest has the identical shape to FetchRequest; kept as a
// distinct type so the two APIs can evolve independently.
type ZeroCopyFetchRequest = FetchRequest

// DecodeZeroCopyFetchRequest decodes a ZeroCopyFetchRequest payload.
func DecodeZeroCopyFetchRequest(buf []byte) (ZeroCopyFetchRequest, error) {
	return DecodeFetchRequest(buf)
}

// ZeroCopyFetchHeader is the small framed response the broker sends before
// streaming raw bytes. After this frame, the client must read exactly
// TotalBytes raw bytes directly off the connection (not as a Frame) and
// decode them with DecodeRawRecord in a loop.
type ZeroCopyFetchHeader struct {
	ErrorCode  ErrorCode
	Count      int32
	TotalBytes int64
}

func (m ZeroCopyFetchHeader) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	w.WriteInt32(m.Count)
	w.WriteInt64(m.TotalBytes)
	return w.Bytes()
}

func DecodeZeroCopyFetchHeader(buf []byte) (ZeroCopyFetchHeader, error) {
	r := NewReader(buf)
	var m ZeroCopyFetchHeader
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	if m.Count, err = r.ReadInt32(); err != nil {
		return m, err
	}
	if m.TotalBytes, err = r.ReadInt64(); err != nil {
		return m, err
	}
	return m, nil
}

// rawRecordHeaderSize matches partition.headerSize (4 byte length + 4 byte
// crc) — duplicated here deliberately so the protocol package has no
// dependency on the storage layer; the two must stay in sync, which is
// enforced by TestRawRecordMatchesPartitionEncoding in the partition
// package (see partition/message_test.go).
const rawRecordHeaderSize = 8

// DecodeRawRecord decodes one record from the raw on-disk wire format used
// by ApiFetchZeroCopy: the exact byte layout Conduit's partition log
// stores on disk (4-byte length, 4-byte CRC32, then offset/timestamp/key/
// value). Reusing the storage format as the wire format for this API is
// what makes true zero-copy possible: the broker never has to re-encode
// the bytes it read from disk into a different wire shape.
func DecodeRawRecord(buf []byte) (RecordDTO, int, error) {
	if len(buf) < rawRecordHeaderSize {
		return RecordDTO{}, 0, ErrTruncated
	}
	length := binary.BigEndian.Uint32(buf[0:4])
	total := rawRecordHeaderSize + int(length) - 4 // length field covers crc+body, not itself
	if len(buf) < total {
		return RecordDTO{}, 0, ErrTruncated
	}
	wantCRC := binary.BigEndian.Uint32(buf[4:8])
	body := buf[rawRecordHeaderSize:total]
	if crc32.ChecksumIEEE(body) != wantCRC {
		return RecordDTO{}, 0, ErrCorruptRawRecord
	}

	r := NewReader(body)
	offset, err := r.ReadInt64()
	if err != nil {
		return RecordDTO{}, 0, err
	}
	ts, err := r.ReadInt64()
	if err != nil {
		return RecordDTO{}, 0, err
	}
	key, err := r.ReadBytes()
	if err != nil {
		return RecordDTO{}, 0, err
	}
	value, err := r.ReadBytes()
	if err != nil {
		return RecordDTO{}, 0, err
	}
	return RecordDTO{Offset: offset, Timestamp: ts, Key: key, Value: value}, total, nil
}

// ErrCorruptRawRecord indicates a CRC mismatch on a raw record read
// straight off the wire — data corruption in transit or on disk.
var ErrCorruptRawRecord = errTruncatedRaw{"protocol: corrupt raw record, crc mismatch"}

type errTruncatedRaw struct{ msg string }

func (e errTruncatedRaw) Error() string { return e.msg }
