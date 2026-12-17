package partition

import "errors"

var (
	// ErrShortRead is returned when a buffer/file does not contain a full record.
	ErrShortRead = errors.New("partition: short read, incomplete record")
	// ErrCorruptRecord is returned when a record's CRC does not match its contents.
	ErrCorruptRecord = errors.New("partition: corrupt record, crc mismatch")
	// ErrOffsetOutOfRange is returned when ReadAt is called with an offset
	// that does not exist in the partition (too low or beyond the end).
	ErrOffsetOutOfRange = errors.New("partition: offset out of range")
	// ErrClosed is returned when an operation is attempted on a closed partition.
	ErrClosed = errors.New("partition: partition is closed")
)
