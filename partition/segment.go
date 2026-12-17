package partition

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
)

// indexEntrySize is the on-disk size of one sparse index entry:
// 8 bytes relative offset + 8 bytes byte position within the log file.
const indexEntrySize = 16

// indexInterval controls how often we write a sparse index entry: once
// every indexInterval bytes appended to the log.
const indexInterval = 4096

// segment represents one (baseOffset, log file, sparse index file) triple.
// A partition is a sequence of segments ordered by baseOffset.
type segment struct {
	baseOffset int64
	dir        string

	logFile   *os.File
	indexFile *os.File

	// size is the current size in bytes of the log file (append position).
	size int64
	// nextOffset is the offset that will be assigned to the next record
	// appended to this segment.
	nextOffset int64

	// bytesSinceIndex tracks how many bytes have been written since the
	// last sparse index entry, to decide when to write the next one.
	bytesSinceIndex int64

	// index is an in-memory copy of the sparse index for fast lookups:
	// parallel arrays of (relative offset, byte position), sorted ascending.
	relOffsets []int64
	positions  []int64
}

func segmentPaths(dir string, baseOffset int64) (logPath, idxPath string) {
	name := fmt.Sprintf("%020d", baseOffset)
	return filepath.Join(dir, name+".log"), filepath.Join(dir, name+".index")
}

// openSegment opens (creating if necessary) the segment starting at baseOffset.
// If the segment already exists on disk, its log is scanned to rebuild
// in-memory state (size, nextOffset) and the index file is loaded.
func openSegment(dir string, baseOffset int64) (*segment, error) {
	logPath, idxPath := segmentPaths(dir, baseOffset)

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open log file: %w", err)
	}
	idxFile, err := os.OpenFile(idxPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		logFile.Close()
		return nil, fmt.Errorf("open index file: %w", err)
	}

	s := &segment{
		baseOffset: baseOffset,
		dir:        dir,
		logFile:    logFile,
		indexFile:  idxFile,
		nextOffset: baseOffset,
	}

	if err := s.recover(); err != nil {
		logFile.Close()
		idxFile.Close()
		return nil, err
	}
	if err := s.loadIndex(); err != nil {
		logFile.Close()
		idxFile.Close()
		return nil, err
	}

	return s, nil
}

// recover scans the log file from the start, validating each record's CRC,
// to determine the true end of valid data (size) and the next offset to
// assign. Any trailing garbage/partial record from a crash is truncated.
func (s *segment) recover() error {
	info, err := s.logFile.Stat()
	if err != nil {
		return err
	}

	buf := make([]byte, info.Size())
	if len(buf) > 0 {
		if _, err := s.logFile.ReadAt(buf, 0); err != nil {
			return err
		}
	}

	var pos int64
	maxOffset := s.baseOffset - 1
	count := 0
	for pos < int64(len(buf)) {
		rec, n, err := Decode(buf[pos:])
		if err != nil {
			// Stop at the first short/corrupt record — this is either the
			// natural end of file or a torn write from a crash. Either way
			// we truncate to the last known-good position.
			break
		}
		maxOffset = rec.Offset
		pos += int64(n)
		count++
	}

	if pos != int64(len(buf)) {
		if err := s.logFile.Truncate(pos); err != nil {
			return err
		}
	}

	s.size = pos
	if count > 0 {
		s.nextOffset = maxOffset + 1
	}
	return nil
}

// loadIndex reads the sparse index file into memory.
func (s *segment) loadIndex() error {
	info, err := s.indexFile.Stat()
	if err != nil {
		return err
	}
	n := info.Size() / indexEntrySize
	buf := make([]byte, n*indexEntrySize)
	if len(buf) > 0 {
		if _, err := s.indexFile.ReadAt(buf, 0); err != nil {
			return err
		}
	}
	// If the index file has a torn trailing entry, ignore it.
	usable := (int64(len(buf)) / indexEntrySize) * indexEntrySize
	buf = buf[:usable]

	s.relOffsets = s.relOffsets[:0]
	s.positions = s.positions[:0]
	for i := 0; i+indexEntrySize <= len(buf); i += indexEntrySize {
		rel := int64(binary.BigEndian.Uint64(buf[i : i+8]))
		bp := int64(binary.BigEndian.Uint64(buf[i+8 : i+16]))
		s.relOffsets = append(s.relOffsets, rel)
		s.positions = append(s.positions, bp)
	}
	return nil
}

// append writes key/value as a new record and returns its assigned offset.
func (s *segment) append(key, value []byte) (int64, error) {
	offset := s.nextOffset
	buf := Encode(offset, key, value)

	writePos := s.size
	if _, err := s.logFile.WriteAt(buf, writePos); err != nil {
		return 0, err
	}

	s.size += int64(len(buf))
	s.nextOffset++
	s.bytesSinceIndex += int64(len(buf))

	if s.bytesSinceIndex >= indexInterval || len(s.relOffsets) == 0 {
		if err := s.appendIndexEntry(offset-s.baseOffset, writePos); err != nil {
			return 0, err
		}
		s.bytesSinceIndex = 0
	}

	return offset, nil
}

func (s *segment) appendIndexEntry(relOffset, position int64) error {
	entry := make([]byte, indexEntrySize)
	binary.BigEndian.PutUint64(entry[0:8], uint64(relOffset))
	binary.BigEndian.PutUint64(entry[8:16], uint64(position))

	idxPos := int64(len(s.relOffsets)) * indexEntrySize
	if _, err := s.indexFile.WriteAt(entry, idxPos); err != nil {
		return err
	}
	s.relOffsets = append(s.relOffsets, relOffset)
	s.positions = append(s.positions, position)
	return nil
}

// searchIndex returns the byte position to start a linear scan from in
// order to find the given relative offset (the closest indexed position
// at or before it).
func (s *segment) searchIndex(relOffset int64) int64 {
	if len(s.relOffsets) == 0 {
		return 0
	}
	// binary search for the last entry with relOffsets[i] <= relOffset
	lo, hi := 0, len(s.relOffsets)-1
	best := 0
	for lo <= hi {
		mid := (lo + hi) / 2
		if s.relOffsets[mid] <= relOffset {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return s.positions[best]
}

// readAt returns the record with the given absolute offset.
func (s *segment) readAt(offset int64) (Record, error) {
	if offset < s.baseOffset || offset >= s.nextOffset {
		return Record{}, ErrOffsetOutOfRange
	}
	startPos := s.searchIndex(offset - s.baseOffset)

	buf := make([]byte, s.size-startPos)
	if _, err := s.logFile.ReadAt(buf, startPos); err != nil {
		return Record{}, err
	}

	pos := int64(0)
	for pos < int64(len(buf)) {
		rec, n, err := Decode(buf[pos:])
		if err != nil {
			return Record{}, err
		}
		if rec.Offset == offset {
			return rec, nil
		}
		pos += int64(n)
	}
	return Record{}, ErrOffsetOutOfRange
}

// readFrom scans forward from the given offset and returns up to maxRecords
// records (or fewer, if fewer remain / maxBytes is exceeded).
func (s *segment) readFrom(offset int64, maxRecords int, maxBytes int) ([]Record, error) {
	if offset < s.baseOffset {
		offset = s.baseOffset
	}
	if offset >= s.nextOffset {
		return nil, nil
	}
	startPos := s.searchIndex(offset - s.baseOffset)

	buf := make([]byte, s.size-startPos)
	if _, err := s.logFile.ReadAt(buf, startPos); err != nil {
		return nil, err
	}

	var out []Record
	pos := int64(0)
	bytesRead := 0
	for pos < int64(len(buf)) && len(out) < maxRecords && (maxBytes <= 0 || bytesRead < maxBytes) {
		rec, n, err := Decode(buf[pos:])
		if err != nil {
			return out, err
		}
		pos += int64(n)
		if rec.Offset >= offset {
			out = append(out, rec)
			bytesRead += n
		}
	}
	return out, nil
}

func (s *segment) close() error {
	err1 := s.logFile.Close()
	err2 := s.indexFile.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

// rawSpan returns the contiguous byte range [startPos, startPos+length) in
// the log file that covers up to maxRecords consecutive on-disk records
// starting at offset (subject to maxBytes, 0 = no limit). Because segment
// records are stored back-to-back with no gaps, this span is exactly the
// bytes a caller would get back from readFrom — but rawSpan lets the
// caller stream them directly from the file (e.g. via sendfile(2)) instead
// of copying them into a Go buffer first. count is how many whole records
// are covered.
func (s *segment) rawSpan(offset int64, maxRecords int, maxBytes int) (startPos int64, length int64, count int, err error) {
	if offset < s.baseOffset {
		offset = s.baseOffset
	}
	if offset >= s.nextOffset {
		return 0, 0, 0, nil
	}
	startPos = s.searchIndex(offset - s.baseOffset)

	buf := make([]byte, s.size-startPos)
	if _, err := s.logFile.ReadAt(buf, startPos); err != nil {
		return 0, 0, 0, err
	}

	pos := int64(0)
	skip := int64(0)
	for pos < int64(len(buf)) && count < maxRecords && (maxBytes <= 0 || int(length) < maxBytes) {
		rec, n, decErr := Decode(buf[pos:])
		if decErr != nil {
			break
		}
		if rec.Offset >= offset {
			count++
			length += int64(n)
		} else {
			skip += int64(n)
		}
		pos += int64(n)
	}
	startPos += skip
	return startPos, length, count, nil
}

// logFD exposes the underlying log file, for the zero-copy fetch path
// (broker package) to sendfile directly from. Read-only usage only.
func (s *segment) logFD() *os.File { return s.logFile }
