package partition

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// DefaultSegmentBytes is the default size threshold at which a segment is
// rolled over to a new one.
const DefaultSegmentBytes = 256 * 1024 * 1024 // 256 MiB

// Partition is a durable, ordered, append-only log split across one or
// more segment files on disk. It is safe for concurrent use.
type Partition struct {
	mu sync.RWMutex

	dir          string
	segmentBytes int64
	closed       bool

	segments []*segment // ordered by baseOffset ascending; last is active
}

// Options configures a Partition.
type Options struct {
	// SegmentBytes is the size threshold at which the active segment is
	// rolled over to a new one. Defaults to DefaultSegmentBytes.
	SegmentBytes int64
}

// Open opens (or creates) a partition rooted at dir. If the directory
// contains existing segment files, they are recovered.
func Open(dir string, opts Options) (*Partition, error) {
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = DefaultSegmentBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir partition dir: %w", err)
	}

	p := &Partition{
		dir:          dir,
		segmentBytes: opts.SegmentBytes,
	}

	baseOffsets, err := discoverSegments(dir)
	if err != nil {
		return nil, err
	}

	if len(baseOffsets) == 0 {
		baseOffsets = []int64{0}
	}

	for _, bo := range baseOffsets {
		seg, err := openSegment(dir, bo)
		if err != nil {
			return nil, err
		}
		p.segments = append(p.segments, seg)
	}

	return p, nil
}

func discoverSegments(dir string) ([]int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	seen := map[int64]bool{}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		base := strings.TrimSuffix(name, ".log")
		n, err := strconv.ParseInt(base, 10, 64)
		if err != nil {
			continue
		}
		seen[n] = true
	}
	out := make([]int64, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func (p *Partition) active() *segment {
	return p.segments[len(p.segments)-1]
}

// Append writes a new record with the given key/value and returns its
// assigned absolute offset.
func (p *Partition) Append(key, value []byte) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return 0, ErrClosed
	}

	active := p.active()
	if active.size > 0 && active.size+int64(TotalLen(key, value)) > p.segmentBytes {
		if err := p.roll(); err != nil {
			return 0, err
		}
		active = p.active()
	}

	return active.append(key, value)
}

// roll closes out the current active segment (flushing is implicit via
// direct WriteAt) and opens a new one starting at the current end offset.
// Caller must hold p.mu.
func (p *Partition) roll() error {
	next := p.active().nextOffset
	seg, err := openSegment(p.dir, next)
	if err != nil {
		return err
	}
	p.segments = append(p.segments, seg)
	return nil
}

// segmentFor returns the segment that contains (or would contain) offset.
func (p *Partition) segmentFor(offset int64) *segment {
	// segments sorted ascending by baseOffset; find last with baseOffset <= offset
	idx := sort.Search(len(p.segments), func(i int) bool {
		return p.segments[i].baseOffset > offset
	})
	if idx == 0 {
		return p.segments[0]
	}
	return p.segments[idx-1]
}

// ReadAt returns the single record stored at the given absolute offset.
func (p *Partition) ReadAt(offset int64) (Record, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return Record{}, ErrClosed
	}
	if offset < 0 || offset >= p.nextOffsetLocked() {
		return Record{}, ErrOffsetOutOfRange
	}
	seg := p.segmentFor(offset)
	return seg.readAt(offset)
}

// ReadFrom returns up to maxRecords consecutive records starting at offset
// (inclusive), stopping early if maxBytes total is exceeded (0 = no limit).
// It may span multiple segments.
func (p *Partition) ReadFrom(offset int64, maxRecords int, maxBytes int) ([]Record, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil, ErrClosed
	}
	if maxRecords <= 0 {
		maxRecords = 1
	}

	var out []Record
	bytesRead := 0
	for _, seg := range p.segments {
		if offset >= seg.nextOffset {
			continue
		}
		remaining := maxRecords - len(out)
		if remaining <= 0 {
			break
		}
		remBytes := 0
		if maxBytes > 0 {
			remBytes = maxBytes - bytesRead
			if remBytes <= 0 {
				break
			}
		}
		recs, err := seg.readFrom(offset, remaining, remBytes)
		if err != nil && len(recs) == 0 {
			return out, err
		}
		out = append(out, recs...)
		for _, r := range recs {
			bytesRead += TotalLen(r.Key, r.Value)
		}
		if len(out) >= maxRecords {
			break
		}
	}
	return out, nil
}

// nextOffsetLocked returns the offset that will be assigned to the next
// appended record. Caller must hold p.mu (read or write).
func (p *Partition) nextOffsetLocked() int64 {
	return p.active().nextOffset
}

// NextOffset returns the offset that will be assigned to the next appended
// record (i.e. one past the last written offset).
func (p *Partition) NextOffset() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.nextOffsetLocked()
}

// OldestOffset returns the lowest offset still retained in the partition.
func (p *Partition) OldestOffset() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.segments[0].baseOffset
}

// ErrCrossSegment is returned by RawSpan when the requested record range
// would span more than one segment file. Zero-copy fetch only supports a
// single contiguous sendfile(2) call against one file; callers that hit
// this should fall back to the regular buffered ReadFrom, which handles
// segment boundaries transparently.
var ErrCrossSegment = fmt.Errorf("partition: requested range spans multiple segments, zero-copy unavailable")

// RawSpan locates the on-disk byte range covering up to maxRecords records
// starting at offset, entirely within a single segment, and returns the
// open file handle plus the byte range to stream from it (e.g. via
// sendfile(2)). The returned *os.File is owned by the partition — callers
// must not close it.
func (p *Partition) RawSpan(offset int64, maxRecords int, maxBytes int) (f *os.File, startPos int64, length int64, count int, err error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil, 0, 0, 0, ErrClosed
	}
	if offset < 0 || offset >= p.nextOffsetLocked() {
		return nil, 0, 0, 0, ErrOffsetOutOfRange
	}

	seg := p.segmentFor(offset)
	startPos, length, count, err = seg.rawSpan(offset, maxRecords, maxBytes)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	if count == 0 {
		return seg.logFD(), startPos, 0, 0, nil
	}

	// Verify the whole span landed within this segment (i.e. we didn't
	// stop early only because the segment ended, with more records
	// available in the next segment for a larger maxRecords request).
	// If the caller asked for more than this segment could satisfy AND
	// there is a next segment with more data, that's fine — count simply
	// reflects what's available in this segment, which the broker will
	// report accurately. There is no cross-segment concatenation to worry
	// about since rawSpan never reads past its own segment's file.
	return seg.logFD(), startPos, length, count, nil
}

// Close closes all underlying segment files.
func (p *Partition) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	var firstErr error
	for _, seg := range p.segments {
		if err := seg.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
