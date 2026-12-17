package partition

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func tempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "conduit-partition-*")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func TestAppendAndReadAt(t *testing.T) {
	dir := tempDir(t)
	p, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.Close()

	offsets := make([]int64, 0, 100)
	for i := 0; i < 100; i++ {
		off, err := p.Append([]byte(fmt.Sprintf("key-%d", i)), []byte(fmt.Sprintf("value-%d", i)))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		offsets = append(offsets, off)
	}

	if offsets[0] != 0 {
		t.Fatalf("expected first offset 0, got %d", offsets[0])
	}
	for i, off := range offsets {
		if off != int64(i) {
			t.Fatalf("expected offset %d, got %d", i, off)
		}
	}

	for i, off := range offsets {
		rec, err := p.ReadAt(off)
		if err != nil {
			t.Fatalf("readAt %d: %v", off, err)
		}
		wantKey := fmt.Sprintf("key-%d", i)
		wantVal := fmt.Sprintf("value-%d", i)
		if string(rec.Key) != wantKey {
			t.Errorf("offset %d: got key %q want %q", off, rec.Key, wantKey)
		}
		if string(rec.Value) != wantVal {
			t.Errorf("offset %d: got value %q want %q", off, rec.Value, wantVal)
		}
		if rec.Offset != off {
			t.Errorf("offset %d: record reports offset %d", off, rec.Offset)
		}
	}
}

func TestReadAtOutOfRange(t *testing.T) {
	dir := tempDir(t)
	p, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.Close()

	if _, err := p.Append([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("append: %v", err)
	}

	if _, err := p.ReadAt(-1); err != ErrOffsetOutOfRange {
		t.Errorf("expected ErrOffsetOutOfRange for -1, got %v", err)
	}
	if _, err := p.ReadAt(5); err != ErrOffsetOutOfRange {
		t.Errorf("expected ErrOffsetOutOfRange for 5, got %v", err)
	}
}

func TestReadFromRange(t *testing.T) {
	dir := tempDir(t)
	p, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.Close()

	for i := 0; i < 50; i++ {
		if _, err := p.Append(nil, []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	recs, err := p.ReadFrom(10, 5, 0)
	if err != nil {
		t.Fatalf("readfrom: %v", err)
	}
	if len(recs) != 5 {
		t.Fatalf("expected 5 records, got %d", len(recs))
	}
	for i, r := range recs {
		wantOffset := int64(10 + i)
		if r.Offset != wantOffset {
			t.Errorf("record %d: got offset %d want %d", i, r.Offset, wantOffset)
		}
	}
}

func TestNilKey(t *testing.T) {
	dir := tempDir(t)
	p, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.Close()

	off, err := p.Append(nil, []byte("val"))
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	rec, err := p.ReadAt(off)
	if err != nil {
		t.Fatalf("readAt: %v", err)
	}
	if rec.Key != nil {
		t.Errorf("expected nil key, got %q", rec.Key)
	}
}

func TestSegmentRoll(t *testing.T) {
	dir := tempDir(t)
	// Tiny segment size so we roll over after a handful of records.
	p, err := Open(dir, Options{SegmentBytes: 300})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.Close()

	for i := 0; i < 50; i++ {
		if _, err := p.Append([]byte("key"), []byte(fmt.Sprintf("value-%03d", i))); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	if len(p.segments) < 2 {
		t.Fatalf("expected multiple segments after roll, got %d", len(p.segments))
	}

	// Every record should still be readable across segment boundaries.
	for i := 0; i < 50; i++ {
		rec, err := p.ReadAt(int64(i))
		if err != nil {
			t.Fatalf("readAt %d after roll: %v", i, err)
		}
		want := fmt.Sprintf("value-%03d", i)
		if string(rec.Value) != want {
			t.Errorf("offset %d: got %q want %q", i, rec.Value, want)
		}
	}
}

func TestCrashRecovery(t *testing.T) {
	dir := tempDir(t)
	p, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	for i := 0; i < 20; i++ {
		if _, err := p.Append([]byte("k"), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Simulate a torn write: append 5 garbage bytes to the end of the log file.
	logPath := filepath.Join(dir, fmt.Sprintf("%020d.log", 0))
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open log for corruption: %v", err)
	}
	if _, err := f.Write([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x00}); err != nil {
		t.Fatalf("write garbage: %v", err)
	}
	f.Close()

	// Reopen: recovery should truncate the torn write and preserve all 20
	// valid records, and allow further appends starting at offset 20.
	p2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer p2.Close()

	if got := p2.NextOffset(); got != 20 {
		t.Fatalf("expected next offset 20 after recovery, got %d", got)
	}

	for i := 0; i < 20; i++ {
		rec, err := p2.ReadAt(int64(i))
		if err != nil {
			t.Fatalf("readAt %d after recovery: %v", i, err)
		}
		want := fmt.Sprintf("v%d", i)
		if string(rec.Value) != want {
			t.Errorf("offset %d: got %q want %q", i, rec.Value, want)
		}
	}

	off, err := p2.Append([]byte("k"), []byte("v20"))
	if err != nil {
		t.Fatalf("append after recovery: %v", err)
	}
	if off != 20 {
		t.Fatalf("expected new append at offset 20, got %d", off)
	}
}

func TestConcurrentAppend(t *testing.T) {
	dir := tempDir(t)
	p, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.Close()

	const n = 200
	done := make(chan int64, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			off, err := p.Append([]byte("k"), []byte(fmt.Sprintf("v%d", i)))
			if err != nil {
				t.Errorf("concurrent append: %v", err)
			}
			done <- off
		}(i)
	}

	seen := map[int64]bool{}
	for i := 0; i < n; i++ {
		off := <-done
		if seen[off] {
			t.Fatalf("duplicate offset assigned: %d", off)
		}
		seen[off] = true
	}
	if len(seen) != n {
		t.Fatalf("expected %d unique offsets, got %d", n, len(seen))
	}
}
