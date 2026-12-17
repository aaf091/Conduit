package conduit_test

import (
	"testing"

	"github.com/aaf091/conduit/partition"
	"github.com/aaf091/conduit/protocol"
)

// TestRawRecordMatchesPartitionEncoding pins down the invariant that makes
// zero-copy fetch possible: protocol.DecodeRawRecord must be able to parse
// exactly what partition.Encode writes to disk, byte for byte. If this
// ever drifts, ApiFetchZeroCopy would sendfile bytes the client can't
// decode.
func TestRawRecordMatchesPartitionEncoding(t *testing.T) {
	cases := []struct {
		name  string
		key   []byte
		value []byte
	}{
		{"normal", []byte("user-42"), []byte(`{"item":"widget"}`)},
		{"nil key", nil, []byte("value only")},
		{"empty value", []byte("k"), []byte{}},
		{"empty key and value", []byte{}, []byte{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const offset = int64(1234)
			onDisk := partition.Encode(offset, tc.key, tc.value)

			// Sanity: partition.Decode can parse its own output.
			want, n, err := partition.Decode(onDisk)
			if err != nil {
				t.Fatalf("partition.Decode: %v", err)
			}
			if n != len(onDisk) {
				t.Fatalf("partition.Decode consumed %d, want %d", n, len(onDisk))
			}

			got, n2, err := protocol.DecodeRawRecord(onDisk)
			if err != nil {
				t.Fatalf("protocol.DecodeRawRecord: %v", err)
			}
			if n2 != len(onDisk) {
				t.Fatalf("DecodeRawRecord consumed %d, want %d", n2, len(onDisk))
			}
			if got.Offset != want.Offset {
				t.Errorf("offset: got %d want %d", got.Offset, want.Offset)
			}
			if got.Timestamp != want.Timestamp.UnixNano() {
				t.Errorf("timestamp: got %d want %d", got.Timestamp, want.Timestamp.UnixNano())
			}
			if string(got.Key) != string(want.Key) {
				t.Errorf("key: got %q want %q", got.Key, want.Key)
			}
			if string(got.Value) != string(want.Value) {
				t.Errorf("value: got %q want %q", got.Value, want.Value)
			}
			if tc.key == nil && (got.Key != nil || want.Key != nil) {
				t.Errorf("expected both decoders to report nil key, got got.Key=%v want.Key=%v", got.Key, want.Key)
			}
		})
	}
}

// TestRawRecordSequenceMatchesSegmentSpan verifies that a concatenated run
// of several on-disk records (as would be sendfile'd from a segment file
// in one shot) decodes back into the same sequence of records, in order,
// with no gaps — the property ApiFetchZeroCopy depends on.
func TestRawRecordSequenceMatchesSegmentSpan(t *testing.T) {
	var buf []byte
	values := []string{"a", "bb", "ccc", "", "eeeee"}
	for i, v := range values {
		buf = append(buf, partition.Encode(int64(i), []byte("k"), []byte(v))...)
	}

	pos := 0
	for i, want := range values {
		rec, n, err := protocol.DecodeRawRecord(buf[pos:])
		if err != nil {
			t.Fatalf("record %d: decode: %v", i, err)
		}
		if rec.Offset != int64(i) {
			t.Fatalf("record %d: offset got %d want %d", i, rec.Offset, i)
		}
		if string(rec.Value) != want {
			t.Fatalf("record %d: value got %q want %q", i, rec.Value, want)
		}
		pos += n
	}
	if pos != len(buf) {
		t.Fatalf("decoded %d bytes, expected to consume all %d", pos, len(buf))
	}
}
