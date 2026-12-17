// Package protocol implements Conduit's custom binary wire protocol: a
// length-prefixed request/response framing with typed payload encoders for
// each API. It has no dependency on the broker or partition packages so it
// can be shared between the server and the client library.
package protocol

import (
	"encoding/binary"
	"errors"
)

// ErrTruncated is returned by decoders when the supplied buffer ends before
// a complete field could be read.
var ErrTruncated = errors.New("protocol: truncated message")

// nullLen is the sentinel length written for a nil []byte / string field.
const nullLen = 0xFFFFFFFF

// Writer accumulates a binary-encoded payload.
type Writer struct {
	buf []byte
}

func NewWriter() *Writer { return &Writer{buf: make([]byte, 0, 128)} }

func (w *Writer) Bytes() []byte { return w.buf }

func (w *Writer) WriteUint16(v uint16) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, v)
}

func (w *Writer) WriteInt32(v int32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v))
}

func (w *Writer) WriteUint32(v uint32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
}

func (w *Writer) WriteInt64(v int64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v))
}

func (w *Writer) WriteBool(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

// WriteBytes writes a length-prefixed byte slice. A nil slice is encoded
// distinctly from an empty (non-nil) slice.
func (w *Writer) WriteBytes(b []byte) {
	if b == nil {
		w.buf = binary.BigEndian.AppendUint32(w.buf, nullLen)
		return
	}
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(b)))
	w.buf = append(w.buf, b...)
}

// WriteString writes a length-prefixed UTF-8 string.
func (w *Writer) WriteString(s string) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(s)))
	w.buf = append(w.buf, s...)
}

// WriteStringSlice writes a count-prefixed list of strings.
func (w *Writer) WriteStringSlice(ss []string) {
	w.WriteInt32(int32(len(ss)))
	for _, s := range ss {
		w.WriteString(s)
	}
}

// Reader consumes a binary-encoded payload sequentially.
type Reader struct {
	buf []byte
	pos int
}

func NewReader(buf []byte) *Reader { return &Reader{buf: buf} }

func (r *Reader) remaining() int { return len(r.buf) - r.pos }

func (r *Reader) ReadUint16() (uint16, error) {
	if r.remaining() < 2 {
		return 0, ErrTruncated
	}
	v := binary.BigEndian.Uint16(r.buf[r.pos:])
	r.pos += 2
	return v, nil
}

func (r *Reader) ReadInt32() (int32, error) {
	if r.remaining() < 4 {
		return 0, ErrTruncated
	}
	v := binary.BigEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	return int32(v), nil
}

func (r *Reader) ReadUint32() (uint32, error) {
	if r.remaining() < 4 {
		return 0, ErrTruncated
	}
	v := binary.BigEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	return v, nil
}

func (r *Reader) ReadInt64() (int64, error) {
	if r.remaining() < 8 {
		return 0, ErrTruncated
	}
	v := binary.BigEndian.Uint64(r.buf[r.pos:])
	r.pos += 8
	return int64(v), nil
}

func (r *Reader) ReadBool() (bool, error) {
	if r.remaining() < 1 {
		return false, ErrTruncated
	}
	v := r.buf[r.pos] != 0
	r.pos++
	return v, nil
}

func (r *Reader) ReadBytes() ([]byte, error) {
	if r.remaining() < 4 {
		return nil, ErrTruncated
	}
	l := binary.BigEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	if l == nullLen {
		return nil, nil
	}
	if r.remaining() < int(l) {
		return nil, ErrTruncated
	}
	b := make([]byte, l)
	copy(b, r.buf[r.pos:r.pos+int(l)])
	r.pos += int(l)
	return b, nil
}

func (r *Reader) ReadString() (string, error) {
	if r.remaining() < 4 {
		return "", ErrTruncated
	}
	l := binary.BigEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	if r.remaining() < int(l) {
		return "", ErrTruncated
	}
	s := string(r.buf[r.pos : r.pos+int(l)])
	r.pos += int(l)
	return s, nil
}

func (r *Reader) ReadStringSlice() ([]string, error) {
	n, err := r.ReadInt32()
	if err != nil {
		return nil, err
	}
	if n < 0 || int(n) > r.remaining() {
		return nil, ErrTruncated
	}
	out := make([]string, 0, n)
	for i := int32(0); i < n; i++ {
		s, err := r.ReadString()
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}
