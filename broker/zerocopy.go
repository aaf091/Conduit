package broker

import (
	"fmt"
	"io"
	"net"
	"os"

	"github.com/aaf091/conduit/partition"
	"github.com/aaf091/conduit/protocol"
)

// sendFileRangeFallback copies length bytes from f (starting at offset) to
// conn using an ordinary bounded io.Copy. Used on platforms without a
// wired-up sendfile(2) path, and as sendFileRange's own fallback when conn
// isn't a *net.TCPConn (e.g. it's wrapped by a test harness or TLS).
func sendFileRangeFallback(conn net.Conn, f *os.File, offset int64, length int64) error {
	sr := io.NewSectionReader(f, offset, length)
	n, err := io.Copy(conn, sr)
	if err != nil {
		return err
	}
	if n != length {
		return fmt.Errorf("sendFileRangeFallback: copied %d bytes, want %d", n, length)
	}
	return nil
}

// handleFetchZeroCopy implements ApiFetchZeroCopy: it writes a small
// framed header (protocol.ZeroCopyFetchHeader) describing how many bytes
// follow, then streams those bytes directly from the segment file to the
// connection via sendFileRange, bypassing Go-level buffering entirely for
// the bulk of the response.
//
// If the requested range can't be served zero-copy (unknown topic,
// out-of-range offset, or the range spans more than one segment), it
// writes a header with a non-None ErrorCode and zero bytes follow; the
// client should fall back to the regular ApiFetch.
func (b *Broker) handleFetchZeroCopy(conn net.Conn, frame protocol.Frame) error {
	req, err := protocol.DecodeZeroCopyFetchRequest(frame.Payload)
	if err != nil {
		return err
	}

	writeHeader := func(h protocol.ZeroCopyFetchHeader) error {
		resp := protocol.Frame{
			ApiKey:        protocol.ApiFetchZeroCopy,
			CorrelationID: frame.CorrelationID,
			IsResponse:    true,
			Payload:       h.Encode(),
		}
		return protocol.WriteFrame(conn, resp)
	}

	p, ok := b.getPartition(req.Topic, req.Partition)
	if !ok {
		return writeHeader(protocol.ZeroCopyFetchHeader{ErrorCode: protocol.ErrUnknownTopic})
	}

	maxRecords := int(req.MaxRecords)
	if maxRecords <= 0 {
		maxRecords = 1000
	}

	f, startPos, length, count, err := p.RawSpan(req.Offset, maxRecords, int(req.MaxBytes))
	if err != nil {
		if err == partition.ErrOffsetOutOfRange {
			return writeHeader(protocol.ZeroCopyFetchHeader{ErrorCode: protocol.ErrOffsetOutOfRange})
		}
		return writeHeader(protocol.ZeroCopyFetchHeader{ErrorCode: protocol.ErrInternal})
	}

	if err := writeHeader(protocol.ZeroCopyFetchHeader{
		ErrorCode:  protocol.ErrNone,
		Count:      int32(count),
		TotalBytes: length,
	}); err != nil {
		return err
	}
	if count == 0 || length == 0 {
		return nil
	}

	b.incFetched(int64(count))
	return sendFileRange(conn, f, startPos, length)
}
