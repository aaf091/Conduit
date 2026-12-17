package broker

import (
	"fmt"
	"testing"

	"github.com/aaf091/conduit/protocol"
)

func TestZeroCopyFetchOverTCP(t *testing.T) {
	addr := testBroker(t)

	for i := 0; i < 20; i++ {
		req := protocol.ProduceRequest{Topic: "zc", Partition: 0, Key: []byte("k"), Value: []byte(fmt.Sprintf("value-%d", i))}
		sendRequest(t, addr, protocol.ApiProduce, req.Encode())
	}

	conn := dialRaw(t, addr)
	defer conn.Close()

	fetchReq := protocol.FetchRequest{Topic: "zc", Partition: 0, Offset: 0, MaxRecords: 100}
	if err := protocol.WriteFrame(conn, protocol.Frame{ApiKey: protocol.ApiFetchZeroCopy, CorrelationID: 1, Payload: fetchReq.Encode()}); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	headerFrame, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatalf("read header frame: %v", err)
	}
	hdr, err := protocol.DecodeZeroCopyFetchHeader(headerFrame.Payload)
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	if hdr.ErrorCode != protocol.ErrNone {
		t.Fatalf("zero-copy fetch error: %v", hdr.ErrorCode)
	}
	if hdr.Count != 20 {
		t.Fatalf("expected 20 records, got %d", hdr.Count)
	}

	raw := make([]byte, hdr.TotalBytes)
	if _, err := readFull(conn, raw); err != nil {
		t.Fatalf("read raw payload: %v", err)
	}

	pos := 0
	for i := 0; i < 20; i++ {
		rec, n, err := protocol.DecodeRawRecord(raw[pos:])
		if err != nil {
			t.Fatalf("decode record %d: %v", i, err)
		}
		want := fmt.Sprintf("value-%d", i)
		if string(rec.Value) != want {
			t.Errorf("record %d: got %q want %q", i, rec.Value, want)
		}
		if rec.Offset != int64(i) {
			t.Errorf("record %d: offset got %d want %d", i, rec.Offset, i)
		}
		pos += n
	}
	if pos != len(raw) {
		t.Fatalf("consumed %d of %d raw bytes", pos, len(raw))
	}
}

func TestZeroCopyFetchUnknownTopic(t *testing.T) {
	addr := testBroker(t)
	conn := dialRaw(t, addr)
	defer conn.Close()

	fetchReq := protocol.FetchRequest{Topic: "nope", Partition: 0, Offset: 0, MaxRecords: 10}
	if err := protocol.WriteFrame(conn, protocol.Frame{ApiKey: protocol.ApiFetchZeroCopy, CorrelationID: 1, Payload: fetchReq.Encode()}); err != nil {
		t.Fatalf("write: %v", err)
	}
	headerFrame, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	hdr, err := protocol.DecodeZeroCopyFetchHeader(headerFrame.Payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if hdr.ErrorCode != protocol.ErrUnknownTopic {
		t.Fatalf("expected ErrUnknownTopic, got %v", hdr.ErrorCode)
	}
}
