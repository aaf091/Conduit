package broker

import (
	"net"
	"os"
	"testing"
	"time"

	"github.com/aaf091/conduit/protocol"
)

// testBroker starts a broker on an ephemeral port and returns its address,
// tearing everything down when the test finishes.
func testBroker(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "conduit-broker-*")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })

	b := New(Config{DataDir: dir, HeartbeatInterval: 200 * time.Millisecond})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	b.listener = ln
	b.wg.Add(1)
	go b.sessionSweepLoop()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			b.wg.Add(1)
			go func() {
				defer b.wg.Done()
				b.handleConn(conn)
			}()
		}
	}()

	t.Cleanup(func() { b.Close() })
	return ln.Addr().String()
}

// sendRequest is a minimal synchronous test client: opens a fresh
// connection, writes one frame, reads the response frame, and closes.
func sendRequest(t *testing.T, addr string, apiKey protocol.ApiKey, payload []byte) []byte {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	req := protocol.Frame{ApiKey: apiKey, CorrelationID: 1, Payload: payload}
	if err := protocol.WriteFrame(conn, req); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	return resp.Payload
}

// dialRaw opens a connection for tests that need to manage the frame
// exchange manually (e.g. the zero-copy fetch tests, whose response isn't
// a single Frame).
func dialRaw(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	return conn
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func TestProduceAndFetchOverTCP(t *testing.T) {
	addr := testBroker(t)

	produceReq := protocol.ProduceRequest{
		Topic:     "orders",
		Partition: 0,
		Key:       []byte("user-1"),
		Value:     []byte(`{"item":"widget"}`),
	}
	respPayload := sendRequest(t, addr, protocol.ApiProduce, produceReq.Encode())
	produceResp, err := protocol.DecodeProduceResponse(respPayload)
	if err != nil {
		t.Fatalf("decode produce response: %v", err)
	}
	if produceResp.ErrorCode != protocol.ErrNone {
		t.Fatalf("produce error: %v", produceResp.ErrorCode)
	}
	if produceResp.Offset != 0 {
		t.Fatalf("expected first offset 0, got %d", produceResp.Offset)
	}

	fetchReq := protocol.FetchRequest{Topic: "orders", Partition: 0, Offset: 0, MaxRecords: 10}
	respPayload = sendRequest(t, addr, protocol.ApiFetch, fetchReq.Encode())
	fetchResp, err := protocol.DecodeFetchResponse(respPayload)
	if err != nil {
		t.Fatalf("decode fetch response: %v", err)
	}
	if fetchResp.ErrorCode != protocol.ErrNone {
		t.Fatalf("fetch error: %v", fetchResp.ErrorCode)
	}
	if len(fetchResp.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(fetchResp.Records))
	}
	if string(fetchResp.Records[0].Value) != `{"item":"widget"}` {
		t.Fatalf("unexpected value: %q", fetchResp.Records[0].Value)
	}
}

func TestFetchUnknownTopic(t *testing.T) {
	addr := testBroker(t)
	fetchReq := protocol.FetchRequest{Topic: "nope", Partition: 0, Offset: 0, MaxRecords: 10}
	respPayload := sendRequest(t, addr, protocol.ApiFetch, fetchReq.Encode())
	fetchResp, err := protocol.DecodeFetchResponse(respPayload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if fetchResp.ErrorCode != protocol.ErrUnknownTopic {
		t.Fatalf("expected ErrUnknownTopic, got %v", fetchResp.ErrorCode)
	}
}

func TestCommitAndFetchOffset(t *testing.T) {
	addr := testBroker(t)

	// Produce once so the topic exists.
	produceReq := protocol.ProduceRequest{Topic: "orders", Partition: 0, Key: nil, Value: []byte("v")}
	sendRequest(t, addr, protocol.ApiProduce, produceReq.Encode())

	commitReq := protocol.CommitOffsetRequest{GroupID: "g1", Topic: "orders", Partition: 0, Offset: 5}
	respPayload := sendRequest(t, addr, protocol.ApiCommitOffset, commitReq.Encode())
	commitResp, err := protocol.DecodeCommitOffsetResponse(respPayload)
	if err != nil {
		t.Fatalf("decode commit: %v", err)
	}
	if commitResp.ErrorCode != protocol.ErrNone {
		t.Fatalf("commit error: %v", commitResp.ErrorCode)
	}

	fetchOffReq := protocol.FetchOffsetRequest{GroupID: "g1", Topic: "orders", Partition: 0}
	respPayload = sendRequest(t, addr, protocol.ApiFetchOffset, fetchOffReq.Encode())
	fetchOffResp, err := protocol.DecodeFetchOffsetResponse(respPayload)
	if err != nil {
		t.Fatalf("decode fetch offset: %v", err)
	}
	if fetchOffResp.Offset != 5 {
		t.Fatalf("expected committed offset 5, got %d", fetchOffResp.Offset)
	}

	// Unknown group has never committed -> -1.
	fetchOffReq2 := protocol.FetchOffsetRequest{GroupID: "ghost", Topic: "orders", Partition: 0}
	respPayload = sendRequest(t, addr, protocol.ApiFetchOffset, fetchOffReq2.Encode())
	fetchOffResp2, _ := protocol.DecodeFetchOffsetResponse(respPayload)
	if fetchOffResp2.Offset != -1 {
		t.Fatalf("expected -1 for uncommitted group, got %d", fetchOffResp2.Offset)
	}
}

func TestConsumerGroupJoinSyncHeartbeat(t *testing.T) {
	addr := testBroker(t)

	// Create a 4-partition topic up front via produce to partitions 0-3.
	for i := int32(0); i < 4; i++ {
		req := protocol.ProduceRequest{Topic: "events", Partition: i}
		// This will fail for partitions > 0 since auto-create only makes
		// partition 0; that's fine, we only need the topic to exist so
		// PartitionCount lookups work after an explicit multi-partition
		// CreateTopic in a real deployment. For this test we instead only
		// rely on the group coordinator's own auto-create-on-join (single
		// partition), which is exercised below.
		_ = req
	}

	join1 := protocol.JoinGroupRequest{GroupID: "g1", Topics: []string{"events"}, SessionTimeoutMs: 5000}
	resp1Payload := sendRequest(t, addr, protocol.ApiJoinGroup, join1.Encode())
	resp1, err := protocol.DecodeJoinGroupResponse(resp1Payload)
	if err != nil {
		t.Fatalf("decode join1: %v", err)
	}
	if resp1.ErrorCode != protocol.ErrNone {
		t.Fatalf("join1 error: %v", resp1.ErrorCode)
	}
	if !resp1.IsLeader {
		t.Fatalf("solo joiner should be leader")
	}

	// Leader computes assignment (all partitions to itself since sole member).
	syncReq := protocol.SyncGroupRequest{
		GroupID:      "g1",
		MemberID:     resp1.MemberID,
		GenerationID: resp1.GenerationID,
		Assignments: []protocol.PartitionAssignment{
			{MemberID: resp1.MemberID, Topic: "events", Partitions: []int32{0}},
		},
	}
	syncRespPayload := sendRequest(t, addr, protocol.ApiSyncGroup, syncReq.Encode())
	syncResp, err := protocol.DecodeSyncGroupResponse(syncRespPayload)
	if err != nil {
		t.Fatalf("decode sync: %v", err)
	}
	if syncResp.ErrorCode != protocol.ErrNone {
		t.Fatalf("sync error: %v", syncResp.ErrorCode)
	}
	if len(syncResp.Partitions) != 1 || syncResp.Partitions[0] != 0 {
		t.Fatalf("expected partition [0], got %v", syncResp.Partitions)
	}

	hbReq := protocol.HeartbeatRequest{GroupID: "g1", MemberID: resp1.MemberID, GenerationID: resp1.GenerationID}
	hbRespPayload := sendRequest(t, addr, protocol.ApiHeartbeat, hbReq.Encode())
	hbResp, err := protocol.DecodeHeartbeatResponse(hbRespPayload)
	if err != nil {
		t.Fatalf("decode heartbeat: %v", err)
	}
	if hbResp.ErrorCode != protocol.ErrNone {
		t.Fatalf("heartbeat error: %v", hbResp.ErrorCode)
	}

	leaveReq := protocol.LeaveGroupRequest{GroupID: "g1", MemberID: resp1.MemberID}
	leaveRespPayload := sendRequest(t, addr, protocol.ApiLeaveGroup, leaveReq.Encode())
	leaveResp, err := protocol.DecodeLeaveGroupResponse(leaveRespPayload)
	if err != nil {
		t.Fatalf("decode leave: %v", err)
	}
	if leaveResp.ErrorCode != protocol.ErrNone {
		t.Fatalf("leave error: %v", leaveResp.ErrorCode)
	}
}

func TestMultipleClientsConcurrentProduce(t *testing.T) {
	addr := testBroker(t)

	const n = 50
	done := make(chan struct{}, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			req := protocol.ProduceRequest{Topic: "load", Partition: 0, Value: []byte("x")}
			respPayload := sendRequest(t, addr, protocol.ApiProduce, req.Encode())
			resp, err := protocol.DecodeProduceResponse(respPayload)
			if err != nil {
				t.Errorf("decode: %v", err)
			}
			if resp.ErrorCode != protocol.ErrNone {
				t.Errorf("produce error: %v", resp.ErrorCode)
			}
			done <- struct{}{}
		}(i)
	}
	for i := 0; i < n; i++ {
		<-done
	}

	fetchReq := protocol.FetchRequest{Topic: "load", Partition: 0, Offset: 0, MaxRecords: n + 10}
	respPayload := sendRequest(t, addr, protocol.ApiFetch, fetchReq.Encode())
	fetchResp, err := protocol.DecodeFetchResponse(respPayload)
	if err != nil {
		t.Fatalf("decode fetch: %v", err)
	}
	if len(fetchResp.Records) != n {
		t.Fatalf("expected %d records, got %d", n, len(fetchResp.Records))
	}
}
