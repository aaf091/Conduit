package protocol

import (
	"bytes"
	"reflect"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	f := Frame{
		ApiKey:        ApiProduce,
		CorrelationID: 42,
		IsResponse:    false,
		Payload:       []byte("hello world"),
	}
	if err := WriteFrame(&buf, f); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if got.ApiKey != f.ApiKey || got.CorrelationID != f.CorrelationID || got.IsResponse != f.IsResponse {
		t.Fatalf("frame header mismatch: got %+v want %+v", got, f)
	}
	if !bytes.Equal(got.Payload, f.Payload) {
		t.Fatalf("payload mismatch: got %q want %q", got.Payload, f.Payload)
	}
}

func TestFrameMultiplexing(t *testing.T) {
	var buf bytes.Buffer
	frames := []Frame{
		{ApiKey: ApiProduce, CorrelationID: 1, Payload: []byte("a")},
		{ApiKey: ApiFetch, CorrelationID: 2, Payload: []byte("bb")},
		{ApiKey: ApiHeartbeat, CorrelationID: 3, Payload: nil},
	}
	for _, f := range frames {
		if err := WriteFrame(&buf, f); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	for _, want := range frames {
		got, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if got.CorrelationID != want.CorrelationID || got.ApiKey != want.ApiKey {
			t.Fatalf("got %+v want %+v", got, want)
		}
	}
}

func TestProduceRequestRoundTrip(t *testing.T) {
	req := ProduceRequest{
		Topic:     "orders",
		Partition: 3,
		Key:       []byte("user-42"),
		Value:     []byte(`{"item":"laptop"}`),
	}
	got, err := DecodeProduceRequest(req.Encode())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(req, got) {
		t.Fatalf("mismatch: got %+v want %+v", got, req)
	}
}

func TestProduceRequestNilKey(t *testing.T) {
	req := ProduceRequest{Topic: "t", Partition: 0, Key: nil, Value: []byte("v")}
	got, err := DecodeProduceRequest(req.Encode())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Key != nil {
		t.Fatalf("expected nil key, got %q", got.Key)
	}
}

func TestFetchResponseRoundTrip(t *testing.T) {
	resp := FetchResponse{
		ErrorCode: ErrNone,
		Records: []RecordDTO{
			{Offset: 0, Timestamp: 1000, Key: []byte("k1"), Value: []byte("v1")},
			{Offset: 1, Timestamp: 2000, Key: nil, Value: []byte("v2")},
		},
	}
	got, err := DecodeFetchResponse(resp.Encode())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(resp, got) {
		t.Fatalf("mismatch: got %+v want %+v", got, resp)
	}
}

func TestJoinGroupRoundTrip(t *testing.T) {
	req := JoinGroupRequest{
		GroupID:          "g1",
		MemberID:         "",
		Topics:           []string{"orders", "payments"},
		SessionTimeoutMs: 30000,
	}
	got, err := DecodeJoinGroupRequest(req.Encode())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(req, got) {
		t.Fatalf("mismatch: got %+v want %+v", got, req)
	}

	resp := JoinGroupResponse{
		ErrorCode:       ErrNone,
		MemberID:        "member-1",
		GenerationID:    5,
		IsLeader:        true,
		Members:         []string{"member-1", "member-2"},
		Topics:          []string{"orders"},
		PartitionCounts: []int32{4},
	}
	gotResp, err := DecodeJoinGroupResponse(resp.Encode())
	if err != nil {
		t.Fatalf("decode resp: %v", err)
	}
	if !reflect.DeepEqual(resp, gotResp) {
		t.Fatalf("mismatch: got %+v want %+v", gotResp, resp)
	}
}

func TestSyncGroupRoundTrip(t *testing.T) {
	req := SyncGroupRequest{
		GroupID:      "g1",
		MemberID:     "member-1",
		GenerationID: 5,
		Assignments: []PartitionAssignment{
			{MemberID: "member-1", Topic: "orders", Partitions: []int32{0, 1}},
			{MemberID: "member-2", Topic: "orders", Partitions: []int32{2, 3}},
		},
	}
	got, err := DecodeSyncGroupRequest(req.Encode())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(req, got) {
		t.Fatalf("mismatch: got %+v want %+v", got, req)
	}
}

func TestTruncatedPayloadErrors(t *testing.T) {
	req := ProduceRequest{Topic: "t", Partition: 1, Key: []byte("k"), Value: []byte("v")}
	full := req.Encode()
	for cut := 0; cut < len(full); cut++ {
		if _, err := DecodeProduceRequest(full[:cut]); err == nil {
			t.Fatalf("expected error decoding truncated buffer of length %d", cut)
		}
	}
}
