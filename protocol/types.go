package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

// API keys identify which request/response payload a frame carries.
type ApiKey uint16

const (
	ApiProduce      ApiKey = 0
	ApiFetch        ApiKey = 1
	ApiListOffsets  ApiKey = 2
	ApiCommitOffset ApiKey = 3
	ApiFetchOffset  ApiKey = 4
	ApiJoinGroup    ApiKey = 5
	ApiSyncGroup    ApiKey = 6
	ApiHeartbeat    ApiKey = 7
	ApiLeaveGroup   ApiKey = 8
)

func (k ApiKey) String() string {
	switch k {
	case ApiProduce:
		return "Produce"
	case ApiFetch:
		return "Fetch"
	case ApiListOffsets:
		return "ListOffsets"
	case ApiCommitOffset:
		return "CommitOffset"
	case ApiFetchOffset:
		return "FetchOffset"
	case ApiJoinGroup:
		return "JoinGroup"
	case ApiSyncGroup:
		return "SyncGroup"
	case ApiHeartbeat:
		return "Heartbeat"
	case ApiLeaveGroup:
		return "LeaveGroup"
	case ApiFetchZeroCopy:
		return "FetchZeroCopy"
	default:
		return fmt.Sprintf("Unknown(%d)", uint16(k))
	}
}

// ErrorCode is a wire-level error code returned in responses.
type ErrorCode uint16

const (
	ErrNone                ErrorCode = 0
	ErrUnknownTopic        ErrorCode = 1
	ErrOffsetOutOfRange    ErrorCode = 2
	ErrUnknownAPI          ErrorCode = 3
	ErrInternal            ErrorCode = 4
	ErrUnknownGroup        ErrorCode = 5
	ErrRebalanceInProgress ErrorCode = 6
	ErrIllegalGeneration   ErrorCode = 7
	ErrUnknownMember       ErrorCode = 8
	ErrNotLeader           ErrorCode = 9
)

func (e ErrorCode) Error() string {
	switch e {
	case ErrNone:
		return "no error"
	case ErrUnknownTopic:
		return "unknown topic"
	case ErrOffsetOutOfRange:
		return "offset out of range"
	case ErrUnknownAPI:
		return "unknown api key"
	case ErrInternal:
		return "internal broker error"
	case ErrUnknownGroup:
		return "unknown consumer group"
	case ErrRebalanceInProgress:
		return "rebalance in progress"
	case ErrIllegalGeneration:
		return "illegal generation id"
	case ErrUnknownMember:
		return "unknown group member"
	case ErrNotLeader:
		return "not group leader"
	default:
		return fmt.Sprintf("unknown error code %d", uint16(e))
	}
}

// MaxFrameSize guards against unbounded allocation from a corrupt or
// malicious length prefix.
const MaxFrameSize = 64 * 1024 * 1024 // 64 MiB

// Frame is one length-prefixed message on the wire:
//
//	4 bytes  frame length (bytes that follow, i.e. everything below)
//	2 bytes  api key
//	4 bytes  correlation id (echoed back by the broker for async multiplexing)
//	1 byte   is-response flag (0 = request, 1 = response)
//	N bytes  payload (api-specific)
type Frame struct {
	ApiKey        ApiKey
	CorrelationID uint32
	IsResponse    bool
	Payload       []byte
}

// WriteFrame serializes and writes a frame to w.
func WriteFrame(w io.Writer, f Frame) error {
	head := make([]byte, 4+2+4+1)
	bodyLen := 2 + 4 + 1 + len(f.Payload)
	binary.BigEndian.PutUint32(head[0:4], uint32(bodyLen))
	binary.BigEndian.PutUint16(head[4:6], uint16(f.ApiKey))
	binary.BigEndian.PutUint32(head[6:10], f.CorrelationID)
	if f.IsResponse {
		head[10] = 1
	}
	if _, err := w.Write(head); err != nil {
		return err
	}
	if len(f.Payload) > 0 {
		if _, err := w.Write(f.Payload); err != nil {
			return err
		}
	}
	return nil
}

// ReadFrame reads and deserializes one frame from r.
func ReadFrame(r io.Reader) (Frame, error) {
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(r, lenBuf); err != nil {
		return Frame{}, err
	}
	bodyLen := binary.BigEndian.Uint32(lenBuf)
	if bodyLen < 7 || bodyLen > MaxFrameSize {
		return Frame{}, fmt.Errorf("protocol: invalid frame length %d", bodyLen)
	}
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(r, body); err != nil {
		return Frame{}, err
	}

	apiKey := ApiKey(binary.BigEndian.Uint16(body[0:2]))
	corrID := binary.BigEndian.Uint32(body[2:6])
	isResp := body[6] != 0
	payload := body[7:]

	return Frame{
		ApiKey:        apiKey,
		CorrelationID: corrID,
		IsResponse:    isResp,
		Payload:       payload,
	}, nil
}
