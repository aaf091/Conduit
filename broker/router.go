package broker

import (
	"errors"
	"io"
	"log"
	"net"

	"github.com/aaf091/conduit/protocol"
)

// handleConn reads frames from a single client connection in a loop,
// dispatches each to the matching handler, and writes back the response
// frame with the same correlation ID and API key. Frames from the same
// connection are processed sequentially (in arrival order), but the
// correlation ID lets a client pipeline multiple in-flight requests across
// separate connections or reason about ordering itself.
func (b *Broker) handleConn(conn net.Conn) {
	defer conn.Close()
	remote := conn.RemoteAddr()

	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				log.Printf("conn %s: read frame: %v", remote, err)
			}
			return
		}

		if frame.ApiKey == protocol.ApiFetchZeroCopy {
			if err := b.handleFetchZeroCopy(conn, frame); err != nil {
				log.Printf("conn %s: zero-copy fetch: %v", remote, err)
				return
			}
			continue
		}

		respPayload, err := b.dispatch(frame.ApiKey, frame.Payload)
		if err != nil {
			log.Printf("conn %s: dispatch %s: %v", remote, frame.ApiKey, err)
			return
		}

		resp := protocol.Frame{
			ApiKey:        frame.ApiKey,
			CorrelationID: frame.CorrelationID,
			IsResponse:    true,
			Payload:       respPayload,
		}
		if err := protocol.WriteFrame(conn, resp); err != nil {
			log.Printf("conn %s: write frame: %v", remote, err)
			return
		}
	}
}

// dispatch decodes the request payload for the given API key, calls the
// matching handler, and encodes the response. A non-nil error here means
// the frame itself was malformed (not a business-logic error, which is
// instead carried in the response's ErrorCode field).
func (b *Broker) dispatch(apiKey protocol.ApiKey, payload []byte) ([]byte, error) {
	switch apiKey {
	case protocol.ApiProduce:
		req, err := protocol.DecodeProduceRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleProduce(req).Encode(), nil

	case protocol.ApiFetch:
		req, err := protocol.DecodeFetchRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleFetch(req).Encode(), nil

	case protocol.ApiListOffsets:
		req, err := protocol.DecodeListOffsetsRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleListOffsets(req).Encode(), nil

	case protocol.ApiCommitOffset:
		req, err := protocol.DecodeCommitOffsetRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleCommitOffset(req).Encode(), nil

	case protocol.ApiFetchOffset:
		req, err := protocol.DecodeFetchOffsetRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleFetchOffset(req).Encode(), nil

	case protocol.ApiJoinGroup:
		req, err := protocol.DecodeJoinGroupRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleJoinGroup(req).Encode(), nil

	case protocol.ApiSyncGroup:
		req, err := protocol.DecodeSyncGroupRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleSyncGroup(req).Encode(), nil

	case protocol.ApiHeartbeat:
		req, err := protocol.DecodeHeartbeatRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleHeartbeat(req).Encode(), nil

	case protocol.ApiLeaveGroup:
		req, err := protocol.DecodeLeaveGroupRequest(payload)
		if err != nil {
			return nil, err
		}
		return b.handleLeaveGroup(req).Encode(), nil

	default:
		return protocol.ProduceResponse{ErrorCode: protocol.ErrUnknownAPI}.Encode(), nil
	}
}
