package broker

import (
	"time"

	"github.com/aaf091/conduit/group"
	"github.com/aaf091/conduit/partition"
	"github.com/aaf091/conduit/protocol"
)

func (b *Broker) handleProduce(req protocol.ProduceRequest) protocol.ProduceResponse {
	p, ok := b.getPartition(req.Topic, req.Partition)
	if !ok {
		// Auto-create single-partition topics on first produce, matching
		// common "just works" broker ergonomics for demos/dev.
		if req.Partition == 0 {
			if err := b.CreateTopic(req.Topic, b.cfg.DefaultPartitions); err != nil {
				return protocol.ProduceResponse{ErrorCode: protocol.ErrInternal}
			}
			p, ok = b.getPartition(req.Topic, req.Partition)
		}
		if !ok {
			return protocol.ProduceResponse{ErrorCode: protocol.ErrUnknownTopic}
		}
	}

	offset, err := p.Append(req.Key, req.Value)
	if err != nil {
		return protocol.ProduceResponse{ErrorCode: protocol.ErrInternal}
	}
	b.incProduced()

	return protocol.ProduceResponse{
		ErrorCode: protocol.ErrNone,
		Partition: req.Partition,
		Offset:    offset,
	}
}

func (b *Broker) handleFetch(req protocol.FetchRequest) protocol.FetchResponse {
	p, ok := b.getPartition(req.Topic, req.Partition)
	if !ok {
		return protocol.FetchResponse{ErrorCode: protocol.ErrUnknownTopic}
	}

	maxRecords := int(req.MaxRecords)
	if maxRecords <= 0 {
		maxRecords = 100
	}
	recs, err := p.ReadFrom(req.Offset, maxRecords, int(req.MaxBytes))
	if err != nil && len(recs) == 0 {
		if err == partition.ErrOffsetOutOfRange {
			return protocol.FetchResponse{ErrorCode: protocol.ErrOffsetOutOfRange}
		}
		return protocol.FetchResponse{ErrorCode: protocol.ErrInternal}
	}
	b.incFetched(int64(len(recs)))

	dtos := make([]protocol.RecordDTO, 0, len(recs))
	for _, r := range recs {
		dtos = append(dtos, protocol.RecordDTO{
			Offset:    r.Offset,
			Timestamp: r.Timestamp.UnixNano(),
			Key:       r.Key,
			Value:     r.Value,
		})
	}
	return protocol.FetchResponse{ErrorCode: protocol.ErrNone, Records: dtos}
}

func (b *Broker) handleListOffsets(req protocol.ListOffsetsRequest) protocol.ListOffsetsResponse {
	p, ok := b.getPartition(req.Topic, req.Partition)
	if !ok {
		return protocol.ListOffsetsResponse{ErrorCode: protocol.ErrUnknownTopic}
	}
	return protocol.ListOffsetsResponse{
		ErrorCode:    protocol.ErrNone,
		OldestOffset: p.OldestOffset(),
		NextOffset:   p.NextOffset(),
	}
}

func (b *Broker) handleCommitOffset(req protocol.CommitOffsetRequest) protocol.CommitOffsetResponse {
	if _, ok := b.getPartition(req.Topic, req.Partition); !ok {
		return protocol.CommitOffsetResponse{ErrorCode: protocol.ErrUnknownTopic}
	}
	b.commitOffset(req.GroupID, req.Topic, req.Partition, req.Offset)
	return protocol.CommitOffsetResponse{ErrorCode: protocol.ErrNone}
}

func (b *Broker) handleFetchOffset(req protocol.FetchOffsetRequest) protocol.FetchOffsetResponse {
	off := b.fetchCommittedOffset(req.GroupID, req.Topic, req.Partition)
	return protocol.FetchOffsetResponse{ErrorCode: protocol.ErrNone, Offset: off}
}

func (b *Broker) handleJoinGroup(req protocol.JoinGroupRequest) protocol.JoinGroupResponse {
	// Ensure referenced topics exist (auto-create as single partition, same
	// as Produce) so PartitionCount lookups during leader election succeed.
	for _, t := range req.Topics {
		if _, ok := b.PartitionCount(t); !ok {
			b.CreateTopic(t, b.cfg.DefaultPartitions)
		}
	}

	res, err := b.coord.Join(req.GroupID, req.MemberID, req.Topics, req.SessionTimeoutMs, time.Now())
	if err != nil {
		return protocol.JoinGroupResponse{ErrorCode: protocol.ErrInternal}
	}
	return protocol.JoinGroupResponse{
		ErrorCode:       protocol.ErrNone,
		MemberID:        res.MemberID,
		GenerationID:    res.GenerationID,
		IsLeader:        res.IsLeader,
		Members:         res.Members,
		Topics:          res.Topics,
		PartitionCounts: res.PartitionCounts,
	}
}

func (b *Broker) handleSyncGroup(req protocol.SyncGroupRequest) protocol.SyncGroupResponse {
	assignments := make(map[string]struct {
		Topic      string
		Partitions []int32
	}, len(req.Assignments))
	for _, a := range req.Assignments {
		assignments[a.MemberID] = struct {
			Topic      string
			Partitions []int32
		}{Topic: a.Topic, Partitions: a.Partitions}
	}

	res, err := b.coord.Sync(req.GroupID, req.MemberID, req.GenerationID, assignments)
	if err != nil {
		return protocol.SyncGroupResponse{ErrorCode: syncErrorCode(err)}
	}
	return protocol.SyncGroupResponse{
		ErrorCode:  protocol.ErrNone,
		Topic:      res.Topic,
		Partitions: res.Partitions,
	}
}

func (b *Broker) handleHeartbeat(req protocol.HeartbeatRequest) protocol.HeartbeatResponse {
	err := b.coord.Heartbeat(req.GroupID, req.MemberID, req.GenerationID, time.Now())
	if err != nil {
		return protocol.HeartbeatResponse{ErrorCode: syncErrorCode(err)}
	}
	return protocol.HeartbeatResponse{ErrorCode: protocol.ErrNone}
}

func (b *Broker) handleLeaveGroup(req protocol.LeaveGroupRequest) protocol.LeaveGroupResponse {
	err := b.coord.Leave(req.GroupID, req.MemberID)
	if err != nil {
		return protocol.LeaveGroupResponse{ErrorCode: syncErrorCode(err)}
	}
	return protocol.LeaveGroupResponse{ErrorCode: protocol.ErrNone}
}

// syncErrorCode maps group package sentinel errors to wire error codes.
func syncErrorCode(err error) protocol.ErrorCode {
	switch err {
	case group.ErrUnknownGroup:
		return protocol.ErrUnknownGroup
	case group.ErrUnknownMember:
		return protocol.ErrUnknownMember
	case group.ErrIllegalGeneration:
		return protocol.ErrIllegalGeneration
	case group.ErrRebalanceInProgress:
		return protocol.ErrRebalanceInProgress
	case group.ErrNotLeader:
		return protocol.ErrNotLeader
	default:
		return protocol.ErrInternal
	}
}
