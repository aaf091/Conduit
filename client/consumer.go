package client

import (
	"fmt"
	"time"

	"github.com/aaf091/conduit/protocol"
)

// Message is a record delivered to a consumer, with its source partition
// attached (useful for GroupConsumer, which may read multiple partitions).
type Message struct {
	Partition int32
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
}

// ConsumerConfig configures a low-level, single-partition Consumer.
type ConsumerConfig struct {
	Addr           string
	Topic          string
	Partition      int32
	DialTimeout    time.Duration
	RequestTimeout time.Duration
}

func (c ConsumerConfig) withDefaults() ConsumerConfig {
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	return c
}

// Consumer reads records from a single topic-partition at a caller-managed
// offset. It does not participate in group coordination — see
// GroupConsumer for that.
type Consumer struct {
	cfg ConsumerConfig
	c   *conn
}

func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	cfg = cfg.withDefaults()
	c, err := dial(cfg.Addr, cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	return &Consumer{cfg: cfg, c: c}, nil
}

// Poll fetches up to maxRecords starting at offset (inclusive).
func (c *Consumer) Poll(offset int64, maxRecords int) ([]Message, error) {
	req := protocol.FetchRequest{
		Topic:      c.cfg.Topic,
		Partition:  c.cfg.Partition,
		Offset:     offset,
		MaxRecords: int32(maxRecords),
	}
	respPayload, err := c.c.roundTrip(protocol.ApiFetch, req.Encode(), c.cfg.RequestTimeout)
	if err != nil {
		return nil, err
	}
	resp, err := protocol.DecodeFetchResponse(respPayload)
	if err != nil {
		return nil, err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return nil, resp.ErrorCode
	}
	out := make([]Message, 0, len(resp.Records))
	for _, r := range resp.Records {
		out = append(out, Message{
			Partition: c.cfg.Partition,
			Offset:    r.Offset,
			Timestamp: time.Unix(0, r.Timestamp),
			Key:       r.Key,
			Value:     r.Value,
		})
	}
	return out, nil
}

// PollZeroCopy is like Poll, but uses ApiFetchZeroCopy so the broker
// streams raw on-disk record bytes via sendfile(2) instead of copying them
// through an intermediate Go buffer server-side. Falls back transparently
// is not automatic — if ErrorCode indicates the range couldn't be served
// zero-copy (e.g. it spans a segment boundary), callers should retry with
// Poll instead.
func (c *Consumer) PollZeroCopy(offset int64, maxRecords int) ([]Message, error) {
	req := protocol.FetchRequest{
		Topic:      c.cfg.Topic,
		Partition:  c.cfg.Partition,
		Offset:     offset,
		MaxRecords: int32(maxRecords),
	}
	headerPayload, raw, _, err := c.c.zeroCopyRoundTrip(protocol.ApiFetchZeroCopy, req.Encode(), c.cfg.RequestTimeout)
	if err != nil {
		return nil, err
	}
	hdr, err := protocol.DecodeZeroCopyFetchHeader(headerPayload)
	if err != nil {
		return nil, err
	}
	if hdr.ErrorCode != protocol.ErrNone {
		return nil, hdr.ErrorCode
	}

	out := make([]Message, 0, hdr.Count)
	pos := 0
	for pos < len(raw) {
		rec, n, err := protocol.DecodeRawRecord(raw[pos:])
		if err != nil {
			return out, err
		}
		out = append(out, Message{
			Partition: c.cfg.Partition,
			Offset:    rec.Offset,
			Timestamp: time.Unix(0, rec.Timestamp),
			Key:       rec.Key,
			Value:     rec.Value,
		})
		pos += n
	}
	return out, nil
}

func (c *Consumer) Close() error { return c.c.Close() }

// ---- Group consumer ----

// GroupConsumerConfig configures a GroupConsumer.
type GroupConsumerConfig struct {
	Addr              string
	GroupID           string
	Topics            []string
	SessionTimeoutMs  int32
	HeartbeatInterval time.Duration
	DialTimeout       time.Duration
	RequestTimeout    time.Duration
}

func (c GroupConsumerConfig) withDefaults() GroupConsumerConfig {
	if c.SessionTimeoutMs <= 0 {
		c.SessionTimeoutMs = 30000
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 3 * time.Second
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	return c
}

// GroupConsumer participates in consumer group rebalancing: it joins the
// group, and if elected leader computes a round-robin assignment across
// members and topic-partitions and submits it via SyncGroup; every member
// (leader included) then fetches only its assigned partitions.
type GroupConsumer struct {
	cfg      GroupConsumerConfig
	c        *conn
	memberID string
	genID    int32
	assigned []assignedPartition

	stopHeartbeat chan struct{}
}

type assignedPartition struct {
	Topic     string
	Partition int32
}

func NewGroupConsumer(cfg GroupConsumerConfig) (*GroupConsumer, error) {
	cfg = cfg.withDefaults()
	c, err := dial(cfg.Addr, cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	return &GroupConsumer{cfg: cfg, c: c}, nil
}

// Join performs JoinGroup followed by SyncGroup, populating g.assigned
// with this member's partitions. If elected leader, it computes a
// round-robin assignment over all current members for every subscribed
// topic.
func (g *GroupConsumer) Join() error {
	req := protocol.JoinGroupRequest{
		GroupID:          g.cfg.GroupID,
		MemberID:         g.memberID, // empty on first join
		Topics:           g.cfg.Topics,
		SessionTimeoutMs: g.cfg.SessionTimeoutMs,
	}
	respPayload, err := g.c.roundTrip(protocol.ApiJoinGroup, req.Encode(), g.cfg.RequestTimeout)
	if err != nil {
		return err
	}
	resp, err := protocol.DecodeJoinGroupResponse(respPayload)
	if err != nil {
		return err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return resp.ErrorCode
	}
	g.memberID = resp.MemberID
	g.genID = resp.GenerationID

	var syncReq protocol.SyncGroupRequest
	syncReq.GroupID = g.cfg.GroupID
	syncReq.MemberID = g.memberID
	syncReq.GenerationID = g.genID

	if resp.IsLeader {
		syncReq.Assignments = roundRobinAssign(resp.Members, resp.Topics, resp.PartitionCounts)
	}

	syncRespPayload, err := g.c.roundTrip(protocol.ApiSyncGroup, syncReq.Encode(), g.cfg.RequestTimeout)
	if err != nil {
		return err
	}
	syncResp, err := protocol.DecodeSyncGroupResponse(syncRespPayload)
	if err != nil {
		return err
	}
	// A follower may need to retry a few times if it synced before the
	// leader submitted assignments for this generation. This is a quick,
	// bounded smoothing retry for the common case where the leader's own
	// resync is only a beat behind; callers driving a multi-process
	// rebalance (see GroupConsumer docs) should be prepared to call Join
	// again themselves if this still comes back ErrRebalanceInProgress.
	for attempt := 0; syncResp.ErrorCode == protocol.ErrRebalanceInProgress && attempt < 3; attempt++ {
		time.Sleep(20 * time.Millisecond)
		syncRespPayload, err = g.c.roundTrip(protocol.ApiSyncGroup, syncReq.Encode(), g.cfg.RequestTimeout)
		if err != nil {
			return err
		}
		syncResp, err = protocol.DecodeSyncGroupResponse(syncRespPayload)
		if err != nil {
			return err
		}
	}
	if syncResp.ErrorCode != protocol.ErrNone {
		return syncResp.ErrorCode
	}

	g.assigned = g.assigned[:0]
	for _, p := range syncResp.Partitions {
		g.assigned = append(g.assigned, assignedPartition{Topic: syncResp.Topic, Partition: p})
	}
	return nil
}

// roundRobinAssign spreads every (topic, partition) pair across members in
// round-robin order. Called client-side by whichever member is elected
// leader.
func roundRobinAssign(members []string, topics []string, partitionCounts []int32) []protocol.PartitionAssignment {
	perMember := make(map[string]map[string][]int32) // member -> topic -> partitions
	for _, m := range members {
		perMember[m] = make(map[string][]int32)
	}

	memberIdx := 0
	for ti, topic := range topics {
		count := int32(0)
		if ti < len(partitionCounts) {
			count = partitionCounts[ti]
		}
		for p := int32(0); p < count; p++ {
			m := members[memberIdx%len(members)]
			perMember[m][topic] = append(perMember[m][topic], p)
			memberIdx++
		}
	}

	var out []protocol.PartitionAssignment
	for _, m := range members {
		for topic, parts := range perMember[m] {
			out = append(out, protocol.PartitionAssignment{MemberID: m, Topic: topic, Partitions: parts})
		}
	}
	return out
}

// Assignment returns this member's currently assigned (topic, partition) pairs.
func (g *GroupConsumer) Assignment() []assignedPartition {
	return g.assigned
}

// FetchAssigned polls every assigned partition once, starting from
// startOffset for each (callers typically pass the last committed offset
// + 1, obtained via FetchCommittedOffset).
func (g *GroupConsumer) FetchAssigned(offsets map[string]int64, maxRecordsPerPartition int) ([]Message, error) {
	var out []Message
	for _, ap := range g.assigned {
		key := fmt.Sprintf("%s/%d", ap.Topic, ap.Partition)
		offset := offsets[key]
		req := protocol.FetchRequest{
			Topic:      ap.Topic,
			Partition:  ap.Partition,
			Offset:     offset,
			MaxRecords: int32(maxRecordsPerPartition),
		}
		respPayload, err := g.c.roundTrip(protocol.ApiFetch, req.Encode(), g.cfg.RequestTimeout)
		if err != nil {
			return out, err
		}
		resp, err := protocol.DecodeFetchResponse(respPayload)
		if err != nil {
			return out, err
		}
		if resp.ErrorCode != protocol.ErrNone {
			continue
		}
		for _, r := range resp.Records {
			out = append(out, Message{
				Partition: ap.Partition,
				Offset:    r.Offset,
				Timestamp: time.Unix(0, r.Timestamp),
				Key:       r.Key,
				Value:     r.Value,
			})
		}
	}
	return out, nil
}

// CommitOffset commits offset (the next offset to read) for one partition.
func (g *GroupConsumer) CommitOffset(topic string, partition int32, offset int64) error {
	req := protocol.CommitOffsetRequest{GroupID: g.cfg.GroupID, Topic: topic, Partition: partition, Offset: offset}
	respPayload, err := g.c.roundTrip(protocol.ApiCommitOffset, req.Encode(), g.cfg.RequestTimeout)
	if err != nil {
		return err
	}
	resp, err := protocol.DecodeCommitOffsetResponse(respPayload)
	if err != nil {
		return err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return resp.ErrorCode
	}
	return nil
}

// FetchCommittedOffset returns the last committed offset for one
// partition, or -1 if none has ever been committed.
func (g *GroupConsumer) FetchCommittedOffset(topic string, partition int32) (int64, error) {
	req := protocol.FetchOffsetRequest{GroupID: g.cfg.GroupID, Topic: topic, Partition: partition}
	respPayload, err := g.c.roundTrip(protocol.ApiFetchOffset, req.Encode(), g.cfg.RequestTimeout)
	if err != nil {
		return 0, err
	}
	resp, err := protocol.DecodeFetchOffsetResponse(respPayload)
	if err != nil {
		return 0, err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return 0, resp.ErrorCode
	}
	return resp.Offset, nil
}

// Heartbeat sends a single heartbeat. Callers wanting an automatic
// background heartbeat loop should use StartHeartbeatLoop instead.
func (g *GroupConsumer) Heartbeat() error {
	req := protocol.HeartbeatRequest{GroupID: g.cfg.GroupID, MemberID: g.memberID, GenerationID: g.genID}
	respPayload, err := g.c.roundTrip(protocol.ApiHeartbeat, req.Encode(), g.cfg.RequestTimeout)
	if err != nil {
		return err
	}
	resp, err := protocol.DecodeHeartbeatResponse(respPayload)
	if err != nil {
		return err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return resp.ErrorCode
	}
	return nil
}

// StartHeartbeatLoop sends a heartbeat every cfg.HeartbeatInterval in a
// background goroutine until Stop is called. onError is invoked (from the
// background goroutine) whenever a heartbeat fails, typically signaling
// the caller should call Join again to rejoin the group.
func (g *GroupConsumer) StartHeartbeatLoop(onError func(error)) {
	g.stopHeartbeat = make(chan struct{})
	go func() {
		ticker := time.NewTicker(g.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-g.stopHeartbeat:
				return
			case <-ticker.C:
				if err := g.Heartbeat(); err != nil && onError != nil {
					onError(err)
				}
			}
		}
	}()
}

func (g *GroupConsumer) StopHeartbeatLoop() {
	if g.stopHeartbeat != nil {
		close(g.stopHeartbeat)
		g.stopHeartbeat = nil
	}
}

// Leave notifies the broker this member is leaving the group.
func (g *GroupConsumer) Leave() error {
	req := protocol.LeaveGroupRequest{GroupID: g.cfg.GroupID, MemberID: g.memberID}
	respPayload, err := g.c.roundTrip(protocol.ApiLeaveGroup, req.Encode(), g.cfg.RequestTimeout)
	if err != nil {
		return err
	}
	resp, err := protocol.DecodeLeaveGroupResponse(respPayload)
	if err != nil {
		return err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return resp.ErrorCode
	}
	return nil
}

func (g *GroupConsumer) Close() error {
	g.StopHeartbeatLoop()
	return g.c.Close()
}
