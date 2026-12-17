package protocol

// ---- JoinGroup ----

type JoinGroupRequest struct {
	GroupID          string
	MemberID         string // empty on first join; broker assigns one
	Topics           []string
	SessionTimeoutMs int32
}

func (m JoinGroupRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.GroupID)
	w.WriteString(m.MemberID)
	w.WriteStringSlice(m.Topics)
	w.WriteInt32(m.SessionTimeoutMs)
	return w.Bytes()
}

func DecodeJoinGroupRequest(buf []byte) (JoinGroupRequest, error) {
	r := NewReader(buf)
	var m JoinGroupRequest
	var err error
	if m.GroupID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.MemberID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Topics, err = r.ReadStringSlice(); err != nil {
		return m, err
	}
	if m.SessionTimeoutMs, err = r.ReadInt32(); err != nil {
		return m, err
	}
	return m, nil
}

type JoinGroupResponse struct {
	ErrorCode    ErrorCode
	MemberID     string
	GenerationID int32
	IsLeader     bool
	// Members and PartitionCounts are populated only in the response to the
	// elected leader, so it can compute and distribute the partition
	// assignment via SyncGroup. PartitionCounts is parallel to Topics.
	Members         []string
	Topics          []string
	PartitionCounts []int32
}

func (m JoinGroupResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	w.WriteString(m.MemberID)
	w.WriteInt32(m.GenerationID)
	w.WriteBool(m.IsLeader)
	w.WriteStringSlice(m.Members)
	w.WriteStringSlice(m.Topics)
	w.WriteInt32(int32(len(m.PartitionCounts)))
	for _, c := range m.PartitionCounts {
		w.WriteInt32(c)
	}
	return w.Bytes()
}

func DecodeJoinGroupResponse(buf []byte) (JoinGroupResponse, error) {
	r := NewReader(buf)
	var m JoinGroupResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	if m.MemberID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.GenerationID, err = r.ReadInt32(); err != nil {
		return m, err
	}
	if m.IsLeader, err = r.ReadBool(); err != nil {
		return m, err
	}
	if m.Members, err = r.ReadStringSlice(); err != nil {
		return m, err
	}
	if m.Topics, err = r.ReadStringSlice(); err != nil {
		return m, err
	}
	n, err := r.ReadInt32()
	if err != nil {
		return m, err
	}
	m.PartitionCounts = make([]int32, 0, n)
	for i := int32(0); i < n; i++ {
		c, err := r.ReadInt32()
		if err != nil {
			return m, err
		}
		m.PartitionCounts = append(m.PartitionCounts, c)
	}
	return m, nil
}

// ---- SyncGroup ----

// PartitionAssignment maps one group member to the partitions it owns.
type PartitionAssignment struct {
	MemberID   string
	Topic      string
	Partitions []int32
}

type SyncGroupRequest struct {
	GroupID      string
	MemberID     string
	GenerationID int32
	// Assignments is populated only by the leader; other members send an
	// empty slice and receive their assignment back from the broker, which
	// caches whatever the leader submitted.
	Assignments []PartitionAssignment
}

func (m SyncGroupRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.GroupID)
	w.WriteString(m.MemberID)
	w.WriteInt32(m.GenerationID)
	w.WriteInt32(int32(len(m.Assignments)))
	for _, a := range m.Assignments {
		w.WriteString(a.MemberID)
		w.WriteString(a.Topic)
		w.WriteInt32(int32(len(a.Partitions)))
		for _, p := range a.Partitions {
			w.WriteInt32(p)
		}
	}
	return w.Bytes()
}

func DecodeSyncGroupRequest(buf []byte) (SyncGroupRequest, error) {
	r := NewReader(buf)
	var m SyncGroupRequest
	var err error
	if m.GroupID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.MemberID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.GenerationID, err = r.ReadInt32(); err != nil {
		return m, err
	}
	n, err := r.ReadInt32()
	if err != nil {
		return m, err
	}
	m.Assignments = make([]PartitionAssignment, 0, n)
	for i := int32(0); i < n; i++ {
		var a PartitionAssignment
		if a.MemberID, err = r.ReadString(); err != nil {
			return m, err
		}
		if a.Topic, err = r.ReadString(); err != nil {
			return m, err
		}
		pn, err := r.ReadInt32()
		if err != nil {
			return m, err
		}
		a.Partitions = make([]int32, 0, pn)
		for j := int32(0); j < pn; j++ {
			p, err := r.ReadInt32()
			if err != nil {
				return m, err
			}
			a.Partitions = append(a.Partitions, p)
		}
		m.Assignments = append(m.Assignments, a)
	}
	return m, nil
}

type SyncGroupResponse struct {
	ErrorCode  ErrorCode
	Topic      string
	Partitions []int32
}

func (m SyncGroupResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	w.WriteString(m.Topic)
	w.WriteInt32(int32(len(m.Partitions)))
	for _, p := range m.Partitions {
		w.WriteInt32(p)
	}
	return w.Bytes()
}

func DecodeSyncGroupResponse(buf []byte) (SyncGroupResponse, error) {
	r := NewReader(buf)
	var m SyncGroupResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	if m.Topic, err = r.ReadString(); err != nil {
		return m, err
	}
	n, err := r.ReadInt32()
	if err != nil {
		return m, err
	}
	m.Partitions = make([]int32, 0, n)
	for i := int32(0); i < n; i++ {
		p, err := r.ReadInt32()
		if err != nil {
			return m, err
		}
		m.Partitions = append(m.Partitions, p)
	}
	return m, nil
}

// ---- Heartbeat ----

type HeartbeatRequest struct {
	GroupID      string
	MemberID     string
	GenerationID int32
}

func (m HeartbeatRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.GroupID)
	w.WriteString(m.MemberID)
	w.WriteInt32(m.GenerationID)
	return w.Bytes()
}

func DecodeHeartbeatRequest(buf []byte) (HeartbeatRequest, error) {
	r := NewReader(buf)
	var m HeartbeatRequest
	var err error
	if m.GroupID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.MemberID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.GenerationID, err = r.ReadInt32(); err != nil {
		return m, err
	}
	return m, nil
}

type HeartbeatResponse struct {
	ErrorCode ErrorCode
}

func (m HeartbeatResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	return w.Bytes()
}

func DecodeHeartbeatResponse(buf []byte) (HeartbeatResponse, error) {
	r := NewReader(buf)
	var m HeartbeatResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	return m, nil
}

// ---- LeaveGroup ----

type LeaveGroupRequest struct {
	GroupID  string
	MemberID string
}

func (m LeaveGroupRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.GroupID)
	w.WriteString(m.MemberID)
	return w.Bytes()
}

func DecodeLeaveGroupRequest(buf []byte) (LeaveGroupRequest, error) {
	r := NewReader(buf)
	var m LeaveGroupRequest
	var err error
	if m.GroupID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.MemberID, err = r.ReadString(); err != nil {
		return m, err
	}
	return m, nil
}

type LeaveGroupResponse struct {
	ErrorCode ErrorCode
}

func (m LeaveGroupResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	return w.Bytes()
}

func DecodeLeaveGroupResponse(buf []byte) (LeaveGroupResponse, error) {
	r := NewReader(buf)
	var m LeaveGroupResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	return m, nil
}
