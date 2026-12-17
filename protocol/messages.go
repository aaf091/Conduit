package protocol

// ---- Produce ----

type ProduceRequest struct {
	Topic     string
	Partition int32
	Key       []byte
	Value     []byte
}

func (m ProduceRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.Topic)
	w.WriteInt32(m.Partition)
	w.WriteBytes(m.Key)
	w.WriteBytes(m.Value)
	return w.Bytes()
}

func DecodeProduceRequest(buf []byte) (ProduceRequest, error) {
	r := NewReader(buf)
	var m ProduceRequest
	var err error
	if m.Topic, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Partition, err = r.ReadInt32(); err != nil {
		return m, err
	}
	if m.Key, err = r.ReadBytes(); err != nil {
		return m, err
	}
	if m.Value, err = r.ReadBytes(); err != nil {
		return m, err
	}
	return m, nil
}

type ProduceResponse struct {
	ErrorCode ErrorCode
	Partition int32
	Offset    int64
}

func (m ProduceResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	w.WriteInt32(m.Partition)
	w.WriteInt64(m.Offset)
	return w.Bytes()
}

func DecodeProduceResponse(buf []byte) (ProduceResponse, error) {
	r := NewReader(buf)
	var m ProduceResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	if m.Partition, err = r.ReadInt32(); err != nil {
		return m, err
	}
	if m.Offset, err = r.ReadInt64(); err != nil {
		return m, err
	}
	return m, nil
}

// ---- Fetch ----

type FetchRequest struct {
	Topic      string
	Partition  int32
	Offset     int64
	MaxRecords int32
	MaxBytes   int32
}

func (m FetchRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.Topic)
	w.WriteInt32(m.Partition)
	w.WriteInt64(m.Offset)
	w.WriteInt32(m.MaxRecords)
	w.WriteInt32(m.MaxBytes)
	return w.Bytes()
}

func DecodeFetchRequest(buf []byte) (FetchRequest, error) {
	r := NewReader(buf)
	var m FetchRequest
	var err error
	if m.Topic, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Partition, err = r.ReadInt32(); err != nil {
		return m, err
	}
	if m.Offset, err = r.ReadInt64(); err != nil {
		return m, err
	}
	if m.MaxRecords, err = r.ReadInt32(); err != nil {
		return m, err
	}
	if m.MaxBytes, err = r.ReadInt32(); err != nil {
		return m, err
	}
	return m, nil
}

type RecordDTO struct {
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
}

type FetchResponse struct {
	ErrorCode ErrorCode
	Records   []RecordDTO
}

func (m FetchResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	w.WriteInt32(int32(len(m.Records)))
	for _, rec := range m.Records {
		w.WriteInt64(rec.Offset)
		w.WriteInt64(rec.Timestamp)
		w.WriteBytes(rec.Key)
		w.WriteBytes(rec.Value)
	}
	return w.Bytes()
}

func DecodeFetchResponse(buf []byte) (FetchResponse, error) {
	r := NewReader(buf)
	var m FetchResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	n, err := r.ReadInt32()
	if err != nil {
		return m, err
	}
	m.Records = make([]RecordDTO, 0, n)
	for i := int32(0); i < n; i++ {
		var rec RecordDTO
		if rec.Offset, err = r.ReadInt64(); err != nil {
			return m, err
		}
		if rec.Timestamp, err = r.ReadInt64(); err != nil {
			return m, err
		}
		if rec.Key, err = r.ReadBytes(); err != nil {
			return m, err
		}
		if rec.Value, err = r.ReadBytes(); err != nil {
			return m, err
		}
		m.Records = append(m.Records, rec)
	}
	return m, nil
}

// ---- ListOffsets ----

type ListOffsetsRequest struct {
	Topic     string
	Partition int32
}

func (m ListOffsetsRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.Topic)
	w.WriteInt32(m.Partition)
	return w.Bytes()
}

func DecodeListOffsetsRequest(buf []byte) (ListOffsetsRequest, error) {
	r := NewReader(buf)
	var m ListOffsetsRequest
	var err error
	if m.Topic, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Partition, err = r.ReadInt32(); err != nil {
		return m, err
	}
	return m, nil
}

type ListOffsetsResponse struct {
	ErrorCode    ErrorCode
	OldestOffset int64
	NextOffset   int64
}

func (m ListOffsetsResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	w.WriteInt64(m.OldestOffset)
	w.WriteInt64(m.NextOffset)
	return w.Bytes()
}

func DecodeListOffsetsResponse(buf []byte) (ListOffsetsResponse, error) {
	r := NewReader(buf)
	var m ListOffsetsResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	if m.OldestOffset, err = r.ReadInt64(); err != nil {
		return m, err
	}
	if m.NextOffset, err = r.ReadInt64(); err != nil {
		return m, err
	}
	return m, nil
}

// ---- CommitOffset / FetchOffset ----

type CommitOffsetRequest struct {
	GroupID   string
	Topic     string
	Partition int32
	Offset    int64
}

func (m CommitOffsetRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.GroupID)
	w.WriteString(m.Topic)
	w.WriteInt32(m.Partition)
	w.WriteInt64(m.Offset)
	return w.Bytes()
}

func DecodeCommitOffsetRequest(buf []byte) (CommitOffsetRequest, error) {
	r := NewReader(buf)
	var m CommitOffsetRequest
	var err error
	if m.GroupID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Topic, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Partition, err = r.ReadInt32(); err != nil {
		return m, err
	}
	if m.Offset, err = r.ReadInt64(); err != nil {
		return m, err
	}
	return m, nil
}

type CommitOffsetResponse struct {
	ErrorCode ErrorCode
}

func (m CommitOffsetResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	return w.Bytes()
}

func DecodeCommitOffsetResponse(buf []byte) (CommitOffsetResponse, error) {
	r := NewReader(buf)
	var m CommitOffsetResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	return m, nil
}

type FetchOffsetRequest struct {
	GroupID   string
	Topic     string
	Partition int32
}

func (m FetchOffsetRequest) Encode() []byte {
	w := NewWriter()
	w.WriteString(m.GroupID)
	w.WriteString(m.Topic)
	w.WriteInt32(m.Partition)
	return w.Bytes()
}

func DecodeFetchOffsetRequest(buf []byte) (FetchOffsetRequest, error) {
	r := NewReader(buf)
	var m FetchOffsetRequest
	var err error
	if m.GroupID, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Topic, err = r.ReadString(); err != nil {
		return m, err
	}
	if m.Partition, err = r.ReadInt32(); err != nil {
		return m, err
	}
	return m, nil
}

type FetchOffsetResponse struct {
	ErrorCode ErrorCode
	Offset    int64 // -1 if no committed offset exists
}

func (m FetchOffsetResponse) Encode() []byte {
	w := NewWriter()
	w.WriteUint16(uint16(m.ErrorCode))
	w.WriteInt64(m.Offset)
	return w.Bytes()
}

func DecodeFetchOffsetResponse(buf []byte) (FetchOffsetResponse, error) {
	r := NewReader(buf)
	var m FetchOffsetResponse
	code, err := r.ReadUint16()
	if err != nil {
		return m, err
	}
	m.ErrorCode = ErrorCode(code)
	if m.Offset, err = r.ReadInt64(); err != nil {
		return m, err
	}
	return m, nil
}
