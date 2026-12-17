package client

import (
	"errors"
	"hash/fnv"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/aaf091/conduit/protocol"
)

// ProducerConfig configures a Producer.
type ProducerConfig struct {
	Addr           string
	Topic          string
	NumPartitions  int32 // partitions to hash keys across; must match the broker's topic config
	DialTimeout    time.Duration
	RequestTimeout time.Duration
	Retry          RetryPolicy
}

func (c ProducerConfig) withDefaults() ProducerConfig {
	if c.NumPartitions <= 0 {
		c.NumPartitions = 1
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	if c.Retry.MaxAttempts <= 0 {
		c.Retry = defaultRetryPolicy()
	}
	return c
}

// Producer sends records to a single topic, choosing a partition per
// record by hashing the key (or round-robining when the key is nil), and
// retrying transient network failures with exponential backoff.
//
// Note on delivery semantics: this is an *at-least-once* producer, not a
// strictly idempotent one. A retry after a network blip that occurred
// after the broker durably appended the record (but before the ack made
// it back) can result in a duplicate. True idempotent/exactly-once
// production requires broker-side producer-ID + sequence-number dedup,
// which is out of scope for the single-broker v1 design (see README
// non-goals) — callers that need exactly-once semantics should key
// records so downstream consumers can dedup, e.g. using a UUID or natural
// business key as the record key.
type Producer struct {
	cfg  ProducerConfig
	c    *conn
	rrCt uint32
}

// NewProducer dials the broker and returns a ready-to-use Producer.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	cfg = cfg.withDefaults()
	c, err := dial(cfg.Addr, cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	return &Producer{cfg: cfg, c: c}, nil
}

func (p *Producer) partitionFor(key []byte) int32 {
	if key == nil {
		n := atomic.AddUint32(&p.rrCt, 1)
		return int32(n % uint32(p.cfg.NumPartitions))
	}
	h := fnv.New32a()
	h.Write(key)
	return int32(h.Sum32() % uint32(p.cfg.NumPartitions))
}

// Result is the outcome of producing one record.
type Result struct {
	Partition int32
	Offset    int64
}

// Produce sends one record, retrying on transient network errors.
func (p *Producer) Produce(key, value []byte) (Result, error) {
	partition := p.partitionFor(key)
	return p.ProduceToPartition(partition, key, value)
}

// ProduceToPartition sends one record to an explicit partition, bypassing
// key-based routing.
func (p *Producer) ProduceToPartition(partition int32, key, value []byte) (Result, error) {
	req := protocol.ProduceRequest{Topic: p.cfg.Topic, Partition: partition, Key: key, Value: value}
	payload := req.Encode()

	return withRetry(p.cfg.Retry, isRetryableNetErr, func() (Result, error) {
		respPayload, err := p.c.roundTrip(protocol.ApiProduce, payload, p.cfg.RequestTimeout)
		if err != nil {
			if reconnErr := p.reconnect(); reconnErr != nil {
				return Result{}, err
			}
			return Result{}, err
		}
		resp, err := protocol.DecodeProduceResponse(respPayload)
		if err != nil {
			return Result{}, err
		}
		if resp.ErrorCode != protocol.ErrNone {
			return Result{}, resp.ErrorCode
		}
		return Result{Partition: resp.Partition, Offset: resp.Offset}, nil
	})
}

// ProduceBatch sends a slice of key/value pairs sequentially over the same
// connection, returning results in the same order. It stops at the first
// unretryable error.
func (p *Producer) ProduceBatch(records []KV) ([]Result, error) {
	results := make([]Result, 0, len(records))
	for _, r := range records {
		res, err := p.Produce(r.Key, r.Value)
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

// KV is a key/value pair for batch production.
type KV struct {
	Key   []byte
	Value []byte
}

func (p *Producer) reconnect() error {
	p.c.Close()
	nc, err := dial(p.cfg.Addr, p.cfg.DialTimeout)
	if err != nil {
		return err
	}
	p.c = nc
	return nil
}

func (p *Producer) Close() error {
	return p.c.Close()
}

func isRetryableNetErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return netErr.Timeout()
	}
	// protocol.ErrorCode business errors (e.g. ErrUnknownTopic) are not
	// retryable — retrying won't make the topic exist.
	return false
}
