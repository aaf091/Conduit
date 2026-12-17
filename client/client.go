// Package client is Conduit's Go client library: a Producer for writing
// records with retry/backoff, and both a low-level partition Consumer and
// a higher-level GroupConsumer that participates in consumer group
// rebalancing.
package client

import (
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aaf091/conduit/protocol"
)

// conn wraps a single TCP connection to a broker. All requests over one
// conn are serialized with a mutex: Conduit's broker processes frames on a
// connection strictly in order, so pipelining without a demux layer would
// deadlock waiting for the wrong response. Applications that want
// concurrency should use multiple conns (which Producer does internally
// via connection-per-goroutine-caller is avoided; instead callers should
// construct multiple Producers/Consumers for parallelism).
type conn struct {
	mu     sync.Mutex
	nc     net.Conn
	corrID uint32
}

func dial(addr string, dialTimeout time.Duration) (*conn, error) {
	nc, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	return &conn{nc: nc}, nil
}

func (c *conn) roundTrip(apiKey protocol.ApiKey, payload []byte, timeout time.Duration) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	id := atomic.AddUint32(&c.corrID, 1)
	req := protocol.Frame{ApiKey: apiKey, CorrelationID: id, Payload: payload}

	if timeout > 0 {
		c.nc.SetWriteDeadline(time.Now().Add(timeout))
	}
	if err := protocol.WriteFrame(c.nc, req); err != nil {
		return nil, fmt.Errorf("client: write %s: %w", apiKey, err)
	}

	if timeout > 0 {
		c.nc.SetReadDeadline(time.Now().Add(timeout))
	}
	resp, err := protocol.ReadFrame(c.nc)
	if err != nil {
		return nil, fmt.Errorf("client: read %s response: %w", apiKey, err)
	}
	if resp.CorrelationID != id {
		return nil, fmt.Errorf("client: correlation id mismatch: sent %d got %d", id, resp.CorrelationID)
	}
	return resp.Payload, nil
}

// zeroCopyRoundTrip sends a request frame for an API that responds with a
// small header frame followed by a raw (non-framed) byte payload of
// exactly headerBytes length — the pattern ApiFetchZeroCopy uses. It
// returns the decoded header payload and the raw bytes that followed.
func (c *conn) zeroCopyRoundTrip(apiKey protocol.ApiKey, payload []byte, timeout time.Duration) (headerPayload []byte, raw []byte, totalBytes int64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	id := atomic.AddUint32(&c.corrID, 1)
	req := protocol.Frame{ApiKey: apiKey, CorrelationID: id, Payload: payload}

	if timeout > 0 {
		c.nc.SetWriteDeadline(time.Now().Add(timeout))
	}
	if err := protocol.WriteFrame(c.nc, req); err != nil {
		return nil, nil, 0, fmt.Errorf("client: write %s: %w", apiKey, err)
	}

	if timeout > 0 {
		c.nc.SetReadDeadline(time.Now().Add(timeout))
	}
	headerFrame, err := protocol.ReadFrame(c.nc)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("client: read %s header: %w", apiKey, err)
	}

	hdr, err := protocol.DecodeZeroCopyFetchHeader(headerFrame.Payload)
	if err != nil {
		return nil, nil, 0, err
	}
	if hdr.ErrorCode != protocol.ErrNone || hdr.TotalBytes == 0 {
		return headerFrame.Payload, nil, hdr.TotalBytes, nil
	}

	raw = make([]byte, hdr.TotalBytes)
	if timeout > 0 {
		c.nc.SetReadDeadline(time.Now().Add(timeout))
	}
	if _, err := io.ReadFull(c.nc, raw); err != nil {
		return nil, nil, 0, fmt.Errorf("client: read %s raw payload: %w", apiKey, err)
	}
	return headerFrame.Payload, raw, hdr.TotalBytes, nil
}

func (c *conn) Close() error {
	return c.nc.Close()
}

// RetryPolicy configures retry/backoff for transient failures.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

func defaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 5, BaseDelay: 50 * time.Millisecond, MaxDelay: 2 * time.Second}
}

func (r RetryPolicy) backoff(attempt int) time.Duration {
	d := r.BaseDelay << attempt // exponential
	if d > r.MaxDelay || d <= 0 {
		d = r.MaxDelay
	}
	return d
}

func withRetry[T any](policy RetryPolicy, isRetryable func(error) bool, fn func() (T, error)) (T, error) {
	var zero T
	var lastErr error
	for attempt := 0; attempt < policy.MaxAttempts; attempt++ {
		v, err := fn()
		if err == nil {
			return v, nil
		}
		lastErr = err
		if !isRetryable(err) {
			return zero, err
		}
		time.Sleep(policy.backoff(attempt))
	}
	return zero, fmt.Errorf("client: exhausted %d attempts: %w", policy.MaxAttempts, lastErr)
}
