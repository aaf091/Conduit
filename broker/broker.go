// Package broker implements the Conduit TCP broker server: it accepts
// client connections speaking the protocol package's binary wire format,
// routes requests to the appropriate partition logs, and hosts the
// consumer group coordinator.
package broker

import (
	"fmt"
	"log"
	"net"
	"path/filepath"
	"sync"
	"time"

	"github.com/aaf091/conduit/group"
	"github.com/aaf091/conduit/partition"
)

// Config configures a Broker.
type Config struct {
	DataDir           string
	SegmentBytes      int64
	HeartbeatInterval time.Duration // how often the session-eviction sweep runs
	DefaultPartitions int32         // used when a topic is auto-created on first produce
}

func (c Config) withDefaults() Config {
	if c.SegmentBytes <= 0 {
		c.SegmentBytes = partition.DefaultSegmentBytes
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 3 * time.Second
	}
	if c.DefaultPartitions <= 0 {
		c.DefaultPartitions = 1
	}
	return c
}

// Broker owns all topic partitions and the group coordinator for a single
// Conduit node.
type Broker struct {
	cfg Config

	mu     sync.RWMutex
	topics map[string]map[int32]*partition.Partition // topic -> partitionID -> log

	// committed offsets: key is groupID + "/" + topic + "/" + partitionID
	offsetsMu sync.RWMutex
	offsets   map[string]int64

	coord *group.Coordinator

	listenerMu sync.RWMutex
	listener   net.Listener
	wg         sync.WaitGroup
	quit       chan struct{}

	// Stats, protected by statsMu, for simple observability.
	statsMu       sync.Mutex
	producedCount int64
	fetchedCount  int64
}

// New creates a Broker rooted at cfg.DataDir. It does not yet listen on
// the network — call Serve for that.
func New(cfg Config) *Broker {
	cfg = cfg.withDefaults()
	b := &Broker{
		cfg:     cfg,
		topics:  make(map[string]map[int32]*partition.Partition),
		offsets: make(map[string]int64),
		quit:    make(chan struct{}),
	}
	b.coord = group.NewCoordinator(b)
	return b
}

// PartitionCount implements group.PartitionCounter.
func (b *Broker) PartitionCount(topic string) (int32, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	parts, ok := b.topics[topic]
	if !ok {
		return 0, false
	}
	return int32(len(parts)), true
}

// CreateTopic creates a topic with the given number of partitions if it
// does not already exist. Safe to call concurrently; idempotent.
func (b *Broker) CreateTopic(topic string, numPartitions int32) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.createTopicLocked(topic, numPartitions)
}

func (b *Broker) createTopicLocked(topic string, numPartitions int32) error {
	if _, ok := b.topics[topic]; ok {
		return nil
	}
	parts := make(map[int32]*partition.Partition, numPartitions)
	for i := int32(0); i < numPartitions; i++ {
		dir := filepath.Join(b.cfg.DataDir, topic, fmt.Sprintf("%d", i))
		p, err := partition.Open(dir, partition.Options{SegmentBytes: b.cfg.SegmentBytes})
		if err != nil {
			return fmt.Errorf("open partition %s/%d: %w", topic, i, err)
		}
		parts[i] = p
	}
	b.topics[topic] = parts
	return nil
}

func (b *Broker) getPartition(topic string, id int32) (*partition.Partition, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	parts, ok := b.topics[topic]
	if !ok {
		return nil, false
	}
	p, ok := parts[id]
	return p, ok
}

func (b *Broker) offsetKey(groupID, topic string, partitionID int32) string {
	return fmt.Sprintf("%s/%s/%d", groupID, topic, partitionID)
}

func (b *Broker) commitOffset(groupID, topic string, partitionID int32, offset int64) {
	b.offsetsMu.Lock()
	defer b.offsetsMu.Unlock()
	b.offsets[b.offsetKey(groupID, topic, partitionID)] = offset
}

// fetchCommittedOffset returns the last committed offset, or -1 if none exists.
func (b *Broker) fetchCommittedOffset(groupID, topic string, partitionID int32) int64 {
	b.offsetsMu.RLock()
	defer b.offsetsMu.RUnlock()
	off, ok := b.offsets[b.offsetKey(groupID, topic, partitionID)]
	if !ok {
		return -1
	}
	return off
}

// Serve starts listening on addr and blocks, accepting and serving
// connections until Close is called.
func (b *Broker) Serve(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	b.listenerMu.Lock()
	b.listener = ln
	b.listenerMu.Unlock()

	b.wg.Add(1)
	go b.sessionSweepLoop()

	log.Printf("conduit broker listening on %s (data dir: %s)", addr, b.cfg.DataDir)

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-b.quit:
				return nil
			default:
				return err
			}
		}
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			b.handleConn(conn)
		}()
	}
}

func (b *Broker) sessionSweepLoop() {
	defer b.wg.Done()
	ticker := time.NewTicker(b.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-b.quit:
			return
		case now := <-ticker.C:
			evicted := b.coord.EvictExpired(now)
			for _, e := range evicted {
				log.Printf("evicted expired group member: %s", e)
			}
		}
	}
}

// Close stops accepting new connections, waits for in-flight connections
// to finish, and closes all partition logs.
func (b *Broker) Close() error {
	close(b.quit)
	b.listenerMu.RLock()
	ln := b.listener
	b.listenerMu.RUnlock()
	if ln != nil {
		ln.Close()
	}
	b.wg.Wait()

	b.mu.Lock()
	defer b.mu.Unlock()
	var firstErr error
	for _, parts := range b.topics {
		for _, p := range parts {
			if err := p.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Addr returns the address the broker is listening on (after Serve has
// started), useful for tests that bind to :0.
func (b *Broker) Addr() net.Addr {
	b.listenerMu.RLock()
	defer b.listenerMu.RUnlock()
	if b.listener == nil {
		return nil
	}
	return b.listener.Addr()
}

// Stats is a snapshot of simple broker counters.
type Stats struct {
	Produced int64
	Fetched  int64
	Topics   int
}

func (b *Broker) Stats() Stats {
	b.statsMu.Lock()
	p, f := b.producedCount, b.fetchedCount
	b.statsMu.Unlock()

	b.mu.RLock()
	nTopics := len(b.topics)
	b.mu.RUnlock()

	return Stats{Produced: p, Fetched: f, Topics: nTopics}
}

func (b *Broker) incProduced() {
	b.statsMu.Lock()
	b.producedCount++
	b.statsMu.Unlock()
}

func (b *Broker) incFetched(n int64) {
	b.statsMu.Lock()
	b.fetchedCount += n
	b.statsMu.Unlock()
}
