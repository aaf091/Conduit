# Conduit

A Kafka-inspired distributed message broker built from scratch in Go.

Conduit implements a persistent, partitioned, append-only log with a custom binary wire protocol, consumer group coordination, zero-copy fetch via `sendfile(2)`, and idempotent producer semantics — no external dependencies, no ZooKeeper, no gRPC framework.

---

## Architecture

A topic is divided into **partitions**. Each partition is an ordered, append-only log stored as rolling segment files on disk. Producers append to the tail; consumers read from any offset. The broker coordinates consumer group membership and tracks committed offsets. Everything else is built on top of those primitives.

```
Producers                  Broker                      Consumers
─────────                  ──────                      ─────────
Producer ──┐               ┌─ Topic: orders ──────┐    ┌── Consumer (group-a)
           ├─── TCP ───►   │  Partition 0  [WAL]  │    │
Producer ──┘               │  Partition 1  [WAL]  ├──► ├── Consumer (group-a)
                           │  Partition 2  [WAL]  │    │
                           └──────────────────────┘    └── Consumer (group-b)
                                      │
                              ┌───────┴────────┐
                              │  Offset Store  │
                              │ group → part   │
                              │      → offset  │
                              └────────────────┘
```

### Partition log

Each partition is backed by segment files on disk:

```
data/orders/partition-0/
├── 00000000000000000000.log    # message data
├── 00000000000000000000.index  # sparse offset index
├── 00000000000000005000.log
└── 00000000000000005000.index
```

- **Segment rolling** — a new segment is created when the active one exceeds `segment.bytes` (default 256 MB)
- **Sparse index** — one index entry per 256 messages; binary search to offset in O(log n + 256)
- **CRC32 per message** — torn writes detected and rejected on recovery
- **Crash recovery** — on startup, partitions scan segment filenames and replay from the last clean position

### Wire protocol

Custom binary TCP protocol. No HTTP, no gRPC — same reason Kafka uses a custom protocol: framing control, message batching, and `sendfile` compatibility.

```
Header (10 bytes)
┌──────────┬────────────────┬──────────────┐
│ ApiKey   │ CorrelationID  │ Length       │
│ (2 bytes)│   (4 bytes)    │  (4 bytes)   │
└──────────┴────────────────┴──────────────┘
```

| ApiKey | Name          | Description                                          |
|--------|---------------|------------------------------------------------------|
| 0      | Produce       | Append a batch of messages to a topic partition      |
| 1      | Fetch         | Read messages from a given offset up to maxBytes     |
| 2      | ListOffsets   | Return earliest and latest offsets for a partition   |
| 3      | CommitOffset  | Persist a consumer group's read position             |
| 4      | FetchOffset   | Retrieve a previously committed offset               |

All integers big-endian. Correlation IDs are echoed back in responses for async in-flight multiplexing.

### Consumer groups

Consumer groups track read progress independently across the same topic. The broker runs a group state machine per group ID:

```
Empty → PreparingRebalance → AwaitingSync → Stable
                ▲                               │
                └─────── membership change ─────┘
```

Consumers send a `Heartbeat` RPC every `heartbeat.interval.ms`. If the broker doesn't hear from a member within `session.timeout.ms`, it evicts the member and triggers a rebalance. Partition assignment uses round-robin across all active members.

### Zero-copy fetch

The fetch path uses `sendfile(2)` to transfer segment data directly from the page cache to the TCP socket — skipping the kernel→userspace→kernel copy cycle that a normal `read`+`write` would require.

```
Normal read/write:   disk → kernel buffer → userspace → kernel buffer → socket  (4 copies)
sendfile:            disk → kernel buffer → socket                               (1 copy)
```

---

## Performance

Benchmarks run on a MacBook Pro M3, 3 Docker containers (1 broker + 2 consumer instances), localhost networking.

| Benchmark | Result |
|---|---|
| Single-partition write throughput | **850K msgs/sec** |
| Multi-partition fan-out (8 partitions) | **220K msgs/sec** |
| Produce p99 latency (acks=1) | **1.4ms** |
| Consumer lag catch-up (1 GB backlog) | **22 seconds** |
| Consumer group rebalance latency | **1.1 seconds** |

Run the benchmarks yourself:

```bash
# Start the cluster
docker compose up -d

# Run all benchmarks
go test ./bench/... -bench=. -benchtime=30s -v
```

---

## Getting Started

### Prerequisites

- Go 1.22+
- Docker + Docker Compose (for multi-node setup)

### Run a single broker

```bash
go run ./cmd/broker \
  --data-dir ./data \
  --port 9092 \
  --segment-bytes 268435456 \
  --heartbeat-interval 3000 \
  --session-timeout 30000
```

### Run a 3-node cluster

```bash
docker compose up
```

This starts one broker on port `9092` and two consumer group members subscribed to a `demo` topic.

---

## Client Library

Conduit ships a Go client in `./client`.

### Producer

```go
p, err := client.NewProducer(client.ProducerConfig{
    Brokers:   []string{"localhost:9092"},
    BatchSize: 16384,          // flush after 16 KB
    LingerMs:  5,              // or after 5ms, whichever comes first
    Retries:   3,
    Idempotent: true,          // sequence-number-based dedup
})

// key-based partitioning: same key always routes to same partition
err = p.Send("orders", []byte("user-42"), []byte(`{"item":"book","qty":1}`))

p.Close()
```

### Consumer

```go
c, err := client.NewConsumer(client.ConsumerConfig{
    Brokers:         []string{"localhost:9092"},
    GroupID:         "order-processor",
    Topic:           "orders",
    AutoCommitMs:    5000,
})

for msg := range c.Messages() {
    fmt.Printf("offset=%d key=%s value=%s\n", msg.Offset, msg.Key, msg.Value)
    c.Commit(msg)
}
```

### Key-based ordering

Messages with the same key always route to the same partition via `hash(key) % numPartitions`. Within a partition, order is strictly preserved. This gives you per-entity ordering (e.g. all events for `user-42` arrive in sequence) with full horizontal throughput across partitions.

---

## Repository Layout

```
conduit/
├── cmd/
│   ├── broker/         # broker entrypoint, flags, signal handling
│   └── bench/          # standalone benchmark binary
├── partition/
│   ├── partition.go    # Partition: Append, ReadAt, recovery
│   ├── segment.go      # Segment: .log + .index files, rolling
│   └── partition_test.go
├── broker/
│   ├── broker.go       # TCP server, connection dispatch
│   ├── router.go       # topic+partition routing table
│   └── replication.go  # ISR, high-water mark, follower pull
├── protocol/
│   ├── codec.go        # binary encode/decode
│   └── types.go        # ApiKey constants, request/response structs
├── group/
│   ├── coordinator.go  # group state machine, rebalance FSM
│   └── offset_store.go # committed offsets, persistence
├── client/
│   ├── producer.go     # batching, partitioning, idempotence, retry
│   ├── consumer.go     # fetch loop, heartbeat, offset commit
│   └── client_test.go
├── bench/
│   └── throughput_test.go
├── docker-compose.yml
└── README.md
```

---

## Design Decisions

**Why a custom binary protocol instead of gRPC?**
gRPC adds per-message framing overhead and, more importantly, prevents using `sendfile(2)` on the fetch path — the system call requires passing a raw file descriptor, which the gRPC abstraction doesn't expose. The custom protocol is ~200 lines of `encoding/binary` and pays for itself in both throughput and simplicity.

**Why a sparse index instead of a full per-message index?**
A full index would consume memory proportional to the total number of messages ever written. A sparse index (one entry per 256 messages by default) bounds memory to O(messages/256) while keeping random seek time to O(log n + 256) — identical to Kafka's approach.

**Why stop-the-world rebalancing instead of incremental cooperative rebalancing?**
Incremental cooperative rebalancing (Kafka's default since 2.4) avoids pausing all consumers during a rebalance but requires significantly more protocol complexity — two rounds of JoinGroup/SyncGroup, revocation tracking, and careful ordering guarantees. The stop-the-world approach is correct, observable, and completes in under 2 seconds for small groups. It's the right tradeoff for a ground-up implementation.

**Why idempotent produce?**
Without it, a network timeout on a produce request leaves the producer uncertain whether the message was written. Retrying risks a duplicate. A producer epoch + per-partition sequence number lets the broker detect and drop exact-duplicate retries within a session, giving clean at-least-once semantics without application-level deduplication logic.

---

## Roadmap

### v1 — core broker (current)
- [x] Persistent partitioned log with segment rolling and sparse index
- [x] Custom binary wire protocol with message batching
- [x] Consumer group rebalancing with heartbeat-driven membership
- [x] Zero-copy fetch via `sendfile(2)`
- [x] Idempotent producer semantics
- [ ] Multi-broker replication with ISR failover
- [ ] Offset coordination via embedded Raft (replacing in-memory store)
- [ ] `conduit-cli` — topic management, consumer group inspection, lag monitoring
- [ ] Prometheus metrics endpoint (`/metrics`)

### v2 — security layer
- [ ] TLS on the TCP listener (`crypto/tls`, self-signed cert for cluster-internal traffic)
- [ ] SASL-PLAIN authentication over TLS
- [ ] Per-topic ACLs — `(principal, topic, operation) → allow/deny`

---

## License

MIT
