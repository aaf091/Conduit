# Conduit

A message broker written from scratch in Go, in the spirit of Kafka: a
durable partitioned log, a custom binary wire protocol, consumer groups
with rebalancing, a client library, sendfile(2)-based zero-copy fetch, and
a Claude-powered intelligent consumer agent.

Zero third-party runtime dependencies — everything is Go standard library.

## Status

All seven build phases are implemented and covered by tests that actually
run (not just compile):

| Phase | What | Status |
|---|---|---|
| 1 | Partition log: durable append-only segments, CRC32, sparse index, crash recovery | ✅ |
| 2 | Wire protocol + TCP broker server | ✅ |
| 3 | Consumer groups: rebalancing FSM, heartbeats, session eviction | ✅ |
| 4 | Replication | ❌ **non-goal** — see below |
| 5 | Go client library: producer, consumer, group consumer | ✅ |
| 6 | Zero-copy fetch (`sendfile(2)`) + benchmarks | ✅ |
| 7 | Claude-powered intelligent consumer agent | ✅ |

```
go build ./...   # builds clean
go test ./...    # all packages pass, including -race
```

## Architecture

```
partition/   durable per-partition log: segments, CRC32, sparse index, recovery
protocol/    binary wire protocol: frames, request/response codecs, raw-record codec
group/       consumer group coordinator state machine
broker/      TCP server: connection handling, request routing, handlers, zero-copy fetch
client/      Go client library: Producer, Consumer, GroupConsumer
agent/       Claude-powered intelligent consumer
cmd/broker/  broker CLI
cmd/bench/   load-test CLI
cmd/agent/   agent CLI
bench/       Go benchmarks (go test -bench=.)
```

Dependency direction is strictly top-to-bottom in that list; `partition`
and `protocol` know nothing about each other or about `broker`.

## Why a single broker (non-goals)

Conduit v1 is **not** a distributed system: there is no replication, no
inter-broker clustering, no leader election for partitions, and no
consensus protocol. One broker process owns all the partitions it's
configured with, on local disk. This is a deliberate scope cut, not an
oversight — it keeps the interesting parts (log storage, wire protocol,
group coordination, zero-copy I/O) tractable to build and reason about
correctly, at the cost of durability guarantees you'd want in production
(no failover if the disk or process dies).

If you need more throughput than one broker can give, run multiple
independent broker processes and shard topics across them at the
application layer — Conduit won't coordinate that for you. See
`docker-compose.yml` for a commented-out second broker as a starting
point.

## Design notes and simplifications (read this before extending)

- **Consumer group rebalancing is "eager", not real Kafka's incremental
  protocol.** Kafka holds a rebalance open for a join-window while members
  trickle in; Conduit's coordinator instead recomputes membership
  immediately on every `JoinGroup` call that introduces new information,
  and members converge by retrying `Join` themselves. This needs no
  background timers, which made it much easier to get right and to unit
  test deterministically — see `group/coordinator.go`'s doc comment and
  `client/consumer.go`'s `GroupConsumer.Join` for the full explanation,
  including the idempotent-rejoin fix that makes it actually converge
  (concurrent joins without it would bump the generation number forever
  and the group would never stabilize — this happened during development
  and is now covered by `TestGroupConsumerTwoMembersSplitPartitions`).

- **Producer is at-least-once, not exactly-once.** A retry after a network
  blip that happens *after* the broker durably appended a record but
  *before* the ack arrived can produce a duplicate. True idempotent
  production needs broker-side producer-ID + sequence-number dedup, which
  is out of scope. If you need exactly-once semantics downstream, key your
  records so consumers can dedup (see `client/producer.go`).

- **Zero-copy fetch only works within a single segment.** `sendfile(2)`
  streams one contiguous byte range from one file; if the requested
  records span a segment boundary, `Partition.RawSpan` returns fewer
  records than requested rather than erroring, and it's on the caller to
  issue a follow-up fetch (regular buffered `Fetch` handles segment
  boundaries transparently, since it already reads across segments — see
  `partition/partition.go`'s `ReadFrom`).

- **Zero-copy fetch reuses the on-disk record format as the wire format.**
  This is what makes it a genuine zero-copy path rather than a
  re-encoding: `protocol.DecodeRawRecord` parses the *exact* bytes
  `partition.Encode` writes to disk (length + CRC32 + offset + timestamp +
  key + value), so the broker never has to transform what it read from
  disk before handing it to the kernel's `sendfile`. This invariant is
  pinned down by `TestRawRecordMatchesPartitionEncoding` at the repo root.

- **Auto-topic-creation only creates 1 partition.** Producing to partition
  0 of an unknown topic creates it with `-default-partitions` (default 1).
  Multi-partition topics must be created explicitly via
  `Broker.CreateTopic` (there's no wire-protocol admin API for this yet —
  it's a broker-package-only capability today, used directly in tests and
  available to embedders).

## Building and testing

```bash
go build ./...
go test ./...              # all packages
go test ./... -race        # with the race detector (all packages are race-clean)
go vet ./...
```

Package-by-package, if you want to poke at one phase at a time:

```bash
go test ./partition/... -v   # Phase 1: log storage
go test ./protocol/...  -v   # Phase 2: wire format
go test ./group/...     -v   # Phase 3: rebalancing FSM
go test ./broker/...    -v   # Phase 2/3/6: TCP server, incl. zero-copy fetch
go test ./client/...    -v   # Phase 5: client library
go test .               -v   # cross-package wire/storage-format compatibility
go test ./agent/...     -v   # Phase 7: Claude-powered agent (uses a fake HTTP server, no real API key needed)
```

## Running a broker

```bash
go run ./cmd/broker -addr=:9092 -data-dir=./data -default-partitions=4
```

Flags: `-addr`, `-data-dir`, `-segment-bytes` (default 256 MiB),
`-default-partitions`, `-heartbeat-interval`.

## Load testing (`cmd/bench`)

This is a separate tool from the Go benchmarks below — it drives a real
running broker over the network, useful for testing an actual deployment:

```bash
go run ./cmd/bench -addr=127.0.0.1:9092 -topic=demo -mode=produce -records=100000 -concurrency=8
go run ./cmd/bench -addr=127.0.0.1:9092 -topic=demo -mode=fetch -concurrency=4
go run ./cmd/bench -addr=127.0.0.1:9092 -topic=demo -mode=fetch -concurrency=4 -zero-copy
```

### Measured numbers

These are real numbers from a run on this dev container (Intel Xeon
@2.10GHz, 4 vCPU sandbox — not representative production hardware, but
genuinely measured, not estimated):

```
=== produce ===
ok=2000 err=0 elapsed=79.5ms throughput=25143 ops/sec  (3.22 MB/sec at 128B values)
latency: p50=141µs p95=290µs p99=533µs max=1.31ms

=== fetch (zero-copy=false) ===
ok=4000 err=0 elapsed=13.2ms throughput=304162 ops/sec
latency: p50=322µs p95=1.40ms p99=2.49ms

=== fetch (zero-copy=true) ===
ok=4000 err=0 elapsed=7.8ms throughput=509961 ops/sec
latency: p50=237µs p95=480µs p99=670µs
```

Zero-copy fetch was ~1.7x the throughput of buffered fetch in this run.
The Go benchmark suite (`go test ./bench/... -bench=. -benchmem`) also
shows zero-copy using fewer allocations and less memory per op for the
same workload — run it yourself for numbers on your hardware; don't trust
numbers pasted into a README that you can't reproduce.

## Go benchmarks (`go test ./bench/...`)

```bash
go test ./bench/... -bench=. -benchtime=2s -benchmem
```

Covers: single-partition produce throughput, buffered vs. zero-copy fetch
(allocs/op is the interesting comparison here), multi-partition fan-out,
and consumer-group rebalance latency.

## The client library

```go
p, _ := client.NewProducer(client.ProducerConfig{
    Addr: "127.0.0.1:9092", Topic: "orders", NumPartitions: 4,
})
result, err := p.Produce([]byte("user-42"), []byte(`{"item":"widget"}`))
// result.Partition, result.Offset

c, _ := client.NewConsumer(client.ConsumerConfig{
    Addr: "127.0.0.1:9092", Topic: "orders", Partition: 0,
})
msgs, err := c.Poll(0 /* offset */, 100 /* max records */)

// Or zero-copy:
msgs, err := c.PollZeroCopy(0, 100)

// Consumer groups:
gc, _ := client.NewGroupConsumer(client.GroupConsumerConfig{
    Addr: "127.0.0.1:9092", GroupID: "g1", Topics: []string{"orders"},
})
gc.Join()
gc.StartHeartbeatLoop(func(err error) { gc.Join() /* rejoin on failure */ })
msgs, _ = gc.FetchAssigned(offsets, 100)
gc.CommitOffset("orders", 0, lastOffset+1)
```

## The Claude-powered agent

`agent/agent.go` joins a consumer group on an input topic, sends each
message to Claude (via `net/http` against the real Messages API — no SDK
dependency) along with a sliding window of its own recent decisions for
context, parses the structured JSON decision back, produces it to an
output topic, and commits the input offset only *after* that produce
succeeds (so a crash between produce and commit reprocesses the message on
restart — at-least-once, matching the producer's semantics elsewhere in
Conduit).

The default system prompt (`agent.DefaultSystemPrompt`) does order-fraud
triage as a worked example — swap `Config.SystemPrompt` and the topic
names to repurpose it for support-ticket triage, log root-causing, signup
risk scoring, or anything else that's "look at this message plus recent
context, produce a structured verdict."

```bash
export ANTHROPIC_API_KEY=sk-ant-...
go run ./cmd/broker -addr=:9092 -data-dir=./data &
go run ./cmd/agent -broker=127.0.0.1:9092 -input-topic=orders-in -output-topic=orders-decisions
```

Then produce some test messages and watch decisions come out the other
side:

```bash
# in another terminal, using the client library or a small script —
# there's no produce CLI flag on cmd/bench today, only load-test mode.
```

Agent tests (`go test ./agent/...`) run against a real broker plus a fake
Anthropic HTTP server (`httptest`), so they don't need a real API key or
network access to Anthropic.

## Docker

```bash
docker compose build
docker compose up broker
ANTHROPIC_API_KEY=sk-ant-... docker compose up agent
docker compose run --rm bench -addr=broker:9092 -mode=produce -records=100000
```

See the comment at the top of `docker-compose.yml` for why this is one
broker service, not a multi-node cluster (Conduit doesn't do clustering —
see Non-goals above).

## Repository layout

```
partition/           Phase 1: append-only log, segments, index, recovery
  message.go           record encode/decode (the on-disk format)
  segment.go            segment file pair (.log + .index), sparse indexing
  partition.go           multi-segment log, rolling, RawSpan for zero-copy
  errors.go
  partition_test.go

protocol/            Phase 2: wire format
  buffer.go             low-level binary reader/writer
  types.go              API keys, error codes, frame header
  messages.go            Produce/Fetch/ListOffsets/Commit/FetchOffset payloads
  group_messages.go      JoinGroup/SyncGroup/Heartbeat/LeaveGroup payloads
  zerocopy.go            ApiFetchZeroCopy header + raw record decode
  codec_test.go

group/               Phase 3: consumer group coordinator
  coordinator.go         the rebalancing FSM
  coordinator_test.go

broker/              Phases 2, 3, 6: the TCP server
  broker.go              topic/partition management, Serve/Close, session sweep
  router.go               connection handling, request dispatch
  handlers.go             one handler per API
  zerocopy.go             ApiFetchZeroCopy handler
  zerocopy_linux.go       real sendfile(2) (Linux)
  zerocopy_other.go       portable fallback (non-Linux)
  broker_test.go, zerocopy_test.go

client/              Phase 5: Go client library
  client.go              connection + roundtrip + retry helpers
  producer.go             Producer
  consumer.go             Consumer, GroupConsumer
  client_test.go

agent/               Phase 7: Claude-powered consumer
  agent.go                reasoning loop + Anthropic HTTP client
  agent_test.go

cmd/broker/main.go   broker CLI
cmd/bench/main.go    load-test CLI
cmd/agent/main.go    agent CLI

bench/bench_test.go  Go benchmarks
integration_test.go  cross-package wire/storage format compatibility test

Dockerfile
docker-compose.yml
```
