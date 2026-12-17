// Package bench holds Go benchmarks that exercise a real Conduit broker
// over a real TCP loopback connection (not in-process function calls), so
// the numbers reflect actual wire-protocol overhead.
//
// Run with:
//
//	go test ./bench/... -bench=. -benchtime=2s -benchmem
package bench

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aaf091/conduit/broker"
	"github.com/aaf091/conduit/client"
)

func startBroker(b *testing.B) string {
	b.Helper()
	dir, err := os.MkdirTemp("", "conduit-bench-*")
	if err != nil {
		b.Fatalf("mkdtemp: %v", err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })

	brk := broker.New(broker.Config{DataDir: dir, HeartbeatInterval: time.Second})
	addrCh := make(chan string, 1)
	go func() {
		go func() {
			for i := 0; i < 200; i++ {
				if a := brk.Addr(); a != nil {
					addrCh <- a.String()
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		_ = brk.Serve("127.0.0.1:0")
	}()
	b.Cleanup(func() { brk.Close() })

	select {
	case addr := <-addrCh:
		return addr
	case <-time.After(2 * time.Second):
		b.Fatalf("broker never bound")
	}
	return ""
}

// BenchmarkProduceSinglePartition measures sustained single-partition
// produce throughput over one persistent TCP connection — analogous to
// the "Single-partition write throughput" number in the README.
func BenchmarkProduceSinglePartition(b *testing.B) {
	addr := startBroker(b)
	p, err := client.NewProducer(client.ProducerConfig{Addr: addr, Topic: "bench-produce", NumPartitions: 1})
	if err != nil {
		b.Fatalf("new producer: %v", err)
	}
	defer p.Close()

	value := make([]byte, 128) // representative small-record payload

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := p.ProduceToPartition(0, nil, value); err != nil {
			b.Fatalf("produce: %v", err)
		}
	}
	b.SetBytes(int64(len(value)))
}

// BenchmarkFetchBuffered measures the regular ApiFetch path (broker reads
// the segment file into a []byte, re-encodes into FetchResponse, and
// writes one framed payload).
func BenchmarkFetchBuffered(b *testing.B) {
	addr := startBroker(b)
	seedRecords(b, addr, "bench-fetch-buffered", 10_000, 256)

	c, err := client.NewConsumer(client.ConsumerConfig{Addr: addr, Topic: "bench-fetch-buffered", Partition: 0})
	if err != nil {
		b.Fatalf("new consumer: %v", err)
	}
	defer c.Close()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		offset := int64((i * 100) % 9_000)
		if _, err := c.Poll(offset, 100); err != nil {
			b.Fatalf("poll: %v", err)
		}
	}
}

// BenchmarkFetchZeroCopy measures the same workload as
// BenchmarkFetchBuffered but via ApiFetchZeroCopy (sendfile(2) straight
// from the segment file to the socket). Compare allocs/op and ns/op
// between the two to see the effect of skipping the broker-side copy.
func BenchmarkFetchZeroCopy(b *testing.B) {
	addr := startBroker(b)
	seedRecords(b, addr, "bench-fetch-zerocopy", 10_000, 256)

	c, err := client.NewConsumer(client.ConsumerConfig{Addr: addr, Topic: "bench-fetch-zerocopy", Partition: 0})
	if err != nil {
		b.Fatalf("new consumer: %v", err)
	}
	defer c.Close()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		offset := int64((i * 100) % 9_000)
		if _, err := c.PollZeroCopy(offset, 100); err != nil {
			b.Fatalf("poll zero-copy: %v", err)
		}
	}
}

// BenchmarkMultiPartitionFanout measures aggregate throughput producing
// concurrently across several partitions of the same topic — analogous to
// the "Multi-partition fan-out" number in the README. The topic is
// pre-created with numPartitions via broker.CreateTopic before Serve
// starts, since the wire protocol only auto-creates single-partition
// topics.
func BenchmarkMultiPartitionFanout(b *testing.B) {
	const numPartitions = 8

	dir, err := os.MkdirTemp("", "conduit-bench-fanout-*")
	if err != nil {
		b.Fatalf("mkdtemp: %v", err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })

	brk := broker.New(broker.Config{DataDir: dir, HeartbeatInterval: time.Second})
	if err := brk.CreateTopic("bench-fanout", numPartitions); err != nil {
		b.Fatalf("create topic: %v", err)
	}
	addrCh := make(chan string, 1)
	go func() {
		go func() {
			for i := 0; i < 200; i++ {
				if a := brk.Addr(); a != nil {
					addrCh <- a.String()
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		_ = brk.Serve("127.0.0.1:0")
	}()
	b.Cleanup(func() { brk.Close() })

	var addr string
	select {
	case addr = <-addrCh:
	case <-time.After(2 * time.Second):
		b.Fatalf("broker never bound")
	}

	producers := make([]*client.Producer, numPartitions)
	for i := range producers {
		p, err := client.NewProducer(client.ProducerConfig{Addr: addr, Topic: "bench-fanout", NumPartitions: numPartitions})
		if err != nil {
			b.Fatalf("new producer %d: %v", i, err)
		}
		producers[i] = p
		defer p.Close()
	}
	value := make([]byte, 128)

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			p := producers[i%numPartitions]
			if _, err := p.ProduceToPartition(int32(i%numPartitions), nil, value); err != nil {
				b.Fatalf("produce: %v", err)
			}
			i++
		}
	})
}

// BenchmarkGroupRebalance measures end-to-end latency of a solo member
// joining a fresh group and reaching Stable (JoinGroup + SyncGroup), which
// is the dominant cost in the "Consumer group rebalance latency" README
// number for the common single-member-restart case.
func BenchmarkGroupRebalance(b *testing.B) {
	addr := startBroker(b)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		gc, err := client.NewGroupConsumer(client.GroupConsumerConfig{
			Addr:             addr,
			GroupID:          fmt.Sprintf("bench-group-%d", i),
			Topics:           []string{"bench-rebalance"},
			SessionTimeoutMs: 30000,
		})
		if err != nil {
			b.Fatalf("new group consumer: %v", err)
		}
		if err := gc.Join(); err != nil {
			b.Fatalf("join: %v", err)
		}
		gc.Close()
	}
}

// seedRecords produces n records of the given value size to partition 0
// of topic, for read-side benchmarks that need existing data.
func seedRecords(b *testing.B, addr, topic string, n int, valueSize int) {
	b.Helper()
	p, err := client.NewProducer(client.ProducerConfig{Addr: addr, Topic: topic, NumPartitions: 1})
	if err != nil {
		b.Fatalf("seed producer: %v", err)
	}
	defer p.Close()

	value := make([]byte, valueSize)
	for i := 0; i < n; i++ {
		if _, err := p.ProduceToPartition(0, nil, value); err != nil {
			b.Fatalf("seed produce %d: %v", i, err)
		}
	}
}
