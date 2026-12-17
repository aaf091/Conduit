// Command bench runs a configurable produce/fetch load test against a
// running Conduit broker and prints throughput and latency stats. This is
// separate from `go test ./bench/... -bench=.` (which measures the broker
// and client library in isolation with the Go benchmark harness) — this
// tool is for pointing at a real, possibly remote, broker deployment.
package main

import (
	"flag"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aaf091/conduit/client"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9092", "broker address")
	topic := flag.String("topic", "bench", "topic to produce to / fetch from")
	partitions := flag.Int("partitions", 1, "number of partitions (producers fan out round-robin across connections, one per partition)")
	mode := flag.String("mode", "produce", "produce | fetch")
	numRecords := flag.Int("records", 100000, "total records to produce (produce mode)")
	valueBytes := flag.Int("value-bytes", 128, "size of each record's value")
	concurrency := flag.Int("concurrency", 4, "number of concurrent producer/consumer connections")
	zeroCopy := flag.Bool("zero-copy", false, "use ApiFetchZeroCopy instead of ApiFetch (fetch mode only)")
	flag.Parse()

	switch *mode {
	case "produce":
		runProduce(*addr, *topic, int32(*partitions), *numRecords, *valueBytes, *concurrency)
	case "fetch":
		runFetch(*addr, *topic, *concurrency, *zeroCopy)
	default:
		log.Fatalf("unknown mode %q (want produce or fetch)", *mode)
	}
}

func runProduce(addr, topic string, partitions int32, numRecords, valueBytes, concurrency int) {
	value := make([]byte, valueBytes)
	perWorker := numRecords / concurrency

	var wg sync.WaitGroup
	var totalOK, totalErr int64
	latencies := make([][]time.Duration, concurrency)

	start := time.Now()
	for w := 0; w < concurrency; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := client.NewProducer(client.ProducerConfig{Addr: addr, Topic: topic, NumPartitions: partitions})
			if err != nil {
				log.Printf("worker %d: connect: %v", w, err)
				atomic.AddInt64(&totalErr, int64(perWorker))
				return
			}
			defer p.Close()

			lat := make([]time.Duration, 0, perWorker)
			for i := 0; i < perWorker; i++ {
				t0 := time.Now()
				_, err := p.ProduceToPartition(int32(w)%partitions, nil, value)
				lat = append(lat, time.Since(t0))
				if err != nil {
					atomic.AddInt64(&totalErr, 1)
					continue
				}
				atomic.AddInt64(&totalOK, 1)
			}
			latencies[w] = lat
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	printSummary("produce", elapsed, int(totalOK), int(totalErr), valueBytes, latencies)
}

func runFetch(addr, topic string, concurrency int, zeroCopy bool) {
	var wg sync.WaitGroup
	var totalRecords int64
	latencies := make([][]time.Duration, concurrency)

	start := time.Now()
	for w := 0; w < concurrency; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := client.NewConsumer(client.ConsumerConfig{Addr: addr, Topic: topic, Partition: 0})
			if err != nil {
				log.Printf("worker %d: connect: %v", w, err)
				return
			}
			defer c.Close()

			var offset int64
			lat := make([]time.Duration, 0, 1000)
			for i := 0; i < 1000; i++ {
				t0 := time.Now()
				var msgs []client.Message
				var err error
				if zeroCopy {
					msgs, err = c.PollZeroCopy(offset, 100)
				} else {
					msgs, err = c.Poll(offset, 100)
				}
				lat = append(lat, time.Since(t0))
				if err != nil || len(msgs) == 0 {
					break
				}
				offset = msgs[len(msgs)-1].Offset + 1
				atomic.AddInt64(&totalRecords, int64(len(msgs)))
			}
			latencies[w] = lat
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	printSummary(fmt.Sprintf("fetch (zero-copy=%v)", zeroCopy), elapsed, int(totalRecords), 0, 0, latencies)
}

func printSummary(label string, elapsed time.Duration, ok, errCount, valueBytes int, latencies [][]time.Duration) {
	var all []time.Duration
	for _, l := range latencies {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	pct := func(p float64) time.Duration {
		if len(all) == 0 {
			return 0
		}
		idx := int(p * float64(len(all)-1))
		return all[idx]
	}

	throughput := float64(ok) / elapsed.Seconds()
	fmt.Printf("=== %s ===\n", label)
	fmt.Printf("ok=%d err=%d elapsed=%s throughput=%.0f ops/sec\n", ok, errCount, elapsed, throughput)
	if valueBytes > 0 {
		fmt.Printf("throughput=%.2f MB/sec\n", throughput*float64(valueBytes)/1e6)
	}
	if len(all) > 0 {
		fmt.Printf("latency: p50=%s p95=%s p99=%s max=%s\n", pct(0.50), pct(0.95), pct(0.99), all[len(all)-1])
	}
}
