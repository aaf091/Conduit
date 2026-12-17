// Command broker runs a standalone Conduit broker node.
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aaf091/conduit/broker"
	"github.com/aaf091/conduit/partition"
)

func main() {
	addr := flag.String("addr", ":9092", "address to listen on")
	dataDir := flag.String("data-dir", "./data", "directory to store partition logs in")
	segmentBytes := flag.Int64("segment-bytes", partition.DefaultSegmentBytes, "segment file size threshold before rolling over")
	defaultPartitions := flag.Int("default-partitions", 1, "partition count for topics auto-created on first produce")
	heartbeatInterval := flag.Duration("heartbeat-interval", 3*time.Second, "how often to sweep for expired consumer group sessions")
	flag.Parse()

	cfg := broker.Config{
		DataDir:           *dataDir,
		SegmentBytes:      *segmentBytes,
		DefaultPartitions: int32(*defaultPartitions),
		HeartbeatInterval: *heartbeatInterval,
	}

	b := broker.New(cfg)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("shutting down...")
		if err := b.Close(); err != nil {
			log.Printf("shutdown error: %v", err)
		}
		os.Exit(0)
	}()

	log.Printf("starting conduit broker: addr=%s data-dir=%s segment-bytes=%d default-partitions=%d",
		*addr, *dataDir, *segmentBytes, *defaultPartitions)

	if err := b.Serve(*addr); err != nil {
		log.Fatalf("broker exited: %v", err)
	}
}
