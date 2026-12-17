// Command agent runs Conduit's Claude-powered intelligent consumer
// against a running broker. See agent/agent.go for the reasoning loop and
// README.md for the end-to-end demo.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aaf091/conduit/agent"
)

func main() {
	brokerAddr := flag.String("broker", "127.0.0.1:9092", "broker address")
	groupID := flag.String("group", "conduit-agent", "consumer group ID")
	inputTopic := flag.String("input-topic", "orders-in", "topic to consume from")
	outputTopic := flag.String("output-topic", "orders-decisions", "topic to produce decisions to")
	model := flag.String("model", "", "Anthropic model (defaults to a current Claude model)")
	pollInterval := flag.Duration("poll-interval", 500*time.Millisecond, "how often to poll for new messages")
	flag.Parse()

	apiKey := os.Getenv("ANTHROPIC_API_KEY")
	if apiKey == "" {
		log.Fatal("ANTHROPIC_API_KEY environment variable is required")
	}

	a, err := agent.New(agent.Config{
		BrokerAddr:      *brokerAddr,
		GroupID:         *groupID,
		InputTopic:      *inputTopic,
		OutputTopic:     *outputTopic,
		AnthropicAPIKey: apiKey,
		Model:           *model,
		PollInterval:    *pollInterval,
	})
	if err != nil {
		log.Fatalf("failed to start agent: %v", err)
	}
	defer a.Close()

	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("shutting down agent...")
		cancel()
	}()

	log.Printf("agent running: broker=%s group=%s input=%s output=%s",
		*brokerAddr, *groupID, *inputTopic, *outputTopic)

	if err := a.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("agent stopped: %v", err)
	}
}
