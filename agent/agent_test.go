package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/aaf091/conduit/broker"
	"github.com/aaf091/conduit/client"
)

func startTestBroker(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "conduit-agent-test-*")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })

	b := broker.New(broker.Config{DataDir: dir, HeartbeatInterval: time.Second})
	addrCh := make(chan string, 1)
	go func() {
		go func() {
			for i := 0; i < 200; i++ {
				if a := b.Addr(); a != nil {
					addrCh <- a.String()
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		_ = b.Serve("127.0.0.1:0")
	}()
	t.Cleanup(func() { b.Close() })

	select {
	case addr := <-addrCh:
		return addr
	case <-time.After(2 * time.Second):
		t.Fatalf("broker never bound")
	}
	return ""
}

// fakeClaude returns a canned decision for every request, always approving
// unless the message value contains the string "suspicious".
func fakeClaude(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req anthropicRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Model == "" || len(req.Messages) == 0 {
			http.Error(w, "malformed request", http.StatusBadRequest)
			return
		}

		decision := "approve"
		reason := "looks normal"
		if contains(req.Messages[0].Content, "suspicious") {
			decision = "flag_for_review"
			reason = "matched suspicious pattern"
		}

		respJSON := `{"decision":"` + decision + `","reason":"` + reason + `","confidence":0.9}`
		resp := anthropicResponse{
			Content: []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}{{Type: "text", Text: respJSON}},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}))
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && indexOf(s, substr) >= 0
}

func indexOf(s, substr string) int {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return i
		}
	}
	return -1
}

func TestAgentProcessesMessagesAndProducesDecisions(t *testing.T) {
	brokerAddr := startTestBroker(t)
	fake := fakeClaude(t)
	defer fake.Close()

	// Seed two input messages: one normal, one flagged.
	p, err := client.NewProducer(client.ProducerConfig{Addr: brokerAddr, Topic: "orders-in", NumPartitions: 1})
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	if _, err := p.Produce([]byte("user-1"), []byte(`{"item":"widget","qty":1}`)); err != nil {
		t.Fatalf("produce: %v", err)
	}
	if _, err := p.Produce([]byte("user-2"), []byte(`{"item":"gold bars","qty":9999,"note":"suspicious bulk order"}`)); err != nil {
		t.Fatalf("produce: %v", err)
	}
	p.Close()

	a, err := New(Config{
		BrokerAddr:      brokerAddr,
		GroupID:         "agent-group",
		InputTopic:      "orders-in",
		OutputTopic:     "orders-decisions",
		AnthropicAPIKey: "test-key",
		APIURL:          fake.URL,
		PollInterval:    20 * time.Millisecond,
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new agent: %v", err)
	}
	defer a.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go a.Run(ctx)

	// Poll the output topic until both decisions show up.
	c, err := client.NewConsumer(client.ConsumerConfig{Addr: brokerAddr, Topic: "orders-decisions", Partition: 0})
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer c.Close()

	deadline := time.Now().Add(3 * time.Second)
	var decisions []Decision
	for time.Now().Before(deadline) && len(decisions) < 2 {
		msgs, err := c.Poll(0, 10)
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		decisions = decisions[:0]
		for _, m := range msgs {
			var d Decision
			if err := json.Unmarshal(m.Value, &d); err == nil {
				decisions = append(decisions, d)
			}
		}
		if len(decisions) < 2 {
			time.Sleep(50 * time.Millisecond)
		}
	}

	if len(decisions) != 2 {
		t.Fatalf("expected 2 decisions, got %d: %+v", len(decisions), decisions)
	}

	var sawApprove, sawFlag bool
	for _, d := range decisions {
		switch d.Decision {
		case "approve":
			sawApprove = true
		case "flag_for_review":
			sawFlag = true
		}
	}
	if !sawApprove || !sawFlag {
		t.Fatalf("expected one approve and one flag_for_review, got %+v", decisions)
	}
}

func TestCallClaudeParsesTextBlock(t *testing.T) {
	fake := fakeClaude(t)
	defer fake.Close()

	a := &Agent{cfg: Config{
		APIURL:          fake.URL,
		Model:           defaultModel,
		AnthropicAPIKey: "test-key",
		HTTPClient:      http.DefaultClient,
	}}

	text, err := a.callClaude(context.Background(), "a normal message")
	if err != nil {
		t.Fatalf("callClaude: %v", err)
	}
	var parsed struct {
		Decision string `json:"decision"`
	}
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		t.Fatalf("unmarshal: %v (raw: %s)", err, text)
	}
	if parsed.Decision != "approve" {
		t.Fatalf("expected approve, got %s", parsed.Decision)
	}
}
