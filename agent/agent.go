// Package agent implements Conduit's intelligent consumer agent: it joins
// a consumer group on an input topic, sends each message to the Claude API
// along with a sliding window of its own recent decisions for context, and
// produces the structured decision it gets back to a downstream topic.
//
// It uses net/http directly against the Messages API rather than an SDK,
// consistent with Conduit's zero-external-dependency design.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aaf091/conduit/client"
)

const anthropicAPIURL = "https://api.anthropic.com/v1/messages"
const anthropicVersion = "2023-06-01"
const defaultModel = "claude-sonnet-4-6"

// Config configures an Agent.
type Config struct {
	BrokerAddr  string
	GroupID     string
	InputTopic  string
	OutputTopic string

	AnthropicAPIKey string
	Model           string // defaults to defaultModel
	APIURL          string // defaults to the real Anthropic Messages API; overridable for tests

	// SystemPrompt instructs Claude how to reason about each message and
	// what JSON shape to reply with. See DefaultSystemPrompt for the
	// order-fraud-triage example used by cmd/agent.
	SystemPrompt string

	// WindowSize is how many of the agent's own recent decisions are
	// included as context for the next message, so related events (e.g.
	// repeated orders from the same user) can be reasoned about jointly.
	WindowSize int

	PollInterval   time.Duration
	RequestTimeout time.Duration
	HTTPClient     *http.Client
}

func (c Config) withDefaults() Config {
	if c.Model == "" {
		c.Model = defaultModel
	}
	if c.APIURL == "" {
		c.APIURL = anthropicAPIURL
	}
	if c.SystemPrompt == "" {
		c.SystemPrompt = DefaultSystemPrompt
	}
	if c.WindowSize <= 0 {
		c.WindowSize = 20
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 500 * time.Millisecond
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 30 * time.Second
	}
	if c.HTTPClient == nil {
		c.HTTPClient = &http.Client{Timeout: c.RequestTimeout}
	}
	return c
}

// DefaultSystemPrompt is a generic order-triage prompt; swap it out via
// Config.SystemPrompt to repurpose the agent for a different input topic
// (support ticket triage, log root-causing, signup risk scoring, etc — see
// README for the pattern).
const DefaultSystemPrompt = `You are a message-stream triage agent for an order processing pipeline.
For each incoming message, decide whether it should be auto-approved or flagged for manual review.
Consider the recent decision history provided as context: repeated high-frequency activity from the
same key is suspicious even if each individual message looks fine in isolation.

Respond with ONLY a JSON object (no markdown fences, no prose) matching this shape:
{"decision": "approve" | "flag_for_review", "reason": "<one sentence>", "confidence": <0.0-1.0>}`

// Decision is the structured output the agent expects back from Claude
// for each message, and produces (as JSON) to the output topic.
type Decision struct {
	MessageKey  string    `json:"message_key"`
	Offset      int64     `json:"offset"`
	Decision    string    `json:"decision"`
	Reason      string    `json:"reason"`
	Confidence  float64   `json:"confidence"`
	ProcessedAt time.Time `json:"processed_at"`
}

// Agent is a running intelligent consumer.
type Agent struct {
	cfg    Config
	gc     *client.GroupConsumer
	prod   *client.Producer
	window []Decision
}

// New joins the consumer group and dials a producer for the output topic.
func New(cfg Config) (*Agent, error) {
	cfg = cfg.withDefaults()
	if cfg.AnthropicAPIKey == "" {
		return nil, fmt.Errorf("agent: AnthropicAPIKey is required")
	}

	gc, err := client.NewGroupConsumer(client.GroupConsumerConfig{
		Addr:             cfg.BrokerAddr,
		GroupID:          cfg.GroupID,
		Topics:           []string{cfg.InputTopic},
		SessionTimeoutMs: 30000,
	})
	if err != nil {
		return nil, fmt.Errorf("agent: group consumer: %w", err)
	}
	if err := gc.Join(); err != nil {
		gc.Close()
		return nil, fmt.Errorf("agent: join group: %w", err)
	}

	prod, err := client.NewProducer(client.ProducerConfig{
		Addr: cfg.BrokerAddr, Topic: cfg.OutputTopic, NumPartitions: 1,
	})
	if err != nil {
		gc.Close()
		return nil, fmt.Errorf("agent: output producer: %w", err)
	}

	return &Agent{cfg: cfg, gc: gc, prod: prod}, nil
}

func (a *Agent) Close() error {
	a.prod.Close()
	return a.gc.Close()
}

// Run polls the input topic in a loop, processing and producing decisions
// until ctx is canceled.
func (a *Agent) Run(ctx context.Context) error {
	offsets := make(map[string]int64)
	for _, ap := range a.gc.Assignment() {
		key := fmt.Sprintf("%s/%d", ap.Topic, ap.Partition)
		committed, err := a.gc.FetchCommittedOffset(ap.Topic, ap.Partition)
		if err != nil {
			return fmt.Errorf("agent: fetch committed offset: %w", err)
		}
		if committed < 0 {
			committed = 0
		}
		offsets[key] = committed
	}

	ticker := time.NewTicker(a.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := a.pollOnce(ctx, offsets); err != nil {
				return err
			}
		}
	}
}

func (a *Agent) pollOnce(ctx context.Context, offsets map[string]int64) error {
	msgs, err := a.gc.FetchAssigned(offsets, 10)
	if err != nil {
		return fmt.Errorf("agent: fetch assigned: %w", err)
	}

	for _, m := range msgs {
		decision, err := a.reason(ctx, m)
		if err != nil {
			return fmt.Errorf("agent: reason about offset %d: %w", m.Offset, err)
		}

		payload, err := json.Marshal(decision)
		if err != nil {
			return fmt.Errorf("agent: marshal decision: %w", err)
		}
		if _, err := a.prod.Produce([]byte(decision.MessageKey), payload); err != nil {
			return fmt.Errorf("agent: produce decision: %w", err)
		}

		// Commit only after the downstream produce succeeds — if the
		// broker restarts between produce and commit, this message will
		// be reprocessed on restart, preserving at-least-once delivery.
		var topic string
		for _, ap := range a.gc.Assignment() {
			if ap.Partition == m.Partition {
				topic = ap.Topic
				break
			}
		}
		if err := a.gc.CommitOffset(topic, m.Partition, m.Offset+1); err != nil {
			return fmt.Errorf("agent: commit offset: %w", err)
		}
		offsets[fmt.Sprintf("%s/%d", topic, m.Partition)] = m.Offset + 1

		a.window = append(a.window, decision)
		if len(a.window) > a.cfg.WindowSize {
			a.window = a.window[len(a.window)-a.cfg.WindowSize:]
		}
	}
	return nil
}

func (a *Agent) reason(ctx context.Context, m client.Message) (Decision, error) {
	prompt := a.buildPrompt(m)

	respText, err := a.callClaude(ctx, prompt)
	if err != nil {
		return Decision{}, err
	}

	var parsed struct {
		Decision   string  `json:"decision"`
		Reason     string  `json:"reason"`
		Confidence float64 `json:"confidence"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(respText)), &parsed); err != nil {
		return Decision{}, fmt.Errorf("parse claude response as JSON: %w (raw: %q)", err, respText)
	}

	return Decision{
		MessageKey:  string(m.Key),
		Offset:      m.Offset,
		Decision:    parsed.Decision,
		Reason:      parsed.Reason,
		Confidence:  parsed.Confidence,
		ProcessedAt: time.Now().UTC(),
	}, nil
}

func (a *Agent) buildPrompt(m client.Message) string {
	var sb strings.Builder
	sb.WriteString("Recent decisions (most recent last):\n")
	if len(a.window) == 0 {
		sb.WriteString("(none yet)\n")
	}
	for _, d := range a.window {
		sb.WriteString(fmt.Sprintf("- key=%s decision=%s reason=%s\n", d.MessageKey, d.Decision, d.Reason))
	}
	sb.WriteString("\nNew message:\n")
	sb.WriteString(fmt.Sprintf("key=%s offset=%d value=%s\n", string(m.Key), m.Offset, string(m.Value)))
	return sb.String()
}

// ---- Anthropic Messages API client (net/http, no SDK) ----

type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	System    string             `json:"system,omitempty"`
	Messages  []anthropicMessage `json:"messages"`
}

type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthropicResponse struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func (a *Agent) callClaude(ctx context.Context, userPrompt string) (string, error) {
	reqBody := anthropicRequest{
		Model:     a.cfg.Model,
		MaxTokens: 300,
		System:    a.cfg.SystemPrompt,
		Messages:  []anthropicMessage{{Role: "user", Content: userPrompt}},
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.APIURL, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", a.cfg.AnthropicAPIKey)
	req.Header.Set("anthropic-version", anthropicVersion)

	resp, err := a.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("anthropic request: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("read anthropic response: %w", err)
	}

	var parsed anthropicResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return "", fmt.Errorf("decode anthropic response: %w (raw: %s)", err, string(respBody))
	}
	if parsed.Error != nil {
		return "", fmt.Errorf("anthropic API error (%s): %s", parsed.Error.Type, parsed.Error.Message)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("anthropic API returned status %d: %s", resp.StatusCode, string(respBody))
	}
	for _, block := range parsed.Content {
		if block.Type == "text" {
			return block.Text, nil
		}
	}
	return "", fmt.Errorf("anthropic response had no text content block")
}
