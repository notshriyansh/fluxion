package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Transport    string
	TargetURL    string
	KafkaBrokers []string
	KafkaTopic   string
	Events       int
	Workers      int
	Timeout      time.Duration
}

type EventPayload struct {
	ID     string `json:"id"`
	Event  string `json:"event"`
	UserID string `json:"userId"`
}

type Result struct {
	EventID string `json:"event_id"`
	Error   string `json:"error,omitempty"`
}

type Summary struct {
	Total                int      `json:"total"`
	Succeeded            int      `json:"succeeded"`
	Failed               int      `json:"failed"`
	Elapsed              string   `json:"elapsed"`
	ElapsedSeconds       float64  `json:"elapsed_seconds"`
	PublishRatePerSecond float64  `json:"publish_rate_per_second"`
	Failures             []Result `json:"failures,omitempty"`
}

type eventPublisher interface {
	Publish(ctx context.Context, payload EventPayload) error
	Close()
}

type httpPublisher struct {
	client    *http.Client
	targetURL string
}

func (p *httpPublisher) Publish(ctx context.Context, payload EventPayload) error {
	return publishHTTP(ctx, p.client, p.targetURL, payload)
}

func (p *httpPublisher) Close() {}

type kafkaPublisher struct {
	client  *kgo.Client
	topic   string
	timeout time.Duration
}

func newKafkaPublisher(cfg Config) (*kafkaPublisher, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}

	return &kafkaPublisher{
		client:  client,
		topic:   cfg.KafkaTopic,
		timeout: cfg.Timeout,
	}, nil
}

func (p *kafkaPublisher) Publish(ctx context.Context, payload EventPayload) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	publishCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	record := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(payload.UserID),
		Value: body,
	}

	if err := p.client.ProduceSync(publishCtx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish Kafka record: %w", err)
	}

	return nil
}

func (p *kafkaPublisher) Close() {
	p.client.Close()
}

func main() {
	cfg := Config{}

	defaultBrokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	defaultTopic := strings.TrimSpace(os.Getenv("KAFKA_TOPIC"))

	flag.StringVar(&cfg.Transport, "transport", "cloudflare", "Publishing transport: cloudflare or kafka")
	flag.StringVar(&cfg.TargetURL, "url", "https://fluxion-api.shriyansh707.workers.dev/v1/events", "HTTP producer endpoint URL")
	flag.StringVar(&cfg.KafkaTopic, "topic", defaultTopic, "Kafka topic")
	flag.StringVar(&defaultBrokers, "brokers", defaultBrokers, "Comma-separated Kafka broker addresses")
	flag.IntVar(&cfg.Events, "events", 100, "Number of events to publish")
	flag.IntVar(&cfg.Workers, "workers", 10, "Concurrent publishing workers")
	flag.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "Per-publish timeout")
	flag.Parse()

	if defaultBrokers != "" {
		for _, broker := range strings.Split(defaultBrokers, ",") {
			broker = strings.TrimSpace(broker)
			if broker != "" {
				cfg.KafkaBrokers = append(cfg.KafkaBrokers, broker)
			}
		}
	}

	if err := validateConfig(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "configuration error:", err)
		os.Exit(1)
	}

	runID, err := newRunID()
	if err != nil {
		fmt.Fprintln(os.Stderr, "generate run ID:", err)
		os.Exit(1)
	}

	var publisher eventPublisher

	switch cfg.Transport {
	case "cloudflare":
		publisher = &httpPublisher{
			client: &http.Client{
				Timeout: cfg.Timeout,
			},
			targetURL: cfg.TargetURL,
		}
	case "kafka":
		kafka, err := newKafkaPublisher(cfg)
		if err != nil {
			fmt.Fprintln(os.Stderr, "initialize Kafka publisher:", err)
			os.Exit(1)
		}
		publisher = kafka
	}

	defer publisher.Close()

	started := time.Now()
	summary := generate(context.Background(), publisher, cfg, runID)
	elapsed := time.Since(started)

	summary.Elapsed = elapsed.String()
	summary.ElapsedSeconds = elapsed.Seconds()

	if elapsed > 0 {
		summary.PublishRatePerSecond = float64(summary.Succeeded) / elapsed.Seconds()
	}

	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(summary); err != nil {
		fmt.Fprintln(os.Stderr, "encode summary:", err)
		os.Exit(1)
	}

	if summary.Failed > 0 {
		os.Exit(1)
	}
}

func validateConfig(cfg Config) error {
	switch cfg.Transport {
	case "", "cloudflare":
		if cfg.TargetURL == "" {
			return fmt.Errorf("url cannot be empty")
		}
	case "kafka":
		if len(cfg.KafkaBrokers) == 0 {
			return fmt.Errorf("at least one Kafka broker is required")
		}
		if cfg.KafkaTopic == "" {
			return fmt.Errorf("Kafka topic cannot be empty")
		}
	default:
		return fmt.Errorf("unsupported transport %q", cfg.Transport)
	}

	switch {
	case cfg.Events <= 0:
		return fmt.Errorf("events must be positive")
	case cfg.Workers <= 0:
		return fmt.Errorf("workers must be positive")
	case cfg.Timeout <= 0:
		return fmt.Errorf("timeout must be positive")
	}

	return nil
}

func generate(
	ctx context.Context,
	publisher eventPublisher,
	cfg Config,
	runID string,
) Summary {
	jobs := make(chan EventPayload)
	results := make(chan Result, cfg.Events)

	var workers sync.WaitGroup

	for i := 0; i < cfg.Workers; i++ {
		workers.Add(1)

		go func() {
			defer workers.Done()

			for payload := range jobs {
				err := publisher.Publish(ctx, payload)

				result := Result{
					EventID: payload.ID,
				}

				if err != nil {
					result.Error = err.Error()
				}

				results <- result
			}
		}()
	}

	for i := 0; i < cfg.Events; i++ {
		sequence := i + 1

		jobs <- EventPayload{
			ID:     fmt.Sprintf("loadgen-%s-%d", runID, sequence),
			Event:  "loadgen.event",
			UserID: fmt.Sprintf("loadgen-user-%d", sequence),
		}
	}

	close(jobs)

	workers.Wait()
	close(results)

	summary := Summary{
		Total: cfg.Events,
	}

	for result := range results {
		if result.Error != "" {
			summary.Failed++
			summary.Failures = append(summary.Failures, result)
			continue
		}

		summary.Succeeded++
	}

	return summary
}

func publishHTTP(
	ctx context.Context,
	client *http.Client,
	targetURL string,
	payload EventPayload,
) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		targetURL,
		bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

		return fmt.Errorf(
			"unexpected HTTP status %d: %s",
			resp.StatusCode,
			strings.TrimSpace(string(body)),
		)
	}

	return nil
}

func newRunID() (string, error) {
	var raw [8]byte

	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}

	return hex.EncodeToString(raw[:]), nil
}
