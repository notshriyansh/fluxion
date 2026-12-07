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
)

type Config struct {
	TargetURL string
	Events    int
	Workers   int
	Timeout   time.Duration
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
	Total             int      `json:"total"`
	Succeeded         int      `json:"succeeded"`
	Failed            int      `json:"failed"`
	Elapsed           string   `json:"elapsed"`
	ElapsedSeconds    float64  `json:"elapsed_seconds"`
	RequestsPerSecond float64  `json:"requests_per_second"`
	Failures          []Result `json:"failures,omitempty"`
}

func main() {
	cfg := Config{}

	flag.StringVar(&cfg.TargetURL, "url", "https://fluxion-api.shriyansh707.workers.dev/v1/events", "Producer endpoint URL")
	flag.IntVar(&cfg.Events, "events", 100, "Number of events to publish")
	flag.IntVar(&cfg.Workers, "workers", 10, "Concurrent publishing workers")
	flag.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "HTTP request timeout")
	flag.Parse()

	if err := validateConfig(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "configuration error:", err)
		os.Exit(1)
	}

	runID, err := newRunID()
	if err != nil {
		fmt.Fprintln(os.Stderr, "generate run ID:", err)
		os.Exit(1)
	}

	client := &http.Client{
		Timeout: cfg.Timeout,
	}

	started := time.Now()
	summary := generate(context.Background(), client, cfg, runID)
	elapsed := time.Since(started)

	summary.Elapsed = elapsed.String()
	summary.ElapsedSeconds = elapsed.Seconds()

	if elapsed > 0 {
		summary.RequestsPerSecond = float64(summary.Succeeded) / elapsed.Seconds()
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
	switch {
	case cfg.TargetURL == "":
		return fmt.Errorf("url cannot be empty")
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
	client *http.Client,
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
				err := publish(ctx, client, cfg.TargetURL, payload)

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

func publish(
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
