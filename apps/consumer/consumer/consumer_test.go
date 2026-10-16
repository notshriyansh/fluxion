package consumer

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/notshriyansh/fluxion/consumer/idempotency"
	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

type recordingProcessor struct {
	calls atomic.Int32
}

type blockingProcessor struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

type failOnceProcessor struct {
	calls atomic.Int32
}

func (p *recordingProcessor) Process(
	ctx context.Context,
	event processor.Event,
) error {
	p.calls.Add(1)
	return nil
}

func TestWorkerSkipsCompletedDuplicate(t *testing.T) {
	eventBody := `{
		"id": "evt_123",
		"event": "user.created",
		"userId": "user-123"
	}`

	message := queue.Message{
		ID:      "queue-message-1",
		Body:    eventBody,
		LeaseID: "lease-1",
	}

	eventProcessor := &recordingProcessor{}

	c := &Consumer{
		processor:   eventProcessor,
		idempotency: idempotency.NewMemoryStore(),
	}

	jobs := make(chan job, 2)
	results := make(chan result, 2)

	jobs <- job{message: message}
	jobs <- job{message: message}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(1)

	go c.worker(
		context.Background(),
		jobs,
		results,
		&wg,
	)

	wg.Wait()
	close(results)

	resultCount := 0

	for result := range results {
		resultCount++

		if result.err != nil {
			t.Errorf("expected successful handling, got: %v", result.err)
		}
	}

	if resultCount != 2 {
		t.Fatalf("expected 2 results, got %d", resultCount)
	}

	if got := eventProcessor.calls.Load(); got != 1 {
		t.Fatalf("expected processor to run once, got %d calls", got)
	}
}

func (p *blockingProcessor) Process(
	ctx context.Context,
	event processor.Event,
) error {
	p.calls.Add(1)

	select {
	case p.started <- struct{}{}:
	default:
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.release:
		return nil
	}
}

func TestConcurrentDuplicateIsNotProcessedTwice(t *testing.T) {
	eventBody := `{
		"id": "evt_concurrent_123",
		"event": "user.created",
		"userId": "user-123"
	}`

	message := queue.Message{
		ID:      "queue-message-1",
		Body:    eventBody,
		LeaseID: "lease-1",
	}

	eventProcessor := &blockingProcessor{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}

	c := &Consumer{
		processor:   eventProcessor,
		idempotency: idempotency.NewMemoryStore(),
	}

	jobs := make(chan job, 2)
	results := make(chan result, 2)

	var wg sync.WaitGroup
	wg.Add(2)

	go c.worker(context.Background(), jobs, results, &wg)
	go c.worker(context.Background(), jobs, results, &wg)

	jobs <- job{message: message}

	select {
	case <-eventProcessor.started:
	case <-time.After(2 * time.Second):
		close(eventProcessor.release)
		close(jobs)
		wg.Wait()
		t.Fatal("first delivery did not start processing")
	}

	jobs <- job{message: message}

	var duplicateResult result

	select {
	case duplicateResult = <-results:
	case <-time.After(2 * time.Second):
		close(eventProcessor.release)
		close(jobs)
		wg.Wait()
		t.Fatal("second delivery did not produce a result")
	}

	if duplicateResult.err == nil ||
		!strings.Contains(duplicateResult.err.Error(), "already processing") {
		close(eventProcessor.release)
		close(jobs)
		wg.Wait()
		t.Fatalf(
			"expected duplicate to be retried as already processing, got %v",
			duplicateResult.err,
		)
	}

	close(eventProcessor.release)
	close(jobs)
	wg.Wait()
	close(results)

	remainingResults := 0

	for result := range results {
		remainingResults++

		if result.err != nil {
			t.Errorf("expected first delivery to succeed, got %v", result.err)
		}
	}

	if remainingResults != 1 {
		t.Fatalf("expected one remaining result, got %d", remainingResults)
	}

	if got := eventProcessor.calls.Load(); got != 1 {
		t.Fatalf("expected processor to run once, got %d calls", got)
	}
}

func (p *failOnceProcessor) Process(
	ctx context.Context,
	event processor.Event,
) error {
	if p.calls.Add(1) == 1 {
		return fmt.Errorf("simulated transient failure")
	}

	return nil
}

func TestWorkerReleasesClaimAfterFailure(t *testing.T) {
	eventBody := `{
		"id": "evt_retry_123",
		"event": "user.created",
		"userId": "user-123"
	}`

	message := queue.Message{
		ID:      "queue-message-retry",
		Body:    eventBody,
		LeaseID: "lease-retry",
	}

	eventProcessor := &failOnceProcessor{}
	store := idempotency.NewMemoryStore()

	c := &Consumer{
		processor:   eventProcessor,
		idempotency: store,
	}

	jobs := make(chan job, 2)
	results := make(chan result, 2)

	var wg sync.WaitGroup
	wg.Add(1)

	go c.worker(
		context.Background(),
		jobs,
		results,
		&wg,
	)

	jobs <- job{message: message}
	first := <-results

	if first.err == nil {
		t.Fatal("expected first processing attempt to fail")
	}

	jobs <- job{message: message}
	second := <-results

	if second.err != nil {
		t.Fatalf("expected retry to succeed, got: %v", second.err)
	}

	jobs <- job{message: message}
	third := <-results

	if third.err != nil {
		t.Fatalf("expected completed duplicate to be skipped, got: %v", third.err)
	}

	close(jobs)
	wg.Wait()
	close(results)

	if got := eventProcessor.calls.Load(); got != 2 {
		t.Fatalf("expected processor to run twice, got %d calls", got)
	}
}
