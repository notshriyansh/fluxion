package consumer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/notshriyansh/fluxion/consumer/idempotency"
	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

type recordingProcessor struct {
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

	// Simulate two deliveries of the same logical event.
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
