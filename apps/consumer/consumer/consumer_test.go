package consumer

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/notshriyansh/fluxion/consumer/idempotency"
	fluxionmetrics "github.com/notshriyansh/fluxion/consumer/metrics"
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

type fakeQueue struct {
	ackLeaseIDs      []string
	retries          []queue.Retry
	resolveErr       error
	pullBatchSize    int
	pullVisibilityMs int
	pullMessages     []queue.Message
	pullBacklog      int
	pullCalls        int
	pullCalled       chan struct{}
}

type failingRenewStore struct {
	idempotency.Store
	renewErr   error
	renewCalls atomic.Int32
}

type pollTestQueue struct {
	messages []queue.Message
	cancel   context.CancelFunc
}

func metricsOutput(t *testing.T, m *fluxionmetrics.Metrics) string {
	t.Helper()

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/metrics", nil)

	m.Handler().ServeHTTP(recorder, request)

	if recorder.Code != 200 {
		t.Fatalf("expected metrics status 200, got %d", recorder.Code)
	}

	return recorder.Body.String()
}

func TestWorkerRecordsProcessingMetrics(t *testing.T) {
	eventBody := `{
        "id": "evt_metrics_123",
        "event": "user.created",
        "userId": "user-123"
    }`

	m := fluxionmetrics.New()

	c := &Consumer{
		handler: NewHandler(
			&recordingProcessor{},
			idempotency.NewMemoryStore(),
		),
		metrics: m,
	}

	jobs := make(chan job, 1)
	results := make(chan result, 1)

	jobs <- job{
		message: queue.Message{
			ID:      "message-metrics",
			Body:    eventBody,
			LeaseID: "lease-metrics",
		},
	}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(1)

	go c.worker(context.Background(), jobs, results, &wg)

	wg.Wait()
	close(results)

	got := metricsOutput(t, m)

	expected := []string{
		`fluxion_events_processed_total{transport="cloudflare"} 1`,
		`fluxion_event_processing_duration_seconds_count{transport="cloudflare"} 1`,
		`fluxion_workers_active{transport="cloudflare"} 0`,
	}

	for _, metric := range expected {
		if !strings.Contains(got, metric) {
			t.Errorf("expected metric %q in output:\n%s", metric, got)
		}
	}
}

func TestResolveBatchRecordsResolutionMetrics(t *testing.T) {
	fake := &fakeQueue{}
	m := fluxionmetrics.New()

	c := &Consumer{
		queue:   fake,
		metrics: m,
	}

	results := make(chan result, 2)

	results <- result{
		message: queue.Message{
			ID:      "success",
			LeaseID: "lease-success",
		},
	}

	results <- result{
		message: queue.Message{
			ID:      "failure",
			LeaseID: "lease-failure",
		},
		err: errors.New("temporary failure"),
	}

	if err := c.resolveBatch(context.Background(), 2, results); err != nil {
		t.Fatalf("resolveBatch failed: %v", err)
	}

	got := metricsOutput(t, m)

	expected := []string{
		`fluxion_events_acked_total{transport="cloudflare"} 1`,
		`fluxion_events_retried_total{failure_kind="retryable",transport="cloudflare"} 1`,
	}

	for _, metric := range expected {
		if !strings.Contains(got, metric) {
			t.Errorf("expected metric %q in output:\n%s", metric, got)
		}
	}
}

func TestResolveBatchDoesNotRecordMetricsOnResolutionFailure(t *testing.T) {
	fake := &fakeQueue{
		resolveErr: errors.New("simulated Cloudflare API failure"),
	}

	m := fluxionmetrics.New()

	c := &Consumer{
		queue:   fake,
		metrics: m,
	}

	results := make(chan result, 1)
	results <- result{
		message: queue.Message{
			ID:      "success",
			LeaseID: "lease-success",
		},
	}

	if err := c.resolveBatch(context.Background(), 1, results); err == nil {
		t.Fatal("expected resolution error")
	}

	got := metricsOutput(t, m)

	if strings.Contains(got, `fluxion_events_acked_total{transport="cloudflare"}`) {
		t.Errorf("ACK metric should not be recorded after failed resolution:\n%s", got)
	}
}

func (q *pollTestQueue) Pull(
	ctx context.Context,
	batchSize int,
	visibilityTimeoutMs int,
) ([]queue.Message, int, error) {
	messages := q.messages
	q.messages = nil
	return messages, 0, nil
}

func (q *pollTestQueue) Resolve(
	ctx context.Context,
	ackLeaseIDs []string,
	retries []queue.Retry,
) error {
	q.cancel()
	return nil
}

func TestPollRecordsReceivedMessages(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eventBody := `{
        "id": "evt_received_metrics",
        "event": "user.created",
        "userId": "user-123"
    }`

	fake := &pollTestQueue{
		messages: []queue.Message{
			{
				ID:      "message-received",
				Body:    eventBody,
				LeaseID: "lease-received",
			},
		},
		cancel: cancel,
	}

	m := fluxionmetrics.New()

	c := &Consumer{
		queue: fake,
		handler: NewHandler(
			&recordingProcessor{},
			idempotency.NewMemoryStore(),
		),
		workers:   1,
		batchSize: 1,
		metrics:   m,
	}

	jobs := make(chan job, 1)
	results := make(chan result, 1)

	var wg sync.WaitGroup
	wg.Add(1)

	go c.worker(ctx, jobs, results, &wg)

	err := c.poll(ctx, jobs, results)

	close(jobs)
	wg.Wait()

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}

	got := metricsOutput(t, m)

	expected := `fluxion_events_received_total{transport="cloudflare"} 1`

	if !strings.Contains(got, expected) {
		t.Fatalf("expected metric %q in output:\n%s", expected, got)
	}
}

func (s *failingRenewStore) Renew(
	ctx context.Context,
	eventID string,
	token string,
) error {
	s.renewCalls.Add(1)
	return s.renewErr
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
		handler: NewHandler(eventProcessor, idempotency.NewMemoryStore()),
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
		handler: NewHandler(eventProcessor, idempotency.NewMemoryStore()),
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
		handler: NewHandler(eventProcessor, store),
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

func (q *fakeQueue) Pull(
	ctx context.Context,
	batchSize int,
	visibilityTimeoutMs int,
) ([]queue.Message, int, error) {
	q.pullBatchSize = batchSize
	q.pullVisibilityMs = visibilityTimeoutMs
	q.pullCalls++

	if q.pullCalled != nil {
		select {
		case q.pullCalled <- struct{}{}:
		default:
		}
	}

	return q.pullMessages, q.pullBacklog, nil
}

func (q *fakeQueue) Resolve(
	ctx context.Context,
	ackLeaseIDs []string,
	retries []queue.Retry,
) error {
	q.ackLeaseIDs = append([]string(nil), ackLeaseIDs...)
	q.retries = append([]queue.Retry(nil), retries...)
	return q.resolveErr
}

func TestResolveBatchSeparatesAcksAndRetries(t *testing.T) {
	fake := &fakeQueue{}
	c := &Consumer{queue: fake}

	results := make(chan result, 3)
	results <- result{
		message: queue.Message{ID: "msg-success", LeaseID: "lease-success"},
	}
	results <- result{
		message: queue.Message{ID: "msg-failed", LeaseID: "lease-failed"},
		err:     errors.New("simulated processing failure"),
	}
	results <- result{
		message: queue.Message{ID: "msg-duplicate", LeaseID: "lease-duplicate"},
	}

	if err := c.resolveBatch(context.Background(), 3, results); err != nil {
		t.Fatalf("resolveBatch returned an unexpected error: %v", err)
	}

	sort.Strings(fake.ackLeaseIDs)

	expectedAcks := []string{"lease-duplicate", "lease-success"}
	expectedRetries := []string{"lease-failed"}

	if len(fake.ackLeaseIDs) != len(expectedAcks) {
		t.Fatalf("expected ACKs %v, got %v", expectedAcks, fake.ackLeaseIDs)
	}

	for i := range expectedAcks {
		if fake.ackLeaseIDs[i] != expectedAcks[i] {
			t.Fatalf("expected ACKs %v, got %v", expectedAcks, fake.ackLeaseIDs)
		}
	}

	if len(fake.retries) != len(expectedRetries) {
		t.Fatalf("expected retries %v, got %v", expectedRetries, fake.retries)
	}

	for i := range expectedRetries {
		if fake.retries[i].LeaseID != expectedRetries[i] {
			t.Fatalf("expected retries %v, got %v", expectedRetries, fake.retries)
		}

		if fake.retries[i].DelaySeconds != 1 {
			t.Fatalf(
				"expected retry delay of 1 second, got %d",
				fake.retries[i].DelaySeconds,
			)
		}
	}
}

func TestResolveBatchReturnsQueueResolutionError(t *testing.T) {
	resolveErr := errors.New("simulated queue API failure")
	fake := &fakeQueue{resolveErr: resolveErr}
	c := &Consumer{queue: fake}

	results := make(chan result, 1)
	results <- result{
		message: queue.Message{ID: "msg-success", LeaseID: "lease-success"},
	}

	err := c.resolveBatch(context.Background(), 1, results)
	if !errors.Is(err, resolveErr) {
		t.Fatalf("expected wrapped resolution error %v, got %v", resolveErr, err)
	}
}

func TestWorkerRenewsClaimDuringLongProcessing(t *testing.T) {
	eventBody := `{
		"id": "evt_heartbeat_123",
		"event": "user.created",
		"userId": "user-123"
	}`

	message := queue.Message{
		ID:      "queue-message-heartbeat",
		Body:    eventBody,
		LeaseID: "lease-heartbeat",
	}

	store := idempotency.NewMemoryStore(150 * time.Millisecond)

	eventProcessor := &blockingProcessor{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}

	c := &Consumer{
		handler: NewHandler(eventProcessor, store),
	}

	jobs := make(chan job, 1)
	results := make(chan result, 1)

	var wg sync.WaitGroup
	wg.Add(1)

	go c.worker(context.Background(), jobs, results, &wg)

	jobs <- job{message: message}

	select {
	case <-eventProcessor.started:
	case <-time.After(2 * time.Second):
		close(eventProcessor.release)
		close(jobs)
		wg.Wait()
		t.Fatal("processor did not start")
	}

	time.Sleep(400 * time.Millisecond)

	duplicate, err := store.TryStart(
		context.Background(),
		"evt_heartbeat_123",
	)
	if err != nil {
		t.Fatalf("check duplicate claim: %v", err)
	}

	if duplicate.Status != idempotency.AlreadyProcessing {
		t.Fatalf(
			"expected active claim to be renewed, got status %d",
			duplicate.Status,
		)
	}

	close(eventProcessor.release)

	select {
	case got := <-results:
		if got.err != nil {
			t.Fatalf("expected processing success, got: %v", got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not finish")
	}

	close(jobs)
	wg.Wait()

	completed, err := store.TryStart(
		context.Background(),
		"evt_heartbeat_123",
	)
	if err != nil {
		t.Fatalf("check completed claim: %v", err)
	}

	if completed.Status != idempotency.AlreadyCompleted {
		t.Fatalf(
			"expected completed claim, got status %d",
			completed.Status,
		)
	}
}

func TestWorkerDoesNotCompleteClaimAfterRenewalFailure(t *testing.T) {
	eventBody := `{
		"id": "evt_renew_failure_123",
		"event": "user.created",
		"userId": "user-123"
	}`

	message := queue.Message{
		ID:      "queue-message-renew-failure",
		Body:    eventBody,
		LeaseID: "lease-renew-failure",
	}

	renewErr := errors.New("simulated renewal failure")
	baseStore := idempotency.NewMemoryStore(300 * time.Millisecond)

	store := &failingRenewStore{
		Store:    baseStore,
		renewErr: renewErr,
	}

	eventProcessor := &blockingProcessor{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}

	c := &Consumer{
		handler: NewHandler(eventProcessor, store),
	}

	jobs := make(chan job, 1)
	results := make(chan result, 1)

	var wg sync.WaitGroup
	wg.Add(1)

	go c.worker(context.Background(), jobs, results, &wg)

	jobs <- job{message: message}

	select {
	case <-eventProcessor.started:
	case <-time.After(2 * time.Second):
		close(jobs)
		wg.Wait()
		t.Fatal("processor did not start")
	}

	var got result

	select {
	case got = <-results:
	case <-time.After(2 * time.Second):
		close(jobs)
		wg.Wait()
		t.Fatal("worker did not return after renewal failure")
	}

	if !errors.Is(got.err, renewErr) {
		t.Fatalf("expected renewal error %v, got %v", renewErr, got.err)
	}

	if store.renewCalls.Load() == 0 {
		t.Fatal("expected at least one renewal attempt")
	}

	close(jobs)
	wg.Wait()

	retryClaim, err := baseStore.TryStart(
		context.Background(),
		"evt_renew_failure_123",
	)
	if err != nil {
		t.Fatalf("attempt to reacquire claim: %v", err)
	}

	if retryClaim.Status != idempotency.Started {
		t.Fatalf(
			"expected claim to be released for retry, got status %d",
			retryClaim.Status,
		)
	}
}

func TestResolveBatchUsesConfiguredRetryDelays(t *testing.T) {
	fake := &fakeQueue{}

	c := NewWithHandler(
		fake,
		nil,
		1,
		1,
	)

	configured := Settings{
		VisibilityTimeout:  45 * time.Second,
		RetryDelay:         1500 * time.Millisecond,
		DeferredRetryDelay: 7 * time.Second,
	}

	c, err := c.WithSettings(configured)
	if err != nil {
		t.Fatalf("WithSettings returned an unexpected error: %v", err)
	}

	results := make(chan result, 2)

	results <- result{
		message: queue.Message{
			ID:      "retryable",
			LeaseID: "lease-retryable",
		},
		err: errors.New("temporary failure"),
	}

	results <- result{
		message: queue.Message{
			ID:      "deferred",
			LeaseID: "lease-deferred",
		},
		err: deferredError("event-123"),
	}

	if err := c.resolveBatch(context.Background(), 2, results); err != nil {
		t.Fatalf("resolveBatch returned an unexpected error: %v", err)
	}

	if len(fake.retries) != 2 {
		t.Fatalf("expected 2 retries, got %d", len(fake.retries))
	}

	if fake.retries[0].DelaySeconds != 2 {
		t.Errorf("expected normal retry delay 2, got %d", fake.retries[0].DelaySeconds)
	}

	if fake.retries[1].DelaySeconds != 7 {
		t.Errorf("expected deferred retry delay 7, got %d", fake.retries[1].DelaySeconds)
	}
}

func TestDurationToSecondsCeil(t *testing.T) {
	tests := []struct {
		name  string
		input time.Duration
		want  int
	}{
		{name: "zero", input: 0, want: 0},
		{name: "exact second", input: time.Second, want: 1},
		{name: "fractional second", input: 1500 * time.Millisecond, want: 2},
		{name: "small fraction", input: time.Millisecond, want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := durationToSecondsCeil(tt.input)
			if got != tt.want {
				t.Fatalf("expected %d seconds, got %d", tt.want, got)
			}
		})
	}
}

func TestPollUsesConfiguredVisibilityTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fake := &fakeQueue{
		pullCalled: make(chan struct{}, 1),
	}

	c := NewWithHandler(fake, nil, 1, 25)

	c, err := c.WithSettings(Settings{
		VisibilityTimeout:  45 * time.Second,
		RetryDelay:         time.Second,
		DeferredRetryDelay: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("WithSettings returned an unexpected error: %v", err)
	}

	done := make(chan error, 1)

	go func() {
		done <- c.poll(ctx, make(chan job, 1), make(chan result, 1))
	}()

	select {
	case <-fake.pullCalled:
	case <-time.After(time.Second):
		t.Fatal("poll did not call Pull")
	}

	cancel()

	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}

	if fake.pullVisibilityMs != 45_000 {
		t.Fatalf("expected visibility timeout 45000ms, got %d", fake.pullVisibilityMs)
	}

	if fake.pullBatchSize != 25 {
		t.Fatalf("expected batch size 25, got %d", fake.pullBatchSize)
	}
}

func TestResolveBatchFailurePolicies(t *testing.T) {
	tests := []struct {
		name          string
		err           error
		wantAck       bool
		wantRetry     bool
		wantDelaySecs int
	}{
		{
			name:    "successful processing is acknowledged",
			err:     nil,
			wantAck: true,
		},
		{
			name:          "retryable failure uses normal delay",
			err:           errors.New("temporary processor failure"),
			wantRetry:     true,
			wantDelaySecs: retryDelaySeconds,
		},
		{
			name:          "permanent failure is retried toward DLQ",
			err:           Permanent(errors.New("invalid event")),
			wantRetry:     true,
			wantDelaySecs: retryDelaySeconds,
		},
		{
			name:          "deferred failure uses longer delay",
			err:           deferredError("evt-123"),
			wantRetry:     true,
			wantDelaySecs: deferredRetryDelaySeconds,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeQueue{}
			c := &Consumer{queue: fake}

			results := make(chan result, 1)
			results <- result{
				message: queue.Message{
					ID:      "message-123",
					LeaseID: "lease-123",
				},
				err: tt.err,
			}

			if err := c.resolveBatch(context.Background(), 1, results); err != nil {
				t.Fatalf("resolveBatch returned an unexpected error: %v", err)
			}

			if got := len(fake.ackLeaseIDs) == 1; got != tt.wantAck {
				t.Errorf("expected acknowledged=%t, got %t", tt.wantAck, got)
			}

			if got := len(fake.retries) == 1; got != tt.wantRetry {
				t.Errorf("expected retried=%t, got %t", tt.wantRetry, got)
			}

			if tt.wantRetry {
				if fake.retries[0].LeaseID != "lease-123" {
					t.Errorf(
						"expected retry lease ID lease-123, got %q",
						fake.retries[0].LeaseID,
					)
				}

				if fake.retries[0].DelaySeconds != tt.wantDelaySecs {
					t.Errorf(
						"expected retry delay %d, got %d",
						tt.wantDelaySecs,
						fake.retries[0].DelaySeconds,
					)
				}
			}
		})
	}
}
