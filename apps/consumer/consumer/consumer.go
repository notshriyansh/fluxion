package consumer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/notshriyansh/fluxion/consumer/idempotency"
	fluxionmetrics "github.com/notshriyansh/fluxion/consumer/metrics"
	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

const (
	defaultVisibilityTimeout  = 30 * time.Second
	defaultRetryDelay         = time.Second
	defaultDeferredRetryDelay = 5 * time.Second

	retryDelaySeconds         = 1
	deferredRetryDelaySeconds = 5
)

type Settings struct {
	VisibilityTimeout  time.Duration
	RetryDelay         time.Duration
	DeferredRetryDelay time.Duration
}

type queueAPI interface {
	Pull(
		ctx context.Context,
		batchSize int,
		visibilityTimeoutMs int,
	) ([]queue.Message, int, error)

	Resolve(
		ctx context.Context,
		ackLeaseIDs []string,
		retries []queue.Retry,
	) error
}

type Consumer struct {
	queue     queueAPI
	handler   *Handler
	workers   int
	batchSize int
	metrics   *fluxionmetrics.Metrics
	settings  Settings
}

func New(
	queueClient queueAPI,
	eventProcessor processor.Processor,
	idempotencyStore idempotency.Store,
	workers int,
	batchSize int,
) *Consumer {
	handler := NewHandler(eventProcessor, idempotencyStore)

	return NewWithHandler(
		queueClient,
		handler,
		workers,
		batchSize,
	)
}

func NewWithHandler(
	queueClient queueAPI,
	handler *Handler,
	workers int,
	batchSize int,
) *Consumer {
	return &Consumer{
		queue:     queueClient,
		handler:   handler,
		workers:   workers,
		batchSize: batchSize,
		settings: Settings{
			VisibilityTimeout:  defaultVisibilityTimeout,
			RetryDelay:         defaultRetryDelay,
			DeferredRetryDelay: defaultDeferredRetryDelay,
		},
	}
}

func (c *Consumer) WithSettings(settings Settings) (*Consumer, error) {
	if settings.VisibilityTimeout < time.Millisecond {
		return nil, fmt.Errorf("visibility timeout must be at least 1ms")
	}
	if settings.RetryDelay < 0 {
		return nil, fmt.Errorf("retry delay must not be negative")
	}
	if settings.DeferredRetryDelay < 0 {
		return nil, fmt.Errorf("deferred retry delay must not be negative")
	}

	c.settings = settings
	return c, nil
}

func durationToSecondsCeil(d time.Duration) int {
	if d <= 0 {
		return 0
	}

	return int((d + time.Second - 1) / time.Second)
}

func (c *Consumer) settingsWithDefaults() Settings {
	settings := c.settings

	if settings.VisibilityTimeout == 0 {
		settings.VisibilityTimeout = defaultVisibilityTimeout
	}
	if settings.RetryDelay == 0 {
		settings.RetryDelay = defaultRetryDelay
	}
	if settings.DeferredRetryDelay == 0 {
		settings.DeferredRetryDelay = defaultDeferredRetryDelay
	}

	return settings
}

func (c *Consumer) WithMetrics(m *fluxionmetrics.Metrics) *Consumer {
	c.metrics = m
	return c
}

type job struct {
	message queue.Message
}

type result struct {
	message queue.Message
	err     error
}

func failureKindLabel(kind FailureKind) string {
	return kind.String()
}

func (c *Consumer) Run(ctx context.Context) error {
	log.Printf(
		"consumer starting: workers=%d batch_size=%d",
		c.workers,
		c.batchSize,
	)

	jobs := make(chan job, c.workers*c.batchSize)
	results := make(chan result, c.workers*c.batchSize)

	var wg sync.WaitGroup
	wg.Add(c.workers)

	for i := 0; i < c.workers; i++ {
		go c.worker(ctx, jobs, results, &wg)
	}

	err := c.poll(ctx, jobs, results)

	close(jobs)
	wg.Wait()
	close(results)

	return err
}

func (c *Consumer) worker(
	ctx context.Context,
	jobs <-chan job,
	results chan<- result,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return

		case currentJob, ok := <-jobs:
			if !ok {
				return
			}

			if c.metrics != nil {
				c.metrics.IncActiveWorkers("cloudflare")
			}

			started := time.Now()
			err := c.handler.Handle(ctx, currentJob.message.Body)
			duration := time.Since(started)

			if c.metrics != nil {
				c.metrics.DecActiveWorkers("cloudflare")
				c.metrics.RecordProcessingDuration("cloudflare", duration)

				if err == nil {
					c.metrics.RecordProcessed("cloudflare")
				} else {
					kind := ClassifyFailure(err)
					c.metrics.RecordFailed("cloudflare", failureKindLabel(kind))

					if kind == FailureDeferred {
						c.metrics.RecordDeferred("cloudflare")
					}
				}
			}

			select {
			case results <- result{
				message: currentJob.message,
				err:     err,
			}:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (c *Consumer) poll(
	ctx context.Context,
	jobs chan<- job,
	results <-chan result,
) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		messages, backlog, err := c.queue.Pull(
			ctx,
			c.batchSize,
			int(c.settingsWithDefaults().VisibilityTimeout/time.Millisecond),
		)
		if err != nil {
			return fmt.Errorf("pull messages: %w", err)
		}

		if c.metrics != nil {
			for range messages {
				c.metrics.RecordReceived("cloudflare")
			}
		}

		if len(messages) == 0 {
			log.Printf("queue empty: backlog=%d", backlog)

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}

			continue
		}

		for _, message := range messages {
			select {
			case jobs <- job{message: message}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if err := c.resolveBatch(ctx, len(messages), results); err != nil {
			return err
		}
	}
}

func (c *Consumer) resolveBatch(
	ctx context.Context,
	expected int,
	results <-chan result,
) error {
	var ackLeaseIDs []string
	var retries []queue.Retry

	retryCounts := make(map[string]int)

	settings := c.settingsWithDefaults()

	for i := 0; i < expected; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case workerResult := <-results:
			message := workerResult.message
			kind := ClassifyFailure(workerResult.err)

			if kind == FailureNone {
				ackLeaseIDs = append(ackLeaseIDs, message.LeaseID)
				continue
			}

			log.Printf(
				"message failed: id=%s attempts=%d kind=%d error=%v",
				message.ID,
				message.Attempts,
				kind,
				workerResult.err,
			)

			delaySeconds := durationToSecondsCeil(settings.RetryDelay)

			switch kind {
			case FailureRetryable:
			case FailurePermanent:
			case FailureDeferred:
				delaySeconds = durationToSecondsCeil(settings.DeferredRetryDelay)
			default:
				log.Printf(
					"unknown failure classification: id=%s kind=%d; retrying",
					message.ID,
					kind,
				)
			}

			retryCounts[failureKindLabel(kind)]++

			retries = append(retries, queue.Retry{
				LeaseID:      message.LeaseID,
				DelaySeconds: delaySeconds,
			})
		}
	}

	if len(ackLeaseIDs) == 0 && len(retries) == 0 {
		return nil
	}

	if err := c.queue.Resolve(ctx, ackLeaseIDs, retries); err != nil {
		return fmt.Errorf("resolve messages: %w", err)
	}

	if c.metrics != nil {
		for range ackLeaseIDs {
			c.metrics.RecordAcked("cloudflare")
		}

		for failureKind, count := range retryCounts {
			for range count {
				c.metrics.RecordRetried("cloudflare", failureKind)
			}
		}
	}

	log.Printf(
		"batch resolved: acked=%d retried=%d",
		len(ackLeaseIDs),
		len(retries),
	)

	return nil
}
