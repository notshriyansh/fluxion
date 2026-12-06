package consumer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/notshriyansh/fluxion/consumer/idempotency"
	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

const (
	visibilityTimeoutMs       = 30_000
	retryDelaySeconds         = 1
	deferredRetryDelaySeconds = 5
)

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
	}
}

type job struct {
	message queue.Message
}

type result struct {
	message queue.Message
	err     error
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

			message := currentJob.message
			err := c.handler.Handle(ctx, message.Body)

			select {
			case results <- result{
				message: message,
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
			visibilityTimeoutMs,
		)
		if err != nil {
			return fmt.Errorf("pull messages: %w", err)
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

			delaySeconds := retryDelaySeconds

			switch kind {
			case FailureRetryable:
				// Transient failure: retry normally.
			case FailurePermanent:
				// Do not ACK or discard. Let the configured queue
				// retry limit eventually move this message to the DLQ.
			case FailureDeferred:
				// Another worker owns the idempotency claim.
				// Back off to reduce repeated contention.
				delaySeconds = deferredRetryDelaySeconds
			default:
				// Defensive fallback for an unknown classification.
				log.Printf(
					"unknown failure classification: id=%s kind=%d; retrying",
					message.ID,
					kind,
				)
			}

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

	log.Printf(
		"batch resolved: acked=%d retried=%d",
		len(ackLeaseIDs),
		len(retries),
	)

	return nil
}
