package consumer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

type Consumer struct {
	queue     *queue.Client
	processor processor.Processor
	workers   int
	batchSize int
}

func New(
	queueClient *queue.Client,
	eventProcessor processor.Processor,
	workers int,
	batchSize int,
) *Consumer {
	return &Consumer{
		queue:     queueClient,
		processor: eventProcessor,
		workers:   workers,
		batchSize: batchSize,
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	log.Printf(
		"consumer starting: workers=%d batch_size=%d",
		c.workers,
		c.batchSize,
	)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		default:
		}

		messages, backlog, err := c.queue.Pull(
			ctx,
			c.batchSize,
			30_000,
		)
		if err != nil {
			return fmt.Errorf("pull messages: %w", err)
		}

		if len(messages) == 0 {
			log.Printf("queue empty: backlog=%d", backlog)

			select {
			case <-ctx.Done():
				return ctx.Err()

			case <-time.After(1 * time.Second):
			}

			continue
		}

		if err := c.processBatch(ctx, messages); err != nil {
			return err
		}
	}
}

func (c *Consumer) processBatch(
	ctx context.Context,
	messages []queue.Message,
) error {
	type result struct {
		leaseID string
		err     error
	}

	jobs := make(chan queue.Message)
	results := make(chan result, len(messages))

	var wg sync.WaitGroup

	workerCount := c.workers
	if workerCount > len(messages) {
		workerCount = len(messages)
	}

	wg.Add(workerCount)

	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()

			for message := range jobs {
				event, err := processor.DecodeEvent(message.Body)
				if err != nil {
					results <- result{
						leaseID: message.LeaseID,
						err:     err,
					}
					continue
				}

				err = c.processor.Process(ctx, event)

				results <- result{
					leaseID: message.LeaseID,
					err:     err,
				}
			}
		}()
	}

	for _, message := range messages {
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			close(results)

			return ctx.Err()

		case jobs <- message:
		}
	}

	close(jobs)
	wg.Wait()
	close(results)

	var ackLeaseIDs []string
	var retryLeaseIDs []string

	for result := range results {
		if result.err != nil {
			log.Printf(
				"message failed: lease=%s error=%v",
				result.leaseID,
				result.err,
			)

			retryLeaseIDs = append(
				retryLeaseIDs,
				result.leaseID,
			)

			continue
		}

		ackLeaseIDs = append(
			ackLeaseIDs,
			result.leaseID,
		)
	}

	if len(ackLeaseIDs) == 0 && len(retryLeaseIDs) == 0 {
		return nil
	}

	if err := c.queue.Resolve(
		ctx,
		ackLeaseIDs,
		retryLeaseIDs,
	); err != nil {
		return fmt.Errorf("resolve messages: %w", err)
	}

	log.Printf(
		"batch resolved: acked=%d retried=%d",
		len(ackLeaseIDs),
		len(retryLeaseIDs),
	)

	return nil
}
