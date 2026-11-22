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

const visibilityTimeoutMs = 30_000

type queueAPI interface {
	Pull(
		ctx context.Context,
		batchSize int,
		visibilityTimeoutMs int,
	) ([]queue.Message, int, error)

	Resolve(
		ctx context.Context,
		ackLeaseIDs []string,
		retryLeaseIDs []string,
	) error
}

type Consumer struct {
	queue       queueAPI
	processor   processor.Processor
	idempotency idempotency.Store
	workers     int
	batchSize   int
}

func New(
	queueClient queueAPI,
	eventProcessor processor.Processor,
	idempotencyStore idempotency.Store,
	workers int,
	batchSize int,
) *Consumer {
	return &Consumer{
		queue:       queueClient,
		processor:   eventProcessor,
		idempotency: idempotencyStore,
		workers:     workers,
		batchSize:   batchSize,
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

func (c *Consumer) processWithHeartbeat(
	ctx context.Context,
	event processor.Event,
	claim idempotency.Claim,
) error {
	interval := c.idempotency.LeaseDuration() / 3
	if interval <= 0 {
		return fmt.Errorf("invalid idempotency lease duration")
	}

	processCtx, cancelProcess := context.WithCancel(ctx)
	defer cancelProcess()

	stopHeartbeat := make(chan struct{})
	heartbeatDone := make(chan struct{})
	renewErr := make(chan error, 1)

	go func() {
		defer close(heartbeatDone)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-stopHeartbeat:
				return
			case <-ticker.C:
				if err := c.idempotency.Renew(
					ctx,
					event.ID,
					claim.Token,
				); err != nil {
					renewErr <- fmt.Errorf(
						"renew idempotency claim: %w",
						err,
					)
					cancelProcess()
					return
				}
			}
		}
	}()

	processErr := c.processor.Process(processCtx, event)

	close(stopHeartbeat)
	<-heartbeatDone

	select {
	case err := <-renewErr:
		if processErr != nil {
			return fmt.Errorf("%w (processor also returned: %v)", err, processErr)
		}
		return err
	default:
		return processErr
	}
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
			event, err := processor.DecodeEvent(message.Body)

			if err == nil {
				claim, storeErr := c.idempotency.TryStart(ctx, event.ID)

				if storeErr != nil {
					err = fmt.Errorf("check idempotency: %w", storeErr)
				} else {
					switch claim.Status {
					case idempotency.AlreadyCompleted:
						log.Printf(
							"skipping completed event: event_id=%s",
							event.ID,
						)

					case idempotency.AlreadyProcessing:
						err = fmt.Errorf(
							"event already processing: event_id=%s",
							event.ID,
						)

					case idempotency.Started:
						err = c.processWithHeartbeat(ctx, event, claim)

						if err != nil {
							if releaseErr := c.idempotency.Release(
								ctx,
								event.ID,
								claim.Token,
							); releaseErr != nil {
								err = fmt.Errorf(
									"%w; release idempotency claim: %v",
									err,
									releaseErr,
								)
							}
						} else {
							// Do not release the claim if completion recording
							// fails: processing may already have had side effects.
							err = c.idempotency.MarkCompleted(
								ctx,
								event.ID,
								claim.Token,
							)
						}

					default:
						err = fmt.Errorf(
							"unexpected idempotency result: %d",
							claim.Status,
						)
					}
				}
			}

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
	var retryLeaseIDs []string

	for i := 0; i < expected; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case workerResult := <-results:
			message := workerResult.message

			if workerResult.err != nil {
				log.Printf(
					"message failed: id=%s attempts=%d error=%v",
					message.ID,
					message.Attempts,
					workerResult.err,
				)

				retryLeaseIDs = append(retryLeaseIDs, message.LeaseID)
				continue
			}

			ackLeaseIDs = append(ackLeaseIDs, message.LeaseID)
		}
	}

	if len(ackLeaseIDs) == 0 && len(retryLeaseIDs) == 0 {
		return nil
	}

	if err := c.queue.Resolve(ctx, ackLeaseIDs, retryLeaseIDs); err != nil {
		return fmt.Errorf("resolve messages: %w", err)
	}

	log.Printf(
		"batch resolved: acked=%d retried=%d",
		len(ackLeaseIDs),
		len(retryLeaseIDs),
	)

	return nil
}
