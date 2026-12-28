package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	coreconsumer "github.com/notshriyansh/fluxion/consumer/consumer"
	fluxionmetrics "github.com/notshriyansh/fluxion/consumer/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultMaxPollRecords = 300

type EventHandler interface {
	Handle(ctx context.Context, body string) error
}

type kafkaClient interface {
	PollRecords(ctx context.Context, maxPollRecords int) []partitionFetch
	CommitRecords(ctx context.Context, records ...*kgo.Record) error
	SetOffsets(offsets map[string]map[int32]kgo.EpochOffset)
	AllowRebalance()
	CloseAllowingRebalance()
}

type partitionFetch struct {
	topic     string
	partition int32
	records   []*kgo.Record
	err       error
}

type franzClient struct {
	client *kgo.Client
}

type deferredKafkaError struct {
	offsets map[string]map[int32]kgo.EpochOffset
}

func (e *deferredKafkaError) Error() string {
	return "Kafka batch contains deferred events: " + coreconsumer.ErrDeferred.Error()
}

func (e *deferredKafkaError) Unwrap() error {
	return coreconsumer.ErrDeferred
}

func (c *franzClient) PollRecords(
	ctx context.Context,
	maxPollRecords int,
) []partitionFetch {
	fetches := c.client.PollRecords(ctx, maxPollRecords)

	var partitions []partitionFetch

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		partitions = append(partitions, partitionFetch{
			topic:     p.Topic,
			partition: p.Partition,
			records:   p.Records,
			err:       p.Err,
		})
	})

	return partitions
}

func (c *franzClient) CommitRecords(
	ctx context.Context,
	records ...*kgo.Record,
) error {
	return c.client.CommitRecords(ctx, records...)
}

func (c *franzClient) AllowRebalance() {
	c.client.AllowRebalance()
}

func (c *franzClient) CloseAllowingRebalance() {
	c.client.CloseAllowingRebalance()
}

func (c *franzClient) SetOffsets(
	offsets map[string]map[int32]kgo.EpochOffset,
) {
	c.client.SetOffsets(offsets)
}

type Consumer struct {
	client             kafkaClient
	handler            EventHandler
	maxPollRecords     int
	workers            int
	metrics            *fluxionmetrics.Metrics
	deferredRetryDelay time.Duration
}

func New(client *kgo.Client, handler EventHandler) (*Consumer, error) {
	if client == nil {
		return nil, fmt.Errorf("kafka client is required")
	}

	return newConsumer(&franzClient{client: client}, handler)
}

func newConsumer(client kafkaClient, handler EventHandler) (*Consumer, error) {
	if client == nil {
		return nil, fmt.Errorf("kafka client is required")
	}

	if handler == nil {
		return nil, fmt.Errorf("event handler is required")
	}

	return &Consumer{
		client:             client,
		handler:            handler,
		maxPollRecords:     defaultMaxPollRecords,
		workers:            1,
		deferredRetryDelay: 5 * time.Second,
	}, nil
}

func (c *Consumer) WithWorkers(workers int) (*Consumer, error) {
	if workers <= 0 {
		return nil, fmt.Errorf("Kafka worker count must be greater than zero")
	}

	c.workers = workers
	return c, nil
}

func (c *Consumer) WithDeferredRetryDelay(delay time.Duration) (*Consumer, error) {
	if delay < 0 {
		return nil, fmt.Errorf("Kafka deferred retry delay cannot be negative")
	}

	c.deferredRetryDelay = delay
	return c, nil
}

func hasRecords(partitions []partitionFetch) bool {
	for _, partition := range partitions {
		if len(partition.records) > 0 {
			return true
		}
	}

	return false
}

func (c *Consumer) waitForDeferredRetry(ctx context.Context) error {
	if c.deferredRetryDelay == 0 {
		return nil
	}

	timer := time.NewTimer(c.deferredRetryDelay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Consumer) WithMetrics(m *fluxionmetrics.Metrics) *Consumer {
	c.metrics = m
	return c
}

func (c *Consumer) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		partitions := c.client.PollRecords(ctx, c.maxPollRecords)

		var totalRecords, nonEmptyPartitions int

		for _, partition := range partitions {
			count := len(partition.records)
			if count == 0 {
				continue
			}

			totalRecords += count
			nonEmptyPartitions++

			fmt.Printf(
				"  partition=%d records=%d\n",
				partition.partition,
				count,
			)
		}

		if totalRecords > 0 {
			fmt.Printf(
				"kafka poll: partitions=%d records=%d\n",
				nonEmptyPartitions,
				totalRecords,
			)
		}

		rebalanceBlocked := hasRecords(partitions)

		err := c.processFetches(ctx, partitions)

		var deferredErr *deferredKafkaError
		isDeferred := errors.As(err, &deferredErr)

		if isDeferred {
			c.client.SetOffsets(deferredErr.offsets)
		}

		if rebalanceBlocked {
			c.client.AllowRebalance()
		}

		if ctx.Err() != nil {
			return nil
		}

		if err != nil && !isDeferred {
			return err
		}

		if isDeferred {
			if err := c.waitForDeferredRetry(ctx); err != nil {
				return nil
			}
		}
	}
}

func (c *Consumer) processFetches(
	ctx context.Context,
	partitions []partitionFetch,
) error {
	if c.metrics != nil {
		for _, partition := range partitions {
			for range partition.records {
				c.metrics.RecordReceived("kafka")
			}
		}
	}

	type partitionKey struct {
		topic     string
		partition int32
	}

	partitionIndexes := make(map[partitionKey]int)
	merged := make([]partitionFetch, 0, len(partitions))

	for _, partition := range partitions {
		key := partitionKey{
			topic:     partition.topic,
			partition: partition.partition,
		}

		index, exists := partitionIndexes[key]
		if !exists {
			partitionIndexes[key] = len(merged)
			merged = append(merged, partition)
			continue
		}

		merged[index].records = append(
			merged[index].records,
			partition.records...,
		)

		if partition.err != nil {
			merged[index].err = errors.Join(
				merged[index].err,
				partition.err,
			)
		}
	}

	sort.Slice(merged, func(i, j int) bool {
		if merged[i].topic != merged[j].topic {
			return merged[i].topic < merged[j].topic
		}

		return merged[i].partition < merged[j].partition
	})

	for i := range merged {
		sort.SliceStable(merged[i].records, func(a, b int) bool {
			return merged[i].records[a].Offset <
				merged[i].records[b].Offset
		})
	}

	type partitionResult struct {
		lastSuccessful    *kgo.Record
		deferredRecord    *kgo.Record
		recordsSuccessful int
		err               error
	}

	outcomes := make([]partitionResult, len(merged))

	workerLimit := c.workers
	if workerLimit <= 0 {
		workerLimit = 1
	}

	semaphore := make(chan struct{}, workerLimit)

	var wg sync.WaitGroup

	for i, partition := range merged {
		semaphore <- struct{}{}
		wg.Add(1)

		go func(index int, partition partitionFetch) {
			defer wg.Done()
			defer func() {
				<-semaphore
			}()

			outcome := partitionResult{}

			for _, record := range partition.records {
				if c.metrics != nil {
					c.metrics.IncActiveWorkers("kafka")
				}

				started := time.Now()
				err := c.handler.Handle(ctx, string(record.Value))
				duration := time.Since(started)

				if c.metrics != nil {
					c.metrics.DecActiveWorkers("kafka")
					c.metrics.RecordProcessingDuration("kafka", duration)

					if err == nil {
						c.metrics.RecordProcessed("kafka")
					} else {
						kind := coreconsumer.ClassifyFailure(err)
						c.metrics.RecordFailed("kafka", kind.String())

						if kind == coreconsumer.FailureDeferred {
							c.metrics.RecordDeferred("kafka")
						}
					}
				}

				if err != nil {
					kind := coreconsumer.ClassifyFailure(err)

					if kind == coreconsumer.FailureDeferred {
						outcome.deferredRecord = record
						break
					}

					outcome.err = errors.Join(
						outcome.err,
						fmt.Errorf(
							"process topic %q partition %d offset %d: %w",
							record.Topic,
							record.Partition,
							record.Offset,
							err,
						),
					)
					break
				}

				outcome.lastSuccessful = record
				outcome.recordsSuccessful++
			}

			if partition.err != nil {
				outcome.err = errors.Join(
					outcome.err,
					fmt.Errorf(
						"fetch topic %q partition %d: %w",
						partition.topic,
						partition.partition,
						partition.err,
					),
				)
			}

			outcomes[index] = outcome
		}(i, partition)
	}

	wg.Wait()

	var recordsToCommit []*kgo.Record
	var recordsToAcknowledge int
	var processingErr error

	deferredOffsets := make(map[string]map[int32]kgo.EpochOffset)

	for _, outcome := range outcomes {
		if outcome.lastSuccessful != nil {
			recordsToCommit = append(
				recordsToCommit,
				outcome.lastSuccessful,
			)
		}

		if outcome.deferredRecord != nil {
			record := outcome.deferredRecord

			if deferredOffsets[record.Topic] == nil {
				deferredOffsets[record.Topic] = make(map[int32]kgo.EpochOffset)
			}

			deferredOffsets[record.Topic][record.Partition] = kgo.EpochOffset{
				Epoch:  record.LeaderEpoch,
				Offset: record.Offset,
			}
		}

		recordsToAcknowledge += outcome.recordsSuccessful
		processingErr = errors.Join(processingErr, outcome.err)
	}

	if len(recordsToCommit) > 0 {
		if err := c.client.CommitRecords(ctx, recordsToCommit...); err != nil {
			return fmt.Errorf("commit Kafka offsets: %w", err)
		}

		if c.metrics != nil {
			for range recordsToAcknowledge {
				c.metrics.RecordAcked("kafka")
			}
		}
	}

	if processingErr != nil {
		return processingErr
	}

	if len(deferredOffsets) > 0 {
		return &deferredKafkaError{
			offsets: deferredOffsets,
		}
	}

	return nil
}

func (c *Consumer) Close() {
	c.client.CloseAllowingRebalance()
}
