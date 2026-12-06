package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	coreconsumer "github.com/notshriyansh/fluxion/consumer/consumer"
	fluxionmetrics "github.com/notshriyansh/fluxion/consumer/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultMaxPollRecords = 100

type EventHandler interface {
	Handle(ctx context.Context, body string) error
}

type kafkaClient interface {
	PollRecords(ctx context.Context, maxPollRecords int) []partitionFetch
	CommitRecords(ctx context.Context, records ...*kgo.Record) error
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

type Consumer struct {
	client         kafkaClient
	handler        EventHandler
	maxPollRecords int
	metrics        *fluxionmetrics.Metrics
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
		client:         client,
		handler:        handler,
		maxPollRecords: defaultMaxPollRecords,
	}, nil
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

		err := c.processFetches(ctx, partitions)

		if ctx.Err() != nil {
			return nil
		}

		if err != nil {
			return err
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

	for _, partition := range partitions {
		if len(partition.records) > 0 {
			defer c.client.AllowRebalance()
			break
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
			return merged[i].records[a].Offset < merged[i].records[b].Offset
		})
	}

	var recordsToCommit []*kgo.Record
	var recordsToAcknowledge int
	var processingErr error

	for _, partition := range merged {
		var lastSuccessful *kgo.Record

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
				processingErr = errors.Join(
					processingErr,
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

			lastSuccessful = record
			recordsToAcknowledge++
		}

		if lastSuccessful != nil {
			recordsToCommit = append(recordsToCommit, lastSuccessful)
		}

		if partition.err != nil {
			processingErr = errors.Join(
				processingErr,
				fmt.Errorf(
					"fetch topic %q partition %d: %w",
					partition.topic,
					partition.partition,
					partition.err,
				),
			)
		}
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

	return processingErr
}

func (c *Consumer) Close() {
	c.client.CloseAllowingRebalance()
}
