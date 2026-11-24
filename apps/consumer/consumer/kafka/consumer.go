package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"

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
			index = len(merged)
			partitionIndexes[key] = index

			merged = append(merged, partitionFetch{
				topic:     partition.topic,
				partition: partition.partition,
			})
		}

		merged[index].records = append(
			merged[index].records,
			partition.records...,
		)
		merged[index].err = errors.Join(
			merged[index].err,
			partition.err,
		)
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
	var processingErr error

	for _, partition := range merged {
		var lastSuccessful *kgo.Record

		for _, record := range partition.records {
			if err := c.handler.Handle(ctx, string(record.Value)); err != nil {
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
	}

	return processingErr
}

func (c *Consumer) Close() {
	c.client.CloseAllowingRebalance()
}
