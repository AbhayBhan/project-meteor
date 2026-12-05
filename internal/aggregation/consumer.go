package aggregation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/pipeline"
	"projectmeteor/internal/telemetry"
)

type Consumer struct {
	Input  kafka.TopicClient
	store  Store
	mu     sync.Mutex
	owners map[int32]Owner
}

func NewConsumer(broker string, store Store, logger *slog.Logger) (*Consumer, error) {
	c := &Consumer{store: store}
	clear := func(context.Context, *kgo.Client, map[string][]int32) {
		c.mu.Lock()
		c.owners = nil
		c.mu.Unlock()
	}
	input, err := kafka.NewCommittedConsumer(broker, store.Topic, store.Group,
		kgo.OnPartitionsLost(clear), kgo.OnPartitionsRevoked(clear),
		kgo.AdjustFetchOffsetsFn(func(ctx context.Context, assigned map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			partitions := assigned[store.Topic]
			numbers := make([]int32, 0, len(partitions))
			for partition := range partitions {
				numbers = append(numbers, partition)
			}

			lookup, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			owners, err := store.Claim(lookup, numbers)
			if err != nil {
				return nil, fmt.Errorf("acquire aggregation partition epochs: %w", err)
			}

			for partition, owner := range owners {
				partitions[partition] = kgo.NoResetOffset().AtStart()
				if owner.NextOffset >= 0 {
					partitions[partition] = kgo.NoResetOffset().At(owner.NextOffset)
				}
				logger.Info("aggregation partition assigned", "partition", partition, "epoch", owner.Epoch, "next_offset", owner.NextOffset)
			}

			c.mu.Lock()
			c.owners = owners
			c.mu.Unlock()
			return assigned, nil
		}))
	if err != nil {
		return nil, err
	}

	c.Input = input
	return c, nil
}

func (c *Consumer) Run(ctx context.Context, interval time.Duration, logger *slog.Logger) error {
	const limit = 128
	for ctx.Err() == nil {
		fetched := c.Input.Client.PollRecords(ctx, limit)
		if ctx.Err() != nil || fetched.IsClientClosed() {
			return nil
		}
		if err := fetched.Err(); err != nil {
			return fmt.Errorf("fetch aggregation source: %w", err)
		}

		batch := fetched.Records()
		if len(batch) == 0 {
			c.Input.Client.AllowRebalance()
			continue
		}

		collect, finishCollect := context.WithTimeout(ctx, interval)
		for len(batch) < limit && collect.Err() == nil {
			next := c.Input.Client.PollRecords(collect, limit-len(batch))
			if err := next.Err(); err != nil && !errors.Is(err, collect.Err()) {
				finishCollect()
				return fmt.Errorf("collect aggregation batch: %w", err)
			}
			batch = append(batch, next.Records()...)
		}
		finishCollect()
		if ctx.Err() != nil {
			return nil
		}

		started := time.Now()
		records := make([]Record, 0, len(batch))
		for _, input := range batch {
			var sample pipeline.Sample
			source := Record{Partition: input.Partition, Offset: input.Offset}
			if json.Unmarshal(input.Value, &sample) == nil && sample.Valid() {
				source.Sample = &sample
			} else {
				logger.Warn("invalid aggregation sample", "partition", input.Partition, "offset", input.Offset)
			}
			records = append(records, source)
		}

		c.mu.Lock()
		owners := maps.Clone(c.owners)
		c.mu.Unlock()
		checkpointSpan, span := telemetry.Start(telemetry.FromParent(ctx, telemetry.Parent(batch[0])), "meteor.aggregation.checkpoint")
		checkpoint, cancel := context.WithTimeout(checkpointSpan, 5*time.Second)
		err := c.store.Apply(checkpoint, owners, records)
		cancel()
		span.End()
		c.Input.Client.AllowRebalance()
		if err != nil && ctx.Err() == nil {
			return fmt.Errorf("save aggregation checkpoint: %w", err)
		}
		if err == nil {
			logger.Info("aggregation checkpoint committed", "records", len(records), "duration_ms", time.Since(started).Milliseconds())
		}
	}
	return nil
}
