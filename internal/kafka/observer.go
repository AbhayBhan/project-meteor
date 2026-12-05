package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Observer struct {
	TopicClient
	assigned atomic.Int64
}

func NewObserver(broker, topic, group string) (*Observer, error) {
	observer := &Observer{}
	clearAssignment := func(context.Context, *kgo.Client, map[string][]int32) {
		observer.assigned.Store(0)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		// An eager balancer supplies the entire assignment with each callback.
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
			observer.assigned.Store(int64(len(partitions[topic])))
		}),
		kgo.OnPartitionsRevoked(clearAssignment),
		kgo.OnPartitionsLost(clearAssignment),
	)
	if err != nil {
		return nil, err
	}

	observer.TopicClient = TopicClient{Client: client, Topic: topic}
	return observer, nil
}

func (o *Observer) Ready(ctx context.Context) error {
	if o.assigned.Load() == 0 {
		return errors.New("worker has no assigned input partition")
	}
	return o.TopicClient.Ready(ctx)
}

func (o *Observer) Run(ctx context.Context, logger *slog.Logger) {
	for ctx.Err() == nil {
		batch := o.Client.PollRecords(ctx, 32)
		if ctx.Err() != nil || batch.IsClientClosed() {
			return
		}

		batch.EachRecord(func(record *kgo.Record) {
			var observed struct {
				EventID string `json:"event_id"`
			}
			if err := json.Unmarshal(record.Value, &observed); err != nil || observed.EventID == "" {
				logger.Warn("unrecognized input record", "partition", record.Partition, "offset", record.Offset)
				return
			}
			logger.Info("observed event", "event_id", observed.EventID, "topic", record.Topic,
				"partition", record.Partition, "offset", record.Offset)
		})
		// There is no durable output in this phase, so this group never commits.
		if failures := batch.Errors(); len(failures) > 0 {
			logger.Warn("Kafka fetch failed", "error", failures[0].Err)
			if !pausePolling(ctx) {
				return
			}
		}
	}
}
