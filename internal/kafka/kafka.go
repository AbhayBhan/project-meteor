package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"projectmeteor/internal/event"
	"projectmeteor/internal/telemetry"
)

const AckTimeout = 3 * time.Second

func NewCommittedConsumer(broker, topic, group string, opts ...kgo.Opt) (Input, error) {
	options := []kgo.Opt{
		kgo.SeedBrokers(broker), kgo.ConsumeTopics(topic), kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxBytes(1 << 20), kgo.FetchMaxPartitionBytes(256 << 10), kgo.Balancers(kgo.RangeBalancer()),
	}
	client, err := kgo.NewClient(append(options, opts...)...)
	return Input{client, topic}, err
}

type Input struct {
	Client *kgo.Client
	Topic  string
}

func NewProducer(broker, topic string) (Input, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.MaxBufferedRecords(64),
		kgo.MaxBufferedBytes(4<<20),
		kgo.RecordDeliveryTimeout(AckTimeout),
	)
	return Input{client, topic}, err
}

func (i Input) Publish(ctx context.Context, record event.Record) error {
	ctx, span := telemetry.Start(ctx, "meteor.kafka.publish")
	defer span.End()
	value, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	ack := make(chan error, 1)
	i.Client.Produce(ctx, &kgo.Record{
		Topic:   i.Topic,
		Key:     []byte(record.TenantID + ":" + record.EventID),
		Value:   value,
		Headers: telemetry.Headers(ctx),
	}, func(_ *kgo.Record, err error) {
		// Kafka can finish an in-flight write after the HTTP request times out.
		ack <- err
	})
	select {
	case err := <-ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (i Input) Ready(ctx context.Context) error {
	return topicsReady(ctx, i.Client, i.Topic)
}

func topicsReady(ctx context.Context, client *kgo.Client, topics ...string) error {
	request := kmsg.NewPtrMetadataRequest()
	request.AllowAutoTopicCreation = false
	for _, topic := range topics {
		request.Topics = append(request.Topics, kmsg.MetadataRequestTopic{Topic: &topic})
	}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return err
	}
	if len(response.Topics) != len(topics) {
		return errors.New("expected Kafka topic is missing")
	}
	for _, topic := range response.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			return err
		}
		if len(topic.Partitions) == 0 {
			return errors.New("Kafka topic has no partitions")
		}
		for _, partition := range topic.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return err
			}
			if partition.Leader < 0 || len(partition.ISR) < 1 {
				return errors.New("Kafka partition has no in-sync leader")
			}
		}
	}
	return nil
}

type Observer struct {
	Input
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
	observer.Input = Input{client, topic}
	return observer, nil
}

func (o *Observer) Ready(ctx context.Context) error {
	if o.assigned.Load() == 0 {
		return errors.New("worker has no assigned input partition")
	}
	return o.Input.Ready(ctx)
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
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}
}
