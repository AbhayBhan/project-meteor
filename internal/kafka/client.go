package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"projectmeteor/internal/event"
	"projectmeteor/internal/telemetry"
)

const AckTimeout = 3 * time.Second

func NewCommittedConsumer(broker, topic, group string, opts ...kgo.Opt) (TopicClient, error) {
	options := []kgo.Opt{
		kgo.SeedBrokers(broker), kgo.ConsumeTopics(topic), kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxBytes(1 << 20), kgo.FetchMaxPartitionBytes(256 << 10), kgo.Balancers(kgo.RangeBalancer()),
	}
	client, err := kgo.NewClient(append(options, opts...)...)
	return TopicClient{client, topic}, err
}

type TopicClient struct {
	Client *kgo.Client
	Topic  string
}

func NewProducer(broker, topic string) (TopicClient, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.MaxBufferedRecords(64),
		kgo.MaxBufferedBytes(4<<20),
		kgo.RecordDeliveryTimeout(AckTimeout),
	)
	return TopicClient{client, topic}, err
}

func (i TopicClient) Publish(ctx context.Context, record event.Record) error {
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

func (i TopicClient) Ready(ctx context.Context) error {
	return topicsReady(ctx, i.Client, i.Topic)
}
