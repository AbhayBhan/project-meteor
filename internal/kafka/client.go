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
const BatchAckTimeout = 6 * time.Second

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
		kgo.MaxBufferedRecords(8192),
		kgo.MaxBufferedBytes(16<<20),
		kgo.ProducerLinger(2*time.Millisecond),
		kgo.RecordDeliveryTimeout(BatchAckTimeout),
	)
	return TopicClient{client, topic}, err
}

func (i TopicClient) Publish(ctx context.Context, record event.Record) error {
	ctx, span := telemetry.Start(ctx, "meteor.kafka.publish")
	defer span.End()
	input, err := i.inputRecord(record, telemetry.Headers(ctx))
	if err != nil {
		return err
	}

	ack := make(chan error, 1)
	i.Client.Produce(ctx, input, func(_ *kgo.Record, err error) {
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

// PublishBatch confirms each event individually. An unconfirmed write may still
// finish after the caller's deadline.
func (i TopicClient) PublishBatch(ctx context.Context, records []event.Record) []bool {
	ctx, span := telemetry.Start(ctx, "meteor.kafka.publish_batch")
	defer span.End()
	headers := telemetry.Headers(ctx)
	confirmed := make([]bool, len(records))
	type acknowledgment struct {
		index int
		ok    bool
	}
	acks := make(chan acknowledgment, len(records))
	queued := 0
	for index, record := range records {
		if ctx.Err() != nil {
			break
		}
		input, err := i.inputRecord(record, headers)
		if err != nil {
			continue
		}
		queued++
		i.Client.Produce(ctx, input, func(_ *kgo.Record, err error) {
			acks <- acknowledgment{index, err == nil}
		})
	}
	for range queued {
		select {
		case ack := <-acks:
			confirmed[ack.index] = ack.ok
		case <-ctx.Done():
			for {
				select {
				case ack := <-acks:
					confirmed[ack.index] = ack.ok
				default:
					return confirmed
				}
			}
		}
	}
	return confirmed
}

func (i TopicClient) inputRecord(record event.Record, headers []kgo.RecordHeader) (*kgo.Record, error) {
	value, err := json.Marshal(record)
	if err != nil {
		return nil, fmt.Errorf("encode event: %w", err)
	}
	return &kgo.Record{
		Topic:   i.Topic,
		Key:     []byte(record.TenantID + ":" + record.EventID),
		Value:   value,
		Headers: headers,
	}, nil
}

func (i TopicClient) Ready(ctx context.Context) error {
	return topicsReady(ctx, i.Client, i.Topic)
}
