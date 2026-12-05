package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"projectmeteor/internal/event"
	"projectmeteor/internal/pipeline"
)

var ErrReplayUnavailable = errors.New("original event is unavailable or has no published binding")

func (i TopicClient) Replay(ctx context.Context, broker string, source pipeline.Source, tenant, id string) error {
	if source.Topic != i.Topic || source.Partition < 0 || source.Offset < 0 {
		return ErrReplayUnavailable
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{i.Topic: {source.Partition: kgo.NoResetOffset().At(source.Offset)}}))
	if err != nil {
		return err
	}
	defer client.Close()
	result := client.PollRecords(ctx, 1)
	if err := result.Err(); err != nil {
		if errors.Is(err, kerr.OffsetOutOfRange) {
			return ErrReplayUnavailable
		}
		return fmt.Errorf("read original event: %w", err)
	}
	if result.NumRecords() != 1 || result.Records()[0].Offset != source.Offset {
		return ErrReplayUnavailable
	}

	var record event.Record
	if json.Unmarshal(result.Records()[0].Value, &record) != nil || record.EventID != id || record.TenantID != tenant || record.Pipeline == nil {
		return ErrReplayUnavailable
	}
	return i.Publish(ctx, record)
}
