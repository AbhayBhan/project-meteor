package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// OffsetLag compares readable offsets with a durable checkpoint or group commit.
// It measures offsets, including Kafka's transaction marker gaps.
func OffsetLag(ctx context.Context, client *kgo.Client, topic, group string, checkpoint map[int32]int64) (int64, error) {
	meta := kmsg.NewPtrMetadataRequest()
	meta.AllowAutoTopicCreation = false
	meta.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	response, err := meta.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if len(response.Topics) != 1 || len(response.Topics[0].Partitions) == 0 {
		return 0, errors.New("lag topic unavailable")
	}

	partitions := make([]int32, 0, len(response.Topics[0].Partitions))
	for _, partition := range response.Topics[0].Partitions {
		if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
			return 0, err
		}
		partitions = append(partitions, partition.Partition)
	}

	commit := checkpoint
	if group != "" {
		commit, err = committedPositions(ctx, client, group, topic, partitions)
		if err != nil {
			return 0, err
		}
	}

	latest, err := offsetsAt(ctx, client, topic, partitions, -1)
	if err != nil {
		return 0, err
	}

	var missing []int32
	for _, partition := range partitions {
		if offset, exists := commit[partition]; !exists || offset < 0 {
			missing = append(missing, partition)
		}
	}

	var earliest map[int32]int64
	if len(missing) > 0 {
		earliest, err = offsetsAt(ctx, client, topic, missing, -2)
		if err != nil {
			return 0, err
		}
	}

	var lag int64
	for _, partition := range partitions {
		end, exists := latest[partition]
		if !exists {
			return 0, errors.New("latest partition offset missing")
		}
		offset, exists := commit[partition]
		if !exists || offset < 0 {
			offset, exists = earliest[partition]
			if !exists {
				return 0, errors.New("earliest partition offset missing")
			}
		}
		lag += max(0, end-offset)
	}
	return lag, nil
}

func offsetsAt(ctx context.Context, client *kgo.Client, topic string, partitions []int32, timestamp int64) (map[int32]int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	request.IsolationLevel = 1
	source := kmsg.ListOffsetsRequestTopic{Topic: topic}
	for _, id := range partitions {
		partition := kmsg.NewListOffsetsRequestTopicPartition()
		partition.Partition, partition.Timestamp = id, timestamp
		source.Partitions = append(source.Partitions, partition)
	}

	request.Topics = []kmsg.ListOffsetsRequestTopic{source}
	result := make(map[int32]int64, len(partitions))
	for _, shard := range client.RequestSharded(ctx, request) {
		if shard.Err != nil {
			return nil, shard.Err
		}

		for _, entry := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, partition := range entry.Partitions {
				if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
					return nil, err
				}
				result[partition.Partition] = partition.Offset
			}
		}
	}
	return result, nil
}

func committedPositions(ctx context.Context, client *kgo.Client, group, topic string, partitions []int32) (map[int32]int64, error) {
	request := kmsg.NewPtrOffsetFetchRequest()
	request.RequireStable = true
	entry := kmsg.NewOffsetFetchRequestGroup()
	entry.Group = group
	entry.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: topic, Partitions: partitions}}
	request.Groups = []kmsg.OffsetFetchRequestGroup{entry}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}
	if len(response.Groups) != 1 {
		return nil, errors.New("group offsets unavailable")
	}

	result := make(map[int32]int64, len(partitions))
	if err := kerr.ErrorForCode(response.Groups[0].ErrorCode); err != nil {
		if errors.Is(err, kerr.GroupIDNotFound) {
			return result, nil
		}
		return nil, err
	}

	for _, entry := range response.Groups[0].Topics {
		for _, partition := range entry.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return nil, err
			}
			result[partition.Partition] = partition.Offset
		}
	}
	return result, nil
}
