package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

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
