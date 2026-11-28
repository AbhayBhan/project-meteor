// Package config resolves environment settings shared by the service entry points.
package config

import "os"

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

// KafkaSettings keeps topic and group defaults consistent across worker roles and API lag reporting.
type KafkaSettings struct {
	Broker                  string
	InputTopic              string
	ProcessedTopic          string
	FailedTopic             string
	AggregationTopic        string
	PipelineGroup           string
	DeliveryGroup           string
	AggregationGroup        string
	PipelineTransactionalID string
}

func KafkaFromEnv() KafkaSettings {
	return KafkaSettings{
		Broker:                  Env("METEOR_KAFKA_BROKER", "127.0.0.1:9092"),
		InputTopic:              Env("METEOR_KAFKA_TOPIC", "incoming-events"),
		ProcessedTopic:          Env("METEOR_PROCESSED_TOPIC", "processed-events"),
		FailedTopic:             Env("METEOR_FAILED_TOPIC", "failed-events"),
		AggregationTopic:        Env("METEOR_AGGREGATION_TOPIC", "aggregation-events"),
		PipelineGroup:           Env("METEOR_PIPELINE_GROUP", "meteor-pipeline-v1"),
		DeliveryGroup:           Env("METEOR_DELIVERY_GROUP", "meteor-delivery-v1"),
		AggregationGroup:        Env("METEOR_AGGREGATION_GROUP", "meteor-aggregation-v1"),
		PipelineTransactionalID: Env("METEOR_PIPELINE_TRANSACTIONAL_ID", "meteor-pipeline-worker-1"),
	}
}

func WorkerAddress() string { return Env("METEOR_WORKER_ADDR", "127.0.0.1:8081") }
