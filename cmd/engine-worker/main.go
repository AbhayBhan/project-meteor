package main

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"projectmeteor/internal/config"
	"projectmeteor/internal/health"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/service"
)

func main() {
	os.Exit(service.Run("worker", "meteor-pipeline", run))
}

func run(ctx context.Context, logger *slog.Logger) error {
	kafkaSettings := config.KafkaFromEnv()
	inputTopic := kafkaSettings.InputTopic
	mode := config.Env("METEOR_WORKER_MODE", "process")

	switch mode {
	case "observe":
		group := config.Env("METEOR_WORKER_GROUP", "meteor-observer-v1")
		observer, err := kafka.NewObserver(kafkaSettings.Broker, inputTopic, group)
		if err != nil {
			return err
		}
		defer observer.Client.Close()
		return serve(ctx, mode, inputTopic, group, logger, observer.Ready, func(ctx context.Context) error {
			observer.Run(ctx, logger)
			return nil
		})

	case "process":
		processor, err := kafka.NewProcessor(kafka.ProcessorConfig{
			Broker:           kafkaSettings.Broker,
			InputTopic:       inputTopic,
			ProcessedTopic:   kafkaSettings.ProcessedTopic,
			FailedTopic:      kafkaSettings.FailedTopic,
			AggregationTopic: kafkaSettings.AggregationTopic,
			Group:            kafkaSettings.PipelineGroup,
			TransactionalID:  kafkaSettings.PipelineTransactionalID,
		})
		if err != nil {
			return err
		}
		defer processor.Close()
		return serve(ctx, mode, inputTopic, kafkaSettings.PipelineGroup, logger, processor.Ready, func(ctx context.Context) error {
			return processor.Run(ctx, logger)
		})
	default:
		return errors.New("METEOR_WORKER_MODE must be process or observe")
	}
}

func serve(ctx context.Context, mode, topic, group string, logger *slog.Logger, ready health.Probe, run func(context.Context) error) error {
	addr := config.WorkerAddress()
	logger.Info("starting worker", "address", addr, "mode", mode, "topic", topic, "group", group)
	return service.ServeWorker(ctx, addr, ready, run)
}
