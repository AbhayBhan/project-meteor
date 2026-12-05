package main

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/twmb/franz-go/pkg/kgo"

	"projectmeteor/internal/config"
	"projectmeteor/internal/delivery"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/postgres"
	"projectmeteor/internal/service"
)

func main() {
	os.Exit(service.Run("delivery", "meteor-delivery", run))
}

func run(ctx context.Context, logger *slog.Logger) error {
	db, err := postgres.Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	kafkaSettings := config.KafkaFromEnv()
	processedTopic, failedTopic := kafkaSettings.ProcessedTopic, kafkaSettings.FailedTopic
	input, err := kafka.NewCommittedConsumer(kafkaSettings.Broker, processedTopic, kafkaSettings.DeliveryGroup,
		kgo.ConsumeTopics(processedTopic, failedTopic))
	if err != nil {
		return err
	}
	defer input.Client.CloseAllowingRebalance()

	store := delivery.Store{DB: db}
	forwarder := delivery.NewForwarder(os.Getenv("METEOR_DELIVERY_HTTP_HOSTS"), os.Getenv("METEOR_DELIVERY_ENABLE_LAMBDA") == "true")
	addr := config.Env("METEOR_DELIVERY_ADDR", "127.0.0.1:8082")
	logger.Info("starting delivery", "address", addr, "topic", processedTopic, "group", kafkaSettings.DeliveryGroup)
	return service.ServeWorker(ctx, addr, func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		return input.Ready(ctx)
	}, func(ctx context.Context) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stopped := make(chan error, 2)
		go func() { stopped <- delivery.Consume(ctx, input.Client, store, failedTopic, logger) }()
		go func() { stopped <- delivery.Dispatch(ctx, store, forwarder.Send, logger) }()

		// Stop the sibling loop even when the first loop exits without an error.
		firstError := <-stopped
		cancel()
		return errors.Join(firstError, <-stopped)
	})
}
