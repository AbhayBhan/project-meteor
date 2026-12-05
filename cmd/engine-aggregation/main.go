package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"projectmeteor/internal/aggregation"
	"projectmeteor/internal/config"
	"projectmeteor/internal/postgres"
	"projectmeteor/internal/service"
)

func main() {
	os.Exit(service.Run("aggregation", "meteor-aggregation", run))
}

func run(ctx context.Context, logger *slog.Logger) error {
	interval, err := time.ParseDuration(config.Env("METEOR_AGGREGATION_CHECKPOINT", "10s"))
	if err != nil || interval < 100*time.Millisecond || interval > 20*time.Second {
		return errors.New("METEOR_AGGREGATION_CHECKPOINT must be a duration between 100ms and 20s")
	}

	db, err := postgres.Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	kafkaSettings := config.KafkaFromEnv()
	store := aggregation.Store{DB: db, Topic: kafkaSettings.AggregationTopic, Group: kafkaSettings.AggregationGroup}
	consumer, err := aggregation.NewConsumer(kafkaSettings.Broker, store, logger)
	if err != nil {
		return err
	}
	defer consumer.Input.Client.CloseAllowingRebalance()
	addr := config.Env("METEOR_AGGREGATION_ADDR", "127.0.0.1:8083")
	logger.Info("starting aggregation", "address", addr, "topic", store.Topic, "group", store.Group, "checkpoint_interval", interval.String())
	return service.ServeWorker(ctx, addr, func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		return consumer.Input.Ready(ctx)
	}, func(ctx context.Context) error { return consumer.Run(ctx, interval, logger) })
}
