package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"projectmeteor/internal/aggregation"
	"projectmeteor/internal/local"
	"projectmeteor/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "aggregation")
	shutdown := telemetry.Configure("meteor-aggregation", logger)
	defer shutdown()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("aggregation stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	interval, err := time.ParseDuration(local.Env("METEOR_AGGREGATION_CHECKPOINT", "10s"))
	if err != nil || interval < 100*time.Millisecond || interval > 20*time.Second {
		return errors.New("METEOR_AGGREGATION_CHECKPOINT must be a duration between 100ms and 20s")
	}
	db, err := local.Database(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	store := aggregation.Store{DB: db, Topic: local.Env("METEOR_AGGREGATION_TOPIC", "aggregation-events"), Group: local.AggregationGroup()}
	broker, _ := local.Input()
	consumer, err := aggregation.NewConsumer(broker, store, logger)
	if err != nil {
		return err
	}
	defer consumer.Input.Client.CloseAllowingRebalance()
	addr := local.Env("METEOR_AGGREGATION_ADDR", "127.0.0.1:8083")
	logger.Info("starting aggregation", "address", addr, "topic", store.Topic, "group", store.Group, "checkpoint_interval", interval.String())
	return local.ServeWorker(ctx, addr, func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		return consumer.Input.Ready(ctx)
	}, func(ctx context.Context) error { return consumer.Run(ctx, interval, logger) })
}
