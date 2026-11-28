package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"projectmeteor/internal/delivery"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/local"
	"projectmeteor/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "delivery")
	shutdown := telemetry.Configure("meteor-delivery", logger)
	defer shutdown()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("delivery stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	db, err := local.Database(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	broker, _ := local.Input()
	topic := local.Env("METEOR_PROCESSED_TOPIC", "processed-events")
	failed := local.Env("METEOR_FAILED_TOPIC", "failed-events")
	group := local.Env("METEOR_DELIVERY_GROUP", "meteor-delivery-v1")
	input, err := kafka.NewCommittedConsumer(broker, topic, group, kgo.ConsumeTopics(topic, failed))
	if err != nil {
		return err
	}
	defer input.Client.CloseAllowingRebalance()
	store := delivery.Store{DB: db}
	forwarder := delivery.NewForwarder(os.Getenv("METEOR_DELIVERY_HTTP_HOSTS"), os.Getenv("METEOR_DELIVERY_ENABLE_LAMBDA") == "true")
	addr := local.Env("METEOR_DELIVERY_ADDR", "127.0.0.1:8082")
	logger.Info("starting delivery", "address", addr, "topic", topic, "group", group)
	return local.ServeWorker(ctx, addr, func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		return input.Ready(ctx)
	}, func(ctx context.Context) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan error, 2)
		go func() { done <- delivery.Consume(ctx, input.Client, store, failed, logger) }()
		go func() { done <- delivery.Dispatch(ctx, store, forwarder.Send, logger) }()
		first := <-done
		cancel()
		return errors.Join(first, <-done)
	})
}
