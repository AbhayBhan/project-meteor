package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"projectmeteor/internal/health"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/local"
	"projectmeteor/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "worker")
	shutdown := telemetry.Configure("meteor-pipeline", logger)
	defer shutdown()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	broker, topic := local.Input()
	mode := local.Env("METEOR_WORKER_MODE", "process")
	switch mode {
	case "observe":
		group := local.Env("METEOR_WORKER_GROUP", "meteor-observer-v1")
		observer, err := kafka.NewObserver(broker, topic, group)
		if err != nil {
			return err
		}
		defer observer.Client.Close()
		return serve(ctx, mode, topic, group, logger, observer.Ready, func(ctx context.Context) error {
			observer.Run(ctx, logger)
			return nil
		})
	case "process":
		group := local.Env("METEOR_PIPELINE_GROUP", "meteor-pipeline-v1")
		processor, err := kafka.NewProcessor(broker, topic,
			local.Env("METEOR_PROCESSED_TOPIC", "processed-events"), local.Env("METEOR_FAILED_TOPIC", "failed-events"),
			group, local.Env("METEOR_PIPELINE_TRANSACTIONAL_ID", "meteor-pipeline-worker-1"), local.Env("METEOR_AGGREGATION_TOPIC", "aggregation-events"))
		if err != nil {
			return err
		}
		defer processor.Close()
		return serve(ctx, mode, topic, group, logger, processor.Ready, func(ctx context.Context) error {
			return processor.Run(ctx, logger)
		})
	default:
		return errors.New("METEOR_WORKER_MODE must be process or observe")
	}
}

func serve(ctx context.Context, mode, topic, group string, logger *slog.Logger, ready health.Probe, run func(context.Context) error) error {
	addr := local.WorkerAddr()
	logger.Info("starting worker", "address", addr, "mode", mode, "topic", topic, "group", group)
	return local.ServeWorker(ctx, addr, ready, run)
}
