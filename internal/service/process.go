package service

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"projectmeteor/internal/telemetry"
)

// Run returns the process exit code after flushing telemetry and releasing the signal handler.
func Run(serviceName, traceService string, run func(context.Context, *slog.Logger) error) int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", serviceName)
	shutdownTracing := telemetry.Configure(traceService, logger)
	defer shutdownTracing()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("service stopped", "error", err)
		return 1
	}
	return 0
}
