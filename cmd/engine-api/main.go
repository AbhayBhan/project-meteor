package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"projectmeteor/internal/admin"
	"projectmeteor/internal/aggregation"
	"projectmeteor/internal/auth"
	"projectmeteor/internal/catalog"
	"projectmeteor/internal/delivery"
	"projectmeteor/internal/event"
	"projectmeteor/internal/health"
	"projectmeteor/internal/ingress"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/local"
	"projectmeteor/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "api")
	shutdown := telemetry.Configure("meteor-api", logger)
	defer shutdown()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("API stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	tenant, token := os.Getenv("METEOR_TENANT_ID"), os.Getenv("METEOR_INGEST_TOKEN")
	if !event.ValidID(tenant) {
		return errors.New("METEOR_TENANT_ID must be a valid lowercase catalog identifier")
	}
	if !auth.ValidToken(token) {
		return errors.New("METEOR_INGEST_TOKEN must be at least 24 characters without whitespace")
	}
	adminToken := os.Getenv("METEOR_ADMIN_TOKEN")
	if adminToken != "" && (!auth.ValidToken(adminToken) || token == adminToken) {
		return errors.New("METEOR_ADMIN_TOKEN must be a separate credential of at least 24 characters without whitespace")
	}
	viewerToken := os.Getenv("METEOR_VIEWER_TOKEN")
	if viewerToken != "" && (!auth.ValidToken(viewerToken) || token == viewerToken || adminToken == viewerToken) {
		return errors.New("METEOR_VIEWER_TOKEN must be a separate credential of at least 24 characters without whitespace")
	}
	producer, err := kafka.NewProducer(local.Input())
	if err != nil {
		return err
	}
	defer producer.Client.Close()

	db, err := local.Database(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	store := catalog.Store{DB: db}
	initCtx, finishInit := context.WithTimeout(ctx, 20*time.Second)
	err = store.Initialize(initCtx, tenant)
	finishInit()
	if err != nil {
		return errors.Join(errors.New("initialize PostgreSQL catalog"), err)
	}

	mux := http.NewServeMux()
	if adminToken != "" {
		mux.Handle("/api/v1/admin/", admin.Handler(store, adminToken, viewerToken, producer, logger))
	}
	activity := &health.IngressActivity{}
	mux.Handle("POST /api/v1/events", telemetry.Ingress(activity.Observe(ingress.Handler(tenant, token, store.Bind, producer.Publish, logger, kafka.AckTimeout))))
	mux.HandleFunc("GET /api/v1/health/live", health.Endpoint(nil))
	mux.HandleFunc("GET /api/v1/health/ready", health.Endpoint(func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		return producer.Ready(ctx)
	}))
	workerHealthAddr := local.Env("METEOR_WORKER_HEALTH_ADDR", local.WorkerAddr())
	probes := map[string]health.Probe{"kafka": producer.Ready, "worker": health.WorkerProbe(workerHealthAddr), "postgres": db.Ping}
	for name, addr := range map[string]string{"delivery": os.Getenv("METEOR_DELIVERY_HEALTH_ADDR"), "aggregation": os.Getenv("METEOR_AGGREGATION_HEALTH_ADDR")} {
		if addr != "" {
			probes[name] = health.WorkerProbe(addr)
		}
	}
	deliveries := delivery.Store{DB: db}
	aggregates := aggregation.Store{DB: db, Group: local.AggregationGroup(), Topic: local.Env("METEOR_AGGREGATION_TOPIC", "aggregation-events")}
	monitor := health.NewMonitor(ctx, probes, func(ctx context.Context) health.Activity {
		rates := activity.Rates()
		processed, failed, delivered, err := deliveries.RecentActivity(ctx)
		if err == nil {
			processedRate, failedRate, deliveredRate := float64(processed)/10, float64(failed)/10, float64(delivered)/10
			rates.Processed, rates.Failed, rates.Delivered = &processedRate, &failedRate, &deliveredRate
		}
		rates.Lag = map[string]int64{}
		if lag, err := kafka.OffsetLag(ctx, producer.Client, producer.Topic, local.Env("METEOR_PIPELINE_GROUP", "meteor-pipeline-v1"), nil); err == nil {
			rates.Lag["pipeline"] = lag
		}
		if os.Getenv("METEOR_DELIVERY_HEALTH_ADDR") != "" {
			if lag, err := kafka.OffsetLag(ctx, producer.Client, local.Env("METEOR_PROCESSED_TOPIC", "processed-events"), local.Env("METEOR_DELIVERY_GROUP", "meteor-delivery-v1"), nil); err == nil {
				rates.Lag["delivery"] = lag
			}
		}
		if os.Getenv("METEOR_AGGREGATION_HEALTH_ADDR") != "" {
			if positions, err := aggregates.Checkpoints(ctx); err == nil {
				if lag, err := kafka.OffsetLag(ctx, producer.Client, aggregates.Topic, "", positions); err == nil {
					rates.Lag["aggregation"] = lag
				}
			}
		}
		return rates
	})
	mux.HandleFunc("GET /api/v1/health/services", monitor.Status)
	mux.HandleFunc("GET /api/v1/health/stream", monitor.Stream)
	mux.HandleFunc("GET /metrics", monitor.Metrics)
	addr := local.Env("METEOR_API_ADDR", "127.0.0.1:8080")
	logger.Info("starting API", "address", addr, "topic", producer.Topic)
	return local.Serve(ctx, addr, mux)
}
