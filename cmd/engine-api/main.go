package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"projectmeteor/internal/admin"
	"projectmeteor/internal/aggregation"
	"projectmeteor/internal/auth"
	"projectmeteor/internal/catalog"
	"projectmeteor/internal/config"
	"projectmeteor/internal/delivery"
	"projectmeteor/internal/demo"
	"projectmeteor/internal/event"
	"projectmeteor/internal/health"
	"projectmeteor/internal/ingress"
	"projectmeteor/internal/kafka"
	"projectmeteor/internal/pipeline"
	"projectmeteor/internal/postgres"
	"projectmeteor/internal/service"
	"projectmeteor/internal/telemetry"
)

func main() {
	os.Exit(service.Run("api", "meteor-api", run))
}

func run(ctx context.Context, logger *slog.Logger) error {
	tenant, token := os.Getenv("METEOR_TENANT_ID"), os.Getenv("METEOR_INGEST_TOKEN")
	if !event.ValidID(tenant) {
		return errors.New("METEOR_TENANT_ID must be a valid lowercase catalog identifier")
	}
	demoEnabled := os.Getenv("METEOR_DEMO_ENABLED") == "true"
	if demoEnabled && tenant == demo.TenantID {
		return errors.New("METEOR_TENANT_ID is reserved for the public demo")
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

	kafkaSettings := config.KafkaFromEnv()
	producer, err := kafka.NewProducer(kafkaSettings.Broker, kafkaSettings.InputTopic)
	if err != nil {
		return err
	}
	defer producer.Client.Close()

	db, err := postgres.Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	store := catalog.Store{DB: db}
	initCtx, finishInit := context.WithTimeout(ctx, 20*time.Second)
	defer finishInit()
	if err := store.Initialize(initCtx, tenant); err != nil {
		return errors.Join(errors.New("initialize PostgreSQL catalog"), err)
	}
	var systemTenant string
	if demoEnabled {
		if err := demo.Initialize(initCtx, store); err != nil {
			return errors.Join(errors.New("initialize demo catalog"), err)
		}
		systemTenant = demo.TenantID
	}
	finishInit()

	deliveries := delivery.Store{DB: db}
	aggregates := aggregation.Store{DB: db, Group: kafkaSettings.AggregationGroup, Topic: kafkaSettings.AggregationTopic}
	mux := http.NewServeMux()
	if adminToken != "" {
		adminServer := admin.Server{
			Catalog:      store,
			Deliveries:   deliveries,
			Aggregates:   aggregates,
			SystemTenant: systemTenant,
			Replay: func(ctx context.Context, source pipeline.Source, tenantID, eventID string) error {
				return producer.Replay(ctx, kafkaSettings.Broker, source, tenantID, eventID)
			},
			Logger: logger,
		}
		mux.Handle("/api/v1/admin/", adminServer.Handler(adminToken, viewerToken))
	}

	activity := &health.IngressActivity{}
	ingestEvent := ingress.Handler(tenant, token, store.Bind, producer.Publish, logger, kafka.AckTimeout)
	observedIngest := activity.Observe(ingestEvent)
	mux.Handle("POST /api/v1/events", telemetry.Ingress(observedIngest))
	mux.Handle("POST /api/v1/events/batch", telemetry.Ingress(ingress.BatchHandler(
		tenant, token, store.BatchBinder(ctx), producer.PublishBatch, activity.RecordBatch, logger, kafka.BatchAckTimeout)))
	if demoEnabled {
		demoProducer, err := kafka.NewProducer(kafkaSettings.Broker, kafkaSettings.InputTopic)
		if err != nil {
			return err
		}
		defer demoProducer.Client.Close()
		demoServer := &demo.Server{
			Bind: store.Bind, Publish: demoProducer.Publish, Accepted: activity.RecordAccepted,
			Store:  demo.Store{DB: db, AggregationGroup: kafkaSettings.AggregationGroup},
			Logger: logger, AckTimeout: kafka.AckTimeout,
			TrustForwarding: os.Getenv("METEOR_DEMO_TRUST_FORWARDING") == "true",
		}
		demoServer.Register(ctx, mux)
		defer demoServer.Wait()
	}
	mux.HandleFunc("GET /api/v1/health/live", health.Endpoint(nil))
	mux.HandleFunc("GET /api/v1/health/ready", health.Endpoint(func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		return producer.Ready(ctx)
	}))

	workerHealthAddr := config.Env("METEOR_WORKER_HEALTH_ADDR", config.WorkerAddress())
	probes := map[string]health.Probe{"kafka": producer.Ready, "worker": health.WorkerProbe(workerHealthAddr), "postgres": db.Ping}
	for name, addr := range map[string]string{"delivery": os.Getenv("METEOR_DELIVERY_HEALTH_ADDR"), "aggregation": os.Getenv("METEOR_AGGREGATION_HEALTH_ADDR")} {
		if addr != "" {
			probes[name] = health.WorkerProbe(addr)
		}
	}

	monitor := health.NewMonitor(ctx, probes, func(ctx context.Context) health.Activity {
		rates := activity.Rates()
		processed, failed, delivered, err := deliveries.RecentActivity(ctx)
		if err == nil {
			processedRate, failedRate, deliveredRate := float64(processed)/10, float64(failed)/10, float64(delivered)/10
			rates.Processed, rates.Failed, rates.Delivered = &processedRate, &failedRate, &deliveredRate
		}

		rates.Lag = map[string]int64{}
		if lag, err := kafka.OffsetLag(ctx, producer.Client, producer.Topic, kafkaSettings.PipelineGroup, nil); err == nil {
			rates.Lag["pipeline"] = lag
		}

		if os.Getenv("METEOR_DELIVERY_HEALTH_ADDR") != "" {
			if lag, err := kafka.OffsetLag(ctx, producer.Client, kafkaSettings.ProcessedTopic, kafkaSettings.DeliveryGroup, nil); err == nil {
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

	addr := config.Env("METEOR_API_ADDR", "127.0.0.1:8080")
	logger.Info("starting API", "address", addr, "topic", producer.Topic)
	return service.Serve(ctx, addr, mux)
}
