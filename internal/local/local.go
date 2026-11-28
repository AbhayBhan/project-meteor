package local

import (
	"context"
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"projectmeteor/internal/health"
)

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func Input() (broker, topic string) {
	return Env("METEOR_KAFKA_BROKER", "127.0.0.1:9092"), Env("METEOR_KAFKA_TOPIC", "incoming-events")
}

func WorkerAddr() string {
	return Env("METEOR_WORKER_ADDR", "127.0.0.1:8081")
}

func AggregationGroup() string { return Env("METEOR_AGGREGATION_GROUP", "meteor-aggregation-v1") }

func Database(ctx context.Context) (*pgxpool.Pool, error) {
	const defaultURL = "postgres://meteor@127.0.0.1:15432/meteor?sslmode=disable"
	db, err := pgxpool.New(ctx, Env("METEOR_DATABASE_URL", defaultURL))
	if err != nil {
		return nil, errors.New("invalid PostgreSQL configuration")
	}
	return db, nil
}

func ServeWorker(ctx context.Context, addr string, ready health.Probe, run func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx)
		cancel()
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/health/live", health.Endpoint(nil))
	mux.HandleFunc("GET /api/v1/health/ready", health.Endpoint(ready))
	err := Serve(ctx, addr, mux)
	cancel()
	return errors.Join(err, <-done)
}

func Serve(ctx context.Context, addr string, handler http.Handler) error {
	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
	stopped := make(chan error, 1)
	go func() { stopped <- server.ListenAndServe() }()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close())
		}
		return nil
	}
}
