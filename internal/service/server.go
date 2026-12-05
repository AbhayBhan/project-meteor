// Package service manages the process and HTTP server lifecycle of each engine role.
package service

import (
	"context"
	"errors"
	"net/http"
	"time"

	"projectmeteor/internal/health"
)

// ServeWorker shuts down both the worker and its readiness server when either exits.
func ServeWorker(ctx context.Context, addr string, ready health.Probe, run func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	workerStopped := make(chan error, 1)
	go func() {
		workerStopped <- run(ctx)
		cancel()
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/health/live", health.Endpoint(nil))
	mux.HandleFunc("GET /api/v1/health/ready", health.Endpoint(ready))

	err := Serve(ctx, addr, mux)
	cancel()
	return errors.Join(err, <-workerStopped)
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
