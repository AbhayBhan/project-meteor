package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"projectmeteor/internal/auth"
	"projectmeteor/internal/event"
)

const maxBodyBytes = 64 << 10

type Publish func(context.Context, event.Record) error
type Bind func(context.Context, *event.Record) (*event.Rejection, error)

func Handler(tenant, token string, bind Bind, publish Publish, logger *slog.Logger, ackTimeout time.Duration) http.Handler {
	authorized := auth.Bearer(token)
	active := make(chan struct{}, 64)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			reject(w, http.StatusUnauthorized, "unauthorized", "Supply a valid bearer credential.")
			return
		}
		mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mediaType != "application/json" {
			reject(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Use application/json.")
			return
		}
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		default:
			w.Header().Set("Retry-After", "1")
			reject(w, http.StatusTooManyRequests, "busy", "Retry with the same event ID.")
			return
		}

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			var overflow *http.MaxBytesError
			if errors.As(err, &overflow) {
				reject(w, http.StatusRequestEntityTooLarge, "body_too_large", "The request limit is 65536 bytes.")
				return
			}
			reject(w, http.StatusBadRequest, "invalid_json", "The request body could not be read.")
			return
		}
		record, rejection := event.Parse(body, tenant, time.Now())
		if rejection != nil {
			status := http.StatusUnprocessableEntity
			switch rejection.Code {
			case "invalid_json":
				status = http.StatusBadRequest
			case "tenant_mismatch":
				status = http.StatusForbidden
			}
			reject(w, status, rejection.Code, rejection.Message)
			return
		}
		lookup, finishLookup := context.WithTimeout(r.Context(), time.Second)
		rejection, err = bind(lookup, &record)
		finishLookup()
		if err != nil {
			logger.Warn("pipeline configuration unavailable", "event_id", record.EventID, "error", err)
			w.Header().Set("Retry-After", "1")
			reject(w, http.StatusServiceUnavailable, "catalog_unavailable", "Pipeline configuration could not be loaded.")
			return
		}
		if rejection != nil {
			reject(w, http.StatusUnprocessableEntity, rejection.Code, rejection.Message)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), ackTimeout)
		defer cancel()
		if err := publish(ctx, record); err != nil {
			logger.Warn("Kafka acknowledgment unavailable", "event_id", record.EventID, "error", err)
			w.Header().Set("Retry-After", "1")
			reject(w, http.StatusServiceUnavailable, "kafka_unavailable", "Acceptance could not be confirmed. Retry with the same event ID.")
			return
		}
		writeJSON(w, http.StatusAccepted, struct {
			EventID    string    `json:"event_id"`
			AcceptedAt time.Time `json:"accepted_at"`
		}{record.EventID, time.Now().UTC()})
	})
}

func reject(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"code": code, "message": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
