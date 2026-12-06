package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"projectmeteor/internal/auth"
	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
)

const (
	maxBodyBytes        = 64 << 10
	maxInFlightRequests = 64
)

type IngressSuccessResponse struct {
	EventID    string    `json:"event_id"`
	AcceptedAt time.Time `json:"accepted_at"`
}

type Publish func(context.Context, event.Record) error
type Bind func(context.Context, *event.Record) (*event.Rejection, error)

func limited(token string, capacity int, next http.HandlerFunc) http.Handler {
	authorized := auth.Bearer(token)
	// Each admitted request holds one slot until its response is sent.
	inFlight := make(chan struct{}, capacity)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			httpapi.WriteError(w, http.StatusUnauthorized, "unauthorized", "Supply a valid bearer credential.")
			return
		}

		if !httpapi.IsJSONRequest(r) {
			httpapi.WriteError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Use application/json.")
			return
		}

		select {
		case inFlight <- struct{}{}:
			defer func() { <-inFlight }()
		default:
			w.Header().Set("Retry-After", "1")
			httpapi.WriteError(w, http.StatusTooManyRequests, "busy", "Retry with the same event ID.")
			return
		}

		next(w, r)
	})
}

func Handler(tenantID, token string, bind Bind, publish Publish, logger *slog.Logger, ackTimeout time.Duration) http.Handler {
	return limited(token, maxInFlightRequests, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			var overflow *http.MaxBytesError
			if errors.As(err, &overflow) {
				httpapi.WriteError(w, http.StatusRequestEntityTooLarge, "body_too_large", "The request limit is 65536 bytes.")
				return
			}
			httpapi.WriteError(w, http.StatusBadRequest, "invalid_json", "The request body could not be read.")
			return
		}

		record, rejection := event.Parse(body, tenantID, time.Now())
		if rejection != nil {
			httpapi.WriteError(w, rejectionStatus(rejection), rejection.Code, rejection.Message)
			return
		}

		// Attach the published snapshot before publishing so replay uses the same schema and program.
		bindContext, cancelBind := context.WithTimeout(r.Context(), time.Second)
		bindingRejection, bindErr := bind(bindContext, &record)
		cancelBind()

		if bindErr != nil {
			logger.Warn("pipeline configuration unavailable", "event_id", record.EventID, "error", bindErr)
			w.Header().Set("Retry-After", "1")
			httpapi.WriteError(w, http.StatusServiceUnavailable, "catalog_unavailable", "Pipeline configuration could not be loaded.")
			return
		}

		if bindingRejection != nil {
			httpapi.WriteError(w, http.StatusUnprocessableEntity, bindingRejection.Code, bindingRejection.Message)
			return
		}

		publishContext, cancelPublish := context.WithTimeout(r.Context(), ackTimeout)
		defer cancelPublish()

		if err := publish(publishContext, record); err != nil {
			logger.Warn("Kafka acknowledgment unavailable", "event_id", record.EventID, "error", err)
			w.Header().Set("Retry-After", "1")
			httpapi.WriteError(w, http.StatusServiceUnavailable, "kafka_unavailable", "Acceptance could not be confirmed. Retry with the same event ID.")
			return
		}

		httpapi.WriteJSON(w, http.StatusAccepted, IngressSuccessResponse{
			EventID:    record.EventID,
			AcceptedAt: time.Now().UTC(),
		})
	})
}

func rejectionStatus(rejection *event.Rejection) int {
	switch rejection.Code {
	case "invalid_json":
		return http.StatusBadRequest
	case "tenant_mismatch":
		return http.StatusForbidden
	default:
		return http.StatusUnprocessableEntity
	}
}
