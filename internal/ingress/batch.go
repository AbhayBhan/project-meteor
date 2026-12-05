package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
)

const (
	maxBatchEvents    = 1000
	maxBatchBodyBytes = 2 << 20
)

type BindBatch func(context.Context, []event.Record) (int, *event.Rejection, error)
type PublishBatch func(context.Context, []event.Record) []bool

type batchResponse struct {
	Accepted    []string `json:"accepted"`
	Unconfirmed []string `json:"unconfirmed,omitempty"`
	Code        string   `json:"code,omitempty"`
	Message     string   `json:"message,omitempty"`
}

type batchError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Index   *int   `json:"index,omitempty"`
}

func BatchHandler(tenantID, token string, bind BindBatch, publish PublishBatch,
	observe func(accepted, rejected int), logger *slog.Logger, ackTimeout time.Duration) http.Handler {
	return limited(token, maxInFlightRequests, func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > maxBatchBodyBytes {
			status, rejected := invalidBatch(&http.MaxBytesError{Limit: maxBatchBodyBytes})
			httpapi.WriteJSON(w, status, rejected)
			return
		}
		body, err := readBatchBody(w, r)
		if err != nil {
			status, rejected := invalidBatch(err)
			httpapi.WriteJSON(w, status, rejected)
			return
		}
		records, status, rejected := readBatch(bytes.NewReader(body), tenantID)
		if rejected != nil {
			httpapi.WriteJSON(w, status, rejected)
			return
		}
		bindCtx, cancelBind := context.WithTimeout(r.Context(), 4*time.Second)
		index, rejection, err := bind(bindCtx, records)
		cancelBind()
		if err != nil {
			observe(0, len(records))
			logger.Warn("batch pipeline configuration unavailable", "index", index, "error", err)
			w.Header().Set("Retry-After", "1")
			httpapi.WriteError(w, http.StatusServiceUnavailable, "catalog_unavailable", "Pipeline configuration could not be loaded.")
			return
		}
		if rejection != nil {
			observe(0, len(records))
			httpapi.WriteJSON(w, rejectionStatus(rejection), batchError{Code: rejection.Code, Message: rejection.Message, Index: &index})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), ackTimeout)
		defer cancel()
		confirmed := publish(ctx, records)
		response := batchResponse{Accepted: make([]string, 0, len(records))}
		for i, record := range records {
			if i < len(confirmed) && confirmed[i] {
				response.Accepted = append(response.Accepted, record.EventID)
			} else {
				response.Unconfirmed = append(response.Unconfirmed, record.EventID)
			}
		}
		observe(len(response.Accepted), len(response.Unconfirmed))
		if len(response.Unconfirmed) > 0 {
			w.Header().Set("Retry-After", "1")
			response.Code = "kafka_unavailable"
			response.Message = "Retry only unconfirmed events with the same event IDs."
			httpapi.WriteJSON(w, http.StatusServiceUnavailable, response)
			return
		}
		httpapi.WriteJSON(w, http.StatusAccepted, response)
	})
}

func readBatchBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body := http.MaxBytesReader(w, r.Body, maxBatchBodyBytes)
	if r.ContentLength <= 0 {
		return io.ReadAll(body)
	}
	raw := make([]byte, r.ContentLength)
	_, err := io.ReadFull(body, raw)
	return raw, err
}

func readBatch(body io.Reader, tenantID string) ([]event.Record, int, *batchError) {
	decoder := json.NewDecoder(body)
	open, err := decoder.Token()
	if err != nil || open != json.Delim('[') {
		status, rejection := invalidBatch(err)
		return nil, status, rejection
	}

	now := time.Now()
	records := make([]event.Record, 0, 64)
	ids := make(map[string]struct{})
	for decoder.More() {
		index := len(records)
		if index == maxBatchEvents {
			return nil, http.StatusRequestEntityTooLarge, &batchError{Code: "too_many_events", Message: "Submit at most 1000 events per batch."}
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			status, rejection := invalidBatch(err)
			return nil, status, rejection
		}
		if len(raw) > maxBodyBytes {
			return nil, http.StatusRequestEntityTooLarge, &batchError{Code: "body_too_large", Message: "Each event is limited to 65536 bytes.", Index: &index}
		}
		record, rejection := event.Parse(raw, tenantID, now)
		if rejection != nil {
			return nil, rejectionStatus(rejection), &batchError{Code: rejection.Code, Message: rejection.Message, Index: &index}
		}
		if _, exists := ids[record.EventID]; exists {
			return nil, http.StatusUnprocessableEntity, &batchError{Code: "duplicate_event_id", Message: "Each event ID must be distinct within the batch.", Index: &index}
		}
		ids[record.EventID] = struct{}{}
		records = append(records, record)
	}
	if close, err := decoder.Token(); err != nil || close != json.Delim(']') {
		status, rejection := invalidBatch(err)
		return nil, status, rejection
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF || len(records) == 0 {
		status, rejection := invalidBatch(err)
		return nil, status, rejection
	}
	return records, 0, nil
}

func invalidBatch(err error) (int, *batchError) {
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		return http.StatusRequestEntityTooLarge, &batchError{Code: "body_too_large", Message: "The batch request is limited to 2 MiB."}
	}
	return http.StatusBadRequest, &batchError{Code: "invalid_json", Message: "Supply a nonempty JSON array of events."}
}
