// Package demo admits a fixed, synthetic event and shows its durable progress.
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/delivery"
	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
	"projectmeteor/internal/ingress"
	"projectmeteor/internal/pipeline"
	"projectmeteor/internal/telemetry"
)

const (
	TenantID        = "meteor-system-demo"
	eventType       = "demo.order.received"
	pipelineID      = "demo-orders"
	receiptTTL      = 2 * time.Minute
	admissionGap    = 5 * time.Second
	attemptsPerHour = 120
)

const schema = `{
	"type":"object",
	"required":["region","order_total"],
	"additionalProperties":false,
	"properties":{"region":{"type":"string"},"order_total":{"type":"number","minimum":0}}
}`

const program = `{
	"routes":[],
	"map":{"region":"region","amount":"order_total"},
	"aggregate":{"key_field":"region","value_field":"amount","lateness_seconds":120}
}`

func Initialize(ctx context.Context, store catalog.Store) error {
	starter := catalog.Pipeline{ID: pipelineID, EventType: eventType, Draft: json.RawMessage(program)}
	return store.SeedTenant(ctx, TenantID, starter, json.RawMessage(schema))
}

type outcome struct {
	Kind            string          `json:"kind"`
	ErrorCode       string          `json:"error_code,omitempty"`
	PipelineID      string          `json:"pipeline_id,omitempty"`
	PipelineVersion int             `json:"pipeline_version,omitempty"`
	Source          pipeline.Source `json:"source"`
	ObservedAt      time.Time       `json:"observed_at"`
}

type receipt struct {
	EventID      string    `json:"event_id"`
	AcceptedAt   time.Time `json:"accepted_at"`
	Outcome      *outcome  `json:"outcome,omitempty"`
	Checkpointed bool      `json:"checkpointed"`
}

type run struct {
	receipt
	createdAt  time.Time
	nextLookup time.Time
	submitting bool
	lookingUp  bool
}

type Server struct {
	Bind         ingress.Bind
	Publish      ingress.Publish
	Outcomes     func(context.Context, string, string) ([]delivery.Outcome, error)
	Checkpointed func(context.Context, string, string) (bool, error)
	Accepted     func()
	Logger       *slog.Logger
	AckTimeout   time.Duration

	// The limiter and receipts are process-local for the single-host demo.
	// The mutex is held only while reserving work or copying results.
	mu            sync.Mutex
	runs          map[string]*run
	nextAdmission time.Time
	budgetEnd     time.Time
	attempts      int
}

func (s *Server) Register(mux *http.ServeMux) {
	s.runs = make(map[string]*run)
	mux.HandleFunc("GET /api/v1/demo/availability", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.Handle("PUT /api/v1/demo/runs/{event}", telemetry.Ingress(http.HandlerFunc(s.submit)))
	mux.HandleFunc("GET /api/v1/demo/runs/{event}", s.status)
}

func (s *Server) reserve(id string, now time.Time) (*run, receipt, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, run := range s.runs {
		if now.Sub(run.createdAt) >= receiptTTL {
			delete(s.runs, key)
		}
	}
	current := s.runs[id]
	if current != nil {
		if !current.AcceptedAt.IsZero() {
			return nil, current.receipt, 0
		}
		if current.submitting {
			return nil, receipt{}, time.Second
		}
	}

	if !now.Before(s.budgetEnd) {
		s.budgetEnd, s.attempts = now.Add(time.Hour), 0
	}
	if s.attempts >= attemptsPerHour {
		return nil, receipt{}, s.budgetEnd.Sub(now)
	}
	if now.Before(s.nextAdmission) {
		return nil, receipt{}, s.nextAdmission.Sub(now)
	}
	s.nextAdmission = now.Add(admissionGap)
	s.attempts++

	if current == nil {
		current = &run{createdAt: now, receipt: receipt{EventID: id}}
		s.runs[id] = current
	}
	current.submitting = true
	return current, receipt{}, 0
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := strings.ToLower(r.PathValue("event"))
	if !event.ValidUUID(id) || r.ContentLength != 0 {
		httpapi.WriteError(w, http.StatusBadRequest, "invalid_demo_request", "Use a UUID and an empty request body.")
		return
	}

	current, reused, retry := s.reserve(id, time.Now())
	if retry > 0 {
		seconds := int((retry + time.Second - 1) / time.Second)
		w.Header().Set("Retry-After", strconv.Itoa(seconds))
		httpapi.WriteError(w, http.StatusTooManyRequests, "demo_busy", "The public demo is busy. Try again after the cooldown.")
		return
	}
	if current == nil {
		httpapi.WriteJSON(w, http.StatusAccepted, reused)
		return
	}

	record := event.Record{
		EventID: id, TenantID: TenantID, EventType: eventType, SchemaVersion: 1,
		EventTime: current.createdAt.UTC(), IngestedAt: current.createdAt.UTC(),
		Payload: json.RawMessage(`{"region":"IN","order_total":42}`),
	}
	err := s.publish(r.Context(), &record)
	s.mu.Lock()
	current.submitting = false
	if err == nil {
		current.AcceptedAt = time.Now().UTC()
	}
	result := current.receipt
	s.mu.Unlock()

	if err != nil {
		s.Logger.Warn("demo admission unavailable", "event_id", id, "error", err)
		w.Header().Set("Retry-After", strconv.Itoa(int(admissionGap/time.Second)))
		httpapi.WriteError(w, http.StatusServiceUnavailable, "demo_unavailable", "Kafka acceptance could not be confirmed. Retry the same demo run.")
		return
	}
	s.Accepted()
	httpapi.WriteJSON(w, http.StatusAccepted, result)
}

func (s *Server) publish(ctx context.Context, record *event.Record) error {
	lookup, cancel := context.WithTimeout(ctx, time.Second)
	rejection, err := s.Bind(lookup, record)
	cancel()
	if err != nil {
		return err
	}
	if rejection != nil || record.Pipeline == nil || record.Pipeline.ID != pipelineID || record.Pipeline.Version != 1 {
		return errors.New("demo pipeline binding unavailable")
	}
	bound, err := pipeline.Parse(record.Pipeline.Program)
	if err != nil || len(bound.Routes) != 0 || bound.Aggregate == nil {
		return errors.New("demo pipeline must aggregate without external routes")
	}
	ack, cancel := context.WithTimeout(ctx, s.AckTimeout)
	defer cancel()
	return s.Publish(ack, *record)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	now := time.Now()
	s.mu.Lock()
	current := s.runs[strings.ToLower(r.PathValue("event"))]
	if current == nil || current.AcceptedAt.IsZero() || now.Sub(current.createdAt) >= receiptTTL {
		s.mu.Unlock()
		httpapi.WriteError(w, http.StatusNotFound, "demo_run_not_found", "This demo run is unavailable or has expired.")
		return
	}
	result := current.receipt
	done := result.Checkpointed || (result.Outcome != nil && result.Outcome.Kind != "processed")
	if done || current.lookingUp || now.Before(current.nextLookup) {
		s.mu.Unlock()
		httpapi.WriteJSON(w, http.StatusOK, result)
		return
	}
	current.lookingUp = true
	current.nextLookup = now.Add(time.Second)
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	err := s.lookup(ctx, &result)

	s.mu.Lock()
	current.lookingUp = false
	current.receipt = result
	s.mu.Unlock()
	if err != nil {
		httpapi.WriteError(w, http.StatusServiceUnavailable, "demo_status_unavailable", "Demo progress is temporarily unavailable.")
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, result)
}

func (s *Server) lookup(ctx context.Context, result *receipt) error {
	outcomes, err := s.Outcomes(ctx, TenantID, result.EventID)
	if err != nil || len(outcomes) == 0 {
		return err
	}
	row := outcomes[0]
	result.Outcome = &outcome{
		Kind: row.Kind, ErrorCode: row.ErrorCode, Source: row.Source, ObservedAt: row.ObservedAt,
		PipelineID: row.PipelineID, PipelineVersion: row.PipelineVersion,
	}
	if row.Kind == "processed" {
		result.Checkpointed, err = s.Checkpointed(ctx, TenantID, row.OutputID)
	}
	return err
}
