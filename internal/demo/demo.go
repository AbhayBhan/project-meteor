// Package demo runs a bounded, synthetic burst and shows its durable progress.
package demo

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"projectmeteor/internal/event"
	"projectmeteor/internal/httpapi"
	"projectmeteor/internal/ingress"
)

const (
	eventsPerRun = 1000
	eventsPerSec = 200
	batchSize    = 20
	batchGap     = time.Second * batchSize / eventsPerSec
	sendTimeout  = 20 * time.Second
	drainTimeout = 45 * time.Second
	receiptTTL   = 5 * time.Minute
	admissionGap = time.Minute
	runsPerHour  = 3
)

type progress struct {
	Indexed      int `json:"indexed"`
	Checkpointed int `json:"checkpointed"`
	Failed       int `json:"failed"`
}

type receipt struct {
	RunID          string     `json:"run_id"`
	State          string     `json:"state"`
	Total          int        `json:"total"`
	Attempted      int        `json:"attempted"`
	Acknowledged   int        `json:"acknowledged"`
	StartedAt      time.Time  `json:"started_at"`
	SendingEndedAt *time.Time `json:"sending_ended_at,omitempty"`
	SettledAt      *time.Time `json:"settled_at,omitempty"`
	progress
}

type run struct {
	receipt
	ids        []string
	nextLookup time.Time
	lookingUp  bool
}

type Server struct {
	Bind       ingress.Bind
	Publish    ingress.Publish
	Accepted   func(int)
	Store      Store
	Logger     *slog.Logger
	AckTimeout time.Duration

	// This budget and its receipts belong to the single API process.
	// Lock state changes, and release the mutex before doing I/O.
	mu            sync.Mutex
	runs          map[string]*run
	sending       bool
	nextAdmission time.Time
	budgetEnd     time.Time
	starts        int
	workers       sync.WaitGroup
}

func (s *Server) Register(ctx context.Context, mux *http.ServeMux) {
	s.runs = make(map[string]*run)
	mux.HandleFunc("GET /api/v1/demo/availability", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		httpapi.WriteJSON(w, http.StatusOK, map[string]int{
			"events_per_run":           eventsPerRun,
			"target_events_per_second": eventsPerSec,
		})
	})
	mux.HandleFunc("PUT /api/v1/demo/bursts/{run}", func(w http.ResponseWriter, r *http.Request) {
		s.submit(ctx, w, r)
	})
	mux.HandleFunc("GET /api/v1/demo/bursts/{run}", s.status)
}

// Wait joins a running burst before the caller closes its Kafka producer.
func (s *Server) Wait() { s.workers.Wait() }

func (s *Server) reserve(id uuid.UUID, now time.Time) (*run, receipt, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, current := range s.runs {
		if now.Sub(current.StartedAt) >= receiptTTL {
			delete(s.runs, key)
		}
	}
	key := id.String()
	if current := s.runs[key]; current != nil {
		return nil, current.receipt, 0
	}
	if s.sending {
		return nil, receipt{}, time.Second
	}
	if !now.Before(s.budgetEnd) {
		s.budgetEnd, s.starts = now.Add(time.Hour), 0
	}
	if s.starts >= runsPerHour {
		return nil, receipt{}, s.budgetEnd.Sub(now)
	}
	if now.Before(s.nextAdmission) {
		return nil, receipt{}, s.nextAdmission.Sub(now)
	}
	s.nextAdmission = now.Add(admissionGap)
	s.starts++
	s.sending = true
	current := &run{
		receipt: receipt{RunID: key, State: "sending", Total: eventsPerRun, StartedAt: now.UTC()},
		ids:     make([]string, eventsPerRun),
	}
	for n := range current.ids {
		current.ids[n] = uuid.NewSHA1(id, strconv.AppendInt(nil, int64(n), 10)).String()
	}
	s.runs[key] = current
	return current, current.receipt, 0
}

func (s *Server) submit(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("run")
	if !event.ValidUUID(id) || r.ContentLength != 0 {
		httpapi.WriteError(w, http.StatusBadRequest, "invalid_demo_request", "Use a UUID and an empty request body.")
		return
	}
	runID, err := uuid.Parse(id)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, "invalid_demo_request", "Use a valid run UUID.")
		return
	}
	current, result, retry := s.reserve(runID, time.Now())
	if retry > 0 {
		seconds := int((retry + time.Second - 1) / time.Second)
		w.Header().Set("Retry-After", strconv.Itoa(seconds))
		httpapi.WriteError(w, http.StatusTooManyRequests, "demo_busy", "The public demo is busy. Try again after the cooldown.")
		return
	}
	if current == nil {
		httpapi.WriteJSON(w, http.StatusOK, result)
		return
	}
	s.workers.Go(func() { s.sendBurst(ctx, current) })
	httpapi.WriteJSON(w, http.StatusCreated, result)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	now := time.Now()
	s.mu.Lock()
	current := s.runs[strings.ToLower(r.PathValue("run"))]
	if current == nil || now.Sub(current.StartedAt) >= receiptTTL {
		s.mu.Unlock()
		httpapi.WriteError(w, http.StatusNotFound, "demo_run_not_found", "This demo run is unavailable or has expired.")
		return
	}
	result := current.receipt
	if result.SettledAt != nil || result.Attempted == 0 || current.lookingUp || now.Before(current.nextLookup) {
		s.mu.Unlock()
		httpapi.WriteJSON(w, http.StatusOK, result)
		return
	}
	current.lookingUp = true
	current.nextLookup = now.Add(time.Second)
	ids := current.ids[:result.Attempted]
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	counts, err := s.Store.progress(ctx, ids)

	s.mu.Lock()
	current.lookingUp = false
	if err == nil {
		current.progress = counts
		// Sending may have advanced while the query was in flight.
		current.settle(time.Now().UTC())
	}
	result = current.receipt
	s.mu.Unlock()
	if err != nil {
		httpapi.WriteError(w, http.StatusServiceUnavailable, "demo_status_unavailable", "Demo progress is temporarily unavailable.")
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, result)
}

func (r *receipt) settle(now time.Time) {
	if r.SendingEndedAt == nil || r.SettledAt != nil {
		return
	}
	switch {
	case r.Acknowledged == r.Total && r.Checkpointed == r.Total:
		r.State, r.SettledAt = "complete", &now
	case r.Indexed == r.Attempted && r.Checkpointed+r.Failed == r.Indexed,
		now.Sub(*r.SendingEndedAt) >= drainTimeout:
		r.State, r.SettledAt = "incomplete", &now
	}
}
