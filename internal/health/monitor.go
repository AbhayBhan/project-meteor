package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"projectmeteor/internal/httpapi"
)

type Activity struct {
	Accepted  float64          `json:"accepted_per_second"`
	Rejected  float64          `json:"rejected_per_second"`
	Processed *float64         `json:"processed_per_second"`
	Failed    *float64         `json:"failed_per_second"`
	Delivered *float64         `json:"delivered_per_second"`
	Lag       map[string]int64 `json:"offset_lag,omitempty"`
}

type Sample struct {
	CheckedAt time.Time         `json:"checked_at"`
	Services  map[string]string `json:"services"`
	Activity  Activity          `json:"activity"`
}

type Monitor struct {
	ctx     context.Context
	latest  atomic.Pointer[Sample]
	streams chan struct{}
}

const sampleInterval = 2 * time.Second

func NewMonitor(ctx context.Context, probes map[string]Probe, rates func(context.Context) Activity) *Monitor {
	m := &Monitor{ctx: ctx, streams: make(chan struct{}, 16)}
	go func() {
		ticker := time.NewTicker(sampleInterval)
		defer ticker.Stop()
		for ctx.Err() == nil {
			m.collect(probes, rates)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return m
}

func (m *Monitor) collect(probes map[string]Probe, rates func(context.Context) Activity) {
	ctx, cancel := context.WithTimeout(m.ctx, timeout)
	defer cancel()
	statuses := make(chan struct{ name, status string }, len(probes))
	for name, probe := range probes {
		go func() {
			status := healthy
			if probe(ctx) != nil {
				status = unavailable
			}
			statuses <- struct{ name, status string }{name, status}
		}()
	}

	activity := rates(ctx)
	services := map[string]string{"api": healthy}
	for range probes {
		check := <-statuses
		services[check.name] = check.status
	}

	m.latest.Store(&Sample{CheckedAt: time.Now().UTC(), Services: services, Activity: activity})
}

func (m *Monitor) Status(w http.ResponseWriter, _ *http.Request) {
	sample := m.latest.Load()
	if sample == nil {
		httpapi.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "checking"})
		return
	}

	httpapi.WriteJSON(w, http.StatusOK, sample)
}

func (m *Monitor) Metrics(w http.ResponseWriter, _ *http.Request) {
	sample := m.latest.Load()
	if sample == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintln(w, "# TYPE meteor_dependency_up gauge")
	for name, status := range sample.Services {
		value := 0
		if status == healthy {
			value = 1
		}
		_, _ = fmt.Fprintf(w, "meteor_dependency_up{service=%q} %d\n", name, value)
	}

	a := sample.Activity
	_, _ = fmt.Fprintln(w, "# TYPE meteor_event_rate_per_second gauge")
	for name, rate := range map[string]*float64{"accepted": &a.Accepted, "rejected": &a.Rejected, "processed": a.Processed, "failed": a.Failed, "delivered": a.Delivered} {
		if rate != nil {
			_, _ = fmt.Fprintf(w, "meteor_event_rate_per_second{stage=%q} %g\n", name, *rate)
		}
	}

	_, _ = fmt.Fprintln(w, "# TYPE meteor_offset_lag gauge")
	for name, value := range a.Lag {
		_, _ = fmt.Fprintf(w, "meteor_offset_lag{stage=%q} %d\n", name, value)
	}
}

func (m *Monitor) Stream(w http.ResponseWriter, r *http.Request) {
	select {
	case m.streams <- struct{}{}:
		defer func() { <-m.streams }()
	default:
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	controller := http.NewResponseController(w)
	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()
	for {
		if err := controller.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
			return
		}

		message := ": waiting for health sample\n\n"
		if sample := m.latest.Load(); sample != nil {
			data, err := json.Marshal(sample)
			if err != nil {
				return
			}
			message = "data: " + string(data) + "\n\n"
		}
		if _, err := fmt.Fprint(w, message); err != nil || controller.Flush() != nil {
			return
		}
		select {
		case <-m.ctx.Done():
			return
		case <-r.Context().Done():
			return
		case <-ticker.C:
		}
	}
}

type ingressSlot struct {
	second             int64
	accepted, rejected int64
}

type IngressActivity struct {
	mu    sync.Mutex
	slots [10]ingressSlot
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

func (a *IngressActivity) Observe(handler http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		status := &statusWriter{ResponseWriter: w}
		handler.ServeHTTP(status, r)
		if status.code == http.StatusAccepted {
			a.RecordAccepted(1)
		} else {
			a.record(0, 1)
		}
	}
}

func (a *IngressActivity) RecordAccepted(count int) { a.record(int64(count), 0) }

func (a *IngressActivity) RecordBatch(accepted, rejected int) {
	a.record(int64(accepted), int64(rejected))
}

func (a *IngressActivity) record(accepted, rejected int64) {
	now := time.Now().Unix()
	a.mu.Lock()
	defer a.mu.Unlock()
	slot := &a.slots[now%int64(len(a.slots))]
	if slot.second != now {
		*slot = ingressSlot{second: now}
	}
	slot.accepted += accepted
	slot.rejected += rejected
}

func (a *IngressActivity) Rates() Activity {
	now := time.Now().Unix()
	a.mu.Lock()
	defer a.mu.Unlock()
	var activity Activity
	for _, slot := range a.slots {
		if slot.second > now-int64(len(a.slots)) && slot.second <= now {
			activity.Accepted += float64(slot.accepted) / float64(len(a.slots))
			activity.Rejected += float64(slot.rejected) / float64(len(a.slots))
		}
	}
	return activity
}
