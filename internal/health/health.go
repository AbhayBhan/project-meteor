package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

const (
	healthy     = "healthy"
	unavailable = "unavailable"
	timeout     = time.Second
)

type Probe func(context.Context) error

func Endpoint(probe Probe) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		status, code := healthy, http.StatusOK
		if probe != nil && probe(ctx) != nil {
			status, code = unavailable, http.StatusServiceUnavailable
		}
		respond(w, code, map[string]string{"status": status})
	}
}

func WorkerProbe(addr string) Probe {
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return func(ctx context.Context) error {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/api/v1/health/ready", nil)
		if err != nil {
			return err
		}
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		var report struct{ Status string }
		if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&report) != nil || report.Status != healthy {
			return fmt.Errorf("worker readiness returned HTTP %d with no healthy status", response.StatusCode)
		}
		return nil
	}
}

func respond(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
