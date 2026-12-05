package demo

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/event"
	"projectmeteor/internal/pipeline"
)

const demoPath = "/api/v1/demo/bursts/019abce4-1a75-7ed2-a468-83dd6f2d537e"

func TestBurstDeduplicatesStartsAndStopsOnPartialAcknowledgment(t *testing.T) {
	release := make(chan struct{})
	records := make(chan event.Record, batchSize)
	failedID := uuid.NewSHA1(uuid.MustParse(demoPath[len("/api/v1/demo/bursts/"):]), []byte("0")).String()
	var counted int
	server := &Server{
		Bind: func(_ context.Context, record *event.Record) (*event.Rejection, error) {
			return catalog.ValidateAndBind(record, event.Binding{
				ID: pipelineID, Version: 1, Program: json.RawMessage(program), Schema: json.RawMessage(schema),
			})
		},
		Publish: func(_ context.Context, record event.Record) error {
			<-release
			records <- record
			if record.EventID == failedID {
				return context.DeadlineExceeded
			}
			return nil
		},
		Accepted: func(n int) { counted += n }, AckTimeout: time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	mux := http.NewServeMux()
	server.Register(t.Context(), mux)
	call := func(method, path string, body io.Reader, want int) *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, httptest.NewRequest(method, path, body))
		if response.Code != want {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.Code, want, response.Body)
		}
		return response
	}
	readReceipt := func(response *httptest.ResponseRecorder) receipt {
		t.Helper()
		var result receipt
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}

	call(http.MethodPut, demoPath, strings.NewReader(`{"tenant_id":"other"}`), http.StatusBadRequest)
	call(http.MethodGet, demoPath, nil, http.StatusNotFound)
	started := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusCreated))
	if started.State != "sending" || started.Acknowledged != 0 {
		t.Fatal("creating a run reported Kafka acknowledgments")
	}
	reused := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusOK))
	if reused.RunID != started.RunID || !reused.StartedAt.Equal(started.StartedAt) {
		t.Fatal("duplicate request changed the active run")
	}
	other := "/api/v1/demo/bursts/" + uuid.NewString()
	call(http.MethodPut, other, nil, http.StatusTooManyRequests)
	close(release)
	server.Wait()

	result := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusOK))
	if result.Attempted != batchSize || result.Acknowledged != batchSize-1 ||
		counted != result.Acknowledged || result.State != "draining" || result.SettledAt != nil {
		t.Fatalf("unexpected receipt after partial acknowledgment: %+v", result)
	}
	close(records)
	ids := make(map[string]bool)
	for record := range records {
		if ids[record.EventID] || record.TenantID != TenantID || !record.EventTime.Equal(started.StartedAt) {
			t.Fatal("demo event has a duplicate identity, wrong tenant, or wrong timestamp")
		}
		ids[record.EventID] = true
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		output, failure := pipeline.Execute(raw, pipeline.Source{})
		if failure.Code != "" || output.Sample == nil || len(output.Routes) != 0 {
			t.Fatalf("demo must aggregate without external routes, got failure %q", failure.Code)
		}
	}
	if len(ids) != batchSize || !ids[failedID] {
		t.Fatal("partial acknowledgment did not stop after one batch of stable event IDs")
	}
}

func TestReceiptSeparatesAcknowledgmentAndCheckpoint(t *testing.T) {
	now := time.Now().UTC()
	result := receipt{
		State: "draining", Total: eventsPerRun, Attempted: eventsPerRun, Acknowledged: eventsPerRun,
		SendingEndedAt: &now, progress: progress{Indexed: eventsPerRun, Checkpointed: eventsPerRun - 1},
	}
	result.settle(now)
	if result.State != "draining" {
		t.Fatal("an indexed event was reported as checkpointed")
	}
	result.Checkpointed++
	result.settle(now)
	if result.State != "complete" || result.SettledAt == nil {
		t.Fatal("a fully checkpointed run was not completed")
	}

	partial := receipt{State: "draining", Total: eventsPerRun, Attempted: batchSize, SendingEndedAt: &now}
	partial.settle(now.Add(drainTimeout))
	if partial.State != "incomplete" || partial.SettledAt == nil {
		t.Fatal("a stalled partial run never settled")
	}
}

func TestBurstStartBudget(t *testing.T) {
	server := Server{runs: make(map[string]*run)}
	now := time.Now()
	for range runsPerHour {
		if current, _, retry := server.reserve(uuid.New(), now); current == nil || retry != 0 {
			t.Fatalf("unexpected refusal with hourly capacity: %s", retry)
		}
		server.sending = false
		if current, _, retry := server.reserve(uuid.New(), now); current != nil || retry <= 0 {
			t.Fatal("cooldown or budget did not block a second immediate start")
		}
		now = now.Add(admissionGap)
	}
	if current, _, retry := server.reserve(uuid.New(), now); current != nil || retry < 30*time.Minute {
		t.Fatal("hourly run cap did not apply")
	}
}

func TestDemoRejectsExternalRoutesBeforeSending(t *testing.T) {
	server := Server{
		Bind: func(_ context.Context, record *event.Record) (*event.Rejection, error) {
			record.Pipeline = &event.Binding{ID: pipelineID, Version: 1, Program: json.RawMessage(
				`{"routes":["external"],"aggregate":{"key_field":"region","lateness_seconds":0}}`,
			)}
			return nil, nil
		},
	}
	if err := server.bind(t.Context(), &event.Record{}); err == nil {
		t.Fatal("unsafe binding was accepted")
	}
}
