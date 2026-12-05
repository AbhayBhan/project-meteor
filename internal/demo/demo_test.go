package demo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/delivery"
	"projectmeteor/internal/event"
	"projectmeteor/internal/pipeline"
)

const demoPath = "/api/v1/demo/runs/019abce4-1a75-7ed2-a468-83dd6f2d537e"

func TestDemoReceiptFollowsDurableMilestones(t *testing.T) {
	var records []event.Record
	var accepted, outcomeReads int
	var completed, checkpointed bool
	server := &Server{
		Bind: func(_ context.Context, record *event.Record) (*event.Rejection, error) {
			return catalog.ValidateAndBind(record, event.Binding{
				ID: pipelineID, Version: 1, Program: json.RawMessage(program), Schema: json.RawMessage(schema),
			})
		},
		Publish: func(_ context.Context, record event.Record) error {
			records = append(records, record)
			if len(records) == 1 {
				return context.DeadlineExceeded
			}
			return nil
		},
		Outcomes: func(_ context.Context, tenant, id string) ([]delivery.Outcome, error) {
			outcomeReads++
			if tenant != TenantID || id != records[0].EventID {
				t.Fatal("status lookup escaped the demo receipt scope")
			}
			if !completed {
				return nil, nil
			}
			return []delivery.Outcome{{
				Kind: "processed", PipelineID: pipelineID, PipelineVersion: 1, OutputID: "demo-output",
				Source: pipeline.Source{Topic: "incoming-events", Partition: 0, Offset: 7},
			}}, nil
		},
		Checkpointed: func(_ context.Context, tenant, outputID string) (bool, error) {
			if tenant != TenantID || outputID != "demo-output" {
				t.Fatal("checkpoint lookup escaped the demo receipt scope")
			}
			return checkpointed, nil
		},
		Accepted: func() { accepted++ }, AckTimeout: time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	mux := http.NewServeMux()
	server.Register(mux)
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
	call(http.MethodPut, demoPath, nil, http.StatusServiceUnavailable)
	call(http.MethodGet, demoPath, nil, http.StatusNotFound)
	call(http.MethodPut, demoPath, nil, http.StatusTooManyRequests)
	if accepted != 0 || outcomeReads != 0 || len(records) != 1 {
		t.Fatal("an unacknowledged or invalid demo ran again or became visible")
	}

	server.nextAdmission = time.Time{}
	first := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusAccepted))
	retry := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusAccepted))
	if len(records) != 2 || accepted != 1 || retry.AcceptedAt != first.AcceptedAt || first.AcceptedAt.IsZero() {
		t.Fatal("an acknowledged receipt was republished or counted more than once")
	}
	if records[0].EventID != records[1].EventID || records[0].EventTime != records[1].EventTime ||
		records[0].TenantID != TenantID || records[0].EventType != eventType {
		t.Fatal("ambiguous retry changed the fixed demo event identity")
	}
	raw, err := json.Marshal(records[1])
	if err != nil {
		t.Fatal(err)
	}
	output, failure := pipeline.Execute(raw, pipeline.Source{})
	if failure.Code != "" || output.Sample == nil || len(output.Routes) != 0 {
		t.Fatalf("demo must generate an aggregate sample without external routes, got failure %q", failure.Code)
	}

	pending := readReceipt(call(http.MethodGet, demoPath, nil, http.StatusOK))
	if pending.Outcome != nil || pending.Checkpointed {
		t.Fatal("an acknowledgment was reported as completed processing")
	}
	call(http.MethodGet, demoPath, nil, http.StatusOK)
	if outcomeReads != 1 {
		t.Fatal("rapid polls bypassed the lookup cooldown")
	}
	current := server.runs[first.EventID]
	completed, current.nextLookup = true, time.Time{}
	indexed := readReceipt(call(http.MethodGet, demoPath, nil, http.StatusOK))
	if indexed.Outcome == nil || indexed.Outcome.Source.Offset != 7 || indexed.Checkpointed {
		t.Fatal("indexed outcome and aggregation checkpoint were conflated")
	}
	checkpointed, current.nextLookup = true, time.Time{}
	final := readReceipt(call(http.MethodGet, demoPath, nil, http.StatusOK))
	if !final.Checkpointed {
		t.Fatal("completed aggregation was not reported")
	}
	current.createdAt = time.Now().Add(-receiptTTL)
	call(http.MethodGet, demoPath, nil, http.StatusNotFound)
}

func TestDemoNeverPublishesExternalRoutes(t *testing.T) {
	server := Server{
		Bind: func(_ context.Context, record *event.Record) (*event.Rejection, error) {
			record.Pipeline = &event.Binding{ID: pipelineID, Version: 1, Program: json.RawMessage(
				`{"routes":["external"],"aggregate":{"key_field":"region","lateness_seconds":0}}`,
			)}
			return nil, nil
		},
		Publish: func(_ context.Context, _ event.Record) error {
			t.Fatal("demo published a record that could create an outbound delivery")
			return errors.New("unexpected publish")
		},
	}
	if err := server.publish(context.Background(), &event.Record{}); err == nil {
		t.Fatal("unsafe binding was accepted")
	}
}
