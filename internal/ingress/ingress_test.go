package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/event"
)

const token = "meteor-test-credential-only"
const eventID = "019abce4-1a75-7ed2-a468-83dd6f2d537e"

func example() string {
	return `{"event_id":"` + eventID + `","event_type":"message.received","schema_version":1,` +
		`"event_time":"` + time.Now().UTC().Format(time.RFC3339) + `","payload":{"message":"hello"}}`
}

func handler(t *testing.T, publisher Publish) http.Handler {
	t.Helper()
	bind := func(_ context.Context, record *event.Record) (*event.Rejection, error) {
		if record.EventType != "message.received" {
			return &event.Rejection{Code: "unknown_event_type"}, nil
		}

		if record.SchemaVersion != 1 {
			return &event.Rejection{Code: "unknown_schema_version"}, nil
		}

		return catalog.ValidateAndBind(record, event.Binding{ID: "messages", Version: 1, Schema: event.FixtureSchema()})
	}
	return Handler("tenant_example", token, bind, publisher, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Second)
}

func send(h http.Handler, body, auth, contentType string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/api/v1/events", strings.NewReader(body))
	r.Header.Set("Authorization", auth)
	r.Header.Set("Content-Type", contentType)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestIngestWaitsForAcknowledgment(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ack     error
		status  int
		message string
	}{
		{"acknowledged", nil, http.StatusAccepted, `"event_id":"` + eventID + `"`},
		{"failed", errors.New("broker connection failed"), http.StatusServiceUnavailable, `"code":"kafka_unavailable"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan event.Record, 1)
			ack := make(chan error, 1)
			h := handler(t, func(ctx context.Context, record event.Record) error {
				started <- record
				select {
				case err := <-ack:
					return err
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() { done <- send(h, example(), "Bearer "+token, "application/json") }()
			select {
			case record := <-started:
				if record.TenantID != "tenant_example" || record.EventID != eventID || record.IngestedAt.IsZero() {
					t.Fatalf("invalid published record: %+v", record)
				}
			case <-time.After(time.Second):
				t.Fatal("request did not publish")
			}

			select {
			case response := <-done:
				t.Fatalf("HTTP %d before Kafka acknowledgment", response.Code)
			case <-time.After(50 * time.Millisecond):
			}

			ack <- tc.ack
			select {
			case response := <-done:
				if response.Code != tc.status || !strings.Contains(response.Body.String(), tc.message) {
					t.Fatalf("HTTP %d: %s", response.Code, response.Body)
				}
			case <-time.After(time.Second):
				t.Fatal("request did not return after receiving the publish result")
			}
		})
	}
}

func TestRejectedEventsDoNotPublish(t *testing.T) {
	body := example()
	h := handler(t, func(context.Context, event.Record) error {
		t.Fatal("rejected event reached Kafka")
		return nil
	})
	for _, tc := range []struct {
		name, body, code string
		status           int
	}{
		{"malformed", "{", "invalid_json", 400},
		{"multiple events", body + body, "invalid_json", 400},
		{"server field supplied", `{"ingested_at":"2026-11-28T00:00:00Z",` + body[1:], "invalid_json", 400},
		{"oversize", strings.Repeat(" ", maxBodyBytes) + body, "body_too_large", 413},
		{"wrong tenant", `{"tenant_id":"other",` + body[1:], "tenant_mismatch", 403},
		{"null tenant", `{"tenant_id":null,` + body[1:], "tenant_mismatch", 403},
		{"bad UUID", strings.Replace(body, eventID, "invalid", 1), "invalid_envelope", 422},
		{"event time too old", strings.Split(body, `"event_time":`)[0] + `"event_time":"2000-01-01T00:00:00Z","payload":{"message":"hello"}}`, "invalid_envelope", 422},
		{"unknown event type", strings.Replace(body, "message.received", "other.event", 1), "unknown_event_type", 422},
		{"unknown version", strings.Replace(body, `"schema_version":1`, `"schema_version":2`, 1), "unknown_schema_version", 422},
		{"schema validation", strings.Replace(body, `"hello"`, "7", 1), "invalid_payload", 422},
		{"blank message", strings.Replace(body, "hello", "   ", 1), "invalid_payload", 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := send(h, tc.body, "Bearer "+token, "application/json")
			var body map[string]string
			err := json.Unmarshal(response.Body.Bytes(), &body)
			if err != nil || response.Code != tc.status || body["code"] != tc.code {
				t.Fatalf("want HTTP %d %s, got %d: %s", tc.status, tc.code, response.Code, response.Body)
			}
		})
	}

	if response := send(h, body, "", "application/json"); response.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", response.Code)
	}

	if response := send(h, body, "Bearer "+token, "text/plain"); response.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415, got %d", response.Code)
	}
}

func TestIngressBackpressure(t *testing.T) {
	const slots = 64
	started := make(chan struct{}, slots)
	release := make(chan struct{})
	var requests sync.WaitGroup
	defer func() {
		close(release)
		requests.Wait()
	}()
	h := handler(t, func(ctx context.Context, _ event.Record) error {
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	completed := make(chan int, slots)
	requests.Add(slots)
	for range slots {
		go func() {
			defer requests.Done()
			completed <- send(h, example(), "Bearer "+token, "application/json").Code
		}()
	}

	deadline := time.After(time.Second)
	for range slots {
		select {
		case <-started:
		case status := <-completed:
			t.Fatalf("admitted request released capacity early with status %d", status)
		case <-deadline:
			t.Fatal("test requests did not fill the admission slots")
		}
	}

	response := send(h, example(), "Bearer "+token, "application/json")
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") == "" {
		t.Fatalf("expected a bounded 429 response, got %d %s", response.Code, response.Body)
	}
}
