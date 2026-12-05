package ingress

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"projectmeteor/internal/event"
)

const secondEventID = "019abce4-1a75-7ed2-a468-83dd6f2d537f"

func TestBatchAcknowledgments(t *testing.T) {
	body := "[" + example() + "," + strings.ReplaceAll(example(), eventID, secondEventID) + "]"
	for _, tc := range []struct {
		name   string
		acks   []bool
		status int
	}{
		{"complete", []bool{true, true}, http.StatusAccepted},
		{"partial", []bool{true, false}, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var accepted, rejected int
			h := BatchHandler("tenant_example", token, func(_ context.Context, records []event.Record) (int, *event.Rejection, error) {
				if len(records) != 2 || records[0].TenantID != "tenant_example" || records[0].EventID != eventID || records[1].EventID != secondEventID {
					t.Fatalf("unexpected records: %+v", records)
				}
				return -1, nil, nil
			}, func(_ context.Context, records []event.Record) []bool {
				return tc.acks
			}, func(ok, failed int) { accepted, rejected = ok, failed }, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Second)
			response := send(h, body, "Bearer "+token, "application/json")
			var result batchResponse
			if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil || response.Code != tc.status {
				t.Fatalf("HTTP %d: %s", response.Code, response.Body)
			}
			if accepted != len(result.Accepted) || rejected != len(result.Unconfirmed) || accepted+rejected != 2 ||
				len(result.Accepted) == 0 || result.Accepted[0] != eventID {
				t.Fatalf("unexpected confirmations: %+v", result)
			}
			if tc.status == http.StatusAccepted && (accepted != 2 || result.Accepted[1] != secondEventID) {
				t.Fatalf("unexpected complete batch: %+v", result)
			}
			if tc.status == http.StatusServiceUnavailable && (rejected != 1 || result.Unconfirmed[0] != secondEventID ||
				result.Code != "kafka_unavailable" || response.Header().Get("Retry-After") != "1") {
				t.Fatalf("unexpected partial batch: %+v", result)
			}
		})
	}
}

func TestInvalidBatchNeverPublishes(t *testing.T) {
	h := BatchHandler("tenant_example", token, func(_ context.Context, records []event.Record) (int, *event.Rejection, error) {
		return 0, &event.Rejection{Code: "pipeline_unavailable"}, nil
	}, func(context.Context, []event.Record) []bool {
		t.Fatal("invalid batch reached Kafka")
		return nil
	}, func(int, int) {}, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Second)

	for _, tc := range []struct {
		body string
		want int
		code string
	}{
		{"[]", http.StatusBadRequest, "invalid_json"},
		{example(), http.StatusBadRequest, "invalid_json"},
		{"[" + example() + "][]", http.StatusBadRequest, "invalid_json"},
		{"[" + example() + "," + example() + "]", http.StatusUnprocessableEntity, "duplicate_event_id"},
		{"[" + example() + "]", http.StatusUnprocessableEntity, "pipeline_unavailable"},
		{strings.Repeat(" ", maxBatchBodyBytes+1), http.StatusRequestEntityTooLarge, "body_too_large"},
	} {
		response := send(h, tc.body, "Bearer "+token, "application/json")
		if response.Code != tc.want || !strings.Contains(response.Body.String(), tc.code) {
			t.Fatalf("want HTTP %d %s, got %d %s", tc.want, tc.code, response.Code, response.Body)
		}
	}
}
