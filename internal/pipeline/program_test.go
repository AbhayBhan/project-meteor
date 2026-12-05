package pipeline

import (
	"encoding/json"
	"testing"
	"time"

	"projectmeteor/internal/event"
)

func TestExecute(t *testing.T) {
	base := event.Record{
		EventID: "019abce4-1a75-7ed2-a468-83dd6f2d537e", TenantID: "tenant_example", EventType: "message.received",
		SchemaVersion: 1, EventTime: time.Now(), IngestedAt: time.Now(), Payload: json.RawMessage(`{"message":"secret"}`),
	}
	for _, tc := range []struct {
		name, program, code, outcome, payload string
	}{
		{"map and route", `{"map":{"text":"message"},"routes":["archive"]}`, "", "routed", `{"text":"secret"}`},
		{"filter", `{"filter":{"field":"message","equals":"keep"},"routes":["archive"]}`, "", "filtered", ""},
		{"missing field", `{"map":{"text":"optional"},"routes":["archive"]}`, "missing_mapping_field", "", ""},
		{"legacy", "", "unbound_legacy_record", "", ""},
		{"duplicate routes", `{"routes":["archive","archive"]}`, "invalid_binding", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := base
			if tc.program != "" {
				record.Pipeline = &event.Binding{ID: "messages", Version: 1, Schema: event.FixtureSchema(), Program: json.RawMessage(tc.program)}
			}

			raw, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}

			source := Source{Topic: "incoming-events", Offset: 19}
			output, failure := Execute(raw, source)
			if failure.Code != tc.code || output.Outcome != tc.outcome || string(output.Payload) != tc.payload {
				t.Fatalf("unexpected processing result: %+v, %+v", output, failure)
			}

			if tc.code != "" {
				if failure.EventID != record.EventID || failure.Source != source {
					t.Fatalf("failure lost traceability: %+v", failure)
				}
				return
			}

			if output.Source != source || output.OutputID == "" || (tc.outcome == "filtered" && len(output.Routes) != 0) {
				t.Fatalf("unexpected metadata: %+v", output)
			}

			replay, _ := Execute(raw, Source{Topic: source.Topic, Offset: source.Offset + 1})
			if replay.OutputID != output.OutputID {
				t.Fatal("the same logical event and pipeline version changed output identity")
			}
		})
	}
}
