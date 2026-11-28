package pipeline

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"time"

	"projectmeteor/internal/event"
)

type Filter struct {
	Field  string  `json:"field"`
	Equals *string `json:"equals"`
}

// Program always executes schema validation, filter, mapping and routing in that order.
type Program struct {
	Filter    *Filter           `json:"filter,omitempty"`
	Map       map[string]string `json:"map,omitempty"` // Output field to input field.
	Routes    []string          `json:"routes"`
	Aggregate *AggregateSpec    `json:"aggregate,omitempty"`
}

func Parse(raw []byte) (Program, error) {
	var program Program
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&program) != nil || d.Decode(&struct{}{}) != io.EOF {
		return Program{}, errors.New("supply one program with filter, map, and routes fields")
	}
	if program.Filter != nil && (!event.ValidID(program.Filter.Field) || program.Filter.Equals == nil || len(*program.Filter.Equals) > 1024) {
		return Program{}, errors.New("filter requires a field name and a string equals value of at most 1024 bytes")
	}
	if len(program.Map) > 32 {
		return Program{}, errors.New("map supports up to 32 fields")
	}
	for output, input := range program.Map {
		if !event.ValidID(output) || !event.ValidID(input) {
			return Program{}, errors.New("map entries must use valid output and input field names")
		}
	}
	if len(program.Routes) > 16 || (len(program.Routes) == 0 && program.Aggregate == nil) {
		return Program{}, errors.New("supply up to 16 routes and at least one route or an aggregation")
	}
	if program.Aggregate != nil && !program.Aggregate.Valid() {
		return Program{}, errors.New("aggregation needs a key field, optional numeric value field, and lateness from 0 to 3600 seconds")
	}
	seen := make(map[string]bool, len(program.Routes))
	for _, route := range program.Routes {
		if !event.ValidID(route) || seen[route] {
			return Program{}, errors.New("route names must be valid and unique")
		}
		seen[route] = true
	}
	return program, nil
}

type Source struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
}

type Output struct {
	OutputID      string          `json:"output_id"`
	EventID       string          `json:"event_id"`
	TenantID      string          `json:"tenant_id"`
	EventType     string          `json:"event_type"`
	SchemaVersion int             `json:"schema_version"`
	EventTime     time.Time       `json:"event_time"`
	ProcessedAt   time.Time       `json:"processed_at,omitzero"`
	CorrelationID string          `json:"correlation_id,omitempty"`
	PipelineID    string          `json:"pipeline_id"`
	Version       int             `json:"pipeline_version"`
	Source        Source          `json:"source"`
	Outcome       string          `json:"outcome"`
	Routes        []string        `json:"routes,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	Sample        *Sample         `json:"-"`
	SampleError   string          `json:"-"`
}

type Failure struct {
	EventID  string `json:"event_id,omitempty"`
	TenantID string `json:"tenant_id,omitempty"`
	Source   Source `json:"source"`
	Code     string `json:"code"`
}

func Execute(raw []byte, source Source) (Output, Failure) {
	var record event.Record
	if json.Unmarshal(raw, &record) != nil || !event.ValidUUID(record.EventID) || !event.ValidID(record.TenantID) ||
		!event.ValidID(record.EventType) || record.SchemaVersion < 1 || record.EventTime.IsZero() || record.IngestedAt.IsZero() {
		return Output{}, Failure{Source: source, Code: "invalid_record"}
	}
	failure := Failure{EventID: record.EventID, TenantID: record.TenantID, Source: source}
	if record.Pipeline == nil {
		failure.Code = "unbound_legacy_record"
		return Output{}, failure
	}
	binding := record.Pipeline
	program, programErr := Parse(binding.Program)
	schema, schemaErr := event.CompileSchema(binding.Schema)
	if !event.ValidID(binding.ID) || binding.Version < 1 || programErr != nil || schemaErr != nil {
		failure.Code = "invalid_binding"
		return Output{}, failure
	}
	if event.ValidatePayload(schema, record.Payload) != nil {
		failure.Code = "invalid_payload"
		return Output{}, failure
	}
	if len(record.Payload) > 128<<10 {
		failure.Code = "output_too_large"
		return Output{}, failure
	}
	id := sha256.Sum256([]byte(record.TenantID + "\x00" + record.EventID + "\x00" + binding.ID + "\x00" + strconv.Itoa(binding.Version)))
	output := Output{
		OutputID: hex.EncodeToString(id[:]), EventID: record.EventID, TenantID: record.TenantID, EventType: record.EventType,
		SchemaVersion: record.SchemaVersion, EventTime: record.EventTime, CorrelationID: record.CorrelationID,
		PipelineID: binding.ID, Version: binding.Version, Source: source, Outcome: "routed", Routes: program.Routes, Payload: record.Payload,
	}
	if program.Filter == nil && len(program.Map) == 0 {
		output.attachSample(program.Aggregate)
		return output, Failure{}
	}
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(record.Payload, &fields) // Non-object payloads have no addressable fields.
	if filter := program.Filter; filter != nil {
		var value *string
		if json.Unmarshal(fields[filter.Field], &value) != nil || value == nil || *value != *filter.Equals {
			output.Outcome, output.Routes, output.Payload = "filtered", nil, nil
			return output, Failure{}
		}
	}
	if len(program.Map) > 0 {
		mapped := make(map[string]json.RawMessage, len(program.Map))
		for destination, source := range program.Map {
			value, ok := fields[source]
			if !ok {
				failure.Code = "missing_mapping_field"
				return Output{}, failure
			}
			mapped[destination] = value
		}
		encoded, err := json.Marshal(mapped)
		if err != nil {
			failure.Code = "invalid_payload"
			return Output{}, failure
		}
		if len(encoded) > 128<<10 {
			failure.Code = "output_too_large"
			return Output{}, failure
		}
		output.Payload = encoded
	}
	output.attachSample(program.Aggregate)
	return output, Failure{}
}
