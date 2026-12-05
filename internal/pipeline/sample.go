package pipeline

import (
	"encoding/json"
	"regexp"
	"time"

	"projectmeteor/internal/event"
)

type AggregateSpec struct {
	KeyField        string `json:"key_field"`
	ValueField      string `json:"value_field,omitempty"`
	LatenessSeconds int    `json:"lateness_seconds"`
}

func (s AggregateSpec) Valid() bool {
	return event.ValidID(s.KeyField) && (s.ValueField == "" || event.ValidID(s.ValueField)) && s.LatenessSeconds >= 0 && s.LatenessSeconds <= 3600
}

var decimal = regexp.MustCompile(`^-?[0-9]{1,18}(\.[0-9]{1,6})?$`)

type Sample struct {
	Tenant          string    `json:"tenant_id"`
	Pipeline        string    `json:"pipeline_id"`
	Version         int       `json:"pipeline_version"`
	OutputID        string    `json:"output_id"`
	Key             string    `json:"key"`
	Value           *string   `json:"value,omitempty"`
	EventTime       time.Time `json:"event_time"`
	LatenessSeconds int       `json:"lateness_seconds"`
}

func (s Sample) Valid() bool {
	return event.ValidID(s.Tenant) && event.ValidID(s.Pipeline) && s.Version > 0 && len(s.OutputID) == 64 &&
		len(s.Key) > 0 && len(s.Key) <= 128 && !s.EventTime.IsZero() && s.LatenessSeconds >= 0 && s.LatenessSeconds <= 3600 &&
		(s.Value == nil || decimal.MatchString(*s.Value))
}

func (s Sample) KafkaKey() []byte {
	key, _ := json.Marshal([]any{s.Tenant, s.Pipeline, s.Version, s.Key})
	return key
}

func (o *Output) attachSample(spec *AggregateSpec) {
	if spec == nil {
		return
	}

	var fields map[string]json.RawMessage
	var key string
	if json.Unmarshal(o.Payload, &fields) != nil || json.Unmarshal(fields[spec.KeyField], &key) != nil || len(key) == 0 || len(key) > 128 {
		o.SampleError = "aggregation_key_invalid"
		return
	}

	var value *string
	if spec.ValueField != "" {
		number := string(fields[spec.ValueField])
		if !decimal.MatchString(number) {
			o.SampleError = "aggregation_value_invalid"
			return
		}
		value = &number
	}

	o.Sample = &Sample{Tenant: o.TenantID, Pipeline: o.PipelineID, Version: o.Version, OutputID: o.OutputID,
		Key: key, Value: value, EventTime: o.EventTime, LatenessSeconds: spec.LatenessSeconds}
}
