package event

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed message-received.v1.json
var messageSchema []byte

var uuid = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
var name = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)

func ValidID(id string) bool   { return name.MatchString(id) }
func ValidUUID(id string) bool { return uuid.MatchString(id) }

// Binding is the immutable snapshot selected at admission. It contains no credentials.
type Binding struct {
	ID      string          `json:"id"`
	Version int             `json:"version"`
	Schema  json.RawMessage `json:"schema"`
	Program json.RawMessage `json:"program"`
}

type Record struct {
	EventID       string          `json:"event_id"`
	TenantID      string          `json:"tenant_id"`
	EventType     string          `json:"event_type"`
	SchemaVersion int             `json:"schema_version"`
	EventTime     time.Time       `json:"event_time"`
	CorrelationID string          `json:"correlation_id,omitempty"`
	Payload       json.RawMessage `json:"payload"`
	IngestedAt    time.Time       `json:"ingested_at"`
	Pipeline      *Binding        `json:"pipeline,omitempty"`
}

type Rejection struct {
	Code    string
	Message string
}

func FixtureSchema() json.RawMessage { return bytes.Clone(messageSchema) }

func CompileSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	const url = "https://schemas.meteor.invalid/event.json"
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	// Bundled metaschemas and local references work without file or network access.
	compiler.UseLoader(jsonschema.SchemeURLLoader{})
	if err := compiler.AddResource(url, document); err != nil {
		return nil, err
	}
	return compiler.Compile(url)
}

func ValidatePayload(schema *jsonschema.Schema, raw json.RawMessage) error {
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("decode payload: %w", err)
	}
	return schema.Validate(value)
}

func Parse(body []byte, tenant string, now time.Time) (Record, *Rejection) {
	var request struct {
		EventID       string          `json:"event_id"`
		TenantID      json.RawMessage `json:"tenant_id"`
		EventType     string          `json:"event_type"`
		SchemaVersion int             `json:"schema_version"`
		EventTime     string          `json:"event_time"`
		CorrelationID json.RawMessage `json:"correlation_id"`
		Payload       json.RawMessage `json:"payload"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if !utf8.Valid(body) || decoder.Decode(&request) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return Record{}, &Rejection{"invalid_json", "Send one JSON event with supported envelope fields."}
	}
	if request.TenantID != nil {
		var supplied string
		if json.Unmarshal(request.TenantID, &supplied) != nil || supplied != tenant {
			return Record{}, &Rejection{"tenant_mismatch", "The tenant must match the credential."}
		}
	}
	var correlationID *string
	if request.CorrelationID != nil && (json.Unmarshal(request.CorrelationID, &correlationID) != nil ||
		correlationID == nil || utf8.RuneCountInString(*correlationID) > 128) {
		return Record{}, &Rejection{"invalid_envelope", "Use a correlation ID of at most 128 characters."}
	}
	if !ValidUUID(request.EventID) || !ValidID(request.EventType) || request.SchemaVersion < 1 || request.SchemaVersion > 2147483647 {
		return Record{}, &Rejection{"invalid_envelope", "A UUID event ID, event type, and positive schema version are required."}
	}
	eventTime, err := time.Parse(time.RFC3339Nano, request.EventTime)
	if err != nil || eventTime.Before(now.Add(-7*24*time.Hour)) || eventTime.After(now.Add(5*time.Minute)) {
		return Record{}, &Rejection{"invalid_envelope", "Event time must be RFC3339 and within the allowed clock skew."}
	}
	record := Record{
		EventID: strings.ToLower(request.EventID), TenantID: tenant, EventType: request.EventType,
		SchemaVersion: request.SchemaVersion, EventTime: eventTime.UTC(), Payload: request.Payload, IngestedAt: now.UTC(),
	}
	if correlationID != nil {
		record.CorrelationID = *correlationID
	}
	return record, nil
}
