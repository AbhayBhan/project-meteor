package event

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var uuidPattern = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
var catalogIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)

func ValidID(id string) bool              { return catalogIDPattern.MatchString(id) }
func ValidUUID(id string) bool            { return uuidPattern.MatchString(id) }
func ValidSchemaVersion(version int) bool { return version > 0 && version <= math.MaxInt32 }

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

func Parse(body []byte, tenantID string, now time.Time) (Record, *Rejection) {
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
		if json.Unmarshal(request.TenantID, &supplied) != nil || supplied != tenantID {
			return Record{}, &Rejection{"tenant_mismatch", "The tenant must match the credential."}
		}
	}

	var correlationID *string
	if request.CorrelationID != nil && (json.Unmarshal(request.CorrelationID, &correlationID) != nil ||
		correlationID == nil || utf8.RuneCountInString(*correlationID) > 128) {
		return Record{}, &Rejection{"invalid_envelope", "Use a correlation ID of at most 128 characters."}
	}

	if !ValidUUID(request.EventID) || !ValidID(request.EventType) || !ValidSchemaVersion(request.SchemaVersion) {
		return Record{}, &Rejection{"invalid_envelope", "A UUID event ID, event type, and positive schema version are required."}
	}

	eventTime, err := time.Parse(time.RFC3339Nano, request.EventTime)
	if err != nil || eventTime.Before(now.Add(-7*24*time.Hour)) || eventTime.After(now.Add(5*time.Minute)) {
		return Record{}, &Rejection{"invalid_envelope", "Event time must be RFC3339 and within the allowed clock skew."}
	}

	record := Record{
		EventID:       strings.ToLower(request.EventID),
		TenantID:      tenantID,
		EventType:     request.EventType,
		SchemaVersion: request.SchemaVersion,
		EventTime:     eventTime.UTC(),
		Payload:       request.Payload,
		IngestedAt:    now.UTC(),
	}
	if correlationID != nil {
		record.CorrelationID = *correlationID
	}
	return record, nil
}
