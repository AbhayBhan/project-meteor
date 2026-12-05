package catalog

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"projectmeteor/internal/event"
)

// Bind validates the payload and attaches the published snapshot used by workers.
func (s Store) Bind(ctx context.Context, record *event.Record) (*event.Rejection, error) {
	var binding event.Binding
	var paused bool
	err := s.DB.QueryRow(ctx, `
		SELECT schema.document, COALESCE(pipeline.id, ''), COALESCE(published.version, 0),
		       published.program, COALESCE(pipeline.paused, false)
		FROM meteor_event_schemas AS schema
		LEFT JOIN meteor_pipelines AS pipeline
		    ON pipeline.tenant_id = schema.tenant_id
		   AND pipeline.event_type = schema.event_type
		   AND pipeline.schema_version = schema.version
		LEFT JOIN meteor_pipeline_versions AS published
		    ON published.tenant_id = pipeline.tenant_id
		   AND published.pipeline_id = pipeline.id
		   AND published.version = pipeline.active_version
		WHERE schema.tenant_id = $1 AND schema.event_type = $2 AND schema.version = $3`,
		record.TenantID, record.EventType, record.SchemaVersion).
		Scan(&binding.Schema, &binding.ID, &binding.Version, &binding.Program, &paused)
	if errors.Is(err, pgx.ErrNoRows) {
		var typeRegistered bool
		err = s.DB.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM meteor_event_schemas WHERE tenant_id = $1 AND event_type = $2)`,
			record.TenantID, record.EventType).Scan(&typeRegistered)
		if err != nil {
			return nil, err
		}

		if typeRegistered {
			return &event.Rejection{Code: "unknown_schema_version", Message: "The schema version is not registered for this event type."}, nil
		}
		return &event.Rejection{Code: "unknown_event_type", Message: "The event type is not registered."}, nil
	}

	if err != nil {
		return nil, err
	}

	if paused || binding.Version == 0 {
		return &event.Rejection{Code: "pipeline_unavailable", Message: "This event type and schema version require an active pipeline."}, nil
	}

	return ValidateAndBind(record, binding)
}

func ValidateAndBind(record *event.Record, binding event.Binding) (*event.Rejection, error) {
	schema, err := event.CompileSchema(binding.Schema)
	if err != nil {
		return nil, errors.New("stored event schema could not be compiled")
	}
	if event.ValidatePayload(schema, record.Payload) != nil {
		return &event.Rejection{Code: "invalid_payload", Message: "The payload does not match the registered schema."}, nil
	}

	record.Pipeline = &binding
	return nil, nil
}
