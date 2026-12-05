package catalog

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"projectmeteor/internal/event"
	"projectmeteor/internal/telemetry"
)

// Bind validates the payload and attaches the published snapshot used by workers.
func (s Store) Bind(ctx context.Context, record *event.Record) (*event.Rejection, error) {
	binding, rejection, err := s.lookupBinding(ctx, record)
	if rejection != nil || err != nil {
		return rejection, err
	}
	_, span := telemetry.Start(ctx, "meteor.catalog.validate")
	defer span.End()
	return validateAndBind(record, binding)
}

type bindingKey struct {
	tenant, eventType string
	schemaVersion     int
}

type bindingLookup struct {
	done      chan struct{}
	binding   *event.Binding
	rejection *event.Rejection
	err       error
}

type batchBinder struct {
	store   Store
	service context.Context
	mu      sync.Mutex
	pending map[bindingKey]*bindingLookup
}

// BatchBinder combines concurrent lookups for the same binding before the SQL
// read starts. A later request always gets a new catalog read.
func (s Store) BatchBinder(service context.Context) func(context.Context, []event.Record) (int, *event.Rejection, error) {
	binder := &batchBinder{store: s, service: service, pending: make(map[bindingKey]*bindingLookup)}
	return binder.bind
}

func (b *batchBinder) bind(ctx context.Context, records []event.Record) (int, *event.Rejection, error) {
	ctx, span := telemetry.Start(ctx, "meteor.catalog.bind_batch")
	defer span.End()
	bindings := make(map[bindingKey]*event.Binding)
	for i := range records {
		record := &records[i]
		key := bindingKey{record.TenantID, record.EventType, record.SchemaVersion}
		binding := bindings[key]
		if binding == nil {
			found, rejection, err := b.lookup(ctx, key)
			if rejection != nil || err != nil {
				return i, rejection, err
			}
			binding = found
			bindings[key] = binding
		}
		if rejection, err := validateAndBind(record, binding); rejection != nil || err != nil {
			return i, rejection, err
		}
	}
	return -1, nil, nil
}

func (b *batchBinder) lookup(ctx context.Context, key bindingKey) (*event.Binding, *event.Rejection, error) {
	ctx, span := telemetry.Start(ctx, "meteor.catalog.wait_for_binding")
	defer span.End()
	b.mu.Lock()
	lookup := b.pending[key]
	if lookup == nil {
		lookup = &bindingLookup{done: make(chan struct{})}
		b.pending[key] = lookup
		// Close the group before the read so later arrivals cannot join a
		// lookup that may have started before their request.
		time.AfterFunc(5*time.Millisecond, func() {
			b.mu.Lock()
			delete(b.pending, key)
			b.mu.Unlock()
			read, cancel := context.WithTimeout(b.service, 3*time.Second)
			defer cancel()
			lookup.binding, lookup.rejection, lookup.err = b.store.lookupBinding(read, &event.Record{
				TenantID: key.tenant, EventType: key.eventType, SchemaVersion: key.schemaVersion,
			})
			close(lookup.done)
		})
	}
	b.mu.Unlock()
	select {
	case <-lookup.done:
		return lookup.binding, lookup.rejection, lookup.err
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
}

func (s Store) lookupBinding(ctx context.Context, record *event.Record) (*event.Binding, *event.Rejection, error) {
	ctx, span := telemetry.Start(ctx, "meteor.catalog.lookup")
	defer span.End()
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
			return nil, nil, err
		}

		if typeRegistered {
			return nil, &event.Rejection{Code: "unknown_schema_version", Message: "The schema version is not registered for this event type."}, nil
		}
		return nil, &event.Rejection{Code: "unknown_event_type", Message: "The event type is not registered."}, nil
	}

	if err != nil {
		return nil, nil, err
	}

	if paused || binding.Version == 0 {
		return nil, &event.Rejection{Code: "pipeline_unavailable", Message: "This event type and schema version require an active pipeline."}, nil
	}

	return &binding, nil, nil
}

func ValidateAndBind(record *event.Record, binding event.Binding) (*event.Rejection, error) {
	return validateAndBind(record, &binding)
}

func validateAndBind(record *event.Record, binding *event.Binding) (*event.Rejection, error) {
	schema, err := event.CompileSchema(binding.Schema)
	if err != nil {
		return nil, errors.New("stored event schema could not be compiled")
	}
	if event.ValidatePayload(schema, record.Payload) != nil {
		return &event.Rejection{Code: "invalid_payload", Message: "The payload does not match the registered schema."}, nil
	}

	record.Pipeline = binding
	return nil, nil
}
