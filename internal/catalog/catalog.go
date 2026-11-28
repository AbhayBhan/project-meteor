package catalog

import (
	"context"
	"embed"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"projectmeteor/internal/event"
)

//go:embed *.sql
var migrations embed.FS

var ErrConflict = errors.New("the change conflicts with an existing catalog entry or its state")

type Store struct{ DB *pgxpool.Pool }

func (s Store) Initialize(ctx context.Context, tenant string) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(519202601)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS meteor_migrations (version integer PRIMARY KEY)`); err != nil {
			return err
		}
		files, err := migrations.ReadDir(".")
		if err != nil {
			return err
		}
		for i, file := range files {
			version := i + 1 // Migration filenames are append-only and sorted by version.
			var applied bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM meteor_migrations WHERE version=$1)`, version).Scan(&applied); err != nil {
				return err
			}
			if applied {
				continue
			}
			sql, err := migrations.ReadFile(file.Name())
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO meteor_migrations VALUES ($1)`, version); err != nil {
				return err
			}
		}
		added, err := tx.Exec(ctx, `INSERT INTO meteor_tenants VALUES ($1) ON CONFLICT DO NOTHING`, tenant)
		if err != nil || added.RowsAffected() == 0 {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO meteor_event_schemas VALUES ($1, 'message.received', 1, $2)`, tenant, event.FixtureSchema()); err != nil {
			return err
		}
		program := json.RawMessage(`{"routes":["default"]}`)
		if _, err := tx.Exec(ctx, `INSERT INTO meteor_pipelines (tenant_id,id,event_type,schema_version,draft)
			VALUES ($1,'messages','message.received',1,$2)`, tenant, program); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO meteor_pipeline_versions (tenant_id,pipeline_id,version,program)
			VALUES ($1,'messages',1,$2)`, tenant, program); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE meteor_pipelines SET active_version=1 WHERE tenant_id=$1 AND id='messages'`, tenant)
		return err
	})
}

func (s Store) Bind(ctx context.Context, record *event.Record) (*event.Rejection, error) {
	var binding event.Binding
	var paused bool
	err := s.DB.QueryRow(ctx, `SELECT schema.document, COALESCE(p.id,''), COALESCE(v.version,0), v.program, COALESCE(p.paused,false)
		FROM meteor_event_schemas schema
		LEFT JOIN meteor_pipelines p ON (p.tenant_id,p.event_type,p.schema_version)=(schema.tenant_id,schema.event_type,schema.version)
		LEFT JOIN meteor_pipeline_versions v ON (v.tenant_id,v.pipeline_id,v.version)=(p.tenant_id,p.id,p.active_version)
		WHERE schema.tenant_id=$1 AND schema.event_type=$2 AND schema.version=$3`,
		record.TenantID, record.EventType, record.SchemaVersion).
		Scan(&binding.Schema, &binding.ID, &binding.Version, &binding.Program, &paused)
	if errors.Is(err, pgx.ErrNoRows) {
		var hasType bool
		err = s.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM meteor_event_schemas WHERE tenant_id=$1 AND event_type=$2)`,
			record.TenantID, record.EventType).Scan(&hasType)
		if err != nil {
			return nil, err
		}
		if hasType {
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

type Schema struct {
	EventType string          `json:"event_type"`
	Version   int             `json:"version"`
	Document  json.RawMessage `json:"schema"`
}

type Pipeline struct {
	ID            string          `json:"id"`
	EventType     string          `json:"event_type"`
	SchemaVersion int             `json:"schema_version"`
	Draft         json.RawMessage `json:"program"`
	Version       *int            `json:"active_version"`
	Paused        bool            `json:"paused"`
}

func (s Store) PutTenant(ctx context.Context, tenant string) error {
	_, err := s.DB.Exec(ctx, `INSERT INTO meteor_tenants VALUES ($1) ON CONFLICT DO NOTHING`, tenant)
	return err
}

func (s Store) Tenants(ctx context.Context) ([]string, error) {
	rows, err := s.DB.Query(ctx, `SELECT id FROM meteor_tenants ORDER BY id LIMIT 100`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s Store) PutSchema(ctx context.Context, tenant string, value Schema) error {
	_, err := s.DB.Exec(ctx, `INSERT INTO meteor_event_schemas VALUES ($1,$2,$3,$4)`, tenant, value.EventType, value.Version, value.Document)
	return conflict(err)
}

func (s Store) Schemas(ctx context.Context, tenant string) ([]Schema, error) {
	rows, err := s.DB.Query(ctx, `SELECT event_type,version,document FROM meteor_event_schemas
		WHERE tenant_id=$1 ORDER BY event_type,version LIMIT 100`, tenant)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Schema])
}

func (s Store) PutPipeline(ctx context.Context, tenant string, p Pipeline) error {
	result, err := s.DB.Exec(ctx, `INSERT INTO meteor_pipelines (tenant_id,id,event_type,schema_version,draft)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT (tenant_id,id) DO UPDATE SET draft=EXCLUDED.draft
		WHERE (meteor_pipelines.event_type,meteor_pipelines.schema_version)=(EXCLUDED.event_type,EXCLUDED.schema_version)`,
		tenant, p.ID, p.EventType, p.SchemaVersion, p.Draft)
	return changed(result, err)
}

const pipelineFields = `id,event_type,schema_version,draft,active_version,paused`

func (s Store) Pipelines(ctx context.Context, tenant string) ([]Pipeline, error) {
	rows, err := s.DB.Query(ctx, `SELECT `+pipelineFields+` FROM meteor_pipelines WHERE tenant_id=$1 ORDER BY id LIMIT 100`, tenant)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Pipeline])
}

func (s Store) Pipeline(ctx context.Context, tenant, id string) (Pipeline, error) {
	var p Pipeline
	err := s.DB.QueryRow(ctx, `SELECT `+pipelineFields+` FROM meteor_pipelines WHERE tenant_id=$1 AND id=$2`, tenant, id).
		Scan(&p.ID, &p.EventType, &p.SchemaVersion, &p.Draft, &p.Version, &p.Paused)
	return p, err
}

func (s Store) Program(ctx context.Context, tenant, id string, version int) (json.RawMessage, error) {
	var result json.RawMessage
	err := s.DB.QueryRow(ctx, `SELECT program FROM meteor_pipeline_versions WHERE tenant_id=$1 AND pipeline_id=$2 AND version=$3`,
		tenant, id, version).Scan(&result)
	return result, err
}

func (s Store) Publish(ctx context.Context, tenant, id string) (int, error) {
	var version int
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var program json.RawMessage
		if err := tx.QueryRow(ctx, `SELECT COALESCE(active_version,0)+1,draft FROM meteor_pipelines
			WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, tenant, id).Scan(&version, &program); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO meteor_pipeline_versions (tenant_id,pipeline_id,version,program)
			VALUES ($1,$2,$3,$4)`, tenant, id, version, program); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE meteor_pipelines SET active_version=$3 WHERE tenant_id=$1 AND id=$2`, tenant, id, version)
		return err
	})
	return version, err
}

func (s Store) Pause(ctx context.Context, tenant, id string, paused bool) error {
	result, err := s.DB.Exec(ctx, `UPDATE meteor_pipelines SET paused=$3 WHERE tenant_id=$1 AND id=$2 AND active_version IS NOT NULL`,
		tenant, id, paused)
	return changed(result, err)
}

func (s Store) DeleteDraft(ctx context.Context, tenant, id string) error {
	result, err := s.DB.Exec(ctx, `DELETE FROM meteor_pipelines WHERE tenant_id=$1 AND id=$2 AND active_version IS NULL`, tenant, id)
	return changed(result, err)
}

func changed(result pgconn.CommandTag, err error) error {
	if err == nil && result.RowsAffected() == 0 {
		return ErrConflict
	}
	return conflict(err)
}

func conflict(err error) error {
	var constraint *pgconn.PgError
	if errors.As(err, &constraint) && (constraint.Code == "23503" || constraint.Code == "23505") {
		return ErrConflict
	}
	return err
}
