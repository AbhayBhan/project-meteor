package catalog

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

type Pipeline struct {
	ID            string          `json:"id"`
	EventType     string          `json:"event_type"`
	SchemaVersion int             `json:"schema_version"`
	Draft         json.RawMessage `json:"program"`
	Version       *int            `json:"active_version"`
	Paused        bool            `json:"paused"`
}

func (s Store) PutPipeline(ctx context.Context, tenantID string, pipeline Pipeline) error {
	result, err := s.DB.Exec(ctx, `
		INSERT INTO meteor_pipelines (tenant_id, id, event_type, schema_version, draft)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (tenant_id, id) DO UPDATE SET draft = EXCLUDED.draft
		WHERE meteor_pipelines.event_type = EXCLUDED.event_type
		  AND meteor_pipelines.schema_version = EXCLUDED.schema_version`,
		tenantID, pipeline.ID, pipeline.EventType, pipeline.SchemaVersion, pipeline.Draft)
	return requireChange(result, err)
}

const pipelineColumns = `id, event_type, schema_version, draft, active_version, paused`

func (s Store) Pipelines(ctx context.Context, tenantID string) ([]Pipeline, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT `+pipelineColumns+` FROM meteor_pipelines WHERE tenant_id = $1 ORDER BY id LIMIT 100`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Pipeline])
}

func (s Store) Pipeline(ctx context.Context, tenantID, pipelineID string) (Pipeline, error) {
	var pipeline Pipeline
	err := s.DB.QueryRow(ctx, `
		SELECT `+pipelineColumns+` FROM meteor_pipelines WHERE tenant_id = $1 AND id = $2`, tenantID, pipelineID).
		Scan(&pipeline.ID, &pipeline.EventType, &pipeline.SchemaVersion, &pipeline.Draft, &pipeline.Version, &pipeline.Paused)
	return pipeline, err
}

func (s Store) Program(ctx context.Context, tenantID, pipelineID string, version int) (json.RawMessage, error) {
	var program json.RawMessage
	err := s.DB.QueryRow(ctx, `
		SELECT program FROM meteor_pipeline_versions WHERE tenant_id = $1 AND pipeline_id = $2 AND version = $3`,
		tenantID, pipelineID, version).Scan(&program)
	return program, err
}

// Publish locks the draft while assigning a version and switching the active pointer.
func (s Store) Publish(ctx context.Context, tenantID, pipelineID string) (int, error) {
	var version int
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var draft json.RawMessage
		if err := tx.QueryRow(ctx, `
			SELECT COALESCE(active_version, 0) + 1, draft FROM meteor_pipelines
			WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, tenantID, pipelineID).Scan(&version, &draft); err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO meteor_pipeline_versions (tenant_id, pipeline_id, version, program)
			VALUES ($1, $2, $3, $4)`, tenantID, pipelineID, version, draft); err != nil {
			return err
		}

		_, err := tx.Exec(ctx, `UPDATE meteor_pipelines SET active_version = $3 WHERE tenant_id = $1 AND id = $2`,
			tenantID, pipelineID, version)
		return err
	})
	return version, err
}

func (s Store) Pause(ctx context.Context, tenantID, pipelineID string, paused bool) error {
	result, err := s.DB.Exec(ctx, `
		UPDATE meteor_pipelines SET paused = $3 WHERE tenant_id = $1 AND id = $2 AND active_version IS NOT NULL`,
		tenantID, pipelineID, paused)
	return requireChange(result, err)
}

func (s Store) DeleteDraft(ctx context.Context, tenantID, pipelineID string) error {
	result, err := s.DB.Exec(ctx, `
		DELETE FROM meteor_pipelines WHERE tenant_id = $1 AND id = $2 AND active_version IS NULL`, tenantID, pipelineID)
	return requireChange(result, err)
}
