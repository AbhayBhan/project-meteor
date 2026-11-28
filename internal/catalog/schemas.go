package catalog

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

type Schema struct {
	EventType string          `json:"event_type"`
	Version   int             `json:"version"`
	Document  json.RawMessage `json:"schema"`
}

func (s Store) PutSchema(ctx context.Context, tenantID string, schema Schema) error {
	_, err := s.DB.Exec(ctx, `
		INSERT INTO meteor_event_schemas (tenant_id, event_type, version, document)
		VALUES ($1, $2, $3, $4)`, tenantID, schema.EventType, schema.Version, schema.Document)
	return constraintConflict(err)
}

func (s Store) Schemas(ctx context.Context, tenantID string) ([]Schema, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT event_type, version, document FROM meteor_event_schemas
		WHERE tenant_id = $1 ORDER BY event_type, version LIMIT 100`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Schema])
}
