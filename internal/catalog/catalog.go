// Package catalog stores tenants, registered schemas, and pipeline versions.
package catalog

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"projectmeteor/internal/event"
	"projectmeteor/internal/postgres"
)

var ErrConflict = errors.New("the change conflicts with an existing catalog entry or its state")

type Store struct{ DB *pgxpool.Pool }

// Initialize applies migrations and seeds the starter pipeline for a new tenant.
func (s Store) Initialize(ctx context.Context, tenantID string) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := postgres.Migrate(ctx, tx); err != nil {
			return err
		}
		starter := Pipeline{ID: "messages", EventType: "message.received", Draft: json.RawMessage(`{"routes":["default"]}`)}
		return seedTenant(ctx, tx, tenantID, starter, event.FixtureSchema())
	})
}

// SeedTenant registers schema and pipeline version 1 when creating a tenant.
func (s Store) SeedTenant(ctx context.Context, tenantID string, starter Pipeline, schema json.RawMessage) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		return seedTenant(ctx, tx, tenantID, starter, schema)
	})
}

func seedTenant(ctx context.Context, tx pgx.Tx, tenantID string, starter Pipeline, schema json.RawMessage) error {
	added, err := tx.Exec(ctx, `INSERT INTO meteor_tenants (id) VALUES ($1) ON CONFLICT DO NOTHING`, tenantID)
	if err != nil || added.RowsAffected() == 0 {
		return err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO meteor_event_schemas (tenant_id, event_type, version, document)
		VALUES ($1, $2, 1, $3)`, tenantID, starter.EventType, schema); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO meteor_pipelines (tenant_id, id, event_type, schema_version, draft)
		VALUES ($1, $2, $3, 1, $4)`, tenantID, starter.ID, starter.EventType, starter.Draft); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO meteor_pipeline_versions (tenant_id, pipeline_id, version, program)
		VALUES ($1, $2, 1, $3)`, tenantID, starter.ID, starter.Draft); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE meteor_pipelines SET active_version = 1 WHERE tenant_id = $1 AND id = $2`, tenantID, starter.ID)
	return err
}

func (s Store) PutTenant(ctx context.Context, tenantID string) error {
	_, err := s.DB.Exec(ctx, `INSERT INTO meteor_tenants (id) VALUES ($1) ON CONFLICT DO NOTHING`, tenantID)
	return err
}

func (s Store) Tenants(ctx context.Context, excluded string) ([]string, error) {
	rows, err := s.DB.Query(ctx, `SELECT id FROM meteor_tenants WHERE id <> $1 ORDER BY id LIMIT 100`, excluded)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func requireChange(result pgconn.CommandTag, err error) error {
	if err == nil && result.RowsAffected() == 0 {
		return ErrConflict
	}
	return constraintConflict(err)
}

func constraintConflict(err error) error {
	var constraint *pgconn.PgError
	// Foreign key and unique violations represent catalog conflicts.
	if errors.As(err, &constraint) && (constraint.Code == "23503" || constraint.Code == "23505") {
		return ErrConflict
	}
	return err
}
