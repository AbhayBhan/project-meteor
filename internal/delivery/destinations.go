package delivery

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

type Destination struct {
	Route      string    `json:"route"`
	Revision   int64     `json:"revision"`
	Configured time.Time `json:"configured_at"`
	Settings   Settings  `json:"settings"`
}

func (s Store) Put(ctx context.Context, tenant, route string, settings Settings) (Destination, error) {
	entry := Destination{Route: route, Settings: settings}
	err := s.DB.QueryRow(ctx, `INSERT INTO meteor_destinations (tenant_id,route,settings) VALUES ($1,$2,$3)
		RETURNING revision,configured_at`, tenant, route, settings).Scan(&entry.Revision, &entry.Configured)
	return entry, err
}

func (s Store) Destinations(ctx context.Context, tenant string) ([]Destination, error) {
	rows, err := s.DB.Query(ctx, `SELECT DISTINCT ON (route) route,revision,configured_at,settings FROM meteor_destinations
		WHERE tenant_id=$1 ORDER BY route, configured_at DESC, revision DESC LIMIT 100`, tenant)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Destination])
}
