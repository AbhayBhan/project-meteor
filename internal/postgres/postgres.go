// Package postgres opens the shared database pool and applies schema migrations.
package postgres

import (
	"context"
	"errors"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Open reads the database URL from the environment and creates a connection pool.
func Open(ctx context.Context) (*pgxpool.Pool, error) {
	const defaultURL = "postgres://meteor@127.0.0.1:15432/meteor?sslmode=disable"
	databaseURL := os.Getenv("METEOR_DATABASE_URL")
	if databaseURL == "" {
		databaseURL = defaultURL
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		// A connection string can contain credentials.
		return nil, errors.New("invalid PostgreSQL configuration")
	}
	return pool, nil
}
