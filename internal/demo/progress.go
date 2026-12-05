package demo

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	DB               *pgxpool.Pool
	AggregationGroup string
}

func (s Store) progress(ctx context.Context, ids []string) (progress, error) {
	var counts progress
	// Group by event identity so any replayed Kafka records count only once.
	// A sample appears in this table only after its aggregation transaction commits.
	err := s.DB.QueryRow(ctx, `
		WITH by_event AS (
			SELECT outcome.event_id,
			       bool_or(outcome.kind IN ('filtered', 'failed')) AS failed,
			       bool_or(sample.output_id IS NOT NULL) AS checkpointed
			FROM meteor_event_outcomes AS outcome
			LEFT JOIN meteor_aggregate_seen AS sample
			  ON sample.consumer_group = $3
			 AND sample.tenant_id = outcome.tenant_id
			 AND sample.output_id = outcome.output_id
			WHERE outcome.tenant_id = $1 AND outcome.event_id = ANY($2::text[])
			GROUP BY outcome.event_id
		)
		SELECT count(*), count(*) FILTER (WHERE checkpointed),
		       count(*) FILTER (WHERE failed AND NOT checkpointed)
		FROM by_event`, TenantID, ids, s.AggregationGroup).
		Scan(&counts.Indexed, &counts.Checkpointed, &counts.Failed)
	return counts, err
}
