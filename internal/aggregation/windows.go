package aggregation

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"projectmeteor/internal/pipeline"
)

func (s Store) updateWindows(ctx context.Context, tx pgx.Tx, sample pipeline.Sample) error {
	inserted, err := tx.Exec(ctx, `INSERT INTO meteor_aggregate_seen(consumer_group,tenant_id,output_id) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`,
		s.Group, sample.Tenant, sample.OutputID)
	if err != nil || inserted.RowsAffected() == 0 {
		return err
	}

	key := []any{s.Group, sample.Tenant, sample.Pipeline, sample.Version, sample.Key}
	if _, err := tx.Exec(ctx, `INSERT INTO meteor_aggregate_keys(consumer_group,tenant_id,pipeline_id,pipeline_version,key,max_event_time,lateness_seconds)
		VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, append(key, sample.EventTime, sample.LatenessSeconds)...); err != nil {
		return err
	}

	var maxTime time.Time
	var lateness int
	if err := tx.QueryRow(ctx, `SELECT max_event_time,lateness_seconds FROM meteor_aggregate_keys
		WHERE (consumer_group,tenant_id,pipeline_id,pipeline_version,key)=($1,$2,$3,$4,$5) FOR UPDATE`, key...).Scan(&maxTime, &lateness); err != nil {
		return err
	}

	if sample.EventTime.Before(maxTime.Add(-time.Duration(lateness) * time.Second)) {
		_, err := tx.Exec(ctx, `UPDATE meteor_aggregate_keys SET late_events=late_events+1
			WHERE (consumer_group,tenant_id,pipeline_id,pipeline_version,key)=($1,$2,$3,$4,$5)`, key...)
		return err
	}

	if sample.EventTime.After(maxTime) {
		if _, err := tx.Exec(ctx, `UPDATE meteor_aggregate_keys SET max_event_time=$6
			WHERE (consumer_group,tenant_id,pipeline_id,pipeline_version,key)=($1,$2,$3,$4,$5)`, append(key, sample.EventTime)...); err != nil {
			return err
		}
	}

	for _, seconds := range [...]int{60, 300, 3600} {
		window := sample.EventTime.UTC().Truncate(time.Duration(seconds) * time.Second)
		if _, err := tx.Exec(ctx, `INSERT INTO meteor_aggregate_windows AS w
			(consumer_group,tenant_id,pipeline_id,pipeline_version,key,window_seconds,window_start,count,sum,min,max)
			VALUES ($1,$2,$3,$4,$5,$6,$7,1,$8::text::numeric,$8::text::numeric,$8::text::numeric)
			ON CONFLICT (consumer_group,tenant_id,pipeline_id,pipeline_version,key,window_seconds,window_start) DO UPDATE
			SET count=w.count+1,sum=w.sum+EXCLUDED.sum,min=LEAST(w.min,EXCLUDED.min),max=GREATEST(w.max,EXCLUDED.max)`,
			append(key, seconds, window, sample.Value)...); err != nil {
			return err
		}
	}
	return nil
}

type Window struct {
	Pipeline      string    `json:"pipeline_id"`
	Version       int       `json:"pipeline_version"`
	Key           string    `json:"key"`
	WindowSeconds int       `json:"window_seconds"`
	Start         time.Time `json:"window_start"`
	End           time.Time `json:"window_end"`
	Count         int64     `json:"count"`
	Sum           *string   `json:"sum,omitempty"`
	Min           *string   `json:"min,omitempty"`
	Max           *string   `json:"max,omitempty"`
	Avg           *string   `json:"average,omitempty"`
	Watermark     time.Time `json:"watermark"`
	LateEvents    int64     `json:"late_events"`
	Final         bool      `json:"final"`
}

// SampleCheckpointed reports whether the sample was committed to durable aggregation state.
func (s Store) SampleCheckpointed(ctx context.Context, tenant, outputID string) (bool, error) {
	var seen bool
	err := s.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM meteor_aggregate_seen
		WHERE consumer_group=$1 AND tenant_id=$2 AND output_id=$3)`, s.Group, tenant, outputID).Scan(&seen)
	return seen, err
}

func (s Store) Windows(ctx context.Context, tenant, pipelineID string) ([]Window, error) {
	rows, err := s.DB.Query(ctx, `SELECT w.pipeline_id,w.pipeline_version,w.key,w.window_seconds,w.window_start,
		w.window_start+w.window_seconds*interval '1 second',w.count,w.sum::text,w.min::text,w.max::text,(w.sum/w.count)::text,
		k.max_event_time-k.lateness_seconds*interval '1 second',k.late_events,
		w.window_start+w.window_seconds*interval '1 second'<=k.max_event_time-k.lateness_seconds*interval '1 second'
		FROM meteor_aggregate_windows w JOIN meteor_aggregate_keys k USING (consumer_group,tenant_id,pipeline_id,pipeline_version,key)
		WHERE consumer_group=$1 AND tenant_id=$2 AND ($3='' OR w.pipeline_id=$3)
		ORDER BY w.window_start DESC,w.window_seconds,w.pipeline_id,w.key LIMIT 100`, s.Group, tenant, pipelineID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Window])
}
