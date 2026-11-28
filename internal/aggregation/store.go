package aggregation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"projectmeteor/internal/pipeline"
)

var ErrFenced = errors.New("aggregation partition ownership changed")

type Store struct {
	DB    *pgxpool.Pool
	Group string
	Topic string
}

type Owner struct {
	Epoch int64
	Next  int64
}

type Record struct {
	Partition int32
	Offset    int64
	Sample    *pipeline.Sample
}

func (s Store) Checkpoints(ctx context.Context) (map[int32]int64, error) {
	rows, err := s.DB.Query(ctx, `SELECT partition,next_offset FROM meteor_aggregate_checkpoints WHERE consumer_group=$1 AND topic=$2`, s.Group, s.Topic)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	offsets := map[int32]int64{}
	for rows.Next() {
		var partition int32
		var offset int64
		if err := rows.Scan(&partition, &offset); err != nil {
			return nil, err
		}
		offsets[partition] = offset
	}
	return offsets, rows.Err()
}

func (s Store) Claim(ctx context.Context, partitions []int32) (map[int32]Owner, error) {
	partitions = slices.Clone(partitions)
	slices.Sort(partitions)
	owners := make(map[int32]Owner, len(partitions))
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		for _, partition := range partitions {
			var owner Owner
			if err := tx.QueryRow(ctx, `INSERT INTO meteor_aggregate_checkpoints (consumer_group,topic,partition) VALUES ($1,$2,$3)
				ON CONFLICT (consumer_group,topic,partition) DO UPDATE SET epoch=meteor_aggregate_checkpoints.epoch+1
				RETURNING epoch,next_offset`, s.Group, s.Topic, partition).Scan(&owner.Epoch, &owner.Next); err != nil {
				return err
			}
			owners[partition] = owner
		}
		return nil
	})
	return owners, err
}

func (s Store) Apply(ctx context.Context, owners map[int32]Owner, records []Record) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error { return s.apply(ctx, tx, owners, records) })
}

func (s Store) apply(ctx context.Context, tx pgx.Tx, owners map[int32]Owner, records []Record) error {
	progress := map[int32]int64{}
	partitions := make([]int32, 0, len(owners))
	for _, record := range records {
		if _, seen := progress[record.Partition]; !seen {
			progress[record.Partition] = -1
			partitions = append(partitions, record.Partition)
		}
	}
	slices.Sort(partitions)
	for _, partition := range partitions {
		var checkpoint Owner
		err := tx.QueryRow(ctx, `SELECT epoch,next_offset FROM meteor_aggregate_checkpoints
			WHERE consumer_group=$1 AND topic=$2 AND partition=$3 FOR UPDATE`, s.Group, s.Topic, partition).
			Scan(&checkpoint.Epoch, &checkpoint.Next)
		if err != nil {
			return err
		}
		if owners[partition].Epoch != checkpoint.Epoch {
			return fmt.Errorf("partition %d: %w", partition, ErrFenced)
		}
		progress[partition] = checkpoint.Next
	}
	for _, record := range records {
		if record.Offset < progress[record.Partition] {
			continue
		}
		if record.Sample != nil {
			if err := s.updateWindows(ctx, tx, *record.Sample); err != nil {
				return err
			}
		}
		progress[record.Partition] = record.Offset + 1
	}
	for _, partition := range partitions {
		if _, err := tx.Exec(ctx, `UPDATE meteor_aggregate_checkpoints SET next_offset=$4,updated_at=now()
			WHERE consumer_group=$1 AND topic=$2 AND partition=$3`, s.Group, s.Topic, partition, progress[partition]); err != nil {
			return err
		}
	}
	return nil
}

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
