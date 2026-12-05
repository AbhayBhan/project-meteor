package aggregation

import (
	"context"
	"errors"
	"fmt"
	"slices"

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
	Epoch      int64
	NextOffset int64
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

// Claim advances the ownership epoch for each newly assigned Kafka partition.
func (s Store) Claim(ctx context.Context, partitions []int32) (map[int32]Owner, error) {
	partitions = slices.Clone(partitions)
	slices.Sort(partitions)
	owners := make(map[int32]Owner, len(partitions))
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		for _, partition := range partitions {
			var owner Owner
			if err := tx.QueryRow(ctx, `INSERT INTO meteor_aggregate_checkpoints (consumer_group,topic,partition) VALUES ($1,$2,$3)
				ON CONFLICT (consumer_group,topic,partition) DO UPDATE SET epoch=meteor_aggregate_checkpoints.epoch+1
				RETURNING epoch,next_offset`, s.Group, s.Topic, partition).Scan(&owner.Epoch, &owner.NextOffset); err != nil {
				return err
			}
			owners[partition] = owner
		}
		return nil
	})
	return owners, err
}

// Apply commits window changes, deduplication, and next offsets together.
func (s Store) Apply(ctx context.Context, owners map[int32]Owner, records []Record) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error { return s.applyInTransaction(ctx, tx, owners, records) })
}

func (s Store) applyInTransaction(ctx context.Context, tx pgx.Tx, owners map[int32]Owner, records []Record) error {
	nextOffsets := map[int32]int64{}
	partitions := make([]int32, 0, len(owners))
	for _, record := range records {
		if _, seen := nextOffsets[record.Partition]; !seen {
			nextOffsets[record.Partition] = -1
			partitions = append(partitions, record.Partition)
		}
	}

	// Use the same row-lock order as Claim, which can run during a rebalance.
	slices.Sort(partitions)
	for _, partition := range partitions {
		var checkpoint Owner
		err := tx.QueryRow(ctx, `
			SELECT epoch, next_offset FROM meteor_aggregate_checkpoints
			WHERE consumer_group = $1 AND topic = $2 AND partition = $3 FOR UPDATE`, s.Group, s.Topic, partition).
			Scan(&checkpoint.Epoch, &checkpoint.NextOffset)
		if err != nil {
			return err
		}
		if owners[partition].Epoch != checkpoint.Epoch {
			return fmt.Errorf("partition %d: %w", partition, ErrFenced)
		}
		nextOffsets[partition] = checkpoint.NextOffset
	}

	for _, record := range records {
		if record.Offset < nextOffsets[record.Partition] {
			continue
		}

		if record.Sample != nil {
			if err := s.updateWindows(ctx, tx, *record.Sample); err != nil {
				return err
			}
		}
		nextOffsets[record.Partition] = record.Offset + 1
	}

	for _, partition := range partitions {
		if _, err := tx.Exec(ctx, `
			UPDATE meteor_aggregate_checkpoints SET next_offset = $4, updated_at = now()
			WHERE consumer_group = $1 AND topic = $2 AND partition = $3`,
			s.Group, s.Topic, partition, nextOffsets[partition]); err != nil {
			return err
		}
	}
	return nil
}
