package delivery

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"projectmeteor/internal/pipeline"
)

type Outcome struct {
	TenantID        string          `json:"-"`
	EventID         string          `json:"event_id"`
	OutputID        string          `json:"output_id,omitempty"`
	PipelineID      string          `json:"pipeline_id,omitempty"`
	PipelineVersion int             `json:"pipeline_version,omitempty"`
	Kind            string          `json:"kind"`
	ErrorCode       string          `json:"error_code,omitempty"`
	Source          pipeline.Source `json:"source"`
	Location        pipeline.Source `json:"record"`
	ObservedAt      time.Time       `json:"observed_at"`
}

func recordOutcome(ctx context.Context, tx pgx.Tx, outcome Outcome) error {
	_, err := tx.Exec(ctx, `INSERT INTO meteor_event_outcomes(tenant_id,event_id,output_id,pipeline_id,pipeline_version,
		kind,error_code,source_topic,source_partition,source_offset,outcome_topic,outcome_partition,outcome_offset)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT DO NOTHING`,
		outcome.TenantID, outcome.EventID, outcome.OutputID, outcome.PipelineID, outcome.PipelineVersion,
		outcome.Kind, outcome.ErrorCode, outcome.Source.Topic, outcome.Source.Partition, outcome.Source.Offset,
		outcome.Location.Topic, outcome.Location.Partition, outcome.Location.Offset)
	return err
}

type History struct {
	EventID    string    `json:"event_id"`
	Outcomes   []Outcome `json:"outcomes"`
	Deliveries []Status  `json:"deliveries"`
}

func (s Store) History(ctx context.Context, tenant, eventID string) (History, error) {
	outcomes, err := s.Outcomes(ctx, tenant, eventID)
	if err != nil {
		return History{}, err
	}
	statuses, err := s.Statuses(ctx, tenant, eventID)
	return History{EventID: eventID, Outcomes: outcomes, Deliveries: statuses}, err
}

func (s Store) Outcomes(ctx context.Context, tenant, eventID string) ([]Outcome, error) {
	rows, err := s.DB.Query(ctx, `SELECT event_id,output_id,pipeline_id,pipeline_version,kind,error_code,source_topic,
		source_partition,source_offset,outcome_topic,outcome_partition,outcome_offset,observed_at
		FROM meteor_event_outcomes WHERE tenant_id=$1 AND event_id=$2 ORDER BY observed_at DESC LIMIT 50`, tenant, eventID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanOutcome)
}

func (s Store) Failures(ctx context.Context, tenant string) ([]Outcome, error) {
	rows, err := s.DB.Query(ctx, `SELECT event_id,output_id,pipeline_id,pipeline_version,kind,error_code,source_topic,
		source_partition,source_offset,outcome_topic,outcome_partition,outcome_offset,observed_at
		FROM meteor_event_outcomes WHERE tenant_id=$1 AND kind='failed' ORDER BY observed_at DESC LIMIT 50`, tenant)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanOutcome)
}

func (s Store) ReplaySource(ctx context.Context, tenant, eventID string) (pipeline.Source, error) {
	var source pipeline.Source
	err := s.DB.QueryRow(ctx, `SELECT source_topic,source_partition,source_offset FROM meteor_event_outcomes
		WHERE tenant_id=$1 AND event_id=$2 AND kind='failed' AND error_code<>'unbound_legacy_record'
		AND left(error_code,12)<>'aggregation_' ORDER BY observed_at DESC LIMIT 1`, tenant, eventID).
		Scan(&source.Topic, &source.Partition, &source.Offset)
	return source, err
}

func scanOutcome(row pgx.CollectableRow) (Outcome, error) {
	var item Outcome
	err := row.Scan(&item.EventID, &item.OutputID, &item.PipelineID, &item.PipelineVersion, &item.Kind,
		&item.ErrorCode, &item.Source.Topic, &item.Source.Partition, &item.Source.Offset,
		&item.Location.Topic, &item.Location.Partition, &item.Location.Offset, &item.ObservedAt)
	return item, err
}

func (s Store) RecentActivity(ctx context.Context) (processed, failed, delivered int64, err error) {
	err = s.DB.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM meteor_event_outcomes WHERE observed_at>=now()-interval '10 seconds' AND kind='processed'),
		(SELECT count(*) FROM meteor_event_outcomes WHERE observed_at>=now()-interval '10 seconds' AND kind='failed'),
		(SELECT count(*) FROM meteor_delivery_jobs WHERE completed_at>=now()-interval '10 seconds' AND state='delivered')`).
		Scan(&processed, &failed, &delivered)
	return
}
