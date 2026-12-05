package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"projectmeteor/internal/pipeline"
)

type Store struct{ DB *pgxpool.Pool }

type Status struct {
	ID           string     `json:"delivery_id"`
	EventID      string     `json:"event_id"`
	OutputID     string     `json:"output_id"`
	Route        string     `json:"route"`
	State        string     `json:"state"`
	Attempts     int        `json:"attempts"`
	ErrorCode    string     `json:"error_code,omitempty"`
	RemoteStatus int        `json:"remote_status,omitempty"`
	CompletedAt  *time.Time `json:"completed_at,omitempty"`
}

type Job struct {
	Status
	TenantID    string
	Lease       int64
	MaxAttempts int
	Body        json.RawMessage
	Settings    Settings
	TraceParent string
}

func (s Store) Statuses(ctx context.Context, tenant, eventID string) ([]Status, error) {
	rows, err := s.DB.Query(ctx, `SELECT id,event_id,output_id,route,state,attempts,error_code,remote_status,completed_at
		FROM meteor_delivery_jobs WHERE tenant_id=$1 AND ($2='' OR event_id=$2)
		ORDER BY available_at DESC, id DESC LIMIT 100`, tenant, eventID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Status])
}

type Processed struct {
	Output      pipeline.Output
	ProcessedAt time.Time
	TraceParent string
}

// Enqueue persists the outcome index and outbound jobs before Kafka can advance.
func (s Store) Enqueue(ctx context.Context, outputs []Processed, outcomes []Outcome) error {
	var batch pgx.Batch
	for _, outcome := range outcomes {
		queueOutcome(&batch, outcome)
	}
	for _, record := range outputs {
		for _, route := range record.Output.Routes {
			queueRoute(&batch, record, route)
		}
	}
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, &batch).Close()
	})
}

func queueRoute(batch *pgx.Batch, record Processed, route string) {
	output := record.Output
	deliveryKey := sha256.Sum256([]byte(strings.Join([]string{output.TenantID, output.OutputID, route}, "\x00")))
	deliveryID := hex.EncodeToString(deliveryKey[:])
	// Resolve the destination revision and insert the job in one statement.
	batch.Queue(`
		INSERT INTO meteor_delivery_jobs (
		    tenant_id, id, event_id, output_id, route, destination_revision, body,
		    state, max_attempts, error_code, completed_at, traceparent
		)
		SELECT $1, $2, $3, $4, $5, destination.revision,
		    CASE WHEN destination.revision IS NOT NULL AND NOT destination.disabled
		         THEN jsonb_build_object('delivery_id', $2::text, 'event_id', $3::text,
		              'output_id', $4::text, 'tenant_id', $1::text, 'payload', $7::jsonb) END,
		    CASE WHEN destination.revision IS NULL OR destination.disabled THEN 'failed' ELSE 'pending' END,
		    CASE WHEN destination.revision IS NULL THEN 1 ELSE (destination.settings->>'max_attempts')::smallint END,
		    CASE WHEN destination.revision IS NULL THEN 'destination_unconfigured'
		         WHEN destination.disabled THEN 'destination_disabled' ELSE '' END,
		    CASE WHEN destination.revision IS NULL OR destination.disabled THEN now() END, $8
		FROM (VALUES (1)) AS queued(event)
		LEFT JOIN LATERAL (
		    SELECT revision, settings, COALESCE((settings->>'disabled')::boolean, false) AS disabled
		    FROM meteor_destinations
		    WHERE tenant_id = $1 AND route = $5 AND configured_at <= $6
		    ORDER BY configured_at DESC, revision DESC LIMIT 1
		) AS destination ON true
		ON CONFLICT DO NOTHING`, output.TenantID, deliveryID, output.EventID, output.OutputID,
		route, record.ProcessedAt, output.Payload, record.TraceParent)
}

// Claim locks one due job and advances its lease, so concurrent workers skip it.
func (s Store) Claim(ctx context.Context) (Job, error) {
	var job Job
	err := s.DB.QueryRow(ctx, `
		WITH due AS (
		    SELECT tenant_id, id FROM meteor_delivery_jobs
		    WHERE state IN ('pending', 'retrying', 'running') AND available_at <= now()
		    ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE meteor_delivery_jobs AS job
		SET lease = job.lease + 1,
		    available_at = now() + interval '30 seconds',
		    state = CASE WHEN job.attempts >= job.max_attempts THEN 'failed' ELSE 'running' END,
		    error_code = CASE WHEN job.attempts >= job.max_attempts THEN 'lease_expired' ELSE '' END,
		    completed_at = CASE WHEN job.attempts >= job.max_attempts THEN now() END,
		    body = CASE WHEN job.attempts >= job.max_attempts THEN NULL ELSE job.body END,
		    attempts = LEAST(job.attempts + 1, job.max_attempts)
		FROM due, meteor_destinations AS destination
		WHERE job.tenant_id = due.tenant_id AND job.id = due.id
		  AND destination.revision = job.destination_revision
		RETURNING job.tenant_id, job.id, job.event_id, job.output_id, job.route, job.state,
		          job.attempts, job.max_attempts, job.lease, job.body, destination.settings, job.traceparent`).
		Scan(&job.TenantID, &job.ID, &job.EventID, &job.OutputID, &job.Route, &job.State, &job.Attempts,
			&job.MaxAttempts, &job.Lease, &job.Body, &job.Settings, &job.TraceParent)
	return job, err
}

// Finish records an attempt only while the dispatcher still holds its lease.
func (s Store) Finish(ctx context.Context, job Job, result Result, delay time.Duration) error {
	updated, err := s.DB.Exec(ctx, `
		UPDATE meteor_delivery_jobs
		SET state = $1, error_code = $2, remote_status = $3,
		    available_at = now() + $4 * interval '1 millisecond',
		    completed_at = CASE WHEN $1 <> 'retrying' THEN now() END,
		    body = CASE WHEN $1 = 'retrying' THEN body ELSE NULL END
		WHERE tenant_id = $5 AND id = $6 AND lease = $7 AND state = 'running'`,
		result.State, result.Code, result.HTTPStatus, delay.Milliseconds(), job.TenantID, job.ID, job.Lease)
	if err != nil {
		return err
	}
	if updated.RowsAffected() == 0 {
		return fmt.Errorf("delivery %s lease superseded", job.ID)
	}
	return nil
}
