package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		for _, outcome := range outcomes {
			if err := recordOutcome(ctx, tx, outcome); err != nil {
				return err
			}
		}

		for _, record := range outputs {
			for _, route := range record.Output.Routes {
				if err := enqueueRoute(ctx, tx, record, route); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func enqueueRoute(ctx context.Context, tx pgx.Tx, record Processed, route string) error {
	output := record.Output
	var revision *int64
	var settings Settings
	// Resolve the revision as of processing time, even if indexing was delayed.
	err := tx.QueryRow(ctx, `
		SELECT revision, settings FROM meteor_destinations
		WHERE tenant_id = $1 AND route = $2 AND configured_at <= $3
		ORDER BY configured_at DESC, revision DESC LIMIT 1`,
		output.TenantID, route, record.ProcessedAt).Scan(&revision, &settings)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}

	deliveryKey := sha256.Sum256([]byte(strings.Join([]string{output.TenantID, output.OutputID, route}, "\x00")))
	deliveryID := hex.EncodeToString(deliveryKey[:])
	state, errorCode, maxAttempts := "pending", "", settings.MaxAttempts
	var body []byte
	switch {
	case revision == nil:
		state, errorCode, maxAttempts = "failed", "destination_unconfigured", 1
	case settings.Disabled:
		state, errorCode = "failed", "destination_disabled"
	default:
		body, err = json.Marshal(struct {
			DeliveryID string          `json:"delivery_id"`
			EventID    string          `json:"event_id"`
			OutputID   string          `json:"output_id"`
			TenantID   string          `json:"tenant_id"`
			Payload    json.RawMessage `json:"payload"`
		}{deliveryID, output.EventID, output.OutputID, output.TenantID, output.Payload})
		if err != nil {
			return err
		}
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO meteor_delivery_jobs (
		    tenant_id, id, event_id, output_id, route, destination_revision, body,
		    state, max_attempts, error_code, completed_at, traceparent
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, CASE WHEN $8 = 'failed' THEN now() END, $11)
		ON CONFLICT DO NOTHING`, output.TenantID, deliveryID, output.EventID, output.OutputID,
		route, revision, body, state, maxAttempts, errorCode, record.TraceParent)
	return err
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
