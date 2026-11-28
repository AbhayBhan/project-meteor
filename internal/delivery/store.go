package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"projectmeteor/internal/pipeline"
)

type Settings struct {
	Kind           string `json:"kind"`
	Disabled       bool   `json:"disabled,omitempty"`
	URL            string `json:"url,omitempty"`
	Method         string `json:"method,omitempty"`
	SigningKeyEnv  string `json:"signing_key_env,omitempty"`
	FunctionARN    string `json:"function_arn,omitempty"`
	InvocationMode string `json:"invocation_mode,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`
	MaxAttempts    int    `json:"max_attempts,omitempty"`
}

var lambdaARN = regexp.MustCompile(`^arn:(aws|aws-cn|aws-us-gov):lambda:([a-z0-9-]+):[0-9]{12}:function:[A-Za-z0-9_-]+(:[A-Za-z0-9_$-]+)?$`)
var secretRef = regexp.MustCompile(`^METEOR_DESTINATION_SECRET_[A-Z0-9_]{1,80}$`)

func HTTPSURL(value string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" ||
		u.ForceQuery || u.Fragment != "" || (u.Port() != "" && u.Port() != "443") {
		return nil, errors.New("use an HTTPS URL on port 443 without credentials, a query, or a fragment")
	}
	return u, nil
}

func (s *Settings) Validate() error {
	if s.TimeoutSeconds == 0 {
		s.TimeoutSeconds = 5
	}
	if s.MaxAttempts == 0 {
		s.MaxAttempts = 5
	}
	if s.TimeoutSeconds < 1 || s.TimeoutSeconds > 10 || s.MaxAttempts < 1 || s.MaxAttempts > 10 {
		return errors.New("timeout_seconds and max_attempts must each be between 1 and 10")
	}
	switch s.Kind {
	case "https":
		if _, err := HTTPSURL(s.URL); err != nil {
			return err
		}
		if s.Method == "" {
			s.Method = "POST"
		}
		if (s.Method != "POST" && s.Method != "PUT") || s.FunctionARN != "" || s.InvocationMode != "" ||
			(s.SigningKeyEnv != "" && !secretRef.MatchString(s.SigningKeyEnv)) {
			return errors.New("HTTPS accepts POST or PUT and an optional METEOR_DESTINATION_SECRET_ environment reference")
		}
	case "lambda":
		if s.InvocationMode == "" {
			s.InvocationMode = "Event"
		}
		if !lambdaARN.MatchString(s.FunctionARN) || (s.InvocationMode != "Event" && s.InvocationMode != "RequestResponse") ||
			s.URL != "" || s.Method != "" || s.SigningKeyEnv != "" {
			return errors.New("Lambda requires a function ARN and an Event or RequestResponse invocation mode")
		}
	default:
		return errors.New("destination kind must be https or lambda")
	}
	return nil
}

type Destination struct {
	Route      string    `json:"route"`
	Revision   int64     `json:"revision"`
	Configured time.Time `json:"configured_at"`
	Settings   Settings  `json:"settings"`
}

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
	Tenant      string
	Lease       int64
	Limit       int
	Body        json.RawMessage
	Settings    Settings
	TraceParent string
}

type Store struct{ DB *pgxpool.Pool }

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
	Value       pipeline.Output
	RecordedAt  time.Time
	TraceParent string
}

func (s Store) Enqueue(ctx context.Context, outputs []Processed, outcomes []Outcome) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		for _, outcome := range outcomes {
			if err := recordOutcome(ctx, tx, outcome); err != nil {
				return err
			}
		}
		for _, output := range outputs {
			for _, route := range output.Value.Routes {
				if err := enqueue(ctx, tx, output, route); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func enqueue(ctx context.Context, tx pgx.Tx, record Processed, route string) error {
	output := record.Value
	var revision *int64
	var dest Settings
	err := tx.QueryRow(ctx, `SELECT revision,settings FROM meteor_destinations WHERE tenant_id=$1 AND route=$2 AND configured_at<=$3
		ORDER BY configured_at DESC, revision DESC LIMIT 1`, output.TenantID, route, record.RecordedAt).Scan(&revision, &dest)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	idBytes := sha256.Sum256([]byte(strings.Join([]string{output.TenantID, output.OutputID, route}, "\x00")))
	id := hex.EncodeToString(idBytes[:])
	state, code, attempts := "pending", "", dest.MaxAttempts
	var body []byte
	switch {
	case revision == nil:
		state, code, attempts = "failed", "destination_unconfigured", 1
	case dest.Disabled:
		state, code = "failed", "destination_disabled"
	default:
		body, err = json.Marshal(struct {
			DeliveryID string          `json:"delivery_id"`
			EventID    string          `json:"event_id"`
			OutputID   string          `json:"output_id"`
			TenantID   string          `json:"tenant_id"`
			Payload    json.RawMessage `json:"payload"`
		}{id, output.EventID, output.OutputID, output.TenantID, output.Payload})
		if err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO meteor_delivery_jobs (tenant_id,id,event_id,output_id,route,destination_revision,body,state,max_attempts,error_code,completed_at,traceparent)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,CASE WHEN $8='failed' THEN now() END,$11) ON CONFLICT DO NOTHING`,
		output.TenantID, id, output.EventID, output.OutputID, route, revision, body, state, attempts, code, record.TraceParent)
	return err
}

func (s Store) Claim(ctx context.Context) (Job, error) {
	var job Job
	err := s.DB.QueryRow(ctx, `WITH due AS (
		SELECT tenant_id,id FROM meteor_delivery_jobs WHERE state IN ('pending','retrying','running') AND available_at<=now()
		ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
	) UPDATE meteor_delivery_jobs j SET lease=j.lease+1, available_at=now()+interval '30 seconds',
		state=CASE WHEN j.attempts>=j.max_attempts THEN 'failed' ELSE 'running' END,
		error_code=CASE WHEN j.attempts>=j.max_attempts THEN 'lease_expired' ELSE '' END,
		completed_at=CASE WHEN j.attempts>=j.max_attempts THEN now() END,
		body=CASE WHEN j.attempts>=j.max_attempts THEN NULL ELSE j.body END,
		attempts=LEAST(j.attempts+1,j.max_attempts)
		FROM due, meteor_destinations d WHERE (j.tenant_id,j.id)=(due.tenant_id,due.id) AND d.revision=j.destination_revision
		RETURNING j.tenant_id,j.id,j.event_id,j.output_id,j.route,j.state,j.attempts,j.max_attempts,j.lease,j.body,d.settings,j.traceparent`,
	).Scan(&job.Tenant, &job.ID, &job.EventID, &job.OutputID, &job.Route, &job.State, &job.Attempts,
		&job.Limit, &job.Lease, &job.Body, &job.Settings, &job.TraceParent)
	return job, err
}

func (s Store) Finish(ctx context.Context, job Job, result Result, delay time.Duration) error {
	updated, err := s.DB.Exec(ctx, `UPDATE meteor_delivery_jobs SET state=$1,error_code=$2,remote_status=$3,
		available_at=now()+$4*interval '1 millisecond', completed_at=CASE WHEN $1<>'retrying' THEN now() END,
		body=CASE WHEN $1='retrying' THEN body ELSE NULL END
		WHERE tenant_id=$5 AND id=$6 AND lease=$7 AND state='running'`,
		result.State, result.Code, result.HTTPStatus, delay.Milliseconds(), job.Tenant, job.ID, job.Lease)
	if err != nil {
		return err
	}
	if updated.RowsAffected() == 0 {
		return fmt.Errorf("delivery %s lease superseded", job.ID)
	}
	return nil
}
