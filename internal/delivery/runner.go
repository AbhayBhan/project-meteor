package delivery

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"projectmeteor/internal/event"
	"projectmeteor/internal/pipeline"
	"projectmeteor/internal/telemetry"
)

func Consume(ctx context.Context, client *kgo.Client, store Store, failedTopic string, logger *slog.Logger) error {
	for ctx.Err() == nil {
		fetched := client.PollRecords(ctx, 32)
		if ctx.Err() != nil || fetched.IsClientClosed() {
			return nil
		}
		if err := fetched.Err(); err != nil {
			return fmt.Errorf("fetch delivery input: %w", err)
		}
		records := fetched.Records()
		outputs := make([]Processed, 0, len(records))
		outcomes := make([]Outcome, 0, len(records))
		for _, record := range records {
			location := pipeline.Source{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset}
			if record.Topic == failedTopic {
				var failure pipeline.Failure
				if json.Unmarshal(record.Value, &failure) == nil && event.ValidUUID(failure.EventID) && event.ValidID(failure.TenantID) && event.ValidID(failure.Code) {
					outcomes = append(outcomes, Outcome{EventID: failure.EventID, TenantID: failure.TenantID, Kind: "failed",
						ErrorCode: failure.Code, Source: failure.Source, Location: location})
				}
				continue
			}
			var output pipeline.Output
			if json.Unmarshal(record.Value, &output) != nil || !validOutput(output) {
				logger.Warn("invalid delivery input", "partition", record.Partition, "offset", record.Offset)
				continue
			}
			if output.Outcome == "routed" {
				if output.ProcessedAt.IsZero() {
					output.ProcessedAt = record.Timestamp
				}
				outputs = append(outputs, Processed{Value: output, RecordedAt: output.ProcessedAt, TraceParent: telemetry.Parent(record)})
			}
			kind := "processed"
			if output.Outcome == "filtered" {
				kind = "filtered"
			}
			outcomes = append(outcomes, Outcome{EventID: output.EventID, TenantID: output.TenantID, OutputID: output.OutputID,
				PipelineID: output.PipelineID, PipelineVersion: output.Version, Kind: kind, Source: output.Source, Location: location})
		}
		if len(records) == 0 {
			client.AllowRebalance()
			continue
		}
		batch, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := store.Enqueue(batch, outputs, outcomes)
		if err == nil {
			err = client.CommitRecords(batch, records...)
		}
		cancel()
		client.AllowRebalance()
		if err != nil && ctx.Err() == nil {
			return fmt.Errorf("queue delivery before committing offsets: %w", err)
		}
	}
	return nil
}

func validOutput(output pipeline.Output) bool {
	id, err := hex.DecodeString(output.OutputID)
	if err != nil || len(id) != 32 || !event.ValidUUID(output.EventID) || !event.ValidID(output.TenantID) {
		return false
	}
	if output.Outcome == "filtered" {
		return true
	}
	if output.Outcome != "routed" ||
		len(output.Routes) > 16 || len(output.Payload) == 0 {
		return false
	}
	for _, route := range output.Routes {
		if !event.ValidID(route) {
			return false
		}
	}
	return true
}

func Dispatch(ctx context.Context, store Store, send func(context.Context, Job) Result, logger *slog.Logger) error {
	for ctx.Err() == nil {
		claim, cancel := context.WithTimeout(ctx, 3*time.Second)
		job, err := store.Claim(claim)
		cancel()
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("claim delivery: %w", err)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			timer := time.NewTimer(300 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
			continue
		}
		if job.State == "failed" {
			logger.Warn("delivery lease expired", "delivery_id", job.ID)
			continue
		}
		attempt, span := telemetry.Start(telemetry.FromParent(ctx, job.TraceParent), "meteor.delivery.attempt")
		result := send(attempt, job)
		span.End()
		delay := time.Duration(0)
		if result.State == "retrying" {
			if job.Attempts >= job.Limit {
				result.State = "failed"
			} else {
				base := time.Second << min(job.Attempts-1, 6)
				delay = base/2 + rand.N(base)
			}
		}
		finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		err = store.Finish(finish, job, result, delay)
		cancel()
		if err != nil {
			return fmt.Errorf("finish delivery: %w", err)
		}
		logger.Info("delivery outcome recorded", "delivery_id", job.ID, "event_id", job.EventID, "state", result.State,
			"attempt", job.Attempts, "code", result.Code)
	}
	return nil
}
