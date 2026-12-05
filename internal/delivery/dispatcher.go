package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"

	"projectmeteor/internal/telemetry"
)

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
			if job.Attempts >= job.MaxAttempts {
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
