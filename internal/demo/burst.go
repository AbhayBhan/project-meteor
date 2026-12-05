package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/event"
	"projectmeteor/internal/pipeline"
)

const (
	TenantID   = "meteor-system-demo"
	eventType  = "demo.order.received"
	pipelineID = "demo-orders"
)

const schema = `{
	"type":"object",
	"required":["region","order_total"],
	"additionalProperties":false,
	"properties":{"region":{"type":"string"},"order_total":{"type":"number","minimum":0}}
}`

const program = `{
	"routes":[],
	"map":{"region":"region","amount":"order_total"},
	"aggregate":{"key_field":"region","value_field":"amount","lateness_seconds":120}
}`

var regions = [...]string{"ap-south", "eu-west", "us-east", "us-west", "ap-east", "sa-east"}

func Initialize(ctx context.Context, store catalog.Store) error {
	starter := catalog.Pipeline{ID: pipelineID, EventType: eventType, Draft: json.RawMessage(program)}
	return store.SeedTenant(ctx, TenantID, starter, json.RawMessage(schema))
}

func (s *Server) sendBurst(parent context.Context, current *run) {
	ctx, cancel := context.WithTimeout(parent, sendTimeout)
	defer cancel()
	defer func() {
		now := time.Now().UTC()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.sending--
		current.client.sending = false
		current.State, current.SendingEndedAt = "draining", &now
		current.settle(now)
	}()
	if err := s.publishBurst(ctx, current); err != nil {
		s.Logger.Warn("demo burst admission ended early", "run_id", current.RunID, "error", err)
	}
}

func (s *Server) publishBurst(ctx context.Context, current *run) error {
	// Fix the published binding for the entire synthetic burst. Each generated
	// payload still passes the registered schema before it is sent.
	first := order(current.ids[0], current.StartedAt, 0)
	lookup, cancel := context.WithTimeout(ctx, time.Second)
	err := s.bind(lookup, &first)
	cancel()
	if err != nil {
		return err
	}
	validator, err := event.CompileSchema(first.Pipeline.Schema)
	if err != nil {
		return err
	}

	timer := time.NewTimer(batchGap)
	defer timer.Stop()
	for offset := 0; offset < len(current.ids); offset += batchSize {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		next := time.Now().Add(batchGap)
		end := min(offset+batchSize, len(current.ids))
		records := make([]event.Record, 0, end-offset)
		for n := offset; n < end; n++ {
			record := order(current.ids[n], current.StartedAt, n)
			if err := event.ValidatePayload(validator, record.Payload); err != nil {
				return err
			}
			record.Pipeline = first.Pipeline
			records = append(records, record)
		}
		s.mu.Lock()
		current.Attempted = end
		s.mu.Unlock()
		acked, err := s.publishBatch(ctx, records)
		s.mu.Lock()
		current.Acknowledged += acked
		s.mu.Unlock()
		s.Accepted(acked)
		if err != nil {
			// An ambiguous acknowledgment can still produce a durable outcome.
			// Stop adding traffic and let the receipt show what drains.
			return err
		}
		timer.Reset(time.Until(next))
	}
	return nil
}

func (s *Server) bind(ctx context.Context, record *event.Record) error {
	rejection, err := s.Bind(ctx, record)
	if err != nil {
		return err
	}
	if rejection != nil || record.Pipeline == nil || record.Pipeline.ID != pipelineID || record.Pipeline.Version != 1 {
		return errors.New("demo pipeline binding unavailable")
	}
	bound, err := pipeline.Parse(record.Pipeline.Program)
	if err != nil || len(bound.Routes) != 0 || bound.Aggregate == nil {
		return errors.New("demo pipeline must aggregate without external routes")
	}
	return nil
}

func order(id string, at time.Time, index int) event.Record {
	return event.Record{
		EventID: id, TenantID: TenantID, EventType: eventType, SchemaVersion: 1,
		EventTime: at, IngestedAt: at,
		Payload: json.RawMessage(fmt.Sprintf(`{"region":%q,"order_total":%d}`, regions[index%len(regions)], 10+index%91)),
	}
}

func (s *Server) publishBatch(ctx context.Context, records []event.Record) (int, error) {
	ack, cancel := context.WithTimeout(ctx, s.AckTimeout)
	defer cancel()
	results := make(chan error, len(records))
	for _, record := range records {
		go func() { results <- s.Publish(ack, record) }()
	}
	var acked int
	var firstError error
	for range records {
		if err := <-results; err == nil {
			acked++
		} else if firstError == nil {
			firstError = err
		}
	}
	return acked, firstError
}
