package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"projectmeteor/internal/pipeline"
	"projectmeteor/internal/telemetry"
)

type Processor struct {
	session                             *kgo.GroupTransactSession
	input, processed, failed, aggregate string
	assigned                            atomic.Bool
}

func NewProcessor(broker, input, processed, failed, group, transactionalID, aggregate string) (*Processor, error) {
	if input == processed || input == failed || processed == failed || aggregate == input || aggregate == processed || aggregate == failed {
		return nil, errors.New("pipeline topics must be distinct")
	}
	p := &Processor{input: input, processed: processed, failed: failed, aggregate: aggregate}
	clearAssignment := func(context.Context, *kgo.Client, map[string][]int32) { p.assigned.Store(false) }
	session, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(broker), kgo.ConsumeTopics(input), kgo.ConsumerGroup(group), kgo.TransactionalID(transactionalID),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.RequiredAcks(kgo.AllISRAcks()), kgo.MaxBufferedRecords(32), kgo.MaxBufferedBytes(4<<20),
		kgo.FetchMaxBytes(1<<20), kgo.FetchMaxPartitionBytes(256<<10), kgo.RecordDeliveryTimeout(4*time.Second),
		kgo.TransactionTimeout(20*time.Second), kgo.SessionTimeout(12*time.Second), kgo.RebalanceTimeout(20*time.Second),
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assignment map[string][]int32) {
			p.assigned.Store(len(assignment[input]) > 0)
		}),
		kgo.OnPartitionsRevoked(clearAssignment), kgo.OnPartitionsLost(clearAssignment),
	)
	if err != nil {
		return nil, err
	}
	p.session = session
	return p, nil
}

func (p *Processor) Close() { p.session.Close() }

func (p *Processor) Ready(ctx context.Context) error {
	if !p.assigned.Load() {
		return errors.New("processor is awaiting an assigned input partition")
	}
	topics := []string{p.input, p.processed, p.failed}
	if p.aggregate != "" {
		topics = append(topics, p.aggregate)
	}
	return topicsReady(ctx, p.session.Client(), topics...)
}

type stagedRecord struct {
	eventID, outcome string
	source           pipeline.Source
}

func (p *Processor) stage(ctx context.Context, records []*kgo.Record) ([]stagedRecord, error) {
	results := make([]stagedRecord, 0, len(records))
	batch := make([]*kgo.Record, 0, len(records))
	for _, input := range records {
		source := pipeline.Source{Topic: input.Topic, Partition: input.Partition, Offset: input.Offset}
		processing, span := telemetry.Start(telemetry.FromParent(ctx, telemetry.Parent(input)), "meteor.pipeline.execute")
		output, failure := pipeline.Execute(input.Value, source)
		headers := telemetry.Headers(processing)
		span.End()
		output.ProcessedAt = time.Now().UTC()
		topic, key, outcome, eventID := p.processed, output.TenantID+":"+output.EventID, output.Outcome, output.EventID
		var value any = output
		if failure.Code != "" {
			topic, key, outcome, eventID = p.failed, failure.TenantID+":"+failure.EventID, failure.Code, failure.EventID
			if failure.EventID == "" {
				key = fmt.Sprintf("%s:%d:%d", source.Topic, source.Partition, source.Offset)
			}
			value = failure
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			return nil, fmt.Errorf("encode processing outcome: %w", err)
		}
		batch = append(batch, &kgo.Record{Topic: topic, Key: []byte(key), Value: encoded, Headers: headers})
		results = append(results, stagedRecord{eventID: eventID, outcome: outcome, source: source})
		if output.Sample != nil {
			if p.aggregate == "" {
				return nil, errors.New("an aggregation topic is required for the published pipeline")
			}
			sample, err := json.Marshal(output.Sample)
			if err != nil {
				return nil, err
			}
			batch = append(batch, &kgo.Record{Topic: p.aggregate, Key: output.Sample.KafkaKey(), Value: sample, Headers: headers})
		} else if output.SampleError != "" {
			data, err := json.Marshal(pipeline.Failure{EventID: output.EventID, TenantID: output.TenantID, Source: source, Code: output.SampleError})
			if err != nil {
				return nil, err
			}
			batch = append(batch, &kgo.Record{Topic: p.failed, Key: []byte(key), Value: data, Headers: headers})
		}
	}
	return results, p.session.ProduceSync(ctx, batch...).FirstErr()
}

func (p *Processor) Run(ctx context.Context, logger *slog.Logger) error {
	for ctx.Err() == nil {
		fetched := p.session.PollRecords(ctx, 16)
		if ctx.Err() != nil || fetched.IsClientClosed() {
			return nil
		}
		if failures := fetched.Errors(); len(failures) > 0 {
			logger.Warn("Kafka fetch failed", "error", failures[0].Err)
		}
		if fetched.NumRecords() == 0 {
			if !backoff(ctx) {
				return nil
			}
			continue
		}
		if err := p.session.Begin(); err != nil {
			return fmt.Errorf("begin Kafka transaction: %w", err)
		}
		produceCtx, cancelProduce := context.WithTimeout(ctx, 5*time.Second)
		results, produceErr := p.stage(produceCtx, fetched.Records())
		cancelProduce()
		// A signal must allow time to close the transaction even after polling stops.
		endCtx, cancelEnd := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
		commit := kgo.TransactionEndTry(produceErr == nil && ctx.Err() == nil)
		committed, err := p.session.End(endCtx, commit)
		cancelEnd()
		if err != nil {
			// A failed End can leave producer state unresolved. A fresh process with the
			// same transactional ID fences the old session and resumes at broker offsets.
			return fmt.Errorf("end Kafka transaction: %w", err)
		}
		if !committed {
			p.assigned.Store(false)
			if ctx.Err() != nil {
				return nil
			}
			return errors.Join(errors.New("processing transaction aborted; reopen from committed broker offsets"), produceErr)
		}
		for _, result := range results {
			logger.Info("processing outcome committed", "event_id", result.eventID, "outcome", result.outcome,
				"topic", result.source.Topic, "partition", result.source.Partition, "offset", result.source.Offset)
		}
	}
	return nil
}

func backoff(ctx context.Context) bool {
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
