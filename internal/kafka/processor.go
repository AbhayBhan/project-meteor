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

type ProcessorConfig struct {
	Broker           string
	InputTopic       string
	ProcessedTopic   string
	FailedTopic      string
	AggregationTopic string
	Group            string
	TransactionalID  string
}

const processingBatchSize = 128

type Processor struct {
	session       *kgo.GroupTransactSession
	config        ProcessorConfig
	hasAssignment atomic.Bool
}

func NewProcessor(config ProcessorConfig) (*Processor, error) {
	seenTopics := make(map[string]bool, 4)
	for _, topic := range [...]string{config.InputTopic, config.ProcessedTopic, config.FailedTopic, config.AggregationTopic} {
		if seenTopics[topic] {
			return nil, errors.New("pipeline topics must be distinct")
		}
		seenTopics[topic] = true
	}

	processor := &Processor{config: config}
	clearAssignment := func(context.Context, *kgo.Client, map[string][]int32) { processor.hasAssignment.Store(false) }
	session, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(config.Broker),
		kgo.ConsumeTopics(config.InputTopic),
		kgo.ConsumerGroup(config.Group),
		kgo.TransactionalID(config.TransactionalID),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.MaxBufferedRecords(2*processingBatchSize),
		kgo.MaxBufferedBytes(4<<20),
		kgo.FetchMaxBytes(1<<20),
		kgo.FetchMaxPartitionBytes(256<<10),
		kgo.RecordDeliveryTimeout(4*time.Second),
		kgo.TransactionTimeout(20*time.Second),
		kgo.SessionTimeout(12*time.Second),
		kgo.RebalanceTimeout(20*time.Second),
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assignment map[string][]int32) {
			processor.hasAssignment.Store(len(assignment[config.InputTopic]) > 0)
		}),
		kgo.OnPartitionsRevoked(clearAssignment),
		kgo.OnPartitionsLost(clearAssignment),
	)
	if err != nil {
		return nil, err
	}

	processor.session = session
	return processor, nil
}

func (p *Processor) Close() { p.session.Close() }

func (p *Processor) Ready(ctx context.Context) error {
	if !p.hasAssignment.Load() {
		return errors.New("processor is awaiting an assigned input partition")
	}

	topics := []string{p.config.InputTopic, p.config.ProcessedTopic, p.config.FailedTopic}
	if p.config.AggregationTopic != "" {
		topics = append(topics, p.config.AggregationTopic)
	}
	return topicsReady(ctx, p.session.Client(), topics...)
}

type stagedRecord struct {
	eventID string
	outcome string
	source  pipeline.Source
}

func (p *Processor) publishBatch(ctx context.Context, records []*kgo.Record) ([]stagedRecord, error) {
	results := make([]stagedRecord, 0, len(records))
	batch := make([]*kgo.Record, 0, len(records))
	for _, input := range records {
		source := pipeline.Source{Topic: input.Topic, Partition: input.Partition, Offset: input.Offset}
		processing, span := telemetry.Start(telemetry.FromParent(ctx, telemetry.Parent(input)), "meteor.pipeline.execute")
		output, failure := pipeline.Execute(input.Value, source)
		headers := telemetry.Headers(processing)
		span.End()
		output.ProcessedAt = time.Now().UTC()
		topic := p.config.ProcessedTopic
		key := output.TenantID + ":" + output.EventID
		outcome, eventID := output.Outcome, output.EventID
		var value any = output
		if failure.Code != "" {
			topic = p.config.FailedTopic
			key = failure.TenantID + ":" + failure.EventID
			outcome, eventID = failure.Code, failure.EventID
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
			if p.config.AggregationTopic == "" {
				return nil, errors.New("an aggregation topic is required for the published pipeline")
			}
			sample, err := json.Marshal(output.Sample)
			if err != nil {
				return nil, err
			}
			batch = append(batch, &kgo.Record{Topic: p.config.AggregationTopic, Key: output.Sample.KafkaKey(), Value: sample, Headers: headers})
		} else if output.SampleError != "" {
			data, err := json.Marshal(pipeline.Failure{EventID: output.EventID, TenantID: output.TenantID, Source: source, Code: output.SampleError})
			if err != nil {
				return nil, err
			}
			batch = append(batch, &kgo.Record{Topic: p.config.FailedTopic, Key: []byte(key), Value: data, Headers: headers})
		}
	}

	return results, p.session.ProduceSync(ctx, batch...).FirstErr()
}

func (p *Processor) Run(ctx context.Context, logger *slog.Logger) error {
	for ctx.Err() == nil {
		fetched := p.session.PollRecords(ctx, processingBatchSize)
		if ctx.Err() != nil || fetched.IsClientClosed() {
			return nil
		}
		if failures := fetched.Errors(); len(failures) > 0 {
			logger.Warn("Kafka fetch failed", "error", failures[0].Err)
		}

		if fetched.NumRecords() == 0 {
			if !pausePolling(ctx) {
				return nil
			}
			continue
		}

		if err := p.session.Begin(); err != nil {
			return fmt.Errorf("begin Kafka transaction: %w", err)
		}

		produceCtx, cancelProduce := context.WithTimeout(ctx, 5*time.Second)
		results, produceErr := p.publishBatch(produceCtx, fetched.Records())
		cancelProduce()
		// A signal must allow time to close the transaction even after polling stops.
		endCtx, cancelEnd := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
		tryCommit := kgo.TransactionEndTry(produceErr == nil && ctx.Err() == nil)
		// Produce acknowledgments only stage the results. A commit makes them visible
		// to read_committed consumers and advances the group's source offsets together.
		committed, err := p.session.End(endCtx, tryCommit)
		cancelEnd()
		if err != nil {
			// A failed End can leave producer state unresolved. A fresh process with the
			// same transactional ID fences the old session and resumes at broker offsets.
			return fmt.Errorf("end Kafka transaction: %w", err)
		}

		if !committed {
			p.hasAssignment.Store(false)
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

func pausePolling(ctx context.Context) bool {
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
