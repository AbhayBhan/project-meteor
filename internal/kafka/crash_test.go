package kafka

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"projectmeteor/internal/event"
	"projectmeteor/internal/pipeline"
)

// This integration test kills a real worker process after Kafka has acknowledged its
// staged output and before it can commit the Kafka transaction or the input offset.
func TestCrashBeforeSourceCommit(t *testing.T) {
	broker := os.Getenv("METEOR_TXN_TEST_BROKER")
	if broker == "" {
		t.Skip("set METEOR_TXN_TEST_BROKER to a local Kafka broker")
	}

	runID := os.Getenv("METEOR_TXN_TEST_CHILD")
	child := runID != ""
	if !child {
		runID = "meteor-crash-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}

	input, processed, failed := runID+"-in", runID+"-out", runID+"-failed"
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	newWorker := func() *Processor {
		worker, err := NewProcessor(ProcessorConfig{
			Broker: broker, InputTopic: input, ProcessedTopic: processed, FailedTopic: failed,
			Group: runID, TransactionalID: runID,
		})
		if err != nil {
			t.Fatal(err)
		}
		return worker
	}
	if child {
		worker := newWorker()
		defer worker.Close()
		fetched := worker.session.PollRecords(ctx, 1)
		if fetched.NumRecords() != 1 || fetched.Err() != nil {
			t.Fatalf("fetch one input: %v", fetched.Err())
		}

		if err := worker.session.Begin(); err != nil {
			t.Fatal(err)
		}

		if _, err := worker.publishBatch(ctx, fetched.Records()); err != nil {
			t.Fatal(err)
		}

		fmt.Println("staged before commit")
		<-ctx.Done()
		t.Fatal("test child was not killed")
	}

	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	create := kmsg.NewPtrCreateTopicsRequest()
	retention := "3600000"
	for _, name := range []string{input, processed, failed} {
		create.Topics = append(create.Topics, kmsg.CreateTopicsRequestTopic{
			Topic: name, NumPartitions: 1, ReplicationFactor: 1,
			Configs: []kmsg.CreateTopicsRequestTopicConfig{{Name: "retention.ms", Value: &retention}},
		})
	}

	created, err := create.RequestWith(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}

	for _, topic := range created.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			t.Fatalf("create test topic %s: %v", topic.Topic, err)
		}
	}
	producer, err := NewProducer(broker, input)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Client.Close()
	const id = "019abce4-1a75-7ed2-a468-83dd6f2d537e"
	err = producer.Publish(ctx, event.Record{
		EventID: id, TenantID: "crash_test", EventType: "message.received", SchemaVersion: 1,
		EventTime: time.Now(), IngestedAt: time.Now(), Payload: json.RawMessage(`{"message":"recover me"}`),
		Pipeline: &event.Binding{ID: "messages", Version: 1, Schema: event.FixtureSchema(), Program: json.RawMessage(`{"routes":["demo"]}`)},
	})
	if err != nil {
		t.Fatal(err)
	}

	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashBeforeSourceCommit$", "-test.v")
	command.Env = append(os.Environ(), "METEOR_TXN_TEST_CHILD="+runID)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if command.ProcessState == nil {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
	})
	scanner := bufio.NewScanner(stdout)
	staged := false
	for scanner.Scan() {
		if scanner.Text() == "staged before commit" {
			staged = true
			break
		}
		t.Log(scanner.Text())
	}
	if !staged {
		t.Fatal("child did not stage the Kafka output")
	}

	reader, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{processed: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	poll, stopPoll := context.WithTimeout(ctx, 1500*time.Millisecond)
	pending := reader.PollRecords(poll, 2)
	stopPoll()
	if pending.NumRecords() != 0 {
		t.Fatal("read_committed exposed output from an open transaction")
	}

	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = command.Wait()
	worker := newWorker()
	defer worker.Close()
	processing, stopProcessing := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(processing, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	defer func() {
		stopProcessing()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	committed := reader.PollRecords(ctx, 2)
	if committed.NumRecords() != 1 {
		t.Fatalf("expected one committed result after a crash, got %d: %v", committed.NumRecords(), committed.Err())
	}

	var output pipeline.Output
	if err := json.Unmarshal(committed.Records()[0].Value, &output); err != nil || output.EventID != id || output.Source.Offset != 0 {
		t.Fatalf("wrong source result after replay: %+v, %v", output, err)
	}

	poll, stopPoll = context.WithTimeout(ctx, 1500*time.Millisecond)
	defer stopPoll()
	if reader.PollRecords(poll, 2).NumRecords() != 0 {
		t.Fatal("more than one result was visible")
	}
	t.Log("killed staged worker; replay yielded one committed output")
}
