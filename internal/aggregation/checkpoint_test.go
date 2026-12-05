package aggregation

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"projectmeteor/internal/catalog"
	"projectmeteor/internal/pipeline"
)

func TestCheckpointRecovery(t *testing.T) {
	dsn := os.Getenv("METEOR_TEST_DB")
	if dsn == "" {
		t.Skip("set METEOR_TEST_DB to an isolated PostgreSQL instance")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	group := os.Getenv("METEOR_AGG_TEST_GROUP")
	if group == "" {
		group = "checkpoint_" + time.Now().Format("150405000000000")
	}

	store := Store{DB: db, Group: group, Topic: "aggregation-test"}
	if err := (catalog.Store{DB: db}).Initialize(ctx, group); err != nil {
		t.Fatal(err)
	}

	start := time.Date(2026, 1, 1, 6, 0, 0, 0, time.UTC)
	makeRecord := func(offset int64, id string, seconds int, value string) Record {
		return Record{Partition: 0, Offset: offset, Sample: &pipeline.Sample{
			Tenant: group, Pipeline: "payments", Version: 1, Key: "inr", OutputID: strings.Repeat(id, 64), Value: &value,
			EventTime: start.Add(time.Duration(seconds) * time.Second), LatenessSeconds: 30,
		}}
	}
	first := makeRecord(0, "a", 20, "2.50")
	second := makeRecord(1, "b", 10, "7.50")
	claim := func() map[int32]Owner {
		t.Helper()
		owners, err := store.Claim(ctx, []int32{0})
		if err != nil {
			t.Fatal(err)
		}
		return owners
	}
	if mode := os.Getenv("METEOR_AGG_TEST_MODE"); mode != "" {
		owners := claim()
		if mode == "before" {
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if err := store.applyInTransaction(ctx, tx, owners, []Record{first}); err != nil {
				t.Fatal(err)
			}
		} else if err := store.Apply(ctx, owners, []Record{second}); err != nil {
			t.Fatal(err)
		}

		_, _ = os.Stdout.WriteString("checkpoint staged\n")
		<-ctx.Done()
		t.Fatal("test child was not killed")
	}

	killAfterStage := func(mode string) {
		t.Helper()
		command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCheckpointRecovery$", "-test.v")
		command.Env = append(os.Environ(), "METEOR_AGG_TEST_GROUP="+group, "METEOR_AGG_TEST_MODE="+mode)
		stdout, err := command.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		command.Stderr = os.Stderr
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = command.Process.Kill()
			_ = command.Wait()
		}()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "checkpoint staged" {
				return
			}
			t.Log(scanner.Text())
		}

		t.Fatalf("worker did not reach the %s-commit stage", mode)
	}

	killAfterStage("before")
	owners := claim()
	if owners[0].NextOffset != -1 {
		t.Fatalf("uncommitted checkpoint survived process death: %+v", owners[0])
	}

	windows, err := store.Windows(ctx, group, "payments")
	if err != nil || len(windows) != 0 {
		t.Fatalf("uncommitted windows survived process death: %+v, %v", windows, err)
	}

	if err := store.Apply(ctx, owners, []Record{first}); err != nil {
		t.Fatal(err)
	}

	killAfterStage("after")
	replacement := claim()
	if replacement[0].NextOffset != 2 || replacement[0].Epoch <= owners[0].Epoch {
		t.Fatalf("replacement did not restore committed progress and new epoch: %+v", replacement[0])
	}

	if err := store.Apply(ctx, owners, []Record{makeRecord(2, "c", 21, "1000")}); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale owner was able to write: %v", err)
	}

	duplicate := makeRecord(2, "b", 10, "7.50")
	newer := makeRecord(3, "c", 110, "4")
	late := makeRecord(4, "d", 15, "1000")
	if err := store.Apply(ctx, replacement, []Record{first, second, duplicate, newer, late}); err != nil {
		t.Fatal(err)
	}

	windows, err = store.Windows(ctx, group, "payments")
	if err != nil || len(windows) != 4 {
		t.Fatalf("unexpected windows: %+v, %v", windows, err)
	}

	for _, window := range windows {
		if window.Start.Equal(start) && window.WindowSeconds == 60 {
			if !window.Final || window.Count != 2 || window.Sum == nil || *window.Sum != "10.00" ||
				window.Min == nil || *window.Min != "2.50" || window.Max == nil || *window.Max != "7.50" ||
				window.Avg == nil || !strings.HasPrefix(*window.Avg, "5.000") || window.LateEvents != 1 {
				t.Fatalf("wrong first minute: %+v", window)
			}
			t.Log("before and after commit process death, stale-owner fence, duplicate, out-of-order, and late events verified")
			return
		}
	}
	t.Fatal("first window missing")
}
