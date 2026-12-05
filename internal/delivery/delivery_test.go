package delivery

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/jackc/pgx/v5/pgxpool"
	"projectmeteor/internal/catalog"
	"projectmeteor/internal/pipeline"
)

type rewriteTLS struct {
	to        *url.URL
	transport http.RoundTripper
}

func (r rewriteTLS) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.URL.Host = r.to.Host
	return r.transport.RoundTrip(request)
}

func fakeHTTPS(t *testing.T, handler http.HandlerFunc) Forwarder {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	client := server.Client()
	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	client.Transport = rewriteTLS{target, client.Transport}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return Forwarder{HTTP: client, HostAllowed: func(host string) bool { return host == "receiver.test" }}
}

func TestHTTPDelivery(t *testing.T) {
	t.Setenv("METEOR_DESTINATION_SECRET_TEST", "local-test-key")
	var attempt atomic.Int32
	forwarder := fakeHTTPS(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mac := hmac.New(sha256.New, []byte("local-test-key"))
		mac.Write([]byte(r.Header.Get("X-Meteor-Timestamp") + "."))
		mac.Write(body)
		if r.Header.Get("Idempotency-Key") != "stable-delivery" ||
			r.Header.Get("X-Meteor-Signature") != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
			t.Error("the destination received invalid identity or signing headers")
		}

		switch attempt.Add(1) {
		case 1:
			w.WriteHeader(503)
		case 2:
			w.Header().Set("Idempotency-Key", "stable-delivery")
			w.Header().Set("Idempotency-Replayed", "true")
			w.WriteHeader(409)
		case 3:
			<-r.Context().Done()
		default:
			w.WriteHeader(400)
		}
	})
	job := Job{Status: Status{ID: "stable-delivery"}, Body: []byte(`{"note":"hello"}`), Settings: Settings{
		Kind: "https", URL: "https://receiver.test/events", Method: "POST", TimeoutSeconds: 1, SigningKeyEnv: "METEOR_DESTINATION_SECRET_TEST",
	}}
	want := []Result{
		{State: "retrying", Code: "destination_retryable_http", HTTPStatus: 503}, {State: "delivered", HTTPStatus: 409},
		{State: "retrying", Code: "destination_timeout"}, {State: "failed", Code: "destination_rejected", HTTPStatus: 400},
	}
	for i, expected := range want {
		if got := forwarder.Send(context.Background(), job); got != expected {
			t.Fatalf("attempt %d: got %+v, want %+v", i+1, got, expected)
		}
	}

	for _, address := range []string{"127.0.0.1", "169.254.169.254", "10.0.0.1", "100.64.0.10", "::ffff:127.0.0.1", "fd00::1"} {
		if publicIP(netip.MustParseAddr(address)) {
			t.Fatalf("blocked address allowed: %s", address)
		}
	}
}

type fakeLambda func(context.Context, *lambda.InvokeInput) (*lambda.InvokeOutput, error)

func (fn fakeLambda) Invoke(ctx context.Context, input *lambda.InvokeInput, _ ...func(*lambda.Options)) (*lambda.InvokeOutput, error) {
	return fn(ctx, input)
}

func TestLambdaDelivery(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		response   *lambda.InvokeOutput
		err        error
		state      string
	}{
		{"accepted by AWS", "Event", &lambda.InvokeOutput{StatusCode: 202}, nil, "accepted"},
		{"synchronous success", "RequestResponse", &lambda.InvokeOutput{StatusCode: 200}, nil, "delivered"},
		{"function error", "RequestResponse", &lambda.InvokeOutput{StatusCode: 200, FunctionError: aws.String("Unhandled")}, nil, "failed"},
		{"throttled", "Event", nil, &types.TooManyRequestsException{}, "retrying"},
		{"timeout", "Event", nil, context.DeadlineExceeded, "retrying"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := Job{Body: []byte(`{"delivery_id":"stable"}`), Settings: Settings{Kind: "lambda",
				FunctionARN: "arn:aws:lambda:us-east-1:123456789012:function:test", InvocationMode: tc.mode, TimeoutSeconds: 1}}
			forwarder := Forwarder{Lambda: func(_ context.Context, region string) (LambdaClient, error) {
				if region != "us-east-1" {
					t.Fatalf("unexpected region: %s", region)
				}
				return fakeLambda(func(_ context.Context, input *lambda.InvokeInput) (*lambda.InvokeOutput, error) {
					if string(input.InvocationType) != tc.mode || string(input.Payload) != string(job.Body) {
						t.Fatal("wrong invocation envelope")
					}
					return tc.response, tc.err
				}), nil
			}}
			if got := forwarder.Send(context.Background(), job); got.State != tc.state {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

func TestDurableDelivery(t *testing.T) {
	dsn := os.Getenv("METEOR_TEST_DB")
	if dsn == "" {
		t.Skip("set METEOR_TEST_DB to an isolated PostgreSQL database")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tenant := "delivery_" + time.Now().Format("150405000000000")
	if err := (catalog.Store{DB: db}).Initialize(ctx, tenant); err != nil {
		t.Fatal(err)
	}

	store := Store{DB: db}
	settings := Settings{Kind: "https", URL: "https://receiver.test/events", MaxAttempts: 2}
	if err := settings.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, tenant, "archive", settings); err != nil {
		t.Fatal(err)
	}

	output := Processed{ProcessedAt: time.Now(), Output: pipeline.Output{
		EventID: "019abce4-1a75-7ed2-a468-83dd6f2d537e", TenantID: tenant, OutputID: "output", Routes: []string{"archive", "unknown"}, Payload: []byte(`{"note":"hello"}`),
	}}
	for range 2 {
		if err := store.Enqueue(ctx, []Processed{output}, nil); err != nil {
			t.Fatal(err)
		}
	}

	var attempts atomic.Int32
	forwarder := fakeHTTPS(t, func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	})
	processing, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- Dispatch(processing, store, forwarder.Send, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for ctx.Err() == nil {
		statuses, err := store.Statuses(ctx, tenant, output.Output.EventID)
		if err != nil || len(statuses) != 2 {
			t.Fatalf("want exactly two jobs after duplicate enqueue: %+v, %v", statuses, err)
		}
		for _, status := range statuses {
			if status.Route == "unknown" && (status.State != "failed" || status.ErrorCode != "destination_unconfigured") {
				t.Fatalf("invalid missing route outcome: %+v", status)
			}
			if status.Route == "archive" && status.State == "delivered" {
				if status.Attempts != 2 || attempts.Load() != 2 {
					t.Fatalf("unexpected retry count: %+v", status)
				}
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("delivery was not recorded")
}
