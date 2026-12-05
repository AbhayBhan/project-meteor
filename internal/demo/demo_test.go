package demo

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"projectmeteor/internal/catalog"
	"projectmeteor/internal/event"
	"projectmeteor/internal/pipeline"
)

const demoPath = "/api/v1/demo/bursts/019abce4-1a75-7ed2-a468-83dd6f2d537e"

func TestBurstDeduplicatesStartsAndStopsOnPartialAcknowledgment(t *testing.T) {
	release := make(chan struct{})
	records := make(chan event.Record, batchSize)
	failedID := uuid.NewSHA1(uuid.MustParse(demoPath[len("/api/v1/demo/bursts/"):]), []byte("0")).String()
	var counted int
	server := &Server{
		Bind: func(_ context.Context, record *event.Record) (*event.Rejection, error) {
			return catalog.ValidateAndBind(record, event.Binding{
				ID: pipelineID, Version: 1, Program: json.RawMessage(program), Schema: json.RawMessage(schema),
			})
		},
		Publish: func(_ context.Context, record event.Record) error {
			<-release
			records <- record
			if record.EventID == failedID {
				return context.DeadlineExceeded
			}
			return nil
		},
		Accepted: func(n int) { counted += n }, AckTimeout: time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	mux := http.NewServeMux()
	server.Register(t.Context(), mux)
	call := func(method, path string, body io.Reader, want int) *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, httptest.NewRequest(method, path, body))
		if response.Code != want {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.Code, want, response.Body)
		}
		return response
	}
	readReceipt := func(response *httptest.ResponseRecorder) receipt {
		t.Helper()
		var result receipt
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}

	call(http.MethodPut, demoPath, strings.NewReader(`{"tenant_id":"other"}`), http.StatusBadRequest)
	call(http.MethodGet, demoPath, nil, http.StatusNotFound)
	started := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusCreated))
	if started.State != "sending" || started.Acknowledged != 0 {
		t.Fatal("creating a run reported Kafka acknowledgments")
	}
	reused := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusOK))
	if reused.RunID != started.RunID || !reused.StartedAt.Equal(started.StartedAt) {
		t.Fatal("duplicate request changed the active run")
	}
	other := "/api/v1/demo/bursts/" + uuid.NewString()
	call(http.MethodPut, other, nil, http.StatusTooManyRequests)
	close(release)
	server.Wait()

	result := readReceipt(call(http.MethodPut, demoPath, nil, http.StatusOK))
	if result.Attempted != batchSize || result.Acknowledged != batchSize-1 ||
		counted != result.Acknowledged || result.State != "draining" || result.SettledAt != nil {
		t.Fatalf("unexpected receipt after partial acknowledgment: %+v", result)
	}
	close(records)
	ids := make(map[string]bool)
	for record := range records {
		if ids[record.EventID] || record.TenantID != TenantID || !record.EventTime.Equal(started.StartedAt) {
			t.Fatal("demo event has a duplicate identity, wrong tenant, or wrong timestamp")
		}
		ids[record.EventID] = true
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		output, failure := pipeline.Execute(raw, pipeline.Source{})
		if failure.Code != "" || output.Sample == nil || len(output.Routes) != 0 {
			t.Fatalf("demo must aggregate without external routes, got failure %q", failure.Code)
		}
	}
	if len(ids) != batchSize || !ids[failedID] {
		t.Fatal("partial acknowledgment did not stop after one batch of stable event IDs")
	}
}

func TestReceiptSeparatesAcknowledgmentAndCheckpoint(t *testing.T) {
	now := time.Now().UTC()
	result := receipt{
		State: "draining", Total: eventsPerRun, Attempted: eventsPerRun, Acknowledged: eventsPerRun,
		SendingEndedAt: &now, progress: progress{Indexed: eventsPerRun, Checkpointed: eventsPerRun - 1},
	}
	result.settle(now)
	if result.State != "draining" {
		t.Fatal("an indexed event was reported as checkpointed")
	}
	result.Checkpointed++
	result.settle(now)
	if result.State != "complete" || result.SettledAt == nil {
		t.Fatal("a fully checkpointed run was not completed")
	}

	partial := receipt{State: "draining", Total: eventsPerRun, Attempted: batchSize, SendingEndedAt: &now}
	partial.settle(now.Add(drainTimeout))
	if partial.State != "incomplete" || partial.SettledAt == nil {
		t.Fatal("a stalled partial run never settled")
	}
}

func TestBurstAdmissionSeparatesClientAndHostCapacity(t *testing.T) {
	server := Server{
		runs: make(map[string]*run), clients: make(map[netip.Addr]*clientQuota),
	}
	now := time.Now()
	first := netip.MustParseAddr("192.0.2.1")
	second := netip.MustParseAddr("192.0.2.2")
	third := netip.MustParseAddr("192.0.2.3")
	start := func(client netip.Addr) *run {
		t.Helper()
		current, _, limit := server.reserve(uuid.New(), client, now)
		if current == nil {
			t.Fatalf("unexpected refusal for %s: %+v", client, limit)
		}
		return current
	}
	checkLimit := func(client netip.Addr, code string, delay time.Duration) {
		t.Helper()
		current, _, limit := server.reserve(uuid.New(), client, now)
		if current != nil || limit.code != code || limit.wait != delay {
			t.Fatalf("unexpected limit for %s: %+v", client, limit)
		}
	}
	firstRun := start(first)
	checkLimit(first, "demo_client_active", senderRetry)
	start(second)
	checkLimit(third, "demo_capacity", senderRetry)

	server.sending--
	firstRun.client.sending = false
	for range clientRunLimit - 1 {
		current := start(first)
		current.client.sending = false
		server.sending--
	}
	checkLimit(first, "demo_client_rate", clientRunWindow)
	start(third)
	now = now.Add(clientRunWindow)
	checkLimit(second, "demo_client_active", senderRetry)
	if server.budget.available != sharedRunCredits-clientRunLimit-2 {
		t.Fatal("denied starts consumed shared budget")
	}
}

func TestBurstSharedBudgetRefills(t *testing.T) {
	server := Server{
		runs: make(map[string]*run), clients: make(map[netip.Addr]*clientQuota),
	}
	now := time.Now()
	for i := range sharedRunCredits {
		client := netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)})
		current, _, limit := server.reserve(uuid.New(), client, now)
		if current == nil {
			t.Fatalf("unexpected refusal with shared credits: %+v", limit)
		}
		server.sending--
		current.client.sending = false
	}
	client := netip.MustParseAddr("192.0.2.100")
	if current, _, limit := server.reserve(uuid.New(), client, now); current != nil ||
		limit.code != "demo_shared_rate" || limit.wait != sharedRefill {
		t.Fatalf("unexpected shared limit: %+v", limit)
	}
	if current, _, limit := server.reserve(uuid.New(), client, now.Add(sharedRefill)); current == nil {
		t.Fatalf("refill did not restore one start: %+v", limit)
	}
	// Only the recent client's quota should remain. The other addresses have expired.
	if len(server.clients) != 1 {
		t.Fatalf("expired address quotas were retained: %d", len(server.clients))
	}
}

func TestClientAddressTrustAndIPv6Grouping(t *testing.T) {
	for _, test := range []struct {
		name      string
		remote    string
		forwarded []string
		trust     bool
		want      string
	}{
		{"direct IPv4", "192.0.2.6:1000", []string{"203.0.113.3"}, true, "192.0.2.6"},
		{"unconfigured forwarding", "127.0.0.1:1000", []string{"203.0.113.3"}, false, "127.0.0.1"},
		{"trusted forwarding", "172.18.0.4:1000", []string{"203.0.113.3"}, true, "203.0.113.3"},
		{"multiple values", "172.18.0.4:1000", []string{"203.0.113.3", "192.0.2.1"}, true, "172.18.0.4"},
		{"address list", "172.18.0.4:1000", []string{"203.0.113.3, 192.0.2.1"}, true, "172.18.0.4"},
		{"IPv6 subnet", "172.18.0.4:1000", []string{"2001:db8:23:1::7"}, true, "2001:db8:23:1::"},
		{"IPv4 mapped", "172.18.0.4:1000", []string{"::ffff:203.0.113.3"}, true, "203.0.113.3"},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPut, demoPath, nil)
			r.RemoteAddr = test.remote
			for _, value := range test.forwarded {
				r.Header.Add("X-Forwarded-For", value)
			}
			if got := clientAddress(r, test.trust).String(); got != test.want {
				t.Fatalf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestDemoRejectsExternalRoutesBeforeSending(t *testing.T) {
	server := Server{
		Bind: func(_ context.Context, record *event.Record) (*event.Rejection, error) {
			record.Pipeline = &event.Binding{ID: pipelineID, Version: 1, Program: json.RawMessage(
				`{"routes":["external"],"aggregate":{"key_field":"region","lateness_seconds":0}}`,
			)}
			return nil, nil
		},
	}
	if err := server.bind(t.Context(), &event.Record{}); err == nil {
		t.Fatal("unsafe binding was accepted")
	}
}
