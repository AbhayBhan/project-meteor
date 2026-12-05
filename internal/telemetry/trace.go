package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const traceHeader = "traceparent"

func Configure(service string, logger *slog.Logger) func() {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return func() {}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		logger.Warn("trace exporter unavailable")
		return func() {}
	}

	rate := 1.0
	if raw := os.Getenv("METEOR_TRACE_SAMPLE_RATE"); raw != "" {
		if parsed, err := strconv.ParseFloat(raw, 64); err == nil && parsed >= 0 && parsed <= 1 {
			rate = parsed
		}
	}

	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter, sdktrace.WithBatchTimeout(time.Second)),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(rate))),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))))
	otel.SetTracerProvider(provider)
	return func() {
		shutdown, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if provider.Shutdown(shutdown) != nil {
			logger.Warn("trace exporter shutdown timed out")
		}
	}
}

func Start(ctx context.Context, name string) (context.Context, trace.Span) {
	return otel.Tracer("project-meteor").Start(ctx, name)
}

func FromParent(ctx context.Context, parent string) context.Context {
	return (propagation.TraceContext{}).Extract(ctx, propagation.MapCarrier{traceHeader: parent})
}

func Parent(record *kgo.Record) string {
	for _, header := range record.Headers {
		if header.Key == traceHeader && len(header.Value) == 55 {
			return string(header.Value)
		}
	}
	return ""
}

func Headers(ctx context.Context) []kgo.RecordHeader {
	carrier := propagation.MapCarrier{}
	(propagation.TraceContext{}).Inject(ctx, carrier)
	if parent := carrier.Get(traceHeader); parent != "" {
		return []kgo.RecordHeader{{Key: traceHeader, Value: []byte(parent)}}
	}
	return nil
}

func Ingress(handler http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, span := Start(FromParent(r.Context(), r.Header.Get(traceHeader)), "meteor.ingress")
		defer span.End()
		handler.ServeHTTP(w, r.WithContext(ctx))
	}
}
