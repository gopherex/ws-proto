package wsrpc

import (
	"context"
	"testing"

	"github.com/gopherex/xtrace"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	teletrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
)

func TestOpenTelemetryLifecycle(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	tracer := trace.NewTracerProvider(trace.WithSpanProcessor(spans))
	reader := metric.NewManualReader()
	meter := metric.NewMeterProvider(metric.WithReader(reader))
	observer := newTelemetry(xtrace.New("wsrpc.test", xtrace.WithTracerProvider(tracer), xtrace.WithMeterProvider(meter)))
	ctx, parent := tracer.Tracer("test").Start(t.Context(), "caller")
	defer parent.End()
	clientCtx, client := observer.start(ctx, false)
	headers := injectTrace(clientCtx, map[string]string{"app": "preserve"})
	_, server := observer.start(extractTrace(t.Context(), headers), true)
	server.finish(codes.OK)
	client.finish(codes.OK)
	client.finish(codes.Internal)
	ended := spans.Ended()
	if len(ended) != 2 || ended[0].Parent().SpanID() != ended[1].SpanContext().SpanID() ||
		ended[1].Parent().SpanID() != parent.SpanContext().SpanID() || ended[0].SpanKind() != teletrace.SpanKindServer {
		t.Fatalf("unexpected client/server ancestry: %v", ended)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	if len(data.ScopeMetrics) != 1 || len(data.ScopeMetrics[0].Metrics) != 3 {
		t.Fatalf("missing RPC lifecycle metrics: %v", data.ScopeMetrics)
	}
}

func TestTracePreservesExplicitHeaders(t *testing.T) {
	t.Parallel()
	headers := map[string]string{"TraceParent": "caller-value", "tracestate": "vendor=value"}
	if got := injectTrace(t.Context(), headers); got["TraceParent"] != "caller-value" || len(got) != 2 {
		t.Fatalf("propagation overwrote explicit headers: %v", got)
	}
}
