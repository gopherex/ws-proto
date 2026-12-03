package wsrpc

import (
	"context"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/gopherex/xtrace"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
)

const telemetryScope = "github.com/gopherex/ws-proto/wsrpc"

// These fixed instrument definitions are valid for the OTel meter contract.
type telemetry struct {
	tracer   trace.Tracer
	duration metric.Float64Histogram
	calls    metric.Int64Counter
	open     metric.Int64UpDownCounter
}

func newTelemetry(scope *xtrace.Scope) telemetry {
	meter := scope.Meter()
	duration, _ := meter.Float64Histogram("wsrpc.call.duration", metric.WithUnit("s"))
	calls, _ := meter.Int64Counter("wsrpc.calls", metric.WithUnit("{call}"))
	open, _ := meter.Int64UpDownCounter("wsrpc.open_streams", metric.WithUnit("{stream}"))
	return telemetry{tracer: scope.Tracer(), duration: duration, calls: calls, open: open}
}

type callObservation struct {
	telemetry *telemetry
	ctx       context.Context
	span      trace.Span
	started   time.Time
	side      attribute.KeyValue
	once      sync.Once
	metrics   bool
}

func (t *telemetry) start(ctx context.Context, server bool) (context.Context, *callObservation) {
	kind, side := trace.SpanKindClient, "client"
	if server {
		kind, side = trace.SpanKindServer, "server"
	}
	ctx, span := t.tracer.Start(ctx, "wsrpc."+side, trace.WithSpanKind(kind),
		trace.WithAttributes(attribute.String("rpc.system", "ws-proto")))
	label := attribute.String("rpc.side", side)
	metrics := t.duration.Enabled(ctx) || t.calls.Enabled(ctx) || t.open.Enabled(ctx)
	if !metrics && !span.IsRecording() {
		span.End()
		return ctx, nil
	}
	if metrics {
		t.open.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(label)))
	}
	return ctx, &callObservation{telemetry: t, ctx: ctx, span: span, started: time.Now(), side: label, metrics: metrics}
}

func (s *Stream) observeRegisteredMethod() {
	if s.observation != nil {
		s.observation.span.SetAttributes(attribute.String("rpc.method", s.method))
	}
}

func (o *callObservation) finish(code codes.Code) {
	o.once.Do(func() {
		if code > codes.Unauthenticated {
			code = codes.Unknown
		}
		status := attribute.Int64("rpc.status_code", int64(code))
		o.span.SetAttributes(status)
		switch code {
		case codes.Unknown, codes.Internal, codes.Unavailable, codes.DataLoss:
			o.span.SetStatus(otelcodes.Error, "RPC failed")
		}
		if o.metrics {
			labels := metric.WithAttributeSet(attribute.NewSet(o.side, status))
			o.telemetry.duration.Record(o.ctx, time.Since(o.started).Seconds(), labels)
			o.telemetry.calls.Add(o.ctx, 1, labels)
			o.telemetry.open.Add(o.ctx, -1, metric.WithAttributeSet(attribute.NewSet(o.side)))
		}
		o.span.End()
	})
}

func injectTrace(ctx context.Context, headers map[string]string) map[string]string {
	for key := range headers {
		if strings.EqualFold(key, "traceparent") {
			return headers
		}
	}
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return headers
	}
	out := maps.Clone(headers)
	if out == nil {
		out = make(map[string]string, 2)
	}
	propagation.TraceContext{}.Inject(ctx, propagation.MapCarrier(out))
	return out
}

func extractTrace(ctx context.Context, headers map[string]string) context.Context {
	if trace.SpanContextFromContext(ctx).IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	}
	if len(headers) == 0 {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, openHeaders(headers))
}

type openHeaders propagation.MapCarrier

func (h openHeaders) Get(name string) string {
	if value, ok := h[name]; ok {
		return value
	}
	var value string
	seen := false
	for key, item := range h {
		if strings.EqualFold(key, name) {
			if seen {
				return ""
			}
			seen = true
			value = item
		}
	}
	return value
}

func (h openHeaders) Set(key, value string) { h[key] = value }
func (h openHeaders) Keys() []string        { return propagation.MapCarrier(h).Keys() }
