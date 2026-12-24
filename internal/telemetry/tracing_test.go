package telemetry

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestTraceparentRoundTrip_GatewayToRelay(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exp),
	)
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	// 1. Gateway span produces W3C traceparent stored in outbox_events.trace_context.
	gwTracer := otel.Tracer("gateway")
	gwCtx, gwSpan := gwTracer.Start(context.Background(), "gateway.ingest")
	outboxTraceparent := InjectTraceparent(gwCtx)
	gwSpan.End()

	if !strings.HasPrefix(outboxTraceparent, "00-") || !strings.HasSuffix(outboxTraceparent, "-01") {
		t.Fatalf("expected valid sampled W3C traceparent, got %q", outboxTraceparent)
	}
	wantTraceID := gwSpan.SpanContext().TraceID()

	// 2. Relay extracts parent context from outbox string, starts child span, injects updated header.
	relayCtx := ExtractTraceparent(context.Background(), outboxTraceparent)
	relayTracer := otel.Tracer("relay")
	relayCtx, relaySpan := relayTracer.Start(relayCtx, "relay.publish_redpanda")
	kafkaTraceparent := InjectTraceparent(relayCtx)
	relaySpan.End()

	if got := relaySpan.SpanContext().TraceID(); got != wantTraceID {
		t.Fatalf("relay TraceID mismatch: got %s, want %s", got, wantTraceID)
	}
	if kafkaTraceparent == outboxTraceparent {
		t.Fatalf("expected relay kafka traceparent to carry new span ID, got unchanged %q", kafkaTraceparent)
	}
	if !strings.Contains(kafkaTraceparent, wantTraceID.String()) {
		t.Fatalf("kafka traceparent %q missing trace ID %s", kafkaTraceparent, wantTraceID)
	}

	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(spans))
	}
}

func TestInitTracing_NoopWhenUnset(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	shutdown, err := InitTracing(context.Background(), "test-svc")
	if err != nil {
		t.Fatalf("InitTracing noop error: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown noop error: %v", err)
	}
}
