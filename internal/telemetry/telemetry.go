// Package telemetry exports best-effort diagnostics. Durable history remains the
// authority for execution regardless of whether telemetry is configured.
package telemetry

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const scope = "deadbolt"

var w3c propagation.TraceContext
var enabled atomic.Bool

// Configure installs bounded asynchronous exporters with independent trace and
// log queues. Disable retries here so a collector outage drains local buffers.
func Configure(ctx context.Context, endpoint string) (func(context.Context) error, error) {
	traceExporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint+"/v1/traces"),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}))
	if err != nil {
		return nil, err
	}
	logExporter, err := otlploghttp.New(ctx, otlploghttp.WithEndpointURL(endpoint+"/v1/logs"),
		otlploghttp.WithRetry(otlploghttp.RetryConfig{Enabled: false}))
	if err != nil {
		return nil, errors.Join(err, traceExporter.Shutdown(ctx))
	}
	res := resource.NewSchemaless(attribute.String("service.name", "deadbolt-control-plane"))
	traces := sdktrace.NewTracerProvider(sdktrace.WithResource(res),
		sdktrace.WithIDGenerator(idGenerator{}),
		sdktrace.WithBatcher(traceExporter, sdktrace.WithMaxQueueSize(1024),
			sdktrace.WithMaxExportBatchSize(128), sdktrace.WithBatchTimeout(time.Second),
			sdktrace.WithExportTimeout(2*time.Second)))
	logs := sdklog.NewLoggerProvider(sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter, sdklog.WithMaxQueueSize(1024),
			sdklog.WithExportMaxBatchSize(128), sdklog.WithExportTimeout(2*time.Second))))
	otel.SetTracerProvider(traces)
	global.SetLoggerProvider(logs)
	enabled.Store(true)
	return func(ctx context.Context) error {
		enabled.Store(false)
		return errors.Join(traces.Shutdown(ctx), logs.Shutdown(ctx))
	}, nil
}

// Extract reads W3C context without accepting baggage from callers.
func Extract(ctx context.Context, header http.Header) context.Context {
	return w3c.Extract(ctx, propagation.HeaderCarrier(header))
}

// Traceparent encodes W3C context for the current span.
func Traceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	w3c.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

type anchorKey struct{}
type idGenerator struct{}

func (idGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	if anchor, ok := ctx.Value(anchorKey{}).(trace.SpanContext); ok {
		return anchor.TraceID(), anchor.SpanID()
	}
	var id trace.TraceID
	_, _ = rand.Read(id[:])
	return id, idGenerator{}.NewSpanID(ctx, id)
}

func (idGenerator) NewSpanID(context.Context, trace.TraceID) (span trace.SpanID) {
	_, _ = rand.Read(span[:])
	return span
}

func runAnchor(runID string) trace.SpanContext {
	hash := sha256.Sum256([]byte("deadbolt-run:" + runID))
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID(hash[:16]), SpanID: trace.SpanID(hash[16:24]), TraceFlags: trace.FlagsSampled,
	})
}

// Operation records a completed boundary. Each operation uses a short trace
// linked to the run anchor, so a run lasting days never keeps a span open.
func Operation(ctx context.Context, name, runID, stepID, attemptID string, started time.Time, requestID ...string) string {
	if !enabled.Load() || runID == "" {
		return ""
	}
	options := []trace.SpanStartOption{trace.WithTimestamp(started), trace.WithNewRoot()}
	anchor := runAnchor(runID)
	if name == "run.accepted" {
		ctx = context.WithValue(ctx, anchorKey{}, anchor)
	} else {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: anchor}))
	}
	if upstream := trace.SpanContextFromContext(ctx); upstream.IsValid() {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: upstream}))
	}
	ctx, span := otel.Tracer(scope).Start(ctx, name, options...)
	defer span.End()
	if !span.IsRecording() {
		return ""
	}

	var record log.Record
	record.SetTimestamp(time.Now())
	record.SetSeverity(log.SeverityInfo)
	record.SetBody(log.StringValue(name))
	for _, field := range []struct{ key, value string }{
		{"run.id", runID}, {"step.id", stepID}, {"attempt.id", attemptID},
	} {
		if field.value != "" {
			span.SetAttributes(attribute.String(field.key, field.value))
			record.AddAttributes(log.String(field.key, field.value))
		}
	}
	// Request IDs can be supplied by clients. Hash them so arbitrary header
	// contents never become diagnostic text.
	if len(requestID) > 0 && requestID[0] != "" {
		digest := sha256.Sum256([]byte(requestID[0]))
		requestHash := hex.EncodeToString(digest[:])
		span.SetAttributes(attribute.String("request.id_hash", requestHash))
		record.AddAttributes(log.String("request.id_hash", requestHash))
	}
	global.GetLoggerProvider().Logger(scope).Emit(ctx, record)
	return Traceparent(ctx)
}

// Endpoint normalizes the common collector URL used by the HTTP exporters.
func Endpoint(value string) string {
	return strings.TrimRight(value, "/")
}
