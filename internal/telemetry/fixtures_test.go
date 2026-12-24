package telemetry_test

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"testing"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// OTLP fixture builders mirroring the Java TelemetryFixtures: wire-accurate
// export requests built with the same proto bindings the decoder reads.

const (
	traceIDA = "0af7651916cd43dd8448eb211c80319c"
	traceIDB = "1bf7651916cd43dd8448eb211c80319d"
	spanIDA  = "b7ad6b7169203331"
	spanIDB  = "c8ad6b7169203332"
)

// latencyBounds are the explicit bounds of latencyHistogram, in seconds.
var latencyBounds = []float64{0.1, 0.5, 1.0}

func hexBytes(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex %q: %v", s, err)
	}
	return b
}

func fxAttr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

// fxResource names the service and, when a workspace is given, the qits.* attributes of it.
func fxResource(service, repo, workspaceID string) *resourcepb.Resource {
	r := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{fxAttr("service.name", service)}}
	if workspaceID != "" {
		r.Attributes = append(r.Attributes, fxAttr("qits.project.id", projectA), fxAttr("qits.project.slug", "proj"),
			fxAttr("qits.repository.name", repo), fxAttr("qits.workspace.id", workspaceID))
	}
	return r
}

func fxSpan(t testing.TB, traceID, spanID, name string, startNanos, endNanos uint64) *tracepb.Span {
	return &tracepb.Span{
		TraceId:           hexBytes(t, traceID),
		SpanId:            hexBytes(t, spanID),
		Name:              name,
		Kind:              tracepb.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: startNanos,
		EndTimeUnixNano:   endNanos,
	}
}

func fxTraceRequest(resource *resourcepb.Resource, spans ...*tracepb.Span) *coltracepb.ExportTraceServiceRequest {
	return &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: resource,
		ScopeSpans: []*tracepb.ScopeSpans{{
			Scope: &commonpb.InstrumentationScope{Name: "test-instrumentation"},
			Spans: spans,
		}},
	}}}
}

// fxErrorTraceRequest is an ERROR-status span carrying an OTel exception event.
func fxErrorTraceRequest(t testing.TB, service, repoID, workspaceID, traceID, spanID string) *coltracepb.ExportTraceServiceRequest {
	sp := fxSpan(t, traceID, spanID, "GET /boom", 1_000_000_000, 1_250_000_000)
	sp.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "boom"}
	sp.Events = []*tracepb.Span_Event{{
		Name:         "exception",
		TimeUnixNano: 1_000_000_500,
		Attributes: []*commonpb.KeyValue{
			fxAttr("exception.type", "java.lang.IllegalStateException"),
			fxAttr("exception.message", "boom"),
			fxAttr("exception.stacktrace", "at eu.example.Boom.go"),
		},
	}}
	return fxTraceRequest(fxResource(service, repoID, workspaceID), sp)
}

// fxOkTraceRequest is a plain OK span in a full trace request.
func fxOkTraceRequest(t testing.TB, service, repoID, workspaceID, traceID, spanID string) *coltracepb.ExportTraceServiceRequest {
	return fxTraceRequest(fxResource(service, repoID, workspaceID), fxSpan(t, traceID, spanID, "GET /fine", 1_000_000_000, 1_250_000_000))
}

// fxLogsRequest is a single log record in a full logs request.
func fxLogsRequest(t testing.TB, service, repoID, workspaceID string, severity logspb.SeverityNumber, body, traceID string) *collogspb.ExportLogsServiceRequest {
	rec := &logspb.LogRecord{
		TimeUnixNano:   1_000_000_000,
		SeverityNumber: severity,
		SeverityText:   severity.String()[len("SEVERITY_NUMBER_"):],
		Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: body}},
	}
	if traceID != "" {
		rec.TraceId = hexBytes(t, traceID)
	}
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  fxResource(service, repoID, workspaceID),
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{rec}}},
	}}}
}

// fxGaugeAndCounter is one gauge and one monotonic sum, as Java's metricsRequest(…, double, long).
func fxGaugeAndCounter(service, repoID, workspaceID string, gaugeValue float64, counterValue int64) *colmetricspb.ExportMetricsServiceRequest {
	gauge := &metricspb.Metric{
		Name: "jvm.memory.used",
		Unit: "By",
		Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
			TimeUnixNano: 1_000_000_000,
			Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: gaugeValue},
			Attributes:   []*commonpb.KeyValue{fxAttr("pool", "heap")},
		}}}},
	}
	counter := &metricspb.Metric{
		Name: "http.server.requests",
		Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			IsMonotonic: true,
			DataPoints: []*metricspb.NumberDataPoint{{
				TimeUnixNano: 1_000_000_000,
				Value:        &metricspb.NumberDataPoint_AsInt{AsInt: counterValue},
			}},
		}},
	}
	return fxMetricsRequest(service, repoID, workspaceID, gauge, counter)
}

// fxMetricsRequest is one resource's metrics export carrying exactly metrics.
func fxMetricsRequest(service, repoID, workspaceID string, metrics ...*metricspb.Metric) *colmetricspb.ExportMetricsServiceRequest {
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource:     fxResource(service, repoID, workspaceID),
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: metrics}},
	}}}
}

// fxLatencyHistogram is a cumulative http.server.request.duration point shaped like Quarkus' own:
// latencyBounds, the given bucket counts, a sum of 0.2 per observation, min 0.05 and max 2.0.
func fxLatencyHistogram(route string, timeNanos uint64, bucketCounts ...uint64) *metricspb.Metric {
	var count uint64
	for _, c := range bucketCounts {
		count += c
	}
	sum, mn, mx := 0.2*float64(count), 0.05, 2.0
	return &metricspb.Metric{
		Name: "http.server.request.duration",
		Unit: "s",
		Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
			DataPoints: []*metricspb.HistogramDataPoint{{
				TimeUnixNano:   timeNanos,
				Attributes:     []*commonpb.KeyValue{fxAttr("http.route", route)},
				Count:          count,
				Sum:            &sum,
				Min:            &mn,
				Max:            &mx,
				ExplicitBounds: append([]float64(nil), latencyBounds...),
				BucketCounts:   bucketCounts,
			}},
		}},
	}
}

func gzipBytes(t testing.TB, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
