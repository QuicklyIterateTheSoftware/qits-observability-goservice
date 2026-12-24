package server_test

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// Wire-accurate OTLP fixtures, the Go counterpart of the Java suite's
// TelemetryFixtures: the same ids, the same canary batch, the same shapes.
const (
	traceIDA = "0af7651916cd43dd8448eb211c80319c"
	traceIDB = "1bf7651916cd43dd8448eb211c80319d"
	spanIDA  = "b7ad6b7169203331"
	spanIDB  = "c8ad6b7169203332"

	canaryService          = "qits-canary"
	canaryInstanceID       = "qits-canary-01f9"
	canaryVersion          = "2026.805.114500"
	canaryEnvironment      = "production"
	canaryTraceID          = "4e1c9a2b7d6f43a8b0c5e8f1a2d3c4b5"
	canarySpanID           = "5f2da3c8e7b09142"
	canaryExceptionType    = "java.lang.IllegalStateException"
	canaryExceptionMessage = "canary could not reach the widget service"
	canaryStacktrace       = "java.lang.IllegalStateException: canary could not reach the widget service\n" +
		"\tat eu.wohlben.qits.canary.CanaryResource.callWidgets(CanaryResource.java:42)\n" +
		"\tat eu.wohlben.qits.canary.CanaryResource.get(CanaryResource.java:28)\n"
)

func hexBytes(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func attr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func strBody(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

// resource names a service and, when given, a workspace of the project testkit.ProjectSlug.
func resource(service, repo, workspace string) *resourcepb.Resource {
	r := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{attr("service.name", service)}}
	if workspace != "" {
		r.Attributes = append(r.Attributes, attr("qits.project.id", testkit.ProjectID), attr("qits.project.slug", testkit.ProjectSlug),
			attr("qits.repository.name", repo), attr("qits.workspace.id", workspace))
	}
	return r
}

func canaryResource() *resourcepb.Resource {
	return &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
		attr("service.name", canaryService),
		attr("service.version", canaryVersion),
		attr("deployment.environment.name", canaryEnvironment),
		attr("service.instance.id", canaryInstanceID),
	}}
}

func span(traceID, spanID, name string, start, end uint64) *tracepb.Span {
	return &tracepb.Span{
		TraceId:           hexBytes(traceID),
		SpanId:            hexBytes(spanID),
		Name:              name,
		Kind:              tracepb.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: start,
		EndTimeUnixNano:   end,
	}
}

func defaultSpan(traceID, spanID, name string) *tracepb.Span {
	return span(traceID, spanID, name, 1_000_000_000, 1_250_000_000)
}

func traceRequest(res *resourcepb.Resource, spans ...*tracepb.Span) *coltracepb.ExportTraceServiceRequest {
	return &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: res,
		ScopeSpans: []*tracepb.ScopeSpans{{
			Scope: &commonpb.InstrumentationScope{Name: "test-instrumentation"},
			Spans: spans,
		}},
	}}}
}

// errorTraceRequest is one 250ms ERROR span carrying an OTel exception event.
func errorTraceRequest(service, repo, workspace, traceID, spanID string) *coltracepb.ExportTraceServiceRequest {
	s := defaultSpan(traceID, spanID, "GET /boom")
	s.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "boom"}
	s.Events = []*tracepb.Span_Event{{
		Name:         "exception",
		TimeUnixNano: 1_000_000_500,
		Attributes: []*commonpb.KeyValue{
			attr("exception.type", "java.lang.IllegalStateException"),
			attr("exception.message", "boom"),
			attr("exception.stacktrace", "at eu.example.Boom.go"),
		},
	}}
	return traceRequest(resource(service, repo, workspace), s)
}

func okTraceRequest(service, repo, workspace, traceID, spanID string) *coltracepb.ExportTraceServiceRequest {
	return traceRequest(resource(service, repo, workspace), defaultSpan(traceID, spanID, "GET /fine"))
}

func canaryTraceRequest() *coltracepb.ExportTraceServiceRequest {
	start := uint64(time.Now().UnixNano())
	return traceRequest(canaryResource(), span(canaryTraceID, canarySpanID, "GET /canary", start, start+42_000_000))
}

var severityText = map[logspb.SeverityNumber]string{
	logspb.SeverityNumber_SEVERITY_NUMBER_DEBUG: "DEBUG",
	logspb.SeverityNumber_SEVERITY_NUMBER_INFO:  "INFO",
	logspb.SeverityNumber_SEVERITY_NUMBER_WARN:  "WARN",
	logspb.SeverityNumber_SEVERITY_NUMBER_ERROR: "ERROR",
}

// logsRequest is a single log record; traceID "" leaves it uncorrelated.
func logsRequest(service, repo, workspace string, sev logspb.SeverityNumber, body, traceID string) *collogspb.ExportLogsServiceRequest {
	rec := &logspb.LogRecord{
		TimeUnixNano:   1_000_000_000,
		SeverityNumber: sev,
		SeverityText:   severityText[sev],
		Body:           strBody(body),
	}
	if traceID != "" {
		rec.TraceId = hexBytes(traceID)
	}
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  resource(service, repo, workspace),
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{rec}}},
	}}}
}

func canaryRecord(at uint64, sev logspb.SeverityNumber, text, body string) *logspb.LogRecord {
	return &logspb.LogRecord{
		TimeUnixNano:         at,
		ObservedTimeUnixNano: at,
		SeverityNumber:       sev,
		SeverityText:         text,
		Body:                 strBody(body),
		TraceId:              hexBytes(canaryTraceID),
		SpanId:               hexBytes(canarySpanID),
		Attributes: []*commonpb.KeyValue{
			attr("thread.name", "executor-thread-1"),
			attr("log.logger.namespace", "eu.wohlben.qits.canary.CanaryResource"),
		},
	}
}

// canaryLogsRequest is one INFO and one ERROR record, the ERROR carrying the
// OTel exception attributes, shaped like a platform service's log bridge.
func canaryLogsRequest(infoBody, errorBody string) *collogspb.ExportLogsServiceRequest {
	now := uint64(time.Now().UnixNano())
	info := canaryRecord(now, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "INFO", infoBody)
	errRec := canaryRecord(now+12_000_000, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "ERROR", errorBody)
	errRec.Attributes = append(errRec.Attributes,
		attr("exception.type", canaryExceptionType),
		attr("exception.message", canaryExceptionMessage),
		attr("exception.stacktrace", canaryStacktrace),
	)
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: canaryResource(),
		ScopeLogs: []*logspb.ScopeLogs{{
			Scope:      &commonpb.InstrumentationScope{Name: "io.quarkus.opentelemetry"},
			LogRecords: []*logspb.LogRecord{info, errRec},
		}},
	}}}
}

// metricsRequest is one gauge (jvm.memory.used) and one monotonic sum (http.server.requests).
func metricsRequest(service, repo, workspace string, gauge float64, counter int64) *colmetricspb.ExportMetricsServiceRequest {
	g := &metricspb.Metric{
		Name: "jvm.memory.used",
		Unit: "By",
		Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
			TimeUnixNano: 1_000_000_000,
			Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: gauge},
			Attributes:   []*commonpb.KeyValue{attr("pool", "heap")},
		}}}},
	}
	c := &metricspb.Metric{
		Name: "http.server.requests",
		Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{IsMonotonic: true, DataPoints: []*metricspb.NumberDataPoint{{
			TimeUnixNano: 1_000_000_000,
			Value:        &metricspb.NumberDataPoint_AsInt{AsInt: counter},
		}}}},
	}
	return metricsOf(resource(service, repo, workspace), g, c)
}

func metricsOf(res *resourcepb.Resource, metrics ...*metricspb.Metric) *colmetricspb.ExportMetricsServiceRequest {
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource:     res,
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: metrics}},
	}}}
}

// latencyHistogram is a cumulative http.server.request.duration point for
// route, bounds 0.1/0.5/1.0, min 0.05, max 2.0 and a sum of 0.2 per observation.
func latencyHistogram(route string, at uint64, buckets ...uint64) *metricspb.Metric {
	var count uint64
	for _, b := range buckets {
		count += b
	}
	sum := 0.2 * float64(count)
	mn, mx := 0.05, 2.0
	return &metricspb.Metric{
		Name: "http.server.request.duration",
		Unit: "s",
		Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
			DataPoints: []*metricspb.HistogramDataPoint{{
				TimeUnixNano:   at,
				Attributes:     []*commonpb.KeyValue{attr("http.route", route)},
				ExplicitBounds: []float64{0.1, 0.5, 1.0},
				BucketCounts:   buckets,
				Count:          count,
				Sum:            &sum,
				Min:            &mn,
				Max:            &mx,
			}},
		}},
	}
}

func pb(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

func gzipped(b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Bytes()
}
