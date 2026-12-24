package telemetry_test

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// Ported from TelemetryDecoderTest, plus the parse/gunzip front door and every OTLP value type.

func TestDecodesErrorSpanWithExceptionEventAndResourceAttributes(t *testing.T) {
	spans := telemetry.DecodeSpans(fxErrorTraceRequest(t, "my-service", "repo-1", "ws-1", traceIDA, spanIDA), 42)
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	sp := spans[0]
	checks := []struct{ name, got, want string }{
		{"traceId", sp.TraceID, traceIDA},
		{"spanId", sp.SpanID, spanIDA},
		{"parentSpanId", sp.ParentSpanID, ""},
		{"serviceName", sp.ServiceName, "my-service"},
		{"scopeName", sp.ScopeName, "test-instrumentation"},
		{"kind", sp.Kind, "SERVER"},
		{"status", sp.Status, "ERROR"},
		{"statusMessage", sp.StatusMessage, "boom"},
		{"repo", sp.ResourceAttributes["qits.repository.name"], "repo-1"},
		{"workspace", sp.ResourceAttributes["qits.workspace.id"], "ws-1"},
		{"exception.type", sp.Events[0].Attributes["exception.type"], "java.lang.IllegalStateException"},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %q, want %q", c.name, c.got, c.want)
		}
	}
	if sp.ReceivedAtMillis != 42 {
		t.Errorf("receivedAtMillis = %d", sp.ReceivedAtMillis)
	}
	if !sp.IsError() || !sp.HasExceptionEvent() {
		t.Errorf("isError=%v hasException=%v, want both", sp.IsError(), sp.HasExceptionEvent())
	}
	if !sp.Events[0].Exception || sp.Events[0].EpochNanos != 1_000_000_500 {
		t.Errorf("event = %+v", sp.Events[0])
	}
	if sp.DurationMs() != 250 {
		t.Errorf("durationMs = %d, want 250", sp.DurationMs())
	}
}

func TestDecodesLogWithTraceCorrelationAndObservedTimeFallback(t *testing.T) {
	logs := telemetry.DecodeLogs(fxLogsRequest(t, "my-service", "repo-1", "ws-1", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "it broke", traceIDA), 42)
	if len(logs) != 1 {
		t.Fatalf("logs = %d", len(logs))
	}
	lg := logs[0]
	if lg.Body != "it broke" || lg.SeverityNumber != 17 || lg.SeverityText != "ERROR" || !lg.IsError() || !lg.IsWarnOrWorse() {
		t.Errorf("log = %+v", lg)
	}
	if lg.TraceID != traceIDA || !lg.HasTrace() || lg.SpanID != "" || lg.ServiceName != "my-service" || lg.EpochNanos != 1_000_000_000 {
		t.Errorf("log = %+v", lg)
	}

	observedOnly := &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: fxResource("svc", "r", "w"),
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			ObservedTimeUnixNano: 777,
			Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "late"}},
		}}}},
	}}}
	got := telemetry.DecodeLogs(observedOnly, 1)[0]
	if got.EpochNanos != 777 {
		t.Errorf("epochNanos = %d, want the observed time 777", got.EpochNanos)
	}
	if got.HasTrace() || got.IsWarnOrWorse() {
		t.Errorf("a bare record has no trace and no severity: %+v", got)
	}
}

func TestDecodesGaugeAndMonotonicSum(t *testing.T) {
	points := telemetry.DecodeMetrics(fxGaugeAndCounter("my-service", "repo-1", "ws-1", 12.5, 300), 42)
	if len(points) != 2 {
		t.Fatalf("points = %d", len(points))
	}
	gauge, counter := points[0], points[1]
	if gauge.Name != "jvm.memory.used" || gauge.Type != "GAUGE" || gauge.Unit != "By" || gauge.Value != 12.5 || gauge.Attributes["pool"] != "heap" {
		t.Errorf("gauge = %+v", gauge)
	}
	if gauge.Temporality != nil || gauge.Histogram != nil {
		t.Errorf("a gauge has no temporality and no histogram: %+v", gauge)
	}
	if counter.Name != "http.server.requests" || counter.Type != "COUNTER" || counter.Value != 300 {
		t.Errorf("counter = %+v", counter)
	}
	if counter.Temporality != nil {
		t.Errorf("an unspecified temporality decodes to nil, got %q", *counter.Temporality)
	}
	if gauge.ServiceName != "my-service" || gauge.ReceivedAtMillis != 42 || gauge.Metadata != nil {
		t.Errorf("gauge envelope = %+v", gauge)
	}
}

func TestTypesASumByItsFlagsAndCarriesItsTemporality(t *testing.T) {
	queueDepth := &metricspb.Metric{Name: "queue.depth", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
		AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
		DataPoints:             []*metricspb.NumberDataPoint{{TimeUnixNano: 5, Value: &metricspb.NumberDataPoint_AsInt{AsInt: -3}}},
	}}}
	requests := &metricspb.Metric{Name: "requests", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
		IsMonotonic:            true,
		AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
		DataPoints:             []*metricspb.NumberDataPoint{{TimeUnixNano: 5, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 7.5}}},
	}}}
	points := telemetry.DecodeMetrics(fxMetricsRequest("svc", "r", "w", queueDepth, requests), 1)
	if len(points) != 2 {
		t.Fatalf("points = %d", len(points))
	}
	if p := points[0]; p.Type != "UP_DOWN_COUNTER" || *p.Temporality != "CUMULATIVE" || p.Value != -3 || p.EpochNanos != 5 {
		t.Errorf("queue.depth = %+v", p)
	}
	if p := points[1]; p.Type != "COUNTER" || *p.Temporality != "DELTA" || p.Value != 7.5 {
		t.Errorf("requests = %+v", p)
	}
}

func TestKeepsAnExplicitHistogramAsSent(t *testing.T) {
	points := telemetry.DecodeMetrics(fxMetricsRequest("svc", "r", "w", fxLatencyHistogram("/work", 9_000, 1, 2, 3, 4)), 1)
	if len(points) != 1 {
		t.Fatalf("points = %d", len(points))
	}
	p := points[0]
	if p.Name != "http.server.request.duration" || p.Type != "HISTOGRAM" || *p.Temporality != "CUMULATIVE" || p.EpochNanos != 9_000 || p.Attributes["http.route"] != "/work" {
		t.Errorf("point = %+v", p)
	}
	h := p.Histogram
	if h.Count != 10 || math.Abs(*h.Sum-2.0) > 1e-9 || *h.Min != 0.05 || *h.Max != 2.0 {
		t.Errorf("histogram = %+v", h)
	}
	if !reflect.DeepEqual(h.Bounds, []float64{0.1, 0.5, 1.0}) || !reflect.DeepEqual(h.Counts, []int64{1, 2, 3, 4}) {
		t.Errorf("bounds/counts = %v / %v", h.Bounds, h.Counts)
	}
	if h.Scale != nil || h.Positive != nil || h.ZeroCount != nil {
		t.Errorf("an explicit histogram has no exponential fields: %+v", h)
	}
	if math.Abs(p.Value-0.2) > 1e-9 {
		t.Errorf("a histogram's value is its mean: %v", p.Value)
	}
}

func TestAHistogramWithoutSumMinOrMaxSaysSoRatherThanZero(t *testing.T) {
	bare := &metricspb.Metric{Name: "latency", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
		AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
		DataPoints:             []*metricspb.HistogramDataPoint{{Count: 2, BucketCounts: []uint64{2}}},
	}}}
	p := telemetry.DecodeMetrics(fxMetricsRequest("svc", "r", "w", bare), 1)[0]
	if *p.Temporality != "DELTA" || p.Histogram.Count != 2 {
		t.Errorf("point = %+v", p)
	}
	if p.Histogram.Sum != nil || p.Histogram.Min != nil || p.Histogram.Max != nil {
		t.Errorf("absent sum/min/max must stay nil: %+v", p.Histogram)
	}
	if p.Histogram.Bounds == nil || len(p.Histogram.Bounds) != 0 {
		t.Errorf("bounds = %#v, want an empty, non-nil list", p.Histogram.Bounds)
	}
	if p.Value != 0 {
		t.Errorf("value = %v, want 0 without a sum", p.Value)
	}
}

func TestKeepsAnExponentialHistogramAsSent(t *testing.T) {
	sum, mn, mx := 35.0, 0.0, 12.0
	exponential := &metricspb.Metric{Name: "rpc.duration", Unit: "ms", Data: &metricspb.Metric_ExponentialHistogram{
		ExponentialHistogram: &metricspb.ExponentialHistogram{
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
			DataPoints: []*metricspb.ExponentialHistogramDataPoint{{
				TimeUnixNano: 11, Scale: 3, ZeroCount: 1, Count: 7, Sum: &sum, Min: &mn, Max: &mx,
				Positive: &metricspb.ExponentialHistogramDataPoint_Buckets{Offset: -2, BucketCounts: []uint64{2, 3}},
				Negative: &metricspb.ExponentialHistogramDataPoint_Buckets{Offset: 4, BucketCounts: []uint64{1}},
			}},
		},
	}}
	p := telemetry.DecodeMetrics(fxMetricsRequest("svc", "r", "w", exponential), 1)[0]
	if p.Type != "EXPONENTIAL_HISTOGRAM" || *p.Temporality != "DELTA" || p.Unit != "ms" {
		t.Errorf("point = %+v", p)
	}
	h := p.Histogram
	if h.Count != 7 || *h.Sum != 35 || *h.Min != 0 || *h.Max != 12 || *h.Scale != 3 || *h.ZeroCount != 1 {
		t.Errorf("histogram = %+v", h)
	}
	if !reflect.DeepEqual(*h.Positive, telemetry.ExponentialBuckets{Offset: -2, Counts: []int64{2, 3}}) {
		t.Errorf("positive = %+v", *h.Positive)
	}
	if !reflect.DeepEqual(*h.Negative, telemetry.ExponentialBuckets{Offset: 4, Counts: []int64{1}}) {
		t.Errorf("negative = %+v", *h.Negative)
	}
	if h.Bounds != nil {
		t.Errorf("an exponential histogram has no bounds: %v", h.Bounds)
	}
	if p.Value != 5 {
		t.Errorf("value = %v, want the mean 5", p.Value)
	}
}

func TestAnExponentialHistogramWithoutBucketsReportsEmptySides(t *testing.T) {
	m := &metricspb.Metric{Name: "x", Data: &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
		DataPoints: []*metricspb.ExponentialHistogramDataPoint{{Count: 0}},
	}}}
	p := telemetry.DecodeMetrics(fxMetricsRequest("svc", "", "", m), 1)[0]
	empty := telemetry.ExponentialBuckets{Offset: 0, Counts: []int64{}}
	if !reflect.DeepEqual(*p.Histogram.Positive, empty) || !reflect.DeepEqual(*p.Histogram.Negative, empty) {
		t.Errorf("sides = %+v / %+v", p.Histogram.Positive, p.Histogram.Negative)
	}
	if p.Temporality != nil {
		t.Errorf("temporality = %v, want nil", *p.Temporality)
	}
}

func TestDropsSummariesAndEmptyMetrics(t *testing.T) {
	sum := 2.0
	summary := &metricspb.Metric{Name: "gc.pause", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{
		DataPoints: []*metricspb.SummaryDataPoint{{Count: 1, Sum: sum}},
	}}}
	empty := &metricspb.Metric{Name: "no.data"}
	if got := telemetry.DecodeMetrics(fxMetricsRequest("svc", "r", "w", summary, empty), 1); len(got) != 0 {
		t.Errorf("points = %+v, want none", got)
	}
}

func TestAGaugePointWithNoValueIsZero(t *testing.T) {
	m := &metricspb.Metric{Name: "g", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
		DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: 1}},
	}}}
	if p := telemetry.DecodeMetrics(fxMetricsRequest("svc", "", "", m), 1)[0]; p.Value != 0 {
		t.Errorf("value = %v", p.Value)
	}
}

func TestDecodeKeepsOnlyQitsMetadata(t *testing.T) {
	m := &metricspb.Metric{
		Name: "g",
		Metadata: []*commonpb.KeyValue{
			fxAttr("qits.series-limit", "5"),
			fxAttr("other", "dropped"),
		},
		Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: 1}}}},
	}
	p := telemetry.DecodeMetrics(fxMetricsRequest("svc", "", "", m), 1)[0]
	if !reflect.DeepEqual(p.Metadata, map[string]string{"qits.series-limit": "5"}) {
		t.Errorf("metadata = %v", p.Metadata)
	}
}

func TestDecodeNilRequestsYieldNothing(t *testing.T) {
	if telemetry.DecodeSpans(nil, 1) != nil || telemetry.DecodeLogs(nil, 1) != nil || telemetry.DecodeMetrics(nil, 1) != nil {
		t.Error("a nil request must decode to nil")
	}
}

func TestFlattensEveryAttributeValueType(t *testing.T) {
	sv := func(s string) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
	}
	iv := func(i int64) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: i}}
	}
	cases := []struct {
		name string
		v    *commonpb.AnyValue
		want string
	}{
		{"nil", nil, ""},
		{"unset", &commonpb.AnyValue{}, ""},
		{"string", sv("text"), "text"},
		{"bool", &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}, "true"},
		{"int", iv(-42), "-42"},
		{"double", &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 1.5}}, "1.5"},
		{"bytes", &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte("hi")}}, "aGk="},
		{"array", &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{iv(1), sv("two")}}}}, "[1,two]"},
		{"empty array", &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{}}}, "[]"},
		{"kvlist", &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
			{Key: "a", Value: iv(1)}, {Key: "b", Value: sv("x")},
		}}}}, "{a=1,b=x}"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
				Resource: fxResource("svc", "r", "w"),
				ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
					TimeUnixNano: 1,
					Body:         c.v,
					Attributes:   []*commonpb.KeyValue{{Key: "attr", Value: c.v}},
				}}}},
			}}}
			lg := telemetry.DecodeLogs(req, 1)[0]
			if lg.Body != c.want || lg.Attributes["attr"] != c.want {
				t.Errorf("body=%q attr=%q, want %q", lg.Body, lg.Attributes["attr"], c.want)
			}
		})
	}
}

func TestDecodeSpanWithParentAndNoResource(t *testing.T) {
	sp := fxSpan(t, traceIDA, spanIDB, "child", 1, 2)
	sp.ParentSpanId = hexBytes(t, spanIDA)
	req := &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{sp}}},
	}}}
	got := telemetry.DecodeSpans(req, 1)[0]
	if got.ParentSpanID != spanIDA || got.ServiceName != "" || got.ScopeName != "" || got.Status != "UNSET" {
		t.Errorf("span = %+v", got)
	}
	if len(got.ResourceAttributes) != 0 || got.Events == nil || len(got.Events) != 0 {
		t.Errorf("empty resource and events must decode empty, not nil: %+v", got)
	}
	if telemetry.KeyFor(got.ResourceAttributes) != telemetry.UnscopedKey {
		t.Errorf("key = %q", telemetry.KeyFor(got.ResourceAttributes))
	}
}

func TestGunzipIfNeeded(t *testing.T) {
	plain := []byte("plain body")
	if got, err := telemetry.GunzipIfNeeded(plain, 100); err != nil || string(got) != "plain body" {
		t.Errorf("plain: %q %v", got, err)
	}
	if got, err := telemetry.GunzipIfNeeded([]byte{0x1f}, 100); err != nil || len(got) != 1 {
		t.Errorf("one byte: %v %v", got, err)
	}
	zipped := gzipBytes(t, []byte(strings.Repeat("a", 64)))
	if got, err := telemetry.GunzipIfNeeded(zipped, 64); err != nil || len(got) != 64 {
		t.Errorf("exactly at the cap: %d %v", len(got), err)
	}
	if got, err := telemetry.GunzipIfNeeded(zipped, 0); err != nil || len(got) != 64 {
		t.Errorf("no cap falls back to the default: %d %v", len(got), err)
	}
	if _, err := telemetry.GunzipIfNeeded(zipped, 63); !errors.Is(err, telemetry.ErrPayloadTooLarge) || !strings.Contains(err.Error(), "exceeds the 63 byte limit") {
		t.Errorf("over the cap: %v", err)
	}
	if _, err := telemetry.GunzipIfNeeded([]byte{0x1f, 0x8b, 0x00}, 100); !errors.Is(err, telemetry.ErrBadRequest) {
		t.Errorf("corrupt header: %v", err)
	}
	truncated := zipped[:len(zipped)-6]
	if _, err := telemetry.GunzipIfNeeded(truncated, 100); !errors.Is(err, telemetry.ErrBadRequest) {
		t.Errorf("truncated stream: %v", err)
	}
}

func TestIsJSONContentType(t *testing.T) {
	cases := map[string]bool{
		"application/json":                 true,
		" Application/JSON; charset=utf-8": true,
		"application/vnd.otlp+json":        true,
		"application/x-protobuf":           false,
		"":                                 false,
		"text/plain":                       false,
	}
	for ct, want := range cases {
		if got := telemetry.IsJSONContentType(ct); got != want {
			t.Errorf("IsJSONContentType(%q) = %v, want %v", ct, got, want)
		}
	}
}

func TestParseRequestsAcceptProtobufJSONAndGzip(t *testing.T) {
	traces := fxOkTraceRequest(t, "svc", "", "", traceIDA, spanIDA)
	logs := fxLogsRequest(t, "svc", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "hi", "")
	metrics := fxGaugeAndCounter("svc", "", "", 1, 2)

	type parser func(body []byte, ct string) (proto.Message, error)
	cases := []struct {
		name  string
		msg   proto.Message
		parse parser
	}{
		{"traces", traces, func(b []byte, ct string) (proto.Message, error) { return telemetry.ParseTraceRequest(b, ct, 1<<20) }},
		{"logs", logs, func(b []byte, ct string) (proto.Message, error) { return telemetry.ParseLogsRequest(b, ct, 1<<20) }},
		{"metrics", metrics, func(b []byte, ct string) (proto.Message, error) { return telemetry.ParseMetricsRequest(b, ct, 1<<20) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			pb, _ := proto.Marshal(c.msg)
			js, _ := protojson.Marshal(c.msg)
			for label, in := range map[string]struct {
				body []byte
				ct   string
			}{
				"protobuf":      {pb, "application/x-protobuf"},
				"gzip protobuf": {gzipBytes(t, pb), "application/x-protobuf"},
				"json":          {js, "application/json"},
				"gzip json":     {gzipBytes(t, js), "application/json; charset=utf-8"},
			} {
				got, err := c.parse(in.body, in.ct)
				if err != nil {
					t.Fatalf("%s: %v", label, err)
				}
				if !proto.Equal(got, c.msg) {
					t.Errorf("%s: parsed %v", label, got)
				}
			}
			// A blank JSON body is an empty export, not an error.
			if got, err := c.parse([]byte("  "), "application/json"); err != nil || proto.Size(got) != 0 {
				t.Errorf("blank JSON: %v %v", got, err)
			}
			// Malformed input is a 400; an oversized inflated body a 413.
			if _, err := c.parse([]byte{0xff, 0xff, 0xff}, "application/x-protobuf"); !errors.Is(err, telemetry.ErrBadRequest) {
				t.Errorf("malformed protobuf: %v", err)
			}
			if _, err := c.parse([]byte("{not json"), "application/json"); !errors.Is(err, telemetry.ErrBadRequest) {
				t.Errorf("malformed JSON: %v", err)
			}
			if _, err := c.parse([]byte{0x1f, 0x8b, 0x00}, "application/x-protobuf"); !errors.Is(err, telemetry.ErrBadRequest) {
				t.Errorf("corrupt gzip: %v", err)
			}
		})
	}
	big := gzipBytes(t, make([]byte, 2048))
	if _, err := telemetry.ParseTraceRequest(big, "", 1024); !errors.Is(err, telemetry.ErrPayloadTooLarge) {
		t.Errorf("traces over the cap: %v", err)
	}
	if _, err := telemetry.ParseLogsRequest(big, "", 1024); !errors.Is(err, telemetry.ErrPayloadTooLarge) {
		t.Errorf("logs over the cap: %v", err)
	}
	if _, err := telemetry.ParseMetricsRequest(big, "", 1024); !errors.Is(err, telemetry.ErrPayloadTooLarge) {
		t.Errorf("metrics over the cap: %v", err)
	}
}
