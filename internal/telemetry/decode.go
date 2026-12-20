package telemetry

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrBadRequest indicates malformed OTLP or query input (HTTP 400).
	ErrBadRequest = errors.New("bad request")
	// ErrPayloadTooLarge indicates an OTLP body or inflated gzip payload over the cap (HTTP 413).
	ErrPayloadTooLarge = errors.New("payload too large")
)

var unmarshalJSON = protojson.UnmarshalOptions{DiscardUnknown: true}

// GunzipIfNeeded detects gzip by magic bytes (0x1f 0x8b) and inflates up to
// maxBytes, returning ErrPayloadTooLarge if exceeded or ErrBadRequest on corruption.
func GunzipIfNeeded(body []byte, maxBytes int64) ([]byte, error) {
	if len(body) < 2 || body[0] != 0x1f || body[1] != 0x8b {
		return body, nil
	}
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: Malformed gzip payload", ErrBadRequest)
	}
	defer gz.Close()

	if maxBytes <= 0 {
		maxBytes = 64 * 1024 * 1024
	}
	limited := io.LimitReader(gz, maxBytes+1)
	out, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("%w: Malformed gzip payload", ErrBadRequest)
	}
	if int64(len(out)) > maxBytes {
		return nil, fmt.Errorf("%w: Decompressed OTLP payload exceeds the %d byte limit", ErrPayloadTooLarge, maxBytes)
	}
	return out, nil
}

// IsJSONContentType reports whether contentType selects OTLP/JSON rather than OTLP/protobuf.
func IsJSONContentType(contentType string) bool {
	ct := strings.ToLower(strings.TrimSpace(contentType))
	if idx := strings.IndexByte(ct, ';'); idx >= 0 {
		ct = strings.TrimSpace(ct[:idx])
	}
	return ct == "application/json" || strings.HasSuffix(ct, "+json")
}

// ParseTraceRequest parses an OTLP ExportTraceServiceRequest (protobuf or JSON, plain or gzip).
func ParseTraceRequest(body []byte, contentType string, maxBytes int64) (*coltracepb.ExportTraceServiceRequest, error) {
	raw, err := GunzipIfNeeded(body, maxBytes)
	if err != nil {
		return nil, err
	}
	req := &coltracepb.ExportTraceServiceRequest{}
	if err := unmarshalOTLP(raw, contentType, req); err != nil {
		return nil, fmt.Errorf("%w: Malformed OTLP protobuf payload", ErrBadRequest)
	}
	return req, nil
}

// ParseLogsRequest parses an OTLP ExportLogsServiceRequest (protobuf or JSON, plain or gzip).
func ParseLogsRequest(body []byte, contentType string, maxBytes int64) (*collogspb.ExportLogsServiceRequest, error) {
	raw, err := GunzipIfNeeded(body, maxBytes)
	if err != nil {
		return nil, err
	}
	req := &collogspb.ExportLogsServiceRequest{}
	if err := unmarshalOTLP(raw, contentType, req); err != nil {
		return nil, fmt.Errorf("%w: Malformed OTLP protobuf payload", ErrBadRequest)
	}
	return req, nil
}

// ParseMetricsRequest parses an OTLP ExportMetricsServiceRequest (protobuf or JSON, plain or gzip).
func ParseMetricsRequest(body []byte, contentType string, maxBytes int64) (*colmetricspb.ExportMetricsServiceRequest, error) {
	raw, err := GunzipIfNeeded(body, maxBytes)
	if err != nil {
		return nil, err
	}
	req := &colmetricspb.ExportMetricsServiceRequest{}
	if err := unmarshalOTLP(raw, contentType, req); err != nil {
		return nil, fmt.Errorf("%w: Malformed OTLP protobuf payload", ErrBadRequest)
	}
	return req, nil
}

func unmarshalOTLP(raw []byte, contentType string, msg proto.Message) error {
	if IsJSONContentType(contentType) {
		if len(bytes.TrimSpace(raw)) == 0 {
			return nil
		}
		return unmarshalJSON.Unmarshal(raw, msg)
	}
	return proto.Unmarshal(raw, msg)
}

// DecodeSpans converts an ExportTraceServiceRequest into slim StoredSpan records.
func DecodeSpans(req *coltracepb.ExportTraceServiceRequest, receivedAtMillis int64) []StoredSpan {
	if req == nil {
		return nil
	}
	var out []StoredSpan
	for _, rs := range req.GetResourceSpans() {
		resAttrs := flattenAttributes(rs.GetResource().GetAttributes())
		svc := resAttrs[ServiceNameAttribute]
		for _, ss := range rs.GetScopeSpans() {
			scopeName := ss.GetScope().GetName()
			for _, sp := range ss.GetSpans() {
				out = append(out, StoredSpan{
					TraceID:            hexID(sp.GetTraceId()),
					SpanID:             hexID(sp.GetSpanId()),
					ParentSpanID:       hexID(sp.GetParentSpanId()),
					ServiceName:        svc,
					ScopeName:          scopeName,
					Name:               sp.GetName(),
					Kind:               strings.TrimPrefix(sp.GetKind().String(), "SPAN_KIND_"),
					StartEpochNanos:    int64(sp.GetStartTimeUnixNano()),
					EndEpochNanos:      int64(sp.GetEndTimeUnixNano()),
					Status:             strings.TrimPrefix(sp.GetStatus().GetCode().String(), "STATUS_CODE_"),
					StatusMessage:      sp.GetStatus().GetMessage(),
					Attributes:         flattenAttributes(sp.GetAttributes()),
					Events:             decodeEvents(sp.GetEvents()),
					ResourceAttributes: resAttrs,
					ReceivedAtMillis:   receivedAtMillis,
				})
			}
		}
	}
	return out
}

// DecodeLogs converts an ExportLogsServiceRequest into slim StoredLog records.
func DecodeLogs(req *collogspb.ExportLogsServiceRequest, receivedAtMillis int64) []StoredLog {
	if req == nil {
		return nil
	}
	var out []StoredLog
	for _, rl := range req.GetResourceLogs() {
		resAttrs := flattenAttributes(rl.GetResource().GetAttributes())
		svc := resAttrs[ServiceNameAttribute]
		for _, sl := range rl.GetScopeLogs() {
			for _, lr := range sl.GetLogRecords() {
				epochNanos := int64(lr.GetTimeUnixNano())
				if epochNanos == 0 {
					epochNanos = int64(lr.GetObservedTimeUnixNano())
				}
				out = append(out, StoredLog{
					EpochNanos:         epochNanos,
					SeverityNumber:     int32(lr.GetSeverityNumber()),
					SeverityText:       lr.GetSeverityText(),
					Body:               flattenAnyValue(lr.GetBody()),
					TraceID:            hexID(lr.GetTraceId()),
					SpanID:             hexID(lr.GetSpanId()),
					ServiceName:        svc,
					Attributes:         flattenAttributes(lr.GetAttributes()),
					ResourceAttributes: resAttrs,
					ReceivedAtMillis:   receivedAtMillis,
				})
			}
		}
	}
	return out
}

// DecodeMetrics converts an ExportMetricsServiceRequest into slim MetricPoint records.
func DecodeMetrics(req *colmetricspb.ExportMetricsServiceRequest, receivedAtMillis int64) []MetricPoint {
	if req == nil {
		return nil
	}
	var out []MetricPoint
	for _, rm := range req.GetResourceMetrics() {
		resAttrs := flattenAttributes(rm.GetResource().GetAttributes())
		svc := resAttrs[ServiceNameAttribute]
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				metadata := qitsMetadata(m.GetMetadata())
				add := func(typ string, temp *string, val float64, epoch uint64, attrs []*commonpb.KeyValue, hist *HistogramData) {
					out = append(out, MetricPoint{
						Name:               m.GetName(),
						Description:        m.GetDescription(),
						Unit:               m.GetUnit(),
						Type:               typ,
						Temporality:        temp,
						Value:              val,
						EpochNanos:         int64(epoch),
						Attributes:         flattenAttributes(attrs),
						ServiceName:        svc,
						ResourceAttributes: resAttrs,
						ReceivedAtMillis:   receivedAtMillis,
						Histogram:          hist,
						Metadata:           metadata,
					})
				}
				switch data := m.Data.(type) {
				case *metricspb.Metric_Gauge:
					for _, pt := range data.Gauge.GetDataPoints() {
						add("GAUGE", nil, numberValue(pt), pt.GetTimeUnixNano(), pt.GetAttributes(), nil)
					}
				case *metricspb.Metric_Sum:
					typ := "UP_DOWN_COUNTER"
					if data.Sum.GetIsMonotonic() {
						typ = "COUNTER"
					}
					temp := decodeTemporality(data.Sum.GetAggregationTemporality())
					for _, pt := range data.Sum.GetDataPoints() {
						add(typ, temp, numberValue(pt), pt.GetTimeUnixNano(), pt.GetAttributes(), nil)
					}
				case *metricspb.Metric_Histogram:
					temp := decodeTemporality(data.Histogram.GetAggregationTemporality())
					for _, pt := range data.Histogram.GetDataPoints() {
						bounds := append([]float64{}, pt.GetExplicitBounds()...)
						if bounds == nil {
							bounds = []float64{}
						}
						counts := make([]int64, len(pt.GetBucketCounts()))
						for i, c := range pt.GetBucketCounts() {
							counts[i] = int64(c)
						}
						hd := &HistogramData{
							Count:  int64(pt.GetCount()),
							Sum:    optFloat64(pt.Sum),
							Min:    optFloat64(pt.Min),
							Max:    optFloat64(pt.Max),
							Bounds: bounds,
							Counts: counts,
						}
						add("HISTOGRAM", temp, hd.Mean(), pt.GetTimeUnixNano(), pt.GetAttributes(), hd)
					}
				case *metricspb.Metric_ExponentialHistogram:
					temp := decodeTemporality(data.ExponentialHistogram.GetAggregationTemporality())
					for _, pt := range data.ExponentialHistogram.GetDataPoints() {
						scale := pt.GetScale()
						zc := int64(pt.GetZeroCount())
						hd := &HistogramData{
							Count:     int64(pt.GetCount()),
							Sum:       optFloat64(pt.Sum),
							Min:       optFloat64(pt.Min),
							Max:       optFloat64(pt.Max),
							Scale:     &scale,
							ZeroCount: &zc,
							Positive:  decodeExpBuckets(pt.GetPositive()),
							Negative:  decodeExpBuckets(pt.GetNegative()),
						}
						add("EXPONENTIAL_HISTOGRAM", temp, hd.Mean(), pt.GetTimeUnixNano(), pt.GetAttributes(), hd)
					}
				default:
					// Summary and empty metrics are dropped.
				}
			}
		}
	}
	return out
}

func numberValue(pt *metricspb.NumberDataPoint) float64 {
	switch v := pt.Value.(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble
	case *metricspb.NumberDataPoint_AsInt:
		return float64(v.AsInt)
	default:
		return 0
	}
}

func optFloat64(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func decodeTemporality(t metricspb.AggregationTemporality) *string {
	switch t {
	case metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA:
		s := "DELTA"
		return &s
	case metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE:
		s := "CUMULATIVE"
		return &s
	default:
		return nil
	}
}

func decodeExpBuckets(b *metricspb.ExponentialHistogramDataPoint_Buckets) *ExponentialBuckets {
	if b == nil {
		return &ExponentialBuckets{Offset: 0, Counts: []int64{}}
	}
	counts := make([]int64, len(b.GetBucketCounts()))
	for i, c := range b.GetBucketCounts() {
		counts[i] = int64(c)
	}
	return &ExponentialBuckets{
		Offset: b.GetOffset(),
		Counts: counts,
	}
}

func decodeEvents(events []*tracepb.Span_Event) []SpanEvent {
	out := make([]SpanEvent, 0, len(events))
	for _, e := range events {
		out = append(out, NewSpanEvent(e.GetName(), int64(e.GetTimeUnixNano()), flattenAttributes(e.GetAttributes())))
	}
	return out
}

func flattenAttributes(attrs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		out[kv.GetKey()] = flattenAnyValue(kv.GetValue())
	}
	return out
}

func flattenAnyValue(v *commonpb.AnyValue) string {
	if v == nil {
		return ""
	}
	switch val := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return val.StringValue
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(val.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(val.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(val.DoubleValue, 'g', -1, 64)
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(val.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		parts := make([]string, len(val.ArrayValue.GetValues()))
		for i, item := range val.ArrayValue.GetValues() {
			parts[i] = flattenAnyValue(item)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case *commonpb.AnyValue_KvlistValue:
		parts := make([]string, len(val.KvlistValue.GetValues()))
		for i, item := range val.KvlistValue.GetValues() {
			parts[i] = item.GetKey() + "=" + flattenAnyValue(item.GetValue())
		}
		return "{" + strings.Join(parts, ",") + "}"
	default:
		return ""
	}
}

func hexID(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return hex.EncodeToString(b)
}
