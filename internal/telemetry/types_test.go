package telemetry_test

import (
	"encoding/json"
	"reflect"
	"testing"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// The record helpers, the bucket key, the wire DTO converters and the size estimator.

func TestExceptionEventAndErrorHelpers(t *testing.T) {
	errSpan := telemetry.StoredSpan{
		StartEpochNanos: 0, EndEpochNanos: 2_000_000, Status: "ERROR",
		Events: []telemetry.SpanEvent{telemetry.NewSpanEvent("exception", 1, map[string]string{"exception.type": "X"})},
	}
	if !errSpan.IsError() || !errSpan.HasExceptionEvent() || errSpan.DurationMs() != 2 {
		t.Errorf("error span helpers: %v %v %d", errSpan.IsError(), errSpan.HasExceptionEvent(), errSpan.DurationMs())
	}
	// An event decoded from storage carries only its name.
	byName := telemetry.StoredSpan{Status: "OK", Events: []telemetry.SpanEvent{{Name: "exception"}}}
	if byName.IsError() || !byName.HasExceptionEvent() {
		t.Error("an event named exception is an exception event even without the flag")
	}
	if (telemetry.StoredSpan{Events: []telemetry.SpanEvent{telemetry.NewSpanEvent("log", 1, nil)}}).HasExceptionEvent() {
		t.Error("a log event is not an exception")
	}
	if ev := telemetry.NewSpanEvent("x", 1, nil); ev.Attributes == nil || ev.Exception {
		t.Errorf("NewSpanEvent nil attrs: %+v", ev)
	}
	if !(telemetry.StoredLog{SeverityNumber: 17}).IsError() || (telemetry.StoredLog{SeverityNumber: 16}).IsError() {
		t.Error("ERROR starts at 17")
	}
	if !(telemetry.StoredLog{SeverityNumber: 13}).IsWarnOrWorse() || (telemetry.StoredLog{SeverityNumber: 12}).IsWarnOrWorse() {
		t.Error("WARN starts at 13")
	}
}

func TestHistogramMean(t *testing.T) {
	sum := 10.0
	cases := []struct {
		h    telemetry.HistogramData
		want float64
	}{
		{telemetry.HistogramData{Count: 4, Sum: &sum}, 2.5},
		{telemetry.HistogramData{Count: 0, Sum: &sum}, 0},
		{telemetry.HistogramData{Count: 4}, 0},
	}
	for _, c := range cases {
		if got := c.h.Mean(); got != c.want {
			t.Errorf("Mean(%+v) = %v, want %v", c.h, got, c.want)
		}
	}
}

func TestSeriesKeyIsTheNameAndTheSortedAttributes(t *testing.T) {
	if got := (telemetry.MetricPoint{Name: "m"}).SeriesKey(); got != "m" {
		t.Errorf("no attributes: %q", got)
	}
	got := (telemetry.MetricPoint{Name: "m", Attributes: map[string]string{"b": "2", "a": "1"}}).SeriesKey()
	if got != "m|a=1|b=2" {
		t.Errorf("sorted attributes: %q", got)
	}
}

// Ported from TelemetryStoreTest's bucketing scenarios: the qits pair wins, then service.name, then _unscoped.
func TestKeyForBucketsByPairThenServiceThenUnscoped(t *testing.T) {
	cases := []struct {
		name  string
		attrs map[string]string
		want  string
	}{
		{"pair wins over service", map[string]string{"service.name": "svc", "qits.repository.id": "repo", "qits.workspace.id": "wt"}, "repo/wt"},
		{"pair is trimmed", map[string]string{"qits.repository.id": " repo ", "qits.workspace.id": " wt "}, "repo/wt"},
		{"half a pair falls back to service", map[string]string{"service.name": "qits-ci", "qits.repository.id": "repo"}, "_service/qits-ci"},
		{"service name", map[string]string{"service.name": "qits-ci"}, "_service/qits-ci"},
		{"blank service is unscoped", map[string]string{"service.name": " "}, telemetry.UnscopedKey},
		{"nothing is unscoped", map[string]string{}, telemetry.UnscopedKey},
		{"nil is unscoped", nil, telemetry.UnscopedKey},
	}
	for _, c := range cases {
		if got := telemetry.KeyFor(c.attrs); got != c.want {
			t.Errorf("%s: KeyFor = %q, want %q", c.name, got, c.want)
		}
	}
	for key, want := range map[string]bool{"repo/wt": true, "_service/qits-ci": false, telemetry.UnscopedKey: false, "noslash": false} {
		if got := telemetry.IsWorkspaceSource(key); got != want {
			t.Errorf("IsWorkspaceSource(%q) = %v", key, got)
		}
	}
}

func TestDtoConvertersNeverEmitNullMaps(t *testing.T) {
	sp := telemetry.SpanDtoOf(telemetry.StoredSpan{TraceID: "t", StartEpochNanos: 0, EndEpochNanos: 5_000_000})
	if sp.Attributes == nil || sp.ResourceAttributes == nil || sp.Events == nil || sp.DurationMs != 5 || sp.TraceID != "t" {
		t.Errorf("span dto = %+v", sp)
	}
	lg := telemetry.LogDtoOf(telemetry.StoredLog{Body: "b"})
	if lg.Attributes == nil || lg.ResourceAttributes == nil || lg.Source != telemetry.UnscopedKey || lg.Body != "b" {
		t.Errorf("log dto = %+v", lg)
	}
	lg = telemetry.LogDtoOf(telemetry.StoredLog{ResourceAttributes: map[string]string{"service.name": "svc"}, Attributes: map[string]string{"a": "1"}})
	if lg.Source != "_service/svc" || lg.Attributes["a"] != "1" {
		t.Errorf("log dto source = %+v", lg)
	}
	m := telemetry.MetricDtoOf(telemetry.MetricPoint{Name: "g", Value: 1})
	if m.Attributes == nil || m.ResourceAttributes == nil || m.Metadata == nil || m.Count != nil || m.Bounds != nil {
		t.Errorf("metric dto = %+v", m)
	}
	b, _ := json.Marshal(m)
	var wire map[string]any
	_ = json.Unmarshal(b, &wire)
	if _, ok := wire["metadata"].(map[string]any); !ok {
		t.Errorf("metadata must be an object on the wire: %s", b)
	}
}

func histogramFixture() *telemetry.HistogramData {
	sum, mn, mx := 6.0, 1.0, 3.0
	scale := int32(2)
	zc := int64(1)
	return &telemetry.HistogramData{
		Count: 3, Sum: &sum, Min: &mn, Max: &mx,
		Bounds: []float64{1, 2}, Counts: []int64{1, 1, 1},
		Scale: &scale, ZeroCount: &zc,
		Positive: &telemetry.ExponentialBuckets{Offset: 1, Counts: []int64{2}},
		Negative: &telemetry.ExponentialBuckets{Offset: -1, Counts: []int64{}},
	}
}

func TestMetricDtoCarriesTheHistogram(t *testing.T) {
	h := histogramFixture()
	temp := "DELTA"
	dto := telemetry.MetricDtoOf(telemetry.MetricPoint{
		Name: "h", Type: "HISTOGRAM", Temporality: &temp, Value: 2, Histogram: h,
		Attributes: map[string]string{"a": "1"}, ResourceAttributes: map[string]string{"service.name": "s"},
		Metadata: map[string]string{"qits.series-limit": "3"},
	})
	if *dto.Count != 3 || dto.Sum != h.Sum || dto.Min != h.Min || dto.Max != h.Max || dto.Scale != h.Scale || dto.ZeroCount != h.ZeroCount {
		t.Errorf("histogram scalars = %+v", dto)
	}
	if !reflect.DeepEqual(dto.Bounds, h.Bounds) || !reflect.DeepEqual(dto.Counts, h.Counts) || (*telemetry.ExponentialBuckets)(dto.Positive) != h.Positive || (*telemetry.ExponentialBuckets)(dto.Negative) != h.Negative {
		t.Errorf("histogram buckets = %+v", dto)
	}
	if *dto.Temporality != "DELTA" || dto.Metadata["qits.series-limit"] != "3" || dto.Attributes["a"] != "1" {
		t.Errorf("metric dto = %+v", dto)
	}
}

func TestMetricSeriesDtoTakesTheLatestPointsIdentity(t *testing.T) {
	h := histogramFixture()
	temp := "CUMULATIVE"
	older := telemetry.MetricPoint{Name: "h", Description: "old", EpochNanos: 1, Value: 1}
	latest := telemetry.MetricPoint{
		Name: "h", Description: "new", Unit: "s", Type: "HISTOGRAM", Temporality: &temp, ServiceName: "svc",
		EpochNanos: 2, Value: 2, Histogram: h, Metadata: map[string]string{"qits.series-ttl": "1h"},
	}
	dto := telemetry.MetricSeriesDtoOf([]telemetry.MetricPoint{older, latest})
	if dto.Name != "h" || dto.Description != "new" || dto.Unit != "s" || dto.Type != "HISTOGRAM" || *dto.Temporality != "CUMULATIVE" || dto.ServiceName != "svc" {
		t.Errorf("series identity = %+v", dto)
	}
	if dto.Attributes == nil || dto.Metadata["qits.series-ttl"] != "1h" {
		t.Errorf("series maps = %+v", dto)
	}
	if len(dto.Points) != 2 || dto.Points[0].Count != nil || dto.Points[0].Value != 1 || dto.Points[0].EpochNanos != 1 {
		t.Errorf("plain point = %+v", dto.Points[0])
	}
	p := dto.Points[1]
	if *p.Count != 3 || p.Sum != h.Sum || p.Min != h.Min || p.Max != h.Max || p.Scale != h.Scale || p.ZeroCount != h.ZeroCount ||
		!reflect.DeepEqual(p.Bounds, h.Bounds) || !reflect.DeepEqual(p.Counts, h.Counts) || (*telemetry.ExponentialBuckets)(p.Positive) != h.Positive || (*telemetry.ExponentialBuckets)(p.Negative) != h.Negative {
		t.Errorf("histogram point = %+v", p)
	}
	if md := telemetry.MetricSeriesDtoOf([]telemetry.MetricPoint{older}).Metadata; md == nil || len(md) != 0 {
		t.Errorf("no declaration must be {} on the wire, got %#v", md)
	}
}

func TestSizeEstimatorMatchesJavaByteForByte(t *testing.T) {
	const entry = 48
	temp := "DELTA"
	// UTF-16: an ASCII char and a BMP char are 2 bytes, an astral char a surrogate pair (4).
	cases := []struct {
		name      string
		got, want int32
	}{
		{"empty span", telemetry.SpanBytes(telemetry.StoredSpan{}), entry},
		{"ascii trace id", telemetry.SpanBytes(telemetry.StoredSpan{TraceID: "ab"}), entry + 4},
		{"bmp name", telemetry.SpanBytes(telemetry.StoredSpan{Name: "é"}), entry + 2},
		{"astral name", telemetry.SpanBytes(telemetry.StoredSpan{Name: "a😀"}), entry + 6},
		{"span attrs and event", telemetry.SpanBytes(telemetry.StoredSpan{
			Attributes:         map[string]string{"k": "v"},
			ResourceAttributes: map[string]string{"kk": ""},
			Events:             []telemetry.SpanEvent{{Name: "e", Attributes: map[string]string{"x": "yz"}}},
		}), entry + (entry + 4) + (entry + 4) + (entry + 2 + entry + 6)},
		{"empty log", telemetry.LogBytes(telemetry.StoredLog{}), entry},
		{"log", telemetry.LogBytes(telemetry.StoredLog{
			SeverityText: "INFO", Body: "hi", TraceID: "t", SpanID: "s", ServiceName: "svc",
			Attributes: map[string]string{"a": "b"}, ResourceAttributes: map[string]string{},
		}), entry + 8 + 4 + 2 + 2 + 6 + (entry + 4)},
		{"empty metric", telemetry.MetricPointBytes(telemetry.MetricPoint{}), entry},
		{"metric with temporality", telemetry.MetricPointBytes(telemetry.MetricPoint{Name: "m", Temporality: &temp}), entry + 2 + 10},
		{"metric with histogram", telemetry.MetricPointBytes(telemetry.MetricPoint{Histogram: histogramFixture()}),
			entry + (entry + 2*24 + 3*24 + (entry + 1*24) + (entry + 0))},
		{"histogram without buckets", telemetry.MetricPointBytes(telemetry.MetricPoint{Histogram: &telemetry.HistogramData{}}), entry + entry},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("%s: %d bytes, want %d", c.name, c.got, c.want)
		}
	}
}
