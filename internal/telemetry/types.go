// Package telemetry implements OTLP ingestion, quota-driven PostgreSQL
// declarative partition ring storage, in-process load shedding, the query
// engine, and the live WebSocket stream fan-out.
package telemetry

import (
	"sort"
	"strings"
	"time"
)

const (
	// UnscopedKey is the bucket for telemetry with neither qits.* attributes nor service.name.
	UnscopedKey = "_unscoped"
	// ServiceKeyPrefix is the key prefix of per-service.name buckets.
	ServiceKeyPrefix = "_service/"
	// ServiceNameAttribute is the OTel resource attribute for service bucketing.
	ServiceNameAttribute = "service.name"
	// RepositoryAttribute is the OTel resource attribute for workspace repository bucketing.
	RepositoryAttribute = "qits.repository.id"
	// WorkspaceAttribute is the OTel resource attribute for workspace bucketing.
	WorkspaceAttribute = "qits.workspace.id"
	// FingerprintAttribute is stamped by the receiver on every platform ERROR log.
	FingerprintAttribute = "qits.error.fingerprint"

	// SeverityWarn is the start of the OTel WARN band (WARN..WARN4 = 13..16).
	SeverityWarn = 13
	// SeverityError is the start of the OTel ERROR band (ERROR..ERROR4 = 17..20, FATAL = 21..24).
	SeverityError = 17

	// Ring kinds matching telemetry_ring_state.kind.
	KindSpans   = "spans"
	KindLogs    = "logs"
	KindMetrics = "metrics"
)

// SpanEvent represents one OTLP span event.
type SpanEvent struct {
	Name       string            `json:"name"`
	EpochNanos int64             `json:"epochNanos"`
	Attributes map[string]string `json:"attributes"`
	Exception  bool              `json:"exception"`
}

// NewSpanEvent builds a SpanEvent with its Exception flag derived from its name.
func NewSpanEvent(name string, epochNanos int64, attrs map[string]string) SpanEvent {
	if attrs == nil {
		attrs = map[string]string{}
	}
	return SpanEvent{
		Name:       name,
		EpochNanos: epochNanos,
		Attributes: attrs,
		Exception:  name == "exception",
	}
}

// StoredSpan is the decoded span stored in telemetry_spans.
type StoredSpan struct {
	TraceID            string
	SpanID             string
	ParentSpanID       string
	ServiceName        string
	ScopeName          string
	Name               string
	Kind               string
	StartEpochNanos    int64
	EndEpochNanos      int64
	Status             string
	StatusMessage      string
	Attributes         map[string]string
	Events             []SpanEvent
	ResourceAttributes map[string]string
	ReceivedAtMillis   int64
}

// DurationMs returns the span duration in whole milliseconds.
func (s StoredSpan) DurationMs() int64 {
	return (s.EndEpochNanos - s.StartEpochNanos) / 1_000_000
}

// IsError reports whether the span status is ERROR.
func (s StoredSpan) IsError() bool {
	return s.Status == "ERROR"
}

// HasExceptionEvent reports whether any event on the span is an exception event.
func (s StoredSpan) HasExceptionEvent() bool {
	for _, e := range s.Events {
		if e.Exception || e.Name == "exception" {
			return true
		}
	}
	return false
}

// StoredLog is the decoded log record stored in telemetry_logs.
type StoredLog struct {
	EpochNanos         int64
	SeverityNumber     int32
	SeverityText       string
	Body               string
	TraceID            string
	SpanID             string
	ServiceName        string
	Attributes         map[string]string
	ResourceAttributes map[string]string
	ReceivedAtMillis   int64
}

// IsError reports whether the log is ERROR or FATAL (severity >= 17).
func (l StoredLog) IsError() bool {
	return l.SeverityNumber >= SeverityError
}

// IsWarnOrWorse reports whether the log is WARN or worse (severity >= 13).
func (l StoredLog) IsWarnOrWorse() bool {
	return l.SeverityNumber >= SeverityWarn
}

// HasTrace reports whether the log carries a trace ID.
func (l StoredLog) HasTrace() bool {
	return l.TraceID != ""
}

// ExponentialBuckets represents one side (positive or negative) of an OTLP exponential histogram.
type ExponentialBuckets struct {
	Offset int32   `json:"offset"`
	Counts []int64 `json:"counts"`
}

// HistogramData holds either an explicit or an exponential histogram distribution.
type HistogramData struct {
	Count     int64               `json:"count"`
	Sum       *float64            `json:"sum"`
	Min       *float64            `json:"min"`
	Max       *float64            `json:"max"`
	Bounds    []float64           `json:"bounds"`
	Counts    []int64             `json:"counts"`
	Scale     *int32              `json:"scale"`
	ZeroCount *int64              `json:"zeroCount"`
	Positive  *ExponentialBuckets `json:"positive"`
	Negative  *ExponentialBuckets `json:"negative"`
}

// Mean returns sum / count, or 0 when sum is nil or count is 0.
func (h HistogramData) Mean() float64 {
	if h.Sum == nil || h.Count == 0 {
		return 0
	}
	return *h.Sum / float64(h.Count)
}

// MetricPoint is one decoded metric data point stored in telemetry_metrics.
type MetricPoint struct {
	Name               string
	Description        string
	Unit               string
	Type               string
	Temporality        *string
	Value              float64
	EpochNanos         int64
	Attributes         map[string]string
	ServiceName        string
	ResourceAttributes map[string]string
	ReceivedAtMillis   int64
	Histogram          *HistogramData
	// Metadata is the metric's qits.* declaration (OTLP Metric.metadata).
	// It is not stored per point: the ring keeps the newest one per metric.
	Metadata map[string]string
}

// SeriesKey returns the deterministic series identity: metric name + sorted attributes.
func (m MetricPoint) SeriesKey() string {
	if len(m.Attributes) == 0 {
		return m.Name
	}
	keys := make([]string, 0, len(m.Attributes))
	for k := range m.Attributes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(m.Name)
	for _, k := range keys {
		b.WriteByte('|')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(m.Attributes[k])
	}
	return b.String()
}

// KeyFor derives the bucket source key from OTel resource attributes.
func KeyFor(resourceAttrs map[string]string) string {
	repoID := strings.TrimSpace(resourceAttrs[RepositoryAttribute])
	wsID := strings.TrimSpace(resourceAttrs[WorkspaceAttribute])
	if repoID != "" && wsID != "" {
		return repoID + "/" + wsID
	}
	svc := strings.TrimSpace(resourceAttrs[ServiceNameAttribute])
	if svc == "" {
		return UnscopedKey
	}
	return ServiceKeyPrefix + svc
}

// IsWorkspaceSource reports whether sourceKey represents a workspace bucket (<repoId>/<workspaceId>).
func IsWorkspaceSource(sourceKey string) bool {
	return sourceKey != UnscopedKey && !strings.HasPrefix(sourceKey, ServiceKeyPrefix) && strings.Contains(sourceKey, "/")
}

// --- Wire DTOs (matching docs/openapi.yml and golden-masters byte-for-byte) ---

// TelemetrySpanDto is the JSON wire representation of a span.
type TelemetrySpanDto struct {
	TraceID            string            `json:"traceId"`
	SpanID             string            `json:"spanId"`
	ParentSpanID       string            `json:"parentSpanId"`
	ServiceName        string            `json:"serviceName"`
	ScopeName          string            `json:"scopeName"`
	Name               string            `json:"name"`
	Kind               string            `json:"kind"`
	StartEpochNanos    int64             `json:"startEpochNanos"`
	DurationMs         int64             `json:"durationMs"`
	Status             string            `json:"status"`
	StatusMessage      string            `json:"statusMessage"`
	Attributes         map[string]string `json:"attributes"`
	Events             []SpanEvent       `json:"events"`
	ResourceAttributes map[string]string `json:"resourceAttributes"`
}

// SpanDtoOf converts a StoredSpan to its wire DTO.
func SpanDtoOf(s StoredSpan) TelemetrySpanDto {
	attrs := s.Attributes
	if attrs == nil {
		attrs = map[string]string{}
	}
	res := s.ResourceAttributes
	if res == nil {
		res = map[string]string{}
	}
	events := s.Events
	if events == nil {
		events = []SpanEvent{}
	}
	return TelemetrySpanDto{
		TraceID:            s.TraceID,
		SpanID:             s.SpanID,
		ParentSpanID:       s.ParentSpanID,
		ServiceName:        s.ServiceName,
		ScopeName:          s.ScopeName,
		Name:               s.Name,
		Kind:               s.Kind,
		StartEpochNanos:    s.StartEpochNanos,
		DurationMs:         s.DurationMs(),
		Status:             s.Status,
		StatusMessage:      s.StatusMessage,
		Attributes:         attrs,
		Events:             events,
		ResourceAttributes: res,
	}
}

// TelemetryLogDto is the JSON wire representation of a log record.
type TelemetryLogDto struct {
	EpochNanos         int64             `json:"epochNanos"`
	SeverityNumber     int32             `json:"severityNumber"`
	SeverityText       string            `json:"severityText"`
	Body               string            `json:"body"`
	TraceID            string            `json:"traceId"`
	SpanID             string            `json:"spanId"`
	ServiceName        string            `json:"serviceName"`
	Source             string            `json:"source"`
	Attributes         map[string]string `json:"attributes"`
	ResourceAttributes map[string]string `json:"resourceAttributes"`
}

// LogDtoOf converts a StoredLog to its wire DTO.
func LogDtoOf(l StoredLog) TelemetryLogDto {
	attrs := l.Attributes
	if attrs == nil {
		attrs = map[string]string{}
	}
	res := l.ResourceAttributes
	if res == nil {
		res = map[string]string{}
	}
	return TelemetryLogDto{
		EpochNanos:         l.EpochNanos,
		SeverityNumber:     l.SeverityNumber,
		SeverityText:       l.SeverityText,
		Body:               l.Body,
		TraceID:            l.TraceID,
		SpanID:             l.SpanID,
		ServiceName:        l.ServiceName,
		Source:             KeyFor(l.ResourceAttributes),
		Attributes:         attrs,
		ResourceAttributes: res,
	}
}

// TelemetryMetricDto is the JSON wire representation of a metric point.
type TelemetryMetricDto struct {
	Name               string              `json:"name"`
	Description        string              `json:"description"`
	Unit               string              `json:"unit"`
	Type               string              `json:"type"`
	Temporality        *string             `json:"temporality"`
	Value              float64             `json:"value"`
	EpochNanos         int64               `json:"epochNanos"`
	ServiceName        string              `json:"serviceName"`
	Attributes         map[string]string   `json:"attributes"`
	ResourceAttributes map[string]string   `json:"resourceAttributes"`
	Count              *int64              `json:"count"`
	Sum                *float64            `json:"sum"`
	Min                *float64            `json:"min"`
	Max                *float64            `json:"max"`
	Bounds             []float64           `json:"bounds"`
	Counts             []int64             `json:"counts"`
	Scale              *int32              `json:"scale"`
	ZeroCount          *int64              `json:"zeroCount"`
	Positive           *ExponentialBuckets `json:"positive"`
	Negative           *ExponentialBuckets `json:"negative"`
	// Metadata is the metric's newest qits.* declaration; {} when none.
	Metadata map[string]string `json:"metadata"`
}

// metadataOf never returns nil, so the wire always carries an object.
func metadataOf(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// MetricDtoOf converts a MetricPoint to its wire DTO.
func MetricDtoOf(p MetricPoint) TelemetryMetricDto {
	attrs := p.Attributes
	if attrs == nil {
		attrs = map[string]string{}
	}
	res := p.ResourceAttributes
	if res == nil {
		res = map[string]string{}
	}
	dto := TelemetryMetricDto{
		Name:               p.Name,
		Description:        p.Description,
		Unit:               p.Unit,
		Type:               p.Type,
		Temporality:        p.Temporality,
		Value:              p.Value,
		EpochNanos:         p.EpochNanos,
		ServiceName:        p.ServiceName,
		Attributes:         attrs,
		ResourceAttributes: res,
		Metadata:           metadataOf(p.Metadata),
	}
	if h := p.Histogram; h != nil {
		c := h.Count
		dto.Count = &c
		dto.Sum = h.Sum
		dto.Min = h.Min
		dto.Max = h.Max
		dto.Bounds = h.Bounds
		dto.Counts = h.Counts
		dto.Scale = h.Scale
		dto.ZeroCount = h.ZeroCount
		dto.Positive = h.Positive
		dto.Negative = h.Negative
	}
	return dto
}

// TelemetryMetricSeriesPointDto is one point inside TelemetryMetricSeriesDto.
type TelemetryMetricSeriesPointDto struct {
	EpochNanos int64               `json:"epochNanos"`
	Value      float64             `json:"value"`
	Count      *int64              `json:"count"`
	Sum        *float64            `json:"sum"`
	Min        *float64            `json:"min"`
	Max        *float64            `json:"max"`
	Bounds     []float64           `json:"bounds"`
	Counts     []int64             `json:"counts"`
	Scale      *int32              `json:"scale"`
	ZeroCount  *int64              `json:"zeroCount"`
	Positive   *ExponentialBuckets `json:"positive"`
	Negative   *ExponentialBuckets `json:"negative"`
}

// TelemetryMetricSeriesDto is one series returned by listTelemetryMetricSeries.
type TelemetryMetricSeriesDto struct {
	Name        string                          `json:"name"`
	Description string                          `json:"description"`
	Unit        string                          `json:"unit"`
	Type        string                          `json:"type"`
	Temporality *string                         `json:"temporality"`
	ServiceName string                          `json:"serviceName"`
	Attributes  map[string]string               `json:"attributes"`
	Points      []TelemetryMetricSeriesPointDto `json:"points"`
	// Metadata is the metric's newest qits.* declaration; {} when none.
	Metadata map[string]string `json:"metadata"`
}

// MetricSeriesDtoOf builds a TelemetryMetricSeriesDto from oldest-first points (non-empty).
func MetricSeriesDtoOf(points []MetricPoint) TelemetryMetricSeriesDto {
	latest := points[len(points)-1]
	attrs := latest.Attributes
	if attrs == nil {
		attrs = map[string]string{}
	}
	out := make([]TelemetryMetricSeriesPointDto, 0, len(points))
	for _, p := range points {
		pt := TelemetryMetricSeriesPointDto{
			EpochNanos: p.EpochNanos,
			Value:      p.Value,
		}
		if h := p.Histogram; h != nil {
			c := h.Count
			pt.Count = &c
			pt.Sum = h.Sum
			pt.Min = h.Min
			pt.Max = h.Max
			pt.Bounds = h.Bounds
			pt.Counts = h.Counts
			pt.Scale = h.Scale
			pt.ZeroCount = h.ZeroCount
			pt.Positive = h.Positive
			pt.Negative = h.Negative
		}
		out = append(out, pt)
	}
	return TelemetryMetricSeriesDto{
		Name:        latest.Name,
		Description: latest.Description,
		Unit:        latest.Unit,
		Type:        latest.Type,
		Temporality: latest.Temporality,
		ServiceName: latest.ServiceName,
		Attributes:  attrs,
		Points:      out,
		Metadata:    metadataOf(latest.Metadata),
	}
}

// TelemetrySourceServiceDto is one per-service breakdown inside TelemetrySourceDto.
type TelemetrySourceServiceDto struct {
	Name         string `json:"name"`
	Spans        int    `json:"spans"`
	Logs         int    `json:"logs"`
	MetricSeries int    `json:"metricSeries"`
}

// TelemetrySourceDto is one addressable bucket returned by listTelemetrySources.
type TelemetrySourceDto struct {
	Key              string                      `json:"key"`
	Kind             string                      `json:"kind"` // SERVICE | WORKSPACE | UNSCOPED
	Label            string                      `json:"label"`
	RepositoryID     *string                     `json:"repositoryId"`
	WorkspaceID      *string                     `json:"workspaceId"`
	Services         []TelemetrySourceServiceDto `json:"services"`
	Spans            int                         `json:"spans"`
	Logs             int                         `json:"logs"`
	MetricSeries     int                         `json:"metricSeries"`
	Bytes            int64                       `json:"bytes"`
	OldestReceivedAt *time.Time                  `json:"oldestReceivedAt"`
	NewestReceivedAt *time.Time                  `json:"newestReceivedAt"`
	ShedCount        int64                       `json:"shedCount,omitempty"`
}

// TelemetryStoreCapsDto reports the configured per-source caps.
type TelemetryStoreCapsDto struct {
	SpansPerSource        int `json:"spansPerSource"`
	LogsPerSource         int `json:"logsPerSource"`
	MetricSeriesPerSource int `json:"metricSeriesPerSource"`
	PointsPerSeries       int `json:"pointsPerSeries"`
}

// TelemetryStoreStateDto is returned by getTelemetryStore.
type TelemetryStoreStateDto struct {
	StartedAt           time.Time             `json:"startedAt"`
	TotalBytes          int64                 `json:"totalBytes"`
	MaxTotalBytes       int64                 `json:"maxTotalBytes"`
	MaxBytesPerSource   int64                 `json:"maxBytesPerSource"`
	Caps                TelemetryStoreCapsDto `json:"caps"`
	SourceCount         int                   `json:"sourceCount"`
	EvictedSpans        int64                 `json:"evictedSpans"`
	EvictedLogs         int64                 `json:"evictedLogs"`
	DroppedMetricSeries int64                 `json:"droppedMetricSeries"`
	EvictedMetricPoints int64                 `json:"evictedMetricPoints"`
	// DeclaredMetrics lists the metrics whose sender declared a series limit or TTL.
	DeclaredMetrics []TelemetryDeclaredMetricDto `json:"declaredMetrics"`
}

// TelemetryDeclaredMetricDto is one metric of one source with a sender-declared
// series limit or TTL, and its current series count.
type TelemetryDeclaredMetricDto struct {
	Source      string  `json:"source"`
	Metric      string  `json:"metric"`
	SeriesLimit *int    `json:"seriesLimit"` // null: the metric shares the per-source cap
	SeriesTTL   *string `json:"seriesTtl"`   // Go duration; null: series do not expire
	Series      int     `json:"series"`
}

// TelemetryTraceDto is returned by getTelemetryTrace.
type TelemetryTraceDto struct {
	TraceID string             `json:"traceId"`
	Spans   []TelemetrySpanDto `json:"spans"`
	Logs    []TelemetryLogDto  `json:"logs"`
}

// TelemetryTraceSummaryDto is one row returned by listTelemetryTraces.
type TelemetryTraceSummaryDto struct {
	TraceID         string   `json:"traceId"`
	RootName        string   `json:"rootName"`
	RootService     string   `json:"rootService"`
	RootRoute       *string  `json:"rootRoute"`
	Services        []string `json:"services"`
	StartEpochNanos int64    `json:"startEpochNanos"`
	DurationMs      int64    `json:"durationMs"`
	SpanCount       int      `json:"spanCount"`
	ErrorSpanCount  int      `json:"errorSpanCount"`
	HasException    bool     `json:"hasException"`
	RootMissing     bool     `json:"rootMissing"`
}

// TelemetryErrorGroupDto is one trace group returned by listTelemetryErrors.
type TelemetryErrorGroupDto struct {
	TraceID     string             `json:"traceId"`
	ServiceName string             `json:"serviceName"`
	Message     string             `json:"message"` // what the first error says, in one line
	ErrorSpans  []TelemetrySpanDto `json:"errorSpans"`
	ErrorLogs   []TelemetryLogDto  `json:"errorLogs"`
}

// TelemetryStreamFrame is the wire envelope for both the live stream and records/search.
type TelemetryStreamFrame struct {
	Kind             string `json:"kind"`
	ReceivedAtMillis int64  `json:"receivedAtMillis"`
	Source           string `json:"source"`
	Record           any    `json:"record"`
}
