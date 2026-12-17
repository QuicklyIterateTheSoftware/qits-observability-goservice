package telemetry

import "unicode/utf16"

// Size estimator constants matching Java TelemetrySizeEstimator byte-for-byte.
const (
	entryOverhead = 48
	boxedNumber   = 24
)

// SpanBytes returns the deterministic estimated size of a StoredSpan.
func SpanBytes(s StoredSpan) int32 {
	size := entryOverhead
	size += utf16Bytes(s.TraceID) + utf16Bytes(s.SpanID) + utf16Bytes(s.ParentSpanID)
	size += utf16Bytes(s.ServiceName) + utf16Bytes(s.ScopeName) + utf16Bytes(s.Name)
	size += utf16Bytes(s.Kind) + utf16Bytes(s.Status) + utf16Bytes(s.StatusMessage)
	size += mapBytes(s.Attributes) + mapBytes(s.ResourceAttributes)
	size += eventsBytes(s.Events)
	return int32(size)
}

// LogBytes returns the deterministic estimated size of a StoredLog.
func LogBytes(l StoredLog) int32 {
	size := entryOverhead
	size += utf16Bytes(l.SeverityText) + utf16Bytes(l.Body)
	size += utf16Bytes(l.TraceID) + utf16Bytes(l.SpanID) + utf16Bytes(l.ServiceName)
	size += mapBytes(l.Attributes) + mapBytes(l.ResourceAttributes)
	return int32(size)
}

// MetricPointBytes returns the deterministic estimated size of a MetricPoint.
func MetricPointBytes(p MetricPoint) int32 {
	size := entryOverhead
	size += utf16Bytes(p.Name) + utf16Bytes(p.Description) + utf16Bytes(p.Unit)
	size += utf16Bytes(p.Type) + utf16Bytes(p.ServiceName)
	if p.Temporality != nil {
		size += utf16Bytes(*p.Temporality)
	}
	size += mapBytes(p.Attributes) + mapBytes(p.ResourceAttributes)
	size += histogramBytes(p.Histogram)
	return int32(size)
}

func histogramBytes(h *HistogramData) int {
	if h == nil {
		return 0
	}
	size := entryOverhead
	size += len(h.Bounds) * boxedNumber
	size += len(h.Counts) * boxedNumber
	size += bucketsBytes(h.Positive) + bucketsBytes(h.Negative)
	return size
}

func bucketsBytes(b *ExponentialBuckets) int {
	if b == nil {
		return 0
	}
	return entryOverhead + len(b.Counts)*boxedNumber
}

func eventsBytes(events []SpanEvent) int {
	size := 0
	for _, e := range events {
		size += entryOverhead + utf16Bytes(e.Name) + mapBytes(e.Attributes)
	}
	return size
}

func mapBytes(m map[string]string) int {
	size := 0
	for k, v := range m {
		size += entryOverhead + utf16Bytes(k) + utf16Bytes(v)
	}
	return size
}

// utf16Bytes matches Java's String.length() * 2 (UTF-16 code units * 2).
func utf16Bytes(s string) int {
	if s == "" {
		return 0
	}
	// Fast path for pure ASCII.
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			ascii = false
			break
		}
	}
	if ascii {
		return len(s) * 2
	}
	return len(utf16.Encode([]rune(s))) * 2
}
