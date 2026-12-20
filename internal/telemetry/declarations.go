package telemetry

import (
	"encoding/json"
	"maps"
	"strconv"
	"strings"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// Metadata keys a sender declares per metric in the OTLP Metric.metadata field.
const (
	// MetadataPrefix marks the keys observability keeps. Other keys are dropped.
	MetadataPrefix = "qits."
	// SeriesLimitKey is the max series of this metric kept per source.
	SeriesLimitKey = "qits.series-limit"
	// SeriesTTLKey is how long a series of this metric lives without a new point.
	SeriesTTLKey = "qits.series-ttl"
)

// MetricDeclaration is what a sender declared for one metric of one source.
// The newest declaration wins.
type MetricDeclaration struct {
	// Metadata holds every qits.* key the sender sent. Never nil.
	Metadata map[string]string
	// Limit is the metric's own series cap. 0: none, the metric shares the per-source cap.
	Limit int
	// TTL removes a series that gets no new point within it. 0: none, series stay as before.
	TTL time.Duration
	// Invalid names the limit or TTL keys whose values were not usable.
	Invalid []string
}

// Declares reports whether the declaration sets a limit or a TTL.
func (d MetricDeclaration) Declares() bool { return d.Limit > 0 || d.TTL > 0 }

// Expired reports whether a series last seen at lastMillis is past the TTL at nowMillis.
func (d MetricDeclaration) Expired(lastMillis, nowMillis int64) bool {
	return d.TTL > 0 && nowMillis-lastMillis > d.TTL.Milliseconds()
}

// ParseDeclaration reads the limit and TTL from qits.* metadata.
// A value that is not usable is ignored and named in Invalid.
func ParseDeclaration(metadata map[string]string) MetricDeclaration {
	d := MetricDeclaration{Metadata: metadata}
	if d.Metadata == nil {
		d.Metadata = map[string]string{}
	}
	if raw, ok := d.Metadata[SeriesLimitKey]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n <= 0 {
			d.Invalid = append(d.Invalid, SeriesLimitKey)
		} else {
			d.Limit = n
		}
	}
	if raw, ok := d.Metadata[SeriesTTLKey]; ok {
		ttl, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || ttl <= 0 {
			d.Invalid = append(d.Invalid, SeriesTTLKey)
		} else {
			d.TTL = ttl
		}
	}
	return d
}

// qitsMetadata keeps the qits.* keys of OTLP metric metadata. Returns nil when there are none.
func qitsMetadata(kvs []*commonpb.KeyValue) map[string]string {
	var out map[string]string
	for _, kv := range kvs {
		if !strings.HasPrefix(kv.GetKey(), MetadataPrefix) {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[kv.GetKey()] = flattenAnyValue(kv.GetValue())
	}
	return out
}

// sameMetadata compares two metadata maps; nil and empty are equal.
func sameMetadata(a, b map[string]string) bool {
	return maps.Equal(a, b)
}

// declarationOf decodes a stored metadata JSON object.
func declarationOf(raw []byte) (MetricDeclaration, error) {
	md := map[string]string{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &md); err != nil {
			return MetricDeclaration{}, err
		}
	}
	return ParseDeclaration(md), nil
}
