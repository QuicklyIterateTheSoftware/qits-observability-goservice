package telemetry

import (
	"slices"
	"strings"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// StampSpans makes every resource of req one of the workspace src, whatever it
// says about its workspace itself.
func StampSpans(req *coltracepb.ExportTraceServiceRequest, src Source) {
	for _, rs := range req.GetResourceSpans() {
		rs.Resource = stamped(rs.Resource, src)
	}
}

// StampLogs is StampSpans for logs.
func StampLogs(req *collogspb.ExportLogsServiceRequest, src Source) {
	for _, rl := range req.GetResourceLogs() {
		rl.Resource = stamped(rl.Resource, src)
	}
}

func stamped(res *resourcepb.Resource, src Source) *resourcepb.Resource {
	if res == nil {
		res = &resourcepb.Resource{}
	}
	project, repository, workspace, _ := workspaceNames(src.Key)
	res.Attributes = slices.DeleteFunc(res.Attributes, func(kv *commonpb.KeyValue) bool {
		switch kv.GetKey() {
		case ProjectIDAttribute, ProjectAttribute, RepositoryNameAttribute, WorkspaceAttribute:
			return true
		}
		return false
	})
	res.Attributes = append(res.Attributes,
		stringAttribute(ProjectIDAttribute, src.ProjectID),
		stringAttribute(ProjectAttribute, project),
		stringAttribute(RepositoryNameAttribute, repository),
		stringAttribute(WorkspaceAttribute, workspace))
	return res
}

func stringAttribute(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

// Resource is what a resource of a request says about itself, as it is stored.
type Resource struct {
	Attributes map[string]string
	// Metrics are the names of its metrics.
	Metrics []string
}

// Service is the service it names, or empty.
func (r Resource) Service() string { return strings.TrimSpace(r.Attributes[ServiceNameAttribute]) }

// Source is what logs and metrics call the source of its records.
func (r Resource) Source() string { return publicName(KeyFor(r.Attributes)) }

// Refused is what was taken out of a request.
type Refused struct {
	Resources int
	Records   int64
	// Left is how many resources the request still has.
	Left int
	// Changed says the request is no longer what the sender wrote.
	Changed bool
}

// part is a resource of a request and what it has.
type part struct {
	resource **resourcepb.Resource
	records  int
	metrics  []string
}

// RefuseSpans takes the resources that refuse tells out of req. Of the others
// those without a service.name get name.
func RefuseSpans(req *coltracepb.ExportTraceServiceRequest, name string, refuse func(Resource) bool) (refused Refused) {
	req.ResourceSpans, refused = without(req.ResourceSpans, name, refuse, func(rs *tracepb.ResourceSpans) part {
		p := part{resource: &rs.Resource}
		for _, ss := range rs.GetScopeSpans() {
			p.records += len(ss.GetSpans())
		}
		return p
	})
	return refused
}

// RefuseLogs is RefuseSpans for logs.
func RefuseLogs(req *collogspb.ExportLogsServiceRequest, name string, refuse func(Resource) bool) (refused Refused) {
	req.ResourceLogs, refused = without(req.ResourceLogs, name, refuse, func(rl *logspb.ResourceLogs) part {
		p := part{resource: &rl.Resource}
		for _, sl := range rl.GetScopeLogs() {
			p.records += len(sl.GetLogRecords())
		}
		return p
	})
	return refused
}

// RefuseMetrics is RefuseSpans for metrics; a record is a data point.
func RefuseMetrics(req *colmetricspb.ExportMetricsServiceRequest, name string, refuse func(Resource) bool) (refused Refused) {
	req.ResourceMetrics, refused = without(req.ResourceMetrics, name, refuse, func(rm *metricspb.ResourceMetrics) part {
		p := part{resource: &rm.Resource, records: dataPoints(rm)}
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				p.metrics = append(p.metrics, m.GetName())
			}
		}
		return p
	})
	return refused
}

// DataPoints counts the data points of req.
func DataPoints(req *colmetricspb.ExportMetricsServiceRequest) (n int64) {
	for _, rm := range req.GetResourceMetrics() {
		n += int64(dataPoints(rm))
	}
	return n
}

func dataPoints(rm *metricspb.ResourceMetrics) (n int) {
	for _, sm := range rm.GetScopeMetrics() {
		for _, m := range sm.GetMetrics() {
			// Only one of them is set.
			n += len(m.GetGauge().GetDataPoints()) + len(m.GetSum().GetDataPoints()) + len(m.GetHistogram().GetDataPoints()) +
				len(m.GetExponentialHistogram().GetDataPoints()) + len(m.GetSummary().GetDataPoints())
		}
	}
	return n
}

func without[R any](resources []R, name string, refuse func(Resource) bool, read func(R) part) ([]R, Refused) {
	var refused Refused
	left := slices.DeleteFunc(resources, func(r R) bool {
		p := read(r)
		res := Resource{Attributes: flattenAttributes((*p.resource).GetAttributes()), Metrics: p.metrics}
		if refuse(res) {
			refused.Resources++
			refused.Records += int64(p.records)
			refused.Changed = true
			return true
		}
		if res.Service() == "" {
			*p.resource = named(*p.resource, name)
			refused.Changed = true
		}
		return false
	})
	refused.Left = len(left)
	return left, refused
}

func named(res *resourcepb.Resource, name string) *resourcepb.Resource {
	if res == nil {
		res = &resourcepb.Resource{}
	}
	res.Attributes = slices.DeleteFunc(res.Attributes, func(kv *commonpb.KeyValue) bool { return kv.GetKey() == ServiceNameAttribute })
	res.Attributes = append(res.Attributes, stringAttribute(ServiceNameAttribute, name))
	return res
}

// EncodeOTLP is msg as contentType has it, not compressed.
func EncodeOTLP(msg proto.Message, contentType string) ([]byte, error) {
	if IsJSONContentType(contentType) {
		return protojson.MarshalOptions{UseEnumNumbers: true}.Marshal(msg)
	}
	return proto.Marshal(msg)
}
