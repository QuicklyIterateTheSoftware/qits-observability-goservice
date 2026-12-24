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

// Refused is what was taken out of a request, and how many resources it still has.
type Refused struct {
	Resources int
	Records   int64
	Left      int
}

// RefuseWorkspaceSpans takes the resources that say they are a workspace's out of req.
func RefuseWorkspaceSpans(req *coltracepb.ExportTraceServiceRequest) (refused Refused) {
	req.ResourceSpans, refused = withoutWorkspaces(req.ResourceSpans, func(rs *tracepb.ResourceSpans) (n int) {
		for _, ss := range rs.GetScopeSpans() {
			n += len(ss.GetSpans())
		}
		return n
	})
	return refused
}

// RefuseWorkspaceLogs is RefuseWorkspaceSpans for logs.
func RefuseWorkspaceLogs(req *collogspb.ExportLogsServiceRequest) (refused Refused) {
	req.ResourceLogs, refused = withoutWorkspaces(req.ResourceLogs, func(rl *logspb.ResourceLogs) (n int) {
		for _, sl := range rl.GetScopeLogs() {
			n += len(sl.GetLogRecords())
		}
		return n
	})
	return refused
}

// RefuseWorkspaceMetrics is RefuseWorkspaceSpans for metrics; a record is a data point.
func RefuseWorkspaceMetrics(req *colmetricspb.ExportMetricsServiceRequest) (refused Refused) {
	req.ResourceMetrics, refused = withoutWorkspaces(req.ResourceMetrics, dataPoints)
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

func withoutWorkspaces[R interface{ GetResource() *resourcepb.Resource }](resources []R, records func(R) int) ([]R, Refused) {
	var refused Refused
	left := slices.DeleteFunc(resources, func(r R) bool {
		if !slices.ContainsFunc(r.GetResource().GetAttributes(), func(kv *commonpb.KeyValue) bool { return slices.Contains(workspaceMarks, kv.GetKey()) }) {
			return false
		}
		refused.Resources++
		refused.Records += int64(records(r))
		return true
	})
	refused.Left = len(left)
	return left, refused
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

// SpanResources are the resources of req.
func SpanResources(req *coltracepb.ExportTraceServiceRequest) (out []Resource) {
	for _, rs := range req.GetResourceSpans() {
		out = append(out, Resource{Attributes: flattenAttributes(rs.GetResource().GetAttributes())})
	}
	return out
}

// LogResources is SpanResources for logs.
func LogResources(req *collogspb.ExportLogsServiceRequest) (out []Resource) {
	for _, rl := range req.GetResourceLogs() {
		out = append(out, Resource{Attributes: flattenAttributes(rl.GetResource().GetAttributes())})
	}
	return out
}

// MetricResources is SpanResources for metrics.
func MetricResources(req *colmetricspb.ExportMetricsServiceRequest) (out []Resource) {
	for _, rm := range req.GetResourceMetrics() {
		res := Resource{Attributes: flattenAttributes(rm.GetResource().GetAttributes())}
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				res.Metrics = append(res.Metrics, m.GetName())
			}
		}
		out = append(out, res)
	}
	return out
}

// EncodeOTLP is msg as contentType has it, not compressed.
func EncodeOTLP(msg proto.Message, contentType string) ([]byte, error) {
	if IsJSONContentType(contentType) {
		return protojson.MarshalOptions{UseEnumNumbers: true}.Marshal(msg)
	}
	return proto.Marshal(msg)
}
