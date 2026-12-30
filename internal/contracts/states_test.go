package contracts_test

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
	"qits.wohlben.eu/qits-observability-goservice/internal/usage"
)

const (
	serviceName      = "qits-example"
	sourceKey        = telemetry.ServiceKeyPrefix + serviceName
	otherService     = "qits-other"
	otherSource      = telemetry.ServiceKeyPrefix + otherService
	failedTraceID    = "6a1f0c2b9d8e47f3a5b4c3d2e1f00a01"
	failedRootSpanID = "7b2e1d3c4f5a6b01"
	slowChildSpanID  = "7b2e1d3c4f5a6b02"
	okTraceID        = "6a1f0c2b9d8e47f3a5b4c3d2e1f00a02"
	okSpanID         = "7b2e1d3c4f5a6b03"

	issueFingerprint       = "0123456789abcdef0123456789abcdef"
	messageOnlyFingerprint = "fedcba9876543210fedcba9876543210"
	dismissedFingerprint   = "00112233445566778899aabbccddeeff"

	rulesRepoID      = "00000000-0000-4000-8000-0000000000a1"
	rulesProjectID   = testkit.ProjectID
	rulesProjectSlug = testkit.ProjectSlug // what a live SoftwareRelease holds in projectId
	undeployedRepoID = "00000000-0000-4000-8000-0000000000a2"
	rulesVersion     = "2026.1231.120000"
	latencyMetric    = "http.server.request.duration"

	contractAuth = "Bearer qits_tok_contract-telemetry"
)

var (
	t0          = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedNow    = t0.Add(5 * time.Minute)
	windowSince = fixedNow.Add(-time.Hour)
)

type providerStates struct {
	t   testing.TB
	env *testkit.Env
}

func (p *providerStates) handlers() map[string]func() map[string]any {
	return map[string]func() map[string]any{
		"a metric rule with an open issue": p.ruleWithOpenIssue,

		// The same rows, read with each of the other filters a page offers (qits-4751).
		"daily memory of two platform services, today":   p.with(p.dailyMemory, "days", "1"),
		"daily memory of two platform services, 7 days":  p.with(p.dailyMemory, "days", "7"),
		"daily memory of two platform services, 35 days": p.with(p.dailyMemory, "days", "35"),
		"stored error issues, the dismissed ones":        p.with(p.storedErrorIssues, "state", "DISMISSED"),
		"stored error issues, all of them":               p.with(p.storedErrorIssues, "state", "ALL"),

		"an empty telemetry buffer":                p.emptyBuffer,
		"telemetry from one platform service":      p.oneService,
		"telemetry records of every kind":          p.recordsOfEveryKind,
		"telemetry from two platform services":     p.twoServices,
		"telemetry from two workspaces":            p.twoWorkspaces,
		"stored error issues":                      p.storedErrorIssues,
		"metric history from one platform service": p.metricHistory,
		"metric rules of a deployed repository":    p.metricRules,
		// The same rules, asked for by readable names only (qits-4895).
		"metric rules asked for by the names of project and repository": p.byNames(p.metricRules),
		"metric rules of a project asked for by its slug": func() map[string]any {
			p.metricRules()
			return map[string]any{"project": rulesProjectSlug}
		},
		"a metric rule with an open issue asked for by the names of project and repository": p.byNames(p.ruleWithOpenIssue),
		"containers of a deployment, a workspace and nobody":                                p.containerUse,
		"containers of a deployment, a workspace and nobody, one of them":                   func() map[string]any { p.containerUse(); return map[string]any{"kind": "workspace", "id": "ws-7"} },
		"containers of a deployment in two versions, one of them not heard of":              p.twoVersions,
		"daily memory of two platform services":                                             p.dailyMemory,
	}
}

// with is the state setup, with one parameter set to value.
func (p *providerStates) with(setup func() map[string]any, param, value string) func() map[string]any {
	return func() map[string]any {
		params := setup()
		params[param] = value
		return params
	}
}

// byNames is the state setup of the metric rules, with readable names as its
// parameters.
func (p *providerStates) byNames(setup func() map[string]any) func() map[string]any {
	return func() map[string]any {
		params := setup()
		return map[string]any{"project": rulesProjectSlug, "repositoryName": serviceName + "-service", "ruleId": params["ruleId"]}
	}
}

// dailyMemory seeds the daily memory table (qits-3830): qits-example ran
// 2026.1230.100000 in one container over two days (limit hits 3, then 7 in
// all, and an OOM kill on the second day, its working set near the limit)
// and 2026.1231.120000 in a new one under a raised limit; qits-other ran
// unlimited, in rows written before the working set and the first sighting
// were kept (qits-3831), so both are null.
func (p *providerStates) dailyMemory() map[string]any {
	ctx := context.Background()
	p.env.Clock.FixAt(fixedNow)
	i64 := func(v int64) *int64 { return &v }
	day := func(n int) time.Time { return t0.AddDate(0, 0, n) }
	rows := []struct {
		k memory.Key
		d memory.Day
	}{
		{memory.Key{Service: serviceName, Version: "2026.1230.100000", Container: "c1", Day: day(-2)},
			memory.Day{Peak: i64(200000000), WorkingSetPeak: i64(120000000), Limit: i64(268435456), LimitHits: 3}.
				LimitAt(day(-2)).FirstSeen(day(-2).Add(9*time.Hour + 30*time.Minute))},
		{memory.Key{Service: serviceName, Version: "2026.1230.100000", Container: "c1", Day: day(-1)},
			memory.Day{Peak: i64(260000000), WorkingSetPeak: i64(250000000), Limit: i64(268435456), LimitHits: 7, OOMKills: 1, OOMEvents: 1}.
				LimitAt(day(-1)).FirstSeen(day(-1))},
		{memory.Key{Service: serviceName, Version: rulesVersion, Container: "c2", Day: day(0)},
			memory.Day{Peak: i64(150000000), WorkingSetPeak: i64(80000000), Limit: i64(536870912)}.
				LimitAt(day(0)).FirstSeen(day(0).Add(2 * time.Minute))},
		{memory.Key{Service: otherService, Version: rulesVersion, Container: "c3", Day: day(0)},
			memory.Day{Peak: i64(50000000)}},
	}
	for _, r := range rows {
		if err := p.env.Memory.Put(ctx, r.k, r.d); err != nil {
			p.t.Fatal(err)
		}
	}
	return map[string]any{"days": "10"}
}

// containerUse is what nodes-control read twice, a minute apart (nodes-146): a
// deployment on a node that knows the disk use, and a workspace, a container
// that ended and one of nobody on a node that does not.
// used is a container of the recorded readings.
type used struct {
	id, name, node, kind, owner, version, state string
	anon, limit, kills                          float64
	disk                                        bool
	ago                                         time.Duration // of its last reading, and that of its node
}

func (p *providerStates) containerUse() map[string]any {
	return p.uses([]used{
		{id: "c1", name: "dev-" + serviceName + ".1.x", node: "alpha", kind: "deployment", owner: serviceName, version: rulesVersion, state: "running", anon: 120000000, limit: 268435456, disk: true},
		{id: "c2", name: "nodes-0c1", node: "beta", kind: "workspace", owner: "ws-7", state: "running", anon: 900000000, limit: 4294967296, kills: 1},
		{id: "c3", name: "nodes-0c2", node: "beta", kind: "release", owner: "qits-1", state: "exited", anon: 300000000},
		{id: "c4", name: "somebodys", node: "beta", kind: "unknown", owner: "somebodys", state: "running", anon: 5000000},
	})
}

// twoVersions is a deployment whose new version has one task on alpha and one on gamma, which was not heard of for 20 minutes, and whose version from
// before was killed for memory on beta and has ended.
func (p *providerStates) twoVersions() map[string]any {
	name := "dev-" + serviceName
	p.uses([]used{
		{id: "c1", name: name + ".1.x", node: "alpha", kind: "deployment", owner: serviceName, version: "2026.101.120000", state: "running", anon: 120000000, limit: 268435456, disk: true},
		{id: "c2", name: name + ".2.y", node: "gamma", kind: "deployment", owner: serviceName, version: "2026.101.120000", state: "running", anon: 110000000, limit: 268435456, disk: true, ago: 20 * time.Minute},
		{id: "c3", name: name + ".1.w", node: "beta", kind: "deployment", owner: serviceName, version: "2026.101.90000", state: "exited", anon: 250000000, limit: 268435456, kills: 1, ago: 2 * time.Minute},
	})
	return map[string]any{"kind": "deployment", "id": serviceName}
}

// uses keeps two readings of each, a minute apart.
func (p *providerStates) uses(list []used) map[string]any {
	p.env.Clock.FixAt(fixedNow)
	for _, reading := range []struct {
		back time.Duration
		cpu  float64
	}{{time.Minute, 30}, {0, 60}} {
		var out []telemetry.MetricPoint
		add := func(ago time.Duration, attrs map[string]string, name string, v float64, point map[string]string) {
			out = append(out, telemetry.MetricPoint{Name: name, Value: v, EpochNanos: fixedNow.Add(-reading.back - ago).UnixNano(), Attributes: point, ResourceAttributes: attrs})
		}
		disk := func(ago time.Duration, attrs map[string]string, name string, read float64) {
			add(ago, attrs, name, read, map[string]string{"disk.io.direction": "read"})
			add(ago, attrs, name, 2*read, map[string]string{"disk.io.direction": "write"})
		}
		nodes := map[string]time.Duration{}
		for _, c := range list {
			nodes[c.node] = c.ago
			attrs := map[string]string{"container.id": c.id, "container.name": c.name, "container.state": c.state, "host.name": c.node, "qits.owner.kind": c.kind, "qits.owner.id": c.owner}
			if c.version != "" {
				attrs["service.version"] = c.version
			}
			for name, v := range map[string]float64{"usage": c.anon + 60000000, "anon": c.anon, "file": 60000000, "in_use": c.anon + 20000000, "peak": c.anon + 90000000,
				"anon.highest": c.anon + 10000000, "in_use.highest": c.anon + 30000000} {
				add(c.ago, attrs, "container.memory."+name, v, nil)
			}
			if c.limit > 0 {
				add(c.ago, attrs, "container.memory.limit", c.limit, nil)
			}
			add(c.ago, attrs, "container.memory.events", c.kills, map[string]string{"event": "oom_kill"})
			add(c.ago, attrs, "container.cpu.time", reading.cpu, nil)
			if c.disk {
				disk(c.ago, attrs, "container.disk.io", 1048576)
			}
		}
		for node, ago := range nodes {
			attrs := map[string]string{"host.name": node}
			for name, v := range map[string]float64{"node.cpu.cores": 8, "node.cpu.time": 4 * reading.cpu, "node.memory.total": 16694411264, "node.memory.used": 5443047424} {
				add(ago, attrs, name, v, nil)
			}
			if node == "alpha" {
				disk(ago, attrs, "node.disk.io", 10485760)
			}
		}
		if _, err := p.env.Usage.Offer(context.Background(), usage.FromNodes, out); err != nil {
			p.t.Fatal(err)
		}
	}
	return map[string]any{}
}

func (p *providerStates) emptyBuffer() map[string]any {
	p.env.Clock.FixAt(fixedNow)
	p.env.Ring.SetStartedAt(fixedNow)
	return map[string]any{
		"authorization": contractAuth,
		"source":        sourceKey,
		"traceId":       failedTraceID,
	}
}

func (p *providerStates) oneService() map[string]any {
	ctx := context.Background()
	p.env.Clock.FixAt(fixedNow)
	p.env.Ring.SetStartedAt(fixedNow)

	received := t0.UnixMilli() + 2000
	t0ns := uint64(t0.UnixNano())
	res := &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{
			kv("service.name", serviceName),
			kv("service.version", "2026.1231.120000"),
			kv("deployment.environment.name", "dev"),
		},
	}

	root := &tracepb.Span{
		TraceId:           mustHex(failedTraceID),
		SpanId:            mustHex(failedRootSpanID),
		Name:              "GET /invoices",
		Kind:              tracepb.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: t0ns,
		EndTimeUnixNano:   t0ns + 750_000_000,
		Attributes:        []*commonpb.KeyValue{kv("http.route", "/invoices")},
		Status: &tracepb.Status{
			Code:    tracepb.Status_STATUS_CODE_ERROR,
			Message: "invoice store unreachable",
		},
		Events: []*tracepb.Span_Event{{
			Name:         "exception",
			TimeUnixNano: t0ns + 700_000_000,
			Attributes: []*commonpb.KeyValue{
				kv("exception.type", "java.lang.IllegalStateException"),
				kv("exception.message", "invoice store unreachable"),
				kv("exception.stacktrace", "java.lang.IllegalStateException: invoice store unreachable\n\tat eu.example.InvoiceResource.list(InvoiceResource.java:42)\n"),
			},
		}},
	}
	slowChild := &tracepb.Span{
		TraceId:           mustHex(failedTraceID),
		SpanId:            mustHex(slowChildSpanID),
		ParentSpanId:      mustHex(failedRootSpanID),
		Name:              "SELECT invoices",
		Kind:              tracepb.Span_SPAN_KIND_CLIENT,
		StartTimeUnixNano: t0ns + 50_000_000,
		EndTimeUnixNano:   t0ns + 650_000_000,
	}
	okSpan := &tracepb.Span{
		TraceId:           mustHex(okTraceID),
		SpanId:            mustHex(okSpanID),
		Name:              "GET /health",
		Kind:              tracepb.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: t0ns + 1_000_000_000,
		EndTimeUnixNano:   t0ns + 1_005_000_000,
		Attributes:        []*commonpb.KeyValue{kv("http.route", "/health")},
	}
	traceReq := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: res,
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Name: "test-instrumentation"},
				Spans: []*tracepb.Span{root, slowChild, okSpan},
			}},
		}},
	}
	if err := p.env.Ring.AddSpans(ctx, telemetry.DecodeSpans(traceReq, received)); err != nil {
		p.t.Fatal(err)
	}

	infoLog := &logspb.LogRecord{
		TimeUnixNano:         t0ns + 10_000_000,
		ObservedTimeUnixNano: t0ns + 10_000_000,
		SeverityNumber:       logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
		SeverityText:         "INFO",
		Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "listing invoices"}},
		TraceId:              mustHex(failedTraceID),
		SpanId:               mustHex(failedRootSpanID),
	}
	errLog := &logspb.LogRecord{
		TimeUnixNano:         t0ns + 700_000_000,
		ObservedTimeUnixNano: t0ns + 700_000_000,
		SeverityNumber:       logspb.SeverityNumber_SEVERITY_NUMBER_ERROR,
		SeverityText:         "ERROR",
		Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "invoice store unreachable"}},
		TraceId:              mustHex(failedTraceID),
		SpanId:               mustHex(failedRootSpanID),
		Attributes: []*commonpb.KeyValue{
			kv("exception.type", "java.lang.IllegalStateException"),
			kv("exception.message", "invoice store unreachable"),
		},
	}
	logsReq := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: res,
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "io.quarkus.opentelemetry"},
				LogRecords: []*logspb.LogRecord{infoLog, errLog},
			}},
		}},
	}
	if err := p.env.Ring.AddLogs(ctx, telemetry.DecodeLogs(logsReq, received)); err != nil {
		p.t.Fatal(err)
	}

	gauge := &metricspb.Metric{
		Name: "jvm.memory.used",
		Unit: "By",
		Data: &metricspb.Metric_Gauge{
			Gauge: &metricspb.Gauge{
				DataPoints: []*metricspb.NumberDataPoint{{
					TimeUnixNano: t0ns + 1_000_000_000,
					Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 150_000_000},
					Attributes:   []*commonpb.KeyValue{kv("pool", "heap")},
				}},
			},
		},
	}
	counter := &metricspb.Metric{
		Name: "http.server.requests",
		Data: &metricspb.Metric_Sum{
			Sum: &metricspb.Sum{
				IsMonotonic: true,
				DataPoints: []*metricspb.NumberDataPoint{{
					TimeUnixNano: t0ns + 1_000_000_000,
					Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 3},
				}},
			},
		},
	}
	metricsReq := &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource:     res,
			ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{gauge, counter}}},
		}},
	}
	if err := p.env.Ring.AddMetrics(ctx, telemetry.DecodeMetrics(metricsReq, received)); err != nil {
		p.t.Fatal(err)
	}

	return map[string]any{
		"source":  sourceKey,
		"service": serviceName,
		"traceId": failedTraceID,
	}
}

func (p *providerStates) recordsOfEveryKind() map[string]any {
	params := p.oneService()
	params["now"] = fixedNow.Format(time.RFC3339)
	params["since"] = windowSince.Format(time.RFC3339)
	params["until"] = fixedNow.Format(time.RFC3339)
	return params
}

func (p *providerStates) twoServices() map[string]any {
	params := p.oneService()
	ctx := context.Background()
	received := t0.UnixMilli() + 2000
	t0ns := uint64(t0.UnixNano())
	res := &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{
			kv("service.name", otherService),
			kv("service.version", "2026.1231.110000"),
			kv("deployment.environment.name", "dev"),
		},
	}
	warnLog := &logspb.LogRecord{
		TimeUnixNano:         t0ns + 300_000_000,
		ObservedTimeUnixNano: t0ns + 300_000_000,
		SeverityNumber:       logspb.SeverityNumber_SEVERITY_NUMBER_WARN,
		SeverityText:         "WARN",
		Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "cache miss rate high"}},
	}
	logsReq := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: res,
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "io.quarkus.opentelemetry"},
				LogRecords: []*logspb.LogRecord{warnLog},
			}},
		}},
	}
	if err := p.env.Ring.AddLogs(ctx, telemetry.DecodeLogs(logsReq, received)); err != nil {
		p.t.Fatal(err)
	}
	params["otherService"] = otherService
	params["otherSource"] = otherSource
	return params
}

// twoWorkspaces has one log each from a workspace of two projects, as a reader
// sees them who is bound to neither.
func (p *providerStates) twoWorkspaces() map[string]any {
	p.env.Clock.FixAt(fixedNow)
	p.env.Ring.SetStartedAt(fixedNow)
	const repository = serviceName + "-service"
	for _, w := range []struct{ projectID, project, id string }{
		{testkit.ProjectID, testkit.ProjectSlug, "ws-1000089"},
		{testkit.PlatformID, "qits", "ws-1000090"},
	} {
		req := &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kv("service.name", serviceName),
				kv(telemetry.ProjectIDAttribute, w.projectID),
				kv(telemetry.ProjectAttribute, w.project),
				kv(telemetry.RepositoryNameAttribute, repository),
				kv(telemetry.WorkspaceAttribute, w.id),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
				TimeUnixNano:   uint64(t0.UnixNano()),
				SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
				SeverityText:   "INFO",
				Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "listing invoices"}},
			}}}},
		}}}
		if err := p.env.Ring.AddLogs(context.Background(), telemetry.DecodeLogs(req, t0.UnixMilli()+2000)); err != nil {
			p.t.Fatal(err)
		}
	}
	return map[string]any{
		"repositoryId": testkit.ProjectSlug + "/" + repository,
		"workspaceId":  "ws-1000089",
		"source":       "_workspace/" + testkit.ProjectSlug + "/" + repository + "/ws-1000089",
	}
}

func (p *providerStates) storedErrorIssues() map[string]any {
	ctx := context.Background()
	p.env.Clock.FixAt(fixedNow)
	p.env.Ring.SetStartedAt(fixedNow)

	hourBefore := t0.Add(-time.Hour)
	vOld := "2026.1230.090000"
	vNew := "2026.1231.120000"
	excType := "java.lang.IllegalStateException"
	loc := "eu.example.InvoiceResource.list"
	msg1 := "invoice store unreachable"
	stack1 := "java.lang.IllegalStateException: invoice store unreachable\n\tat eu.example.InvoiceResource.list(InvoiceResource.java:42)\n"
	tid := failedTraceID
	msg2 := "nightly export finished with 3 failures"

	dismissedDelta := func(at time.Time) issues.Delta {
		et := "java.util.concurrent.TimeoutException"
		lc := "eu.example.ReportJob.run"
		sm := "report timed out"
		return issues.Delta{
			Fingerprint:   dismissedFingerprint,
			ServiceName:   serviceName,
			ExceptionType: &et,
			Location:      &lc,
			Message:       "report timed out",
			SampleMessage: &sm,
			FirstSeen:     at,
			LastSeen:      at,
			FirstVersion:  &vNew,
			LastVersion:   &vNew,
			Occurrences:   1,
			Hourly:        map[time.Time]int64{issues.HourOf(at): 1},
		}
	}

	_, err := p.env.IssueStore.Apply(ctx, []issues.Delta{
		{
			Fingerprint:      issueFingerprint,
			ServiceName:      serviceName,
			ExceptionType:    &excType,
			Location:         &loc,
			Message:          "invoice store unreachable",
			SampleMessage:    &msg1,
			SampleStacktrace: &stack1,
			SampleTraceID:    &tid,
			FirstSeen:        hourBefore.Add(10 * time.Minute),
			LastSeen:         t0.Add(700 * time.Millisecond),
			FirstVersion:     &vOld,
			LastVersion:      &vNew,
			Occurrences:      3,
			Hourly:           map[time.Time]int64{hourBefore: 2, t0: 1},
		},
		{
			Fingerprint:   messageOnlyFingerprint,
			ServiceName:   serviceName,
			Message:       "nightly export finished with <n> failures",
			SampleMessage: &msg2,
			FirstSeen:     t0.Add(30 * time.Second),
			LastSeen:      t0.Add(30 * time.Second),
			FirstVersion:  &vNew,
			LastVersion:   &vNew,
			Occurrences:   1,
			Hourly:        map[time.Time]int64{t0: 1},
		},
		dismissedDelta(hourBefore.Add(time.Minute)),
	}, t0)
	if err != nil {
		p.t.Fatal(err)
	}
	op := "operator"
	if _, err := p.env.IssueStore.Dismiss(ctx, dismissedFingerprint, &op, t0.Add(time.Minute)); err != nil {
		p.t.Fatal(err)
	}
	if _, err := p.env.IssueStore.Apply(ctx, []issues.Delta{dismissedDelta(t0.Add(2 * time.Minute))}, t0.Add(3*time.Minute)); err != nil {
		p.t.Fatal(err)
	}
	if _, err := p.env.IssueStore.Dismiss(ctx, dismissedFingerprint, &op, t0.Add(4*time.Minute)); err != nil {
		p.t.Fatal(err)
	}

	received := t0.UnixMilli() + 2000
	t0ns := uint64(t0.UnixNano())
	res := &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{
			kv("service.name", serviceName),
			kv("service.version", "2026.1231.120000"),
		},
	}
	errLog := &logspb.LogRecord{
		TimeUnixNano:         t0ns + 700_000_000,
		ObservedTimeUnixNano: t0ns + 700_000_000,
		SeverityNumber:       logspb.SeverityNumber_SEVERITY_NUMBER_ERROR,
		SeverityText:         "ERROR",
		Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "invoice store unreachable"}},
		TraceId:              mustHex(failedTraceID),
		SpanId:               mustHex(failedRootSpanID),
		Attributes: []*commonpb.KeyValue{
			kv("exception.type", "java.lang.IllegalStateException"),
			kv(telemetry.FingerprintAttribute, issueFingerprint),
		},
	}
	logsReq := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: res,
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "io.quarkus.opentelemetry"},
				LogRecords: []*logspb.LogRecord{errLog},
			}},
		}},
	}
	if err := p.env.Ring.AddLogs(ctx, telemetry.DecodeLogs(logsReq, received)); err != nil {
		p.t.Fatal(err)
	}

	return map[string]any{
		"fingerprint":          issueFingerprint,
		"dismissedFingerprint": dismissedFingerprint,
		"service":              serviceName,
		"traceId":              failedTraceID,
	}
}

func (p *providerStates) metricHistory() map[string]any {
	ctx := context.Background()
	p.env.Clock.FixAt(fixedNow)
	p.env.Ring.SetStartedAt(fixedNow)

	res := &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{
			kv("service.name", serviceName),
			kv("service.version", "2026.1231.120000"),
			kv("deployment.environment.name", "dev"),
		},
	}
	for i := int64(0); i < 3; i++ {
		received := t0.UnixMilli() + 10_000*(i+1)
		at := uint64(received * 1_000_000)
		var lastBucket uint64
		if i == 2 {
			lastBucket = 1
		}
		metrics := []*metricspb.Metric{
			latencyHistogram(at, "/invoices", uint64(4*(i+1)), uint64(2*(i+1)), uint64(i), lastBucket),
		}
		if i == 0 {
			metrics = append(metrics, latencyHistogram(at, "/health", 3, 0, 0, 0))
		}
		sumV := 30.0 + float64(10*i)
		minV := 4.0
		maxV := 16.0
		metrics = append(metrics,
			&metricspb.Metric{
				Name: "rpc.client.duration",
				Unit: "ms",
				Data: &metricspb.Metric_ExponentialHistogram{
					ExponentialHistogram: &metricspb.ExponentialHistogram{
						AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
						DataPoints: []*metricspb.ExponentialHistogramDataPoint{{
							TimeUnixNano: at,
							Scale:        2,
							ZeroCount:    0,
							Count:        uint64(3 + i),
							Sum:          &sumV,
							Min:          &minV,
							Max:          &maxV,
							Positive: &metricspb.ExponentialHistogramDataPoint_Buckets{
								Offset:       8,
								BucketCounts: []uint64{1, uint64(1 + i), 1},
							},
						}},
					},
				},
			},
			&metricspb.Metric{
				Name: "db.pool.connections.used",
				Unit: "{connection}",
				Data: &metricspb.Metric_Sum{
					Sum: &metricspb.Sum{
						IsMonotonic:            false,
						AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
						DataPoints: []*metricspb.NumberDataPoint{{
							TimeUnixNano: at,
							Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 5 - i},
						}},
					},
				},
			},
			&metricspb.Metric{
				Name: "http.server.requests",
				Data: &metricspb.Metric_Sum{
					Sum: &metricspb.Sum{
						IsMonotonic:            true,
						AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
						DataPoints: []*metricspb.NumberDataPoint{{
							TimeUnixNano: at,
							Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 10 * (i + 1)},
						}},
					},
				},
			},
			&metricspb.Metric{
				Name: "jvm.memory.used",
				Unit: "By",
				Data: &metricspb.Metric_Gauge{
					Gauge: &metricspb.Gauge{
						DataPoints: []*metricspb.NumberDataPoint{{
							TimeUnixNano: at,
							Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 150_000_000 + float64(1_000_000*i)},
							Attributes:   []*commonpb.KeyValue{kv("pool", "heap")},
						}},
					},
				},
			},
		)
		// The sender declares how to draw the latency metric and its series
		// limit and TTL; the metric reads return these qits.* keys, the rest is dropped.
		for _, m := range metrics {
			if m.Name == latencyMetric {
				m.Metadata = []*commonpb.KeyValue{
					kv("qits.chart", "line"),
					kv("qits.series-limit", "10"),
					kv("qits.series-ttl", "15m"),
					kv("vendor.hint", "dropped"),
				}
			}
		}
		req := &colmetricspb.ExportMetricsServiceRequest{
			ResourceMetrics: []*metricspb.ResourceMetrics{{
				Resource: res,
				ScopeMetrics: []*metricspb.ScopeMetrics{{
					Scope:   &commonpb.InstrumentationScope{Name: "io.quarkus.opentelemetry"},
					Metrics: metrics,
				}},
			}},
		}
		if err := p.env.Ring.AddMetrics(ctx, telemetry.DecodeMetrics(req, received)); err != nil {
			p.t.Fatal(err)
		}
	}
	return map[string]any{
		"source":  sourceKey,
		"service": serviceName,
		"name":    latencyMetric,
	}
}

type fakeDeclSource struct {
	files map[string]*peers.Blob
}

func (f fakeDeclSource) Read(_ context.Context, _, _, version, path string) (*peers.Blob, error) {
	return f.files[version+"|"+path], nil
}

func (p *providerStates) metricRules() map[string]any {
	ctx := context.Background()
	p.env.Clock.FixAt(fixedNow)
	p.env.Ring.SetStartedAt(fixedNow)

	res := &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{
			kv("service.name", serviceName),
			kv("service.version", rulesVersion),
		},
	}
	for i := int64(0); i < 3; i++ {
		received := t0.UnixMilli() + 10_000*(i+1)
		req := &colmetricspb.ExportMetricsServiceRequest{
			ResourceMetrics: []*metricspb.ResourceMetrics{{
				Resource: res,
				ScopeMetrics: []*metricspb.ScopeMetrics{{
					Metrics: []*metricspb.Metric{
						latencyHistogram(uint64(received*1_000_000), "/invoices", uint64(4*(i+1)), uint64(2*(i+1)), uint64(2*i), uint64(i)),
					},
				}},
			}},
		}
		if err := p.env.Ring.AddMetrics(ctx, telemetry.DecodeMetrics(req, received)); err != nil {
			p.t.Fatal(err)
		}
	}

	file := `rules:
  - id: latency-p95
    description: invoices p95 latency
    metric: http.server.request.duration
    where: { http.route: /invoices }
    aggregation: p95
    window: 5m
    warn: 0.5
    crit: 1.0
  - id: requests
    description: invoices requests
    metric: http.server.request.duration
    aggregation: count
    window: 5m
    warn: 1000
  - id: broken
    description: a typo
    metric: http.server.request.duration
    aggregation: p42
    window: 5m
    crit: 1
`
	if _, err := p.env.Rules.HandleRelease(ctx, rules.Release{
		RepositoryID: rulesRepoID,
		ProjectID:    rulesProjectSlug,
		RepoName:     serviceName + "-service",
		Version:      rulesVersion,
		PackageType:  "docker",
		PackageName:  "qits/" + serviceName,
	}, fakeDeclSource{files: map[string]*peers.Blob{
		rulesVersion + "|.config/qits/deployments.yml":   {Text: "memory: 256m\n", CommitSHA: "sha-" + rulesVersion},
		rulesVersion + "|.config/qits/observability.yml": {Text: file, CommitSHA: "sha-" + rulesVersion},
	}}); err != nil {
		p.t.Fatal(err)
	}

	if _, err := p.env.Rules.HandleRelease(ctx, rules.Release{
		RepositoryID: undeployedRepoID,
		ProjectID:    rulesProjectSlug,
		RepoName:     serviceName + "-golib",
		Version:      rulesVersion,
		PackageType:  "go",
		PackageName:  "example.com/" + serviceName,
	}, fakeDeclSource{files: map[string]*peers.Blob{
		rulesVersion + "|.config/qits/observability.yml": {Text: `rules:
  - id: heap
    description: heap in use
    metric: jvm.memory.used
    aggregation: max
    window: 10m
    crit: 500000000
`, CommitSHA: "sha-" + rulesVersion},
	}}); err != nil {
		p.t.Fatal(err)
	}

	if _, err := p.env.Rules.EvaluateAll(ctx); err != nil {
		p.t.Fatal(err)
	}
	return map[string]any{
		"repositoryId": rulesRepoID,
		"ruleId":       "latency-p95",
		"project":      rulesProjectID,
	}
}

// ruleWithOpenIssue is metricRules with the issue the desk opened for
// latency-p95 still open (qits-4748), so a consumer can show its link.
func (p *providerStates) ruleWithOpenIssue() map[string]any {
	params := p.metricRules()
	issue := "contract-00000001-9"
	if ok, err := p.env.RuleStore.SetOpenIssue(context.Background(), rulesRepoID, "latency-p95", &issue); !ok || err != nil {
		p.t.Fatalf("SetOpenIssue: %v %v", ok, err)
	}
	return params
}

func latencyHistogram(at uint64, route string, buckets ...uint64) *metricspb.Metric {
	var total uint64
	for _, b := range buckets {
		total += b
	}
	sum := 0.25 * float64(total)
	minV := 0.02
	maxV := 1.5
	return &metricspb.Metric{
		Name: latencyMetric,
		Unit: "s",
		Data: &metricspb.Metric_Histogram{
			Histogram: &metricspb.Histogram{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				DataPoints: []*metricspb.HistogramDataPoint{{
					TimeUnixNano:   at,
					Attributes:     []*commonpb.KeyValue{kv("http.route", route)},
					ExplicitBounds: []float64{0.1, 0.5, 1.0},
					BucketCounts:   buckets,
					Count:          total,
					Sum:            &sum,
					Min:            &minV,
					Max:            &maxV,
				}},
			},
		},
	}
}

func kv(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   k,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}},
	}
}

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}
