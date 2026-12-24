package server_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

type declarations map[string]*peers.Blob

func (d declarations) Read(_ context.Context, _, _, version, path string) (*peers.Blob, error) {
	return d[version+"|"+path], nil
}

// Ported from MetricRuleControllerTest: GET /rules and GET /rules/{repositoryId}/{ruleId}:
// the order, the filters, the refusals, and one rule's transitions and graph.
func TestMetricRules(t *testing.T) {
	const (
		project     = testkit.ProjectID
		serviceRepo = "00000000-0000-4000-8000-0000000000a1"
		libraryRepo = "00000000-0000-4000-8000-0000000000a2"
		version     = "2026.1210.140655"
		file        = `rules:
  - id: latency
    description: invoices p95
    metric: http.server.request.duration
    where: { http.route: /invoices }
    aggregation: p95
    window: 5m
    warn: 0.2
    crit: 0.4
  - id: requests
    description: invoices seen
    metric: http.server.request.duration
    aggregation: count
    window: 5m
    warn: 100000
  - id: wrong
    metric: http.server.request.duration
    aggregation: p42
    window: 5m
    crit: 1
`
	)
	ctx := context.Background()
	env := testkit.Start(t)
	agent := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:agent"))
	exporter := svc(t, env, env.URL, "qits-ruled")

	now := time.Now()
	for i := 4; i >= 1; i-- {
		at := uint64(now.Add(-time.Duration(i) * 30 * time.Second).UnixNano())
		n := uint64(5 - i)
		exporter.ingest("metrics", pb(metricsOf(resource("qits-ruled", "", ""), latencyHistogram("/invoices", at, 10*n, 0, 2*n, 0))))
	}
	service := declarations{
		version + "|.config/qits/deployments.yml":   {Text: "memory: 1m\n", CommitSHA: "sha-" + version},
		version + "|.config/qits/observability.yml": {Text: file, CommitSHA: "sha-" + version},
	}
	library := declarations{version + "|.config/qits/observability.yml": {Text: file, CommitSHA: "sha-" + version}}
	if _, err := env.Rules.HandleRelease(ctx, rules.Release{
		RepositoryID: serviceRepo, ProjectID: testkit.ProjectSlug, RepoName: "qits-ruled-service", Version: version,
		PackageType: "docker", PackageName: "qits/qits-ruled",
	}, service); err != nil {
		t.Fatal(err)
	}
	if _, err := env.Rules.HandleRelease(ctx, rules.Release{
		RepositoryID: libraryRepo, ProjectID: "another-project", RepoName: "qits-ruled-golib", Version: version,
		PackageType: "go", PackageName: "x",
	}, library); err != nil {
		t.Fatal(err)
	}
	env.Rules.FlushPoints(ctx)
	if _, err := env.Rules.EvaluateAll(ctx); err != nil {
		t.Fatal(err)
	}

	t.Run("the list puts what needs a person first", func(t *testing.T) {
		v := agent.ok(rulesBase)
		eq(t, "rules", size(v, "rules"), 6)
		eq(t, "states", pluck(v, "state", "rules"), []any{"CRIT", "NO_DATA", "NO_DATA", "INVALID", "INVALID", "OK"})
		r := at(v, "rules", 0)
		for k, want := range map[string]any{
			"ruleId": "latency", "repositoryId": serviceRepo, "repoName": "qits-ruled-service",
			"application": "qits-ruled", "description": "invoices p95", "metric": "http.server.request.duration",
			"aggregation": "p95", "window": "5m", "warn": 0.2, "crit": 0.4, "direction": "above",
			"warmingUp": true, "error": nil, "version": version, "commitSha": "sha-" + version, "openIssue": nil,
		} {
			eq(t, "rules[0]."+k, at(r, k), want)
		}
		eq(t, "where", at(r, "where", "http.route"), "/invoices")
		if at(r, "since") == nil || at(r, "coveredFrom") == nil || num(at(r, "value")) <= 0.4 {
			t.Fatalf("rules[0] since/coveredFrom/value: %v", r)
		}
		eq(t, "library note", at(v, "rules", 1, "note"), "repository deploys nothing")
		eq(t, "rules[5]", at(v, "rules", 5, "ruleId"), "requests")
		// 12 -> 48 observations across the four exports: the first is only the baseline.
		eq(t, "rules[5].value", at(v, "rules", 5, "value"), 36)
	})

	t.Run("the filters narrow", func(t *testing.T) {
		v := agent.ok(rulesBase + "?project=" + project)
		eq(t, "by project", size(v, "rules"), 3)
		for _, n := range pluck(v, "repoName", "rules") {
			eq(t, "repoName", n, "qits-ruled-service")
		}
		v = agent.ok(rulesBase + "?repositoryId=" + libraryRepo)
		eq(t, "by repository", size(v, "rules"), 3)
		for _, a := range pluck(v, "application", "rules") {
			eq(t, "application", a, nil)
		}
		v = agent.ok(rulesBase + "?state=invalid")
		eq(t, "by state", size(v, "rules"), 2)
		for _, e := range pluck(v, "error", "rules") {
			if e == nil {
				t.Fatal("an INVALID rule without an error")
			}
		}
		eq(t, "blank project", size(agent.ok(rulesBase+"?project=%20"), "rules"), 6)
		r := agent.status(rulesBase+"?state=BROKEN", http.StatusBadRequest)
		eq(t, "message", r.message(), "state must be OK, WARN, CRIT, NO_DATA or INVALID")
	})

	t.Run("one rule with its transitions and its graph", func(t *testing.T) {
		v := agent.ok(rulesBase + "/" + serviceRepo + "/latency")
		eq(t, "ruleId", at(v, "rule", "ruleId"), "latency")
		eq(t, "state", at(v, "rule", "state"), "CRIT")
		eq(t, "transitions", size(v, "transitions"), 2)
		eq(t, "t0 from", at(v, "transitions", 0, "from"), "NO_DATA")
		eq(t, "t0 to", at(v, "transitions", 0, "to"), "CRIT")
		if num(at(v, "transitions", 0, "value")) <= 0.4 {
			t.Fatalf("t0 value: %v", at(v, "transitions", 0, "value"))
		}
		eq(t, "t1 from", at(v, "transitions", 1, "from"), nil)
		eq(t, "t1 to", at(v, "transitions", 1, "to"), "NO_DATA")
		eq(t, "points", size(v, "points"), 60)
		eq(t, "last point", at(v, "points", 59, "state"), "CRIT")

		w := agent.ok(rulesBase + "/" + serviceRepo + "/wrong")
		eq(t, "invalid", at(w, "rule", "state"), "INVALID")
		eq(t, "no graph", size(w, "points"), 0)
		r := agent.status(rulesBase+"/"+serviceRepo+"/nope", http.StatusNotFound)
		eq(t, "message", r.message(), "no metric rule "+serviceRepo+"/nope")
	})

	t.Run("anonymous is refused", func(t *testing.T) {
		anon(t, env.URL).status(rulesBase, http.StatusUnauthorized)
		anon(t, env.URL).status(rulesBase+"/"+serviceRepo+"/latency", http.StatusUnauthorized)
	})
}

func gauge(name string, value float64, attrs ...*commonpb.KeyValue) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Unit: "By", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
		DataPoints: []*metricspb.NumberDataPoint{{
			TimeUnixNano: uint64(time.Now().UnixNano()),
			Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: value},
			Attributes:   attrs,
		}},
	}}}
}

// The memory door (qits-3830): the daily memory table read over HTTP, folded
// from the container.memory.* points the ingest offers the tracker; qits:system
// (a service client) reads it beside the read roles.
func TestMemoryDoor(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	const path = "/observability/api/memory"
	system := as(t, env.URL, env.Idp.Mint(t, "qits-maintenance", "qits:system"))

	res := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
		attr("service.name", "qits-hungry"), attr("service.version", "2026.1201.1"), attr("container.id", "c-1"),
	}}
	svc(t, env, env.URL, "qits-hungry").ingest("metrics", pb(metricsOf(res,
		gauge(memory.PeakMetric, 900),
		gauge(memory.AnonMetric, 700),
		gauge(memory.LimitMetric, 1000),
		gauge(memory.EventsMetric, 2, attr(memory.EventAttribute, "oom_kill")),
	)))
	if n := env.Memory.Flush(ctx); n != 1 {
		t.Fatalf("flushed %d rows, want 1", n)
	}

	v := system.ok(path)
	eq(t, "default days", at(v, "days"), memory.DefaultDays)
	s := find(v, "service", "qits-hungry", "services")
	eq(t, "peak", at(s, "peakBytes"), 900)
	eq(t, "working set", at(s, "workingSetPeakBytes"), 700)
	eq(t, "limit", at(s, "limitBytes"), 1000)
	eq(t, "version", at(s, "versions", 0, "version"), "2026.1201.1")

	v = system.ok(path + "?days=3&service=qits-hungry")
	eq(t, "days", at(v, "days"), 3)
	eq(t, "services", size(v, "services"), 1)
	eq(t, "other service", size(system.ok(path+"?service=qits-other"), "services"), 0)
	eq(t, "max days", at(system.ok(path+"?days=35"), "days"), memory.MaxDays)

	for _, bad := range []string{"0", "36", "-1", "a-week", "1.5"} {
		r := system.status(path+"?days="+bad, http.StatusBadRequest)
		eq(t, "message", r.message(), "days must be a whole number from 1 to 35")
	}
	for _, role := range []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:agent"} {
		as(t, env.URL, env.Idp.Mint(t, "reader", role)).status(path, http.StatusOK)
	}
	as(t, env.URL, env.Idp.Mint(t, "reader", "qits:reader")).status(path, http.StatusForbidden)
	anon(t, env.URL).status(path, http.StatusUnauthorized)
}
