package server_test

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// Ported from WorkspaceTelemetryControllerTest: the UI's JSON routes answer
// from the store's buckets, scoped by ?source= or the repositoryId/workspaceId pair.
func TestWorkspaceTelemetryQueries(t *testing.T) {
	const (
		repo  = "repo-rest"
		ws    = "ws-42"
		scope = "repositoryId=" + repo + "&workspaceId=" + ws
	)
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	exporter := inContract(t, env, env.URL, repo, ws)

	seed := func(t *testing.T) {
		env.Reset(t)
		exporter.ingest("traces", pb(errorTraceRequest("svc", repo, ws, traceIDA, spanIDA)))
		exporter.ingest("logs", pb(logsRequest("svc", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "rest error log", traceIDA)))
		hold(t, env, metricsRequest("svc", repo, ws, 1.5, 3))
	}
	seedService := func(service, traceID, spanID string) {
		svc(t, env, env.URL, service).ingest("traces", pb(errorTraceRequest(service, "", "", traceID, spanID)))
		svc(t, env, env.URL, service).ingest("logs", pb(logsRequest(service, "", "", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "unscoped log", traceID)))
	}
	seedTwoTraces := func() {
		quick := span(traceIDB, spanIDB, "GET /quick", 5_000_000_000, 5_010_000_000)
		quick.Attributes = append(quick.Attributes, attr("http.route", "/quick"))
		exporter.ingest("traces", pb(traceRequest(resource("svc", repo, ws), quick)))
	}
	q := func(path string) any { return admin.ok(queryBase + path) }

	t.Run("errors group by trace", func(t *testing.T) {
		seed(t)
		v := q("/errors?" + scope)
		eq(t, "groups", size(v, "groups"), 1)
		eq(t, "traceId", at(v, "groups", 0, "traceId"), traceIDA)
		eq(t, "errorSpans", size(v, "groups", 0, "errorSpans"), 1)
		eq(t, "errorLogs body", at(v, "groups", 0, "errorLogs", 0, "body"), "rest error log")
		if text, _ := at(v, "groups", 0, "message").(string); !strings.HasPrefix(text, at(v, "groups", 0, "errorSpans", 0, "name").(string)) {
			t.Errorf("message %q does not start with the span's name", text)
		}
	})

	t.Run("a trace returns its spans and correlated logs", func(t *testing.T) {
		seed(t)
		v := q("/traces/" + traceIDA + "?" + scope)
		eq(t, "span", at(v, "trace", "spans", 0, "spanId"), spanIDA)
		eq(t, "log", at(v, "trace", "logs", 0, "body"), "rest error log")
	})

	t.Run("slow spans respect the threshold and both sorts", func(t *testing.T) {
		seed(t)
		v := q("/slow-spans?" + scope + "&thresholdMs=100")
		eq(t, "spans", size(v, "spans"), 1)
		if num(at(v, "spans", 0, "durationMs")) < 250 {
			t.Fatalf("durationMs: %v", at(v, "spans", 0, "durationMs"))
		}
		eq(t, "above threshold", size(q("/slow-spans?"+scope+"&thresholdMs=10000"), "spans"), 0)

		exporter.ingest("traces", pb(traceRequest(resource("svc", repo, ws),
			span(traceIDB, spanIDB, "GET /later", 2_000_000_000, 2_100_000_000))))
		v = q("/slow-spans?" + scope + "&thresholdMs=0")
		eq(t, "spans", size(v, "spans"), 2)
		eq(t, "duration first", at(v, "spans", 0, "spanId"), spanIDA)
		v = q("/slow-spans?" + scope + "&thresholdMs=0&sort=recent")
		eq(t, "recent first", at(v, "spans", 0, "spanId"), spanIDB)
		// An unreadable threshold falls back to the default (500ms), which the 250ms span is under.
		eq(t, "bad threshold", size(q("/slow-spans?"+scope+"&thresholdMs=soon"), "spans"), 0)
	})

	t.Run("logs filter by query and service", func(t *testing.T) {
		seed(t)
		v := q("/logs?" + scope + "&query=REST")
		eq(t, "logs", size(v, "logs"), 1)
		eq(t, "serviceName", at(v, "logs", 0, "serviceName"), "svc")
		eq(t, "unknown service", size(q("/logs?"+scope+"&service=unknown-svc"), "logs"), 0)
	})

	t.Run("logs filter by a severity floor", func(t *testing.T) {
		seed(t)
		exporter.ingest("logs", pb(logsRequest("svc", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "an info line", "")))
		exporter.ingest("logs", pb(logsRequest("svc", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_WARN, "a warning", "")))
		for floor, want := range map[string]int{"": 3, "&minSeverity=INFO": 3, "&minSeverity=warn": 2, "&minSeverity=ERROR": 1, "&minSeverity=17": 1, "&minSeverity=": 3} {
			eq(t, "floor "+floor, size(q("/logs?"+scope+floor), "logs"), want)
		}
		v := q("/logs?" + scope + "&minSeverity=warn")
		bodies := pluck(v, "body", "logs")
		if !contains(bodies, "a warning") || contains(bodies, "an info line") {
			t.Fatalf("WARN floor: %v", bodies)
		}
		eq(t, "ERROR floor", at(q("/logs?"+scope+"&minSeverity=ERROR"), "logs", 0, "body"), "rest error log")
		for _, bad := range []string{"nonsense", "0", "25", "-3"} {
			r := admin.status(queryBase+"/logs?"+scope+"&minSeverity="+bad, http.StatusBadRequest)
			mustContain(t, "minSeverity "+bad, r.message(), "TRACE, DEBUG, INFO, WARN, ERROR, FATAL")
		}
	})

	t.Run("metrics answer the latest point per series with a name filter", func(t *testing.T) {
		seed(t)
		eq(t, "metrics", size(q("/metrics?"+scope), "metrics"), 2)
		v := q("/metrics?" + scope + "&name=jvm.memory.used")
		eq(t, "named", size(v, "metrics"), 1)
		eq(t, "value", at(v, "metrics", 0, "value"), 1.5)
	})

	t.Run("metrics carry type, temporality and the latest histogram point", func(t *testing.T) {
		seed(t)
		hold(t, env, metricsOf(resource("svc", repo, ws),
			latencyHistogram("/work", 1_000, 1, 0, 0, 0),
			latencyHistogram("/work", 2_000, 2, 1, 1, 0)))
		v := q("/metrics?" + scope + "&name=http.server.request.duration")
		eq(t, "metrics", size(v, "metrics"), 1)
		m := at(v, "metrics", 0)
		eq(t, "type", at(m, "type"), "HISTOGRAM")
		eq(t, "temporality", at(m, "temporality"), "CUMULATIVE")
		eq(t, "epochNanos", at(m, "epochNanos"), 2000)
		eq(t, "count", at(m, "count"), 4)
		eq(t, "bounds", at(m, "bounds"), []any{0.1, 0.5, 1.0})
		eq(t, "counts", at(m, "counts"), []any{2.0, 1.0, 1.0, 0.0})
		eq(t, "scale", at(m, "scale"), nil)
		g := at(q("/metrics?"+scope+"&name=jvm.memory.used"), "metrics", 0)
		eq(t, "gauge type", at(g, "type"), "GAUGE")
		eq(t, "gauge temporality", at(g, "temporality"), nil)
		eq(t, "gauge count", at(g, "count"), nil)
	})

	t.Run("metric series answers each matching series oldest first", func(t *testing.T) {
		seed(t)
		hold(t, env, metricsOf(resource("svc", repo, ws),
			latencyHistogram("/work", 1_000, 1, 0, 0, 0),
			latencyHistogram("/health", 1_500, 5, 0, 0, 0),
			latencyHistogram("/work", 2_000, 2, 1, 1, 0)))
		series := "/metrics/series?" + scope + "&name=http.server.request.duration"
		v := q(series)
		eq(t, "series", size(v, "series"), 2)
		eq(t, "first route", at(v, "series", 0, "attributes", "http.route"), "/health")
		eq(t, "second route", at(v, "series", 1, "attributes", "http.route"), "/work")

		s := at(q(series+"&attr=http.route=/work"), "series")
		eq(t, "filtered", len(s.([]any)), 1)
		for k, want := range map[string]any{"name": "http.server.request.duration", "unit": "s", "type": "HISTOGRAM", "temporality": "CUMULATIVE", "serviceName": "svc"} {
			eq(t, k, at(s, 0, k), want)
		}
		eq(t, "points", size(s, 0, "points"), 2)
		eq(t, "p0 epoch", at(s, 0, "points", 0, "epochNanos"), 1000)
		eq(t, "p0 count", at(s, 0, "points", 0, "count"), 1)
		eq(t, "p1 epoch", at(s, 0, "points", 1, "epochNanos"), 2000)
		eq(t, "p1 counts", at(s, 0, "points", 1, "counts"), []any{2.0, 1.0, 1.0, 0.0})
		eq(t, "p1 min", at(s, 0, "points", 1, "min"), 0.05)
		eq(t, "p1 max", at(s, 0, "points", 1, "max"), 2.0)

		g := q("/metrics/series?" + scope + "&name=jvm.memory.used")
		eq(t, "gauge type", at(g, "series", 0, "type"), "GAUGE")
		eq(t, "gauge value", at(g, "series", 0, "points", 0, "value"), 1.5)
		eq(t, "gauge count", at(g, "series", 0, "points", 0, "count"), nil)
		eq(t, "no such route", size(q(series+"&attr=http.route=/nope"), "series"), 0)
		eq(t, "other service", size(q(series+"&service=other"), "series"), 0)
	})

	t.Run("metric series refuses a missing name or a malformed filter", func(t *testing.T) {
		seed(t)
		for _, bad := range []string{"", "&name=m&attr=noequals", "&name=m&attr==v", "&name=m&attr=k=a&attr=k=b"} {
			admin.status(queryBase+"/metrics/series?"+scope+bad, http.StatusBadRequest)
		}
	})

	t.Run("another workspace sees nothing", func(t *testing.T) {
		seed(t)
		eq(t, "groups", size(q("/errors?repositoryId="+repo+"&workspaceId=elsewhere"), "groups"), 0)
	})

	t.Run("sources list both kinds of bucket with their counts", func(t *testing.T) {
		seed(t)
		seedService("qits-ci", traceIDB, spanIDB)
		v := q("/sources")
		eq(t, "sources", size(v, "sources"), 2)
		svc := find(v, "key", "_service/qits-ci", "sources")
		eq(t, "kind", at(svc, "kind"), "SERVICE")
		eq(t, "label", at(svc, "label"), "qits-ci")
		eq(t, "repoName", at(svc, "repoName"), nil)
		eq(t, "spans", at(svc, "spans"), 1)
		eq(t, "logs", at(svc, "logs"), 1)
		eq(t, "services", at(svc, "services", 0, "name"), "qits-ci")
		if at(svc, "oldestReceivedAt") == nil {
			t.Fatal("oldestReceivedAt is null")
		}
		wsSrc := find(v, "key", "_workspace/"+testkit.ProjectSlug+"/"+repo+"/"+ws, "sources")
		eq(t, "ws kind", at(wsSrc, "kind"), "WORKSPACE")
		eq(t, "ws label", at(wsSrc, "label"), testkit.ProjectSlug+"/"+repo+"/"+ws)
		eq(t, "ws repositoryId", at(wsSrc, "repositoryId"), nil)
		eq(t, "ws repoName", at(wsSrc, "repoName"), repo)
		eq(t, "ws workspaceId", at(wsSrc, "workspaceId"), ws)
		eq(t, "ws metricSeries", at(wsSrc, "metricSeries"), 2)
	})

	t.Run("the store state reports the caps and what was dropped", func(t *testing.T) {
		seed(t)
		v := q("/store")
		if at(v, "startedAt") == nil {
			t.Fatal("startedAt is null")
		}
		for k, want := range map[string]int{"metricSeriesPerSource": 500, "pointsPerSeries": 120} {
			eq(t, k, at(v, "caps", k), want)
		}
		eq(t, "evictedMetricPoints", at(v, "evictedMetricPoints"), 0)
		eq(t, "evictedSpans", at(v, "evictedSpans"), 0)
		eq(t, "totalBytesBound", at(v, "totalBytesBound"), 3145728000)
		eq(t, "maxSources", at(v, "maxSources"), 200)
		eq(t, "sourceCount", at(v, "sourceCount"), 1)
		if num(at(v, "totalBytes")) <= 0 {
			t.Fatalf("totalBytes: %v", at(v, "totalBytes"))
		}
	})

	t.Run("a source reaches the service bucket no workspace pair can name", func(t *testing.T) {
		seed(t)
		seedService("qits-ci", traceIDB, spanIDB)
		v := q("/traces/" + traceIDB + "?source=_service/qits-ci")
		eq(t, "spanId", at(v, "trace", "spans", 0, "spanId"), spanIDB)
		eq(t, "serviceName", at(v, "trace", "spans", 0, "serviceName"), "qits-ci")
		eq(t, "log", at(v, "trace", "logs", 0, "body"), "unscoped log")
		v = q("/errors?source=_service/qits-ci")
		eq(t, "groups", size(v, "groups"), 1)
		eq(t, "group service", at(v, "groups", 0, "serviceName"), "qits-ci")
		eq(t, "logs", size(q("/logs?source=_service/qits-ci"), "logs"), 1)
		eq(t, "slow spans", size(q("/slow-spans?source=_service/qits-ci&thresholdMs=0"), "spans"), 1)
	})

	t.Run("a source wins over the pair when both are given", func(t *testing.T) {
		seed(t)
		seedService("qits-ci", traceIDB, spanIDB)
		v := q("/logs?source=_service/qits-ci&" + scope)
		eq(t, "logs", size(v, "logs"), 1)
		eq(t, "body", at(v, "logs", 0, "body"), "unscoped log")
	})

	t.Run("without a source the log tail merges every service, and no workspace", func(t *testing.T) {
		seed(t)
		seedService("qits-ci", traceIDB, spanIDB)
		seedService("qits-idp", traceIDA, spanIDA)
		v := q("/logs")
		eq(t, "logs", size(v, "logs"), 2)
		eq(t, "total", at(v, "total"), 2)
		eq(t, "ci source", at(find(v, "serviceName", "qits-ci", "logs"), "source"), "_service/qits-ci")
		eq(t, "idp source", at(find(v, "serviceName", "qits-idp", "logs"), "source"), "_service/qits-idp")
		eq(t, "by service", at(q("/logs?service=qits-ci"), "logs", 0, "body"), "unscoped log")
		eq(t, "by query", size(q("/logs?query=unscoped"), "logs"), 2)
		eq(t, "a workspace's by query", size(q("/logs?query=rest"), "logs"), 0)
		eq(t, "truncated", at(q("/logs?limit=1"), "truncated"), true)
	})

	t.Run("traceId narrows the log tail to one trace", func(t *testing.T) {
		seed(t)
		seedService("qits-ci", traceIDB, spanIDB)
		v := q("/logs?traceId=" + traceIDB)
		eq(t, "logs", size(v, "logs"), 1)
		eq(t, "traceId", at(v, "logs", 0, "traceId"), traceIDB)
		eq(t, "within the pair", size(q("/logs?"+scope+"&traceId="+traceIDB), "logs"), 0)
	})

	t.Run("an unknown source is empty rather than a 404", func(t *testing.T) {
		seed(t)
		v := q("/logs?source=_service/not-a-service")
		eq(t, "logs", size(v, "logs"), 0)
		eq(t, "total", at(v, "total"), 0)
		eq(t, "truncated", at(v, "truncated"), false)
		eq(t, "traces", size(q("/traces?source=_service/not-a-service"), "traces"), 0)
		eq(t, "trace", size(q("/traces/"+traceIDA+"?source=_service/not-a-service"), "trace", "spans"), 0)
		if contains(pluck(q("/sources"), "key", "sources"), "_service/not-a-service") {
			t.Fatal("an unknown source was listed")
		}
	})

	t.Run("the trace list summarises each trace under both lenses", func(t *testing.T) {
		seed(t)
		seedTwoTraces()
		v := q("/traces?" + scope + "&sort=recent")
		eq(t, "traces", size(v, "traces"), 2)
		eq(t, "total", at(v, "total"), 2)
		eq(t, "truncated", at(v, "truncated"), false)
		tr := at(v, "traces", 0)
		for k, want := range map[string]any{"traceId": traceIDB, "rootName": "GET /quick", "rootService": "svc", "rootRoute": "/quick", "durationMs": 10, "spanCount": 1, "errorSpanCount": 0, "hasException": false, "rootMissing": false} {
			eq(t, k, at(tr, k), want)
		}
		if !contains(at(tr, "services").([]any), "svc") {
			t.Fatalf("services: %v", at(tr, "services"))
		}
		tr = at(q("/traces?"+scope+"&sort=duration"), "traces", 0)
		for k, want := range map[string]any{"traceId": traceIDA, "durationMs": 250, "errorSpanCount": 1, "hasException": true} {
			eq(t, k, at(tr, k), want)
		}
	})

	t.Run("the trace list defaults to recent and filters on threshold and service", func(t *testing.T) {
		seed(t)
		seedTwoTraces()
		eq(t, "default lens", at(q("/traces?"+scope), "traces", 0, "traceId"), traceIDB)
		v := q("/traces?" + scope + "&thresholdMs=100")
		eq(t, "threshold", size(v, "traces"), 1)
		eq(t, "threshold trace", at(v, "traces", 0, "traceId"), traceIDA)
		eq(t, "service", size(q("/traces?"+scope+"&service=nobody"), "traces"), 0)
	})

	t.Run("a trace with no buffered root is flagged rather than guessed at", func(t *testing.T) {
		env.Reset(t)
		child := span(traceIDA, spanIDB, "child work", 2_000_000_000, 2_100_000_000)
		child.ParentSpanId = hexBytes(spanIDA)
		exporter.ingest("traces", pb(traceRequest(resource("svc", repo, ws), child)))
		v := q("/traces?" + scope)
		eq(t, "traces", size(v, "traces"), 1)
		eq(t, "rootMissing", at(v, "traces", 0, "rootMissing"), true)
		eq(t, "rootName", at(v, "traces", 0, "rootName"), "child work")
		eq(t, "rootRoute", at(v, "traces", 0, "rootRoute"), nil)
	})

	t.Run("a limit bounds the answer and says so", func(t *testing.T) {
		seed(t)
		for i := range 5 {
			exporter.ingest("logs", pb(logsRequest("svc", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "bulk log "+strconv.Itoa(i), "")))
		}
		v := q("/logs?" + scope + "&limit=2")
		eq(t, "logs", size(v, "logs"), 2)
		eq(t, "total", at(v, "total"), 6)
		eq(t, "truncated", at(v, "truncated"), true)
		eq(t, "newest last", at(v, "logs", 1, "body"), "bulk log 4")
		v = q("/logs?" + scope)
		eq(t, "default limit", size(v, "logs"), 6)
		eq(t, "not truncated", at(v, "truncated"), false)
	})

	t.Run("an impossible limit or integer is refused rather than clamped", func(t *testing.T) {
		seed(t)
		for _, bad := range []string{"0", "-1", "1001", "many"} {
			r := admin.status(queryBase+"/logs?"+scope+"&limit="+url.QueryEscape(bad), http.StatusBadRequest)
			eq(t, "message", r.message(), "limit must be between 1 and 1000")
		}
		for _, route := range []string{"/errors", "/slow-spans", "/traces"} {
			admin.status(queryBase+route+"?"+scope+"&limit=0", http.StatusBadRequest)
			r := admin.status(queryBase+route+"?"+scope+"&sinceMinutes=soon", http.StatusBadRequest)
			eq(t, "sinceMinutes", r.message(), "sinceMinutes must be an integer")
			admin.status(queryBase+route+"?"+scope+"&sinceMinutes=60", http.StatusOK)
		}
		admin.status(queryBase+"/logs?"+scope+"&sinceMinutes=x", http.StatusBadRequest)
		admin.status(queryBase+"/logs?"+scope+"&limit=1000&sinceMinutes=60", http.StatusOK)
	})

	t.Run("service narrows errors, slow spans and metrics", func(t *testing.T) {
		seed(t)
		eq(t, "errors svc", size(q("/errors?"+scope+"&service=svc"), "groups"), 1)
		eq(t, "errors other", size(q("/errors?"+scope+"&service=other"), "groups"), 0)
		eq(t, "slow other", size(q("/slow-spans?"+scope+"&thresholdMs=0&service=other"), "spans"), 0)
		eq(t, "metrics svc", size(q("/metrics?"+scope+"&service=svc"), "metrics"), 2)
		eq(t, "metrics other", size(q("/metrics?"+scope+"&service=other"), "metrics"), 0)
	})
}
