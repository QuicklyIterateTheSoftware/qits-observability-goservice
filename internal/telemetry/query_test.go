package telemetry_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// The query service against the PostgreSQL ring: ported from TelemetryQueryServiceTracesTest and
// the read-side scenarios of TelemetryStoreTest, plus every branch of the remaining queries.

// qT0 is 2026-10-01T18:00:00Z, the reference instant of the query tests.
var qT0 = time.Date(2026, 10, 1, 18, 0, 0, 0, time.UTC)

type queryFixture struct {
	pool  *db.Pool
	clk   *clock
	ring  *telemetry.RingStore
	query *telemetry.QueryService
}

func newQueryFixture(t *testing.T, cfg telemetry.RingConfig) *queryFixture {
	t.Helper()
	f := &queryFixture{pool: testkit.OpenDB(t), clk: &clock{now: qT0}}
	cfg.Now = f.clk.Now
	f.ring = telemetry.NewRingStore(f.pool, cfg)
	f.query = &telemetry.QueryService{Ring: f.ring, Now: f.clk.Now}
	return f
}

func (f *queryFixture) spans(t *testing.T, spans ...telemetry.StoredSpan) {
	t.Helper()
	if err := f.ring.AddSpans(context.Background(), spans); err != nil {
		t.Fatalf("AddSpans: %v", err)
	}
}

func (f *queryFixture) logs(t *testing.T, logs ...telemetry.StoredLog) {
	t.Helper()
	if err := f.ring.AddLogs(context.Background(), logs); err != nil {
		t.Fatalf("AddLogs: %v", err)
	}
}

func (f *queryFixture) metrics(t *testing.T, pts ...telemetry.MetricPoint) {
	t.Helper()
	if err := f.ring.AddMetrics(context.Background(), pts); err != nil {
		t.Fatalf("AddMetrics: %v", err)
	}
}

func (f *queryFixture) exec(t *testing.T, sql string) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

const (
	projectA = "00000000-0000-4000-8000-0000000000a1"
	projectB = "00000000-0000-4000-8000-0000000000b2"
)

func wsResource(service, repo, ws string) map[string]string {
	return map[string]string{
		"service.name": service, "qits.project.id": projectA, "qits.project.slug": "proj",
		"qits.repository.name": repo, "qits.workspace.id": ws,
	}
}

// qSpan builds a span of service in the bucket res names.
func qSpan(traceID, spanID, parent, name, service string, startNanos, durMs int64, res map[string]string, recvMs int64) telemetry.StoredSpan {
	return telemetry.StoredSpan{
		TraceID: traceID, SpanID: spanID, ParentSpanID: parent, ServiceName: service, ScopeName: "scope",
		Name: name, Kind: "SERVER", StartEpochNanos: startNanos, EndEpochNanos: startNanos + durMs*1_000_000,
		Status: "UNSET", Attributes: map[string]string{}, Events: []telemetry.SpanEvent{},
		ResourceAttributes: res, ReceivedAtMillis: recvMs,
	}
}

func qLog(traceID, service, body string, sev int32, epochNanos int64, res map[string]string, recvMs int64) telemetry.StoredLog {
	text := map[bool]string{true: "ERROR", false: "INFO"}[sev >= 17]
	return telemetry.StoredLog{
		EpochNanos: epochNanos, SeverityNumber: sev, SeverityText: text, Body: body, TraceID: traceID,
		ServiceName: service, Attributes: map[string]string{}, ResourceAttributes: res, ReceivedAtMillis: recvMs,
	}
}

func qPoint(name string, attrs map[string]string, res map[string]string, at int64) telemetry.MetricPoint {
	return telemetry.MetricPoint{
		Name: name, Unit: "By", Type: "GAUGE", Value: float64(at), EpochNanos: at * 1_000_000,
		Attributes: attrs, ServiceName: res["service.name"], ResourceAttributes: res, ReceivedAtMillis: at,
	}
}

func intp(n int) *int { return &n }

// --- TelemetryQueryServiceTracesTest: the trace summary's route derivation --------------------

func TestTraceSummaryRouteDerivation(t *testing.T) {
	const key = "_workspace/proj/repo-routes/ws-2"
	res := wsResource("svc", "repo-routes", "ws-2")
	f := newQueryFixture(t, telemetry.RingConfig{})
	recv := qT0.UnixMilli()
	withAttrs := func(sp telemetry.StoredSpan, attrs map[string]string) telemetry.StoredSpan {
		sp.Attributes = attrs
		return sp
	}
	f.spans(t,
		withAttrs(qSpan("trace-templated", "s1", "", "GET /users/{id}", "svc", 1e9, 250, res, recv),
			map[string]string{"http.route": "/users/{id}", "url.path": "/users/42"}),
		withAttrs(qSpan("trace-path", "s1", "", "GET /users/42", "svc", 1e9, 250, res, recv),
			map[string]string{"url.path": "/users/42"}),
		qSpan("trace-bare", "s1", "", "consume orders", "svc", 1e9, 250, res, recv),
		withAttrs(qSpan("trace-blank", "s1", "", "GET /users/42", "svc", 1e9, 250, res, recv),
			map[string]string{"http.route": "  ", "url.path": "/users/42"}),
		withAttrs(qSpan("trace-rootless", "s2", "s-evicted", "later child", "svc", 3e9, 250, res, recv),
			map[string]string{"http.route": "/late/{id}"}),
		withAttrs(qSpan("trace-rootless", "s1", "s-evicted", "earliest child", "svc", 1e9, 250, res, recv),
			map[string]string{"http.route": "/early/{id}"}),
	)
	page, err := f.query.TracesIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortRecent, 100)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]telemetry.TelemetryTraceSummaryDto{}
	for _, s := range page.Items {
		byID[s.TraceID] = s
	}
	route := func(id string) string {
		if r := byID[id].RootRoute; r != nil {
			return *r
		}
		return "<nil>"
	}
	for id, want := range map[string]string{
		"trace-templated": "/users/{id}", // the templated route wins over the concrete path
		"trace-path":      "/users/42",   // the concrete path stands in
		"trace-bare":      "<nil>",       // neither attribute: null rather than a guess
		"trace-blank":     "/users/42",   // a blank route reads as absent
		"trace-rootless":  "/early/{id}", // the route follows the stand-in span
	} {
		if got := route(id); got != want {
			t.Errorf("%s: rootRoute = %s, want %s", id, got, want)
		}
	}
	rootless := byID["trace-rootless"]
	if !rootless.RootMissing || rootless.RootName != "earliest child" || rootless.SpanCount != 2 {
		t.Errorf("rootless = %+v", rootless)
	}
	if rootless.DurationMs != 2250 || rootless.StartEpochNanos != 1e9 {
		t.Errorf("rootless span: start=%d duration=%d", rootless.StartEpochNanos, rootless.DurationMs)
	}
	if byID["trace-bare"].RootMissing {
		t.Error("a trace with a root is not root-missing")
	}
}

// --- traces, slow spans, errors, one trace ----------------------------------------------------

func TestTracesInFiltersSortsAndPages(t *testing.T) {
	const key = "_service/edge"
	edge := map[string]string{"service.name": "edge"}
	f := newQueryFixture(t, telemetry.RingConfig{})
	now := qT0.UnixMilli()
	old := qT0.Add(-2 * time.Hour).UnixMilli()

	errSpan := qSpan("t-fast", "f2", "f1", "db", "db", 2e9, 5, edge, now)
	errSpan.Status = "ERROR"
	excSpan := qSpan("t-fast", "f3", "f1", "cache", "cache", 2e9, 5, edge, now)
	excSpan.Events = []telemetry.SpanEvent{telemetry.NewSpanEvent("exception", 1, nil)}
	f.spans(t,
		qSpan("t-slow", "s1", "", "GET /slow", "edge", 1e9, 900, edge, now),
		qSpan("t-fast", "f1", "", "GET /fast", "edge", 2e9, 10, edge, now),
		errSpan, excSpan,
		qSpan("t-mid", "m1", "", "GET /mid", "edge", 3e9, 400, edge, now),
		// An old trace that has one recent span is still in the window.
		qSpan("t-old", "o1", "", "GET /old", "edge", 4e9, 50, edge, old),
		qSpan("t-old", "o2", "o1", "late child", "other", 4e9, 50, edge, now),
		// Entirely outside a 60-minute window.
		qSpan("t-ancient", "a1", "", "GET /ancient", "edge", 5e9, 1000, edge, old),
	)
	ctx := context.Background()

	ids := func(p telemetry.Page[telemetry.TelemetryTraceSummaryDto]) []string {
		out := []string{}
		for _, s := range p.Items {
			out = append(out, s.TraceID)
		}
		return out
	}

	byDuration, err := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortDuration, 100)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(byDuration); !reflect.DeepEqual(got, []string{"t-ancient", "t-slow", "t-mid", "t-old", "t-fast"}) {
		t.Errorf("by duration: %v", got)
	}
	recent, _ := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortRecent, 100)
	if got := ids(recent); !reflect.DeepEqual(got, []string{"t-ancient", "t-old", "t-mid", "t-fast", "t-slow"}) {
		t.Errorf("recent: %v", got)
	}
	windowed, _ := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, intp(60), telemetry.SortDuration, 100)
	if got := ids(windowed); !reflect.DeepEqual(got, []string{"t-slow", "t-mid", "t-old", "t-fast"}) {
		t.Errorf("last 60 minutes: %v", got)
	}
	slow, _ := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 400, nil, telemetry.SortDuration, 100)
	if got := ids(slow); !reflect.DeepEqual(got, []string{"t-ancient", "t-slow", "t-mid"}) {
		t.Errorf("threshold 400ms: %v", got)
	}
	other, _ := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "other", 0, nil, telemetry.SortDuration, 100)
	if got := ids(other); !reflect.DeepEqual(got, []string{"t-old"}) {
		t.Errorf("service other: %v", got)
	}
	paged, _ := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortDuration, 2)
	if got := ids(paged); !reflect.DeepEqual(got, []string{"t-ancient", "t-slow"}) || paged.Total != 5 || !paged.Truncated {
		t.Errorf("limit 2: %v total=%d truncated=%v", got, paged.Total, paged.Truncated)
	}
	exact, _ := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortDuration, 5)
	if exact.Truncated || exact.Total != 5 {
		t.Errorf("exactly the limit is not truncated: %+v", exact)
	}

	var fast telemetry.TelemetryTraceSummaryDto
	for _, s := range byDuration.Items {
		if s.TraceID == "t-fast" {
			fast = s
		}
	}
	if fast.SpanCount != 3 || fast.ErrorSpanCount != 1 || !fast.HasException || fast.RootName != "GET /fast" || fast.RootService != "edge" {
		t.Errorf("t-fast = %+v", fast)
	}
	if !reflect.DeepEqual(fast.Services, []string{"edge", "db", "cache"}) {
		t.Errorf("services in first-seen order: %v", fast.Services)
	}

	empty, err := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: "nobody"}, "", 0, nil, telemetry.SortRecent, 10)
	if err != nil || empty.Items == nil || len(empty.Items) != 0 || empty.Total != 0 {
		t.Errorf("an empty source answers an empty page: %+v %v", empty, err)
	}
}

func TestSlowSpansIn(t *testing.T) {
	const key = "_service/edge"
	edge := map[string]string{"service.name": "edge"}
	f := newQueryFixture(t, telemetry.RingConfig{})
	now := qT0.UnixMilli()
	old := qT0.Add(-2 * time.Hour).UnixMilli()
	f.spans(t,
		qSpan("t1", "a", "", "a", "edge", 1e9, 100, edge, now),
		qSpan("t1", "b", "a", "b", "db", 2e9, 300, edge, now),
		qSpan("t2", "c", "", "c", "edge", 3e9, 200, edge, old),
		qSpan("t3", "d", "", "d", "edge", 4e9, 5, edge, now),
	)
	ctx := context.Background()
	names := func(p telemetry.Page[telemetry.TelemetrySpanDto]) []string {
		out := []string{}
		for _, s := range p.Items {
			out = append(out, s.Name)
		}
		return out
	}
	cases := []struct {
		name    string
		service string
		thresh  int64
		since   *int
		sort    telemetry.SpanSort
		limit   int
		want    []string
	}{
		{"by duration", "", 0, nil, telemetry.SortDuration, 10, []string{"b", "c", "a", "d"}},
		{"recent", "", 0, nil, telemetry.SortRecent, 10, []string{"d", "c", "b", "a"}},
		{"threshold", "", 100, nil, telemetry.SortDuration, 10, []string{"b", "c", "a"}},
		{"since", "", 0, intp(60), telemetry.SortDuration, 10, []string{"b", "a", "d"}},
		{"service", "edge", 0, nil, telemetry.SortDuration, 10, []string{"c", "a", "d"}},
		{"limit", "", 0, nil, telemetry.SortDuration, 1, []string{"b"}},
	}
	for _, c := range cases {
		page, err := f.query.SlowSpansIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, c.service, c.thresh, c.since, c.sort, c.limit)
		if err != nil {
			t.Fatal(err)
		}
		if got := names(page); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
		if page.Total != len(c.want) && c.name != "limit" {
			t.Errorf("%s: total %d", c.name, page.Total)
		}
	}
	if p, _ := f.query.SlowSpansIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortDuration, 1); p.Total != 4 || !p.Truncated {
		t.Errorf("limit page: %+v", p)
	}
}

func TestErrorsInGroupsErrorSpansAndLogsByTrace(t *testing.T) {
	const key = "_workspace/proj/repo/ws-1"
	res := wsResource("svc", "repo", "ws-1")
	f := newQueryFixture(t, telemetry.RingConfig{})
	now := qT0.UnixMilli()
	old := qT0.Add(-2 * time.Hour).UnixMilli()

	errA := qSpan("trace-a", "a2", "a1", "db call", "db", 2e9, 5, res, now-10)
	errA.Status = "ERROR"
	errA2 := qSpan("trace-a", "a3", "a1", "earlier db call", "db", 1e9, 5, res, now-10)
	errA2.Status = "ERROR"
	excB := qSpan("trace-b", "b1", "", "throws", "api", 1e9, 5, res, now-5)
	excB.Events = []telemetry.SpanEvent{telemetry.NewSpanEvent("exception", 1, nil)}
	oldErr := qSpan("trace-old", "o1", "", "old", "api", 1e9, 5, res, old)
	oldErr.Status = "ERROR"
	f.spans(t,
		qSpan("trace-a", "a1", "", "GET /a", "api", 1e9, 50, res, now-10), // fine: not an error
		errA, errA2, excB, oldErr,
	)
	f.logs(t,
		qLog("trace-a", "api", "a broke later", 17, 3e9, res, now-1),
		qLog("trace-a", "api", "a broke first", 17, 2e9, res, now-1),
		qLog("trace-a", "api", "just info", 9, 2e9, res, now-1),
		qLog("trace-c", "worker", "logs only", 21, 1e9, res, now-3),
	)
	ctx := context.Background()

	page, err := f.query.ErrorsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, g := range page.Items {
		order = append(order, g.TraceID)
	}
	// Newest-touched trace first: trace-a's newest error log arrived last.
	if !reflect.DeepEqual(order, []string{"trace-a", "trace-c", "trace-b", "trace-old"}) {
		t.Fatalf("groups = %v", order)
	}
	a := page.Items[0]
	if a.ServiceName != "db" || len(a.ErrorSpans) != 2 || a.ErrorSpans[0].Name != "earlier db call" {
		t.Errorf("trace-a spans = %+v", a)
	}
	if len(a.ErrorLogs) != 2 || a.ErrorLogs[0].Body != "a broke first" || a.ErrorLogs[1].Body != "a broke later" {
		t.Errorf("trace-a logs = %+v", a.ErrorLogs)
	}
	if c := page.Items[1]; c.ServiceName != "worker" || len(c.ErrorSpans) != 0 || c.ErrorSpans == nil {
		t.Errorf("a logs-only group takes its service from the logs: %+v", c)
	}
	if b := page.Items[2]; len(b.ErrorSpans) != 1 || len(b.ErrorLogs) != 0 || b.ErrorLogs == nil {
		t.Errorf("an exception event makes an error group: %+v", b)
	}

	windowed, _ := f.query.ErrorsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", intp(60), 100)
	if windowed.Total != 3 {
		t.Errorf("last 60 minutes: %d groups", windowed.Total)
	}
	api, _ := f.query.ErrorsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "api", nil, 100)
	if api.Total != 3 { // trace-a (logs), trace-b, trace-old
		t.Errorf("service api: %d groups", api.Total)
	}
	limited, _ := f.query.ErrorsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", nil, 1)
	if len(limited.Items) != 1 || !limited.Truncated || limited.Total != 4 {
		t.Errorf("limit 1: %+v", limited)
	}
}

func TestTraceInReturnsTheTracesSpansAndLogs(t *testing.T) {
	const key = "_workspace/proj/repo/ws-1"
	res := wsResource("svc", "repo", "ws-1")
	f := newQueryFixture(t, telemetry.RingConfig{})
	recv := qT0.UnixMilli()
	f.spans(t,
		qSpan(traceIDA, "s2", "s1", "child", "svc", 2e9, 5, res, recv),
		qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 50, res, recv),
		qSpan(traceIDB, "x1", "", "other", "svc", 1e9, 5, res, recv),
	)
	f.logs(t,
		qLog(traceIDA, "svc", "second", 9, 3e9, res, recv),
		qLog(traceIDA, "svc", "first", 9, 2e9, res, recv),
		qLog(traceIDB, "svc", "other", 9, 1e9, res, recv),
	)
	ctx := context.Background()
	tr, err := f.query.TraceIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, traceIDA)
	if err != nil {
		t.Fatal(err)
	}
	if tr.TraceID != traceIDA || len(tr.Spans) != 2 || tr.Spans[0].Name != "root" || tr.Spans[1].Name != "child" {
		t.Errorf("spans = %+v", tr.Spans)
	}
	if len(tr.Logs) != 2 || tr.Logs[0].Body != "first" || tr.Logs[1].Body != "second" {
		t.Errorf("logs = %+v", tr.Logs)
	}
	none, err := f.query.TraceIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "ffff")
	if err != nil || none.Spans == nil || none.Logs == nil || len(none.Spans)+len(none.Logs) != 0 {
		t.Errorf("an unknown trace is empty, not null: %+v %v", none, err)
	}
}

// --- logs --------------------------------------------------------------------------------------

func TestSearchLogsIn(t *testing.T) {
	ci := map[string]string{"service.name": "qits-ci"}
	idp := map[string]string{"service.name": "qits-idp"}
	f := newQueryFixture(t, telemetry.RingConfig{})
	now := qT0.UnixMilli()
	old := qT0.Add(-2 * time.Hour).UnixMilli()
	fp := strings.Repeat("ab", 16)
	fingerprinted := qLog(traceIDA, "qits-ci", "Connection refused", 17, 3e9, ci, now)
	fingerprinted.Attributes = map[string]string{telemetry.FingerprintAttribute: fp}
	f.logs(t,
		fingerprinted,
		qLog("", "qits-ci", "started in 3s", 9, 1e9, ci, now),
		qLog("", "qits-ci", "ancient", 9, 5e8, ci, old),
	)
	f.logs(t, qLog(traceIDB, "qits-idp", "token rejected", 13, 2e9, idp, now))
	ctx := context.Background()
	warn := int32(13)
	bodies := func(p telemetry.Page[telemetry.TelemetryLogDto]) []string {
		out := []string{}
		for _, l := range p.Items {
			out = append(out, l.Body)
		}
		return out
	}
	cases := []struct {
		name                      string
		source, query, svc, trace string
		fingerprint               string
		since                     *int
		minSev                    *int32
		limit                     int
		want                      []string
		wantTotal                 int
		wantTruncated             bool
	}{
		{name: "every source, oldest first", limit: 100, want: []string{"ancient", "started in 3s", "token rejected", "Connection refused"}, wantTotal: 4},
		{name: "one source", source: "_service/qits-idp", limit: 100, want: []string{"token rejected"}, wantTotal: 1},
		{name: "since", since: intp(60), limit: 100, want: []string{"started in 3s", "token rejected", "Connection refused"}, wantTotal: 3},
		{name: "service", svc: "qits-ci", limit: 100, want: []string{"ancient", "started in 3s", "Connection refused"}, wantTotal: 3},
		{name: "trace", trace: traceIDB, limit: 100, want: []string{"token rejected"}, wantTotal: 1},
		{name: "fingerprint", fingerprint: fp, limit: 100, want: []string{"Connection refused"}, wantTotal: 1},
		{name: "min severity", minSev: &warn, limit: 100, want: []string{"token rejected", "Connection refused"}, wantTotal: 2},
		{name: "query matches the body ignoring case", query: "REFUSED", limit: 100, want: []string{"Connection refused"}, wantTotal: 1},
		{name: "query matches the severity text", query: "error", limit: 100, want: []string{"Connection refused"}, wantTotal: 1},
		{name: "truncation keeps the newest", limit: 2, want: []string{"token rejected", "Connection refused"}, wantTotal: 4, wantTruncated: true},
	}
	for _, c := range cases {
		page, err := f.query.SearchLogsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: c.source}, c.query, c.since, c.svc, c.minSev, c.trace, c.fingerprint, c.limit)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := bodies(page); !reflect.DeepEqual(got, c.want) || page.Total != c.wantTotal || page.Truncated != c.wantTruncated {
			t.Errorf("%s: %v total=%d truncated=%v", c.name, got, page.Total, page.Truncated)
		}
	}
	if page, _ := f.query.SearchLogsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{}, "", nil, "", nil, "", "", 100); page.Items[0].Source != "_service/qits-ci" {
		t.Errorf("a log names its source: %+v", page.Items[0])
	}
}

// --- metrics -----------------------------------------------------------------------------------

func TestMetricsInReturnsTheLatestPointPerSeries(t *testing.T) {
	const key = "_workspace/proj/repo/ws-1"
	res := wsResource("svc", "repo", "ws-1")
	other := wsResource("other", "repo", "ws-1")
	f := newQueryFixture(t, telemetry.RingConfig{})
	// Ported from metricSeriesReplaceInPlace…: a series reports again, the read shows its newest point.
	f.metrics(t, qPoint("m1", map[string]string{"k": "b"}, res, 1))
	f.metrics(t, qPoint("m1", map[string]string{"k": "a"}, res, 2))
	f.metrics(t, qPoint("m1", map[string]string{"k": "b"}, res, 3))
	f.metrics(t, qPoint("m0", map[string]string{}, other, 4))
	ctx := context.Background()

	all, err := f.query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", "")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range all {
		got = append(got, fmt.Sprintf("%s/%s=%g", m.Name, m.Attributes["k"], m.Value))
	}
	// By name, then by when the series was first seen.
	if !reflect.DeepEqual(got, []string{"m0/=4", "m1/b=3", "m1/a=2"}) {
		t.Errorf("latest points = %v", got)
	}
	if byName, _ := f.query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "m0", ""); len(byName) != 1 || byName[0].Name != "m0" {
		t.Errorf("by name: %+v", byName)
	}
	if bySvc, _ := f.query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", "svc"); len(bySvc) != 2 {
		t.Errorf("by service: %+v", bySvc)
	}
	if none, err := f.query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: "nope"}, "", ""); err != nil || none == nil || len(none) != 0 {
		t.Errorf("an unknown source answers [], got %v %v", none, err)
	}
}

func TestMetricSeriesAndHistoryReads(t *testing.T) {
	const key = "_workspace/proj/repo/ws-1"
	res := wsResource("svc", "repo", "ws-1")
	f := newQueryFixture(t, telemetry.RingConfig{MaxPointsPerSeries: 3})
	// Ported from historyReadsMatchByNameAndEveryAttributeFilterEntry.
	f.metrics(t,
		qPoint("http", map[string]string{"route": "/b", "method": "GET"}, res, 1),
		qPoint("http", map[string]string{"route": "/a", "method": "GET"}, res, 2),
		qPoint("http", map[string]string{"route": "/a", "method": "GET"}, res, 3),
		qPoint("other", map[string]string{"route": "/a"}, res, 4),
	)
	// Ported from eachSeriesKeepsABoundedRingOfItsRecentPoints (the read caps at MaxPointsPerSeries).
	for i := int64(10); i <= 14; i++ {
		f.metrics(t, qPoint("ring", map[string]string{"k": "a"}, res, i))
	}
	ctx := context.Background()

	values := func(pts []telemetry.MetricPoint) []float64 {
		out := []float64{}
		for _, p := range pts {
			out = append(out, p.Value)
		}
		return out
	}
	if h, _ := f.query.MetricHistoryIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "http", nil); len(h) != 2 {
		t.Errorf("http series = %d", len(h))
	}
	routeA, _ := f.query.MetricHistoryIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "http", map[string]string{"route": "/a"})
	if len(routeA) != 1 || !reflect.DeepEqual(values(routeA[0]), []float64{2, 3}) {
		t.Errorf("route /a = %v", routeA)
	}
	if h, _ := f.query.MetricHistoryIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "http", map[string]string{"route": "/c"}); len(h) != 0 {
		t.Errorf("route /c = %v", h)
	}
	if h, _ := f.query.MetricHistoryIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "missing", nil); len(h) != 0 {
		t.Errorf("missing metric = %v", h)
	}
	if h, _ := f.query.MetricHistoryIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: "nope"}, "http", nil); len(h) != 0 {
		t.Errorf("unknown source = %v", h)
	}
	ring, _ := f.query.MetricHistoryIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "ring", nil)
	if len(ring) != 1 || !reflect.DeepEqual(values(ring[0]), []float64{12, 13, 14}) {
		t.Errorf("the oldest points leave the read, the rest stay oldest first: %v", ring)
	}

	series, err := f.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "http", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(series) != 2 || series[0].Attributes["route"] != "/a" || series[1].Attributes["route"] != "/b" {
		t.Errorf("series sorted by attributes: %+v", series)
	}
	if len(series[0].Points) != 2 || series[0].Points[1].Value != 3 {
		t.Errorf("series points = %+v", series[0].Points)
	}
	filtered, _ := f.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "http", "", []string{"route=/b", "method=GET", "route=/b"})
	if len(filtered) != 1 || filtered[0].Attributes["route"] != "/b" {
		t.Errorf("attr filter: %+v", filtered)
	}
	if other, _ := f.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "http", "nobody", nil); len(other) != 0 {
		t.Errorf("service filter: %+v", other)
	}
	if _, err := f.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, " ", "", nil); !errors.Is(err, telemetry.ErrBadRequest) || !strings.Contains(err.Error(), "name is required") {
		t.Errorf("blank name: %v", err)
	}
	if _, err := f.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "http", "", []string{"novalue"}); !errors.Is(err, telemetry.ErrBadRequest) {
		t.Errorf("bad attr: %v", err)
	}
}

func TestMetricHistoryReadsAtLeastOnePoint(t *testing.T) {
	const key = "_service/svc"
	res := map[string]string{"service.name": "svc"}
	f := newQueryFixture(t, telemetry.RingConfig{})
	f.metrics(t, qPoint("m", nil, res, 1), qPoint("m", nil, res, 2))
	// A configured cap below one still returns the newest point.
	q := &telemetry.QueryService{Ring: telemetry.NewRingStore(f.pool, telemetry.RingConfig{MaxPointsPerSeries: -1})}
	h, err := q.MetricHistoryIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "m", nil)
	if err != nil || len(h) != 1 {
		t.Fatalf("history = %v %v", h, err)
	}
	if n := len(h[0]); n < 1 {
		t.Errorf("points = %d", n)
	}
}

func TestParseAttributeFilters(t *testing.T) {
	got, err := telemetry.ParseAttributeFilters([]string{"a=1", "b=x=y", "c=", "a=1"})
	if err != nil || !reflect.DeepEqual(got, map[string]string{"a": "1", "b": "x=y", "c": ""}) {
		t.Errorf("filters = %v %v", got, err)
	}
	if got, err := telemetry.ParseAttributeFilters(nil); err != nil || len(got) != 0 {
		t.Errorf("no filters = %v %v", got, err)
	}
	for entries, want := range map[string]string{
		"novalue": "attr must be key=value, got 'novalue'",
		"=x":      "attr must be key=value, got '=x'",
		"a=1|a=2": "attr names 'a' twice with different values",
	} {
		_, err := telemetry.ParseAttributeFilters(strings.Split(entries, "|"))
		if !errors.Is(err, telemetry.ErrBadRequest) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", entries, err)
		}
	}
}

// --- sources and the store state ---------------------------------------------------------------

func TestSourcesReportEveryBucketWithItsCountsAndAgeSpan(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	ctx := context.Background()
	if got, err := f.query.Sources(ctx, telemetry.AllWorkspaces()); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("an empty store lists [], got %v %v", got, err)
	}
	ci := map[string]string{"service.name": "qits-ci"}
	ciSpan := func(id string, at int64) telemetry.StoredSpan {
		return qSpan("t"+id, id, "", id, "qits-ci", 1e9, 1, ci, at)
	}
	f.spans(t, ciSpan("a", 100), ciSpan("b", 300))
	svcLog := qLog("", "svc", "hello", 9, 1e9, ci, 200) // the record's own service, as the Java fixture's "svc"
	f.logs(t, svcLog)
	f.metrics(t, qPoint("m", nil, ci, 250))
	f.spans(t, qSpan("t3", "c", "", "c", "svc", 1e9, 1, wsResource("svc", "repo", "ws-1"), 50))
	f.spans(t, qSpan("t4", "d", "", "d", "", 1e9, 1, map[string]string{}, 400))

	sources, err := f.query.Sources(ctx, telemetry.AllWorkspaces())
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, s := range sources {
		keys = append(keys, s.Key)
	}
	if !reflect.DeepEqual(keys, []string{"_service/qits-ci", "_unscoped", "_workspace/proj/repo/ws-1"}) {
		t.Fatalf("sources in key order: %v", keys)
	}
	c := sources[0]
	if c.Kind != apigen.TelemetrySourceKindService || c.Label != "qits-ci" || c.Spans != 2 || c.Logs != 1 || c.MetricSeries != 1 || c.Bytes <= 0 {
		t.Errorf("ci = %+v", c)
	}
	if c.OldestReceivedAt.UnixMilli() != 100 || c.NewestReceivedAt.UnixMilli() != 300 || c.RepositoryID != nil {
		t.Errorf("ci age span = %v..%v", c.OldestReceivedAt, c.NewestReceivedAt)
	}
	if len(c.Services) != 2 || c.Services[0].Name != "qits-ci" || c.Services[0].Spans != 2 || c.Services[0].Logs != 0 || c.Services[0].MetricSeries != 1 ||
		c.Services[1].Name != "svc" || c.Services[1].Logs != 1 {
		t.Errorf("the breakdown splits by the record's own service: %+v", c.Services)
	}
	if u := sources[1]; u.Kind != apigen.TelemetrySourceKindUnscoped || u.Label != "unscoped" || u.Spans != 1 {
		t.Errorf("unscoped = %+v", u)
	}
	if w := sources[2]; w.Kind != apigen.TelemetrySourceKindWorkspace || w.Label != "proj/repo/ws-1" || *w.RepositoryID != "proj/repo" || *w.RepoName != "repo" || *w.WorkspaceID != "ws-1" {
		t.Errorf("workspace = %+v", w)
	}

	// An emptied bucket is still listed, so its silence is distinguishable.
	f.exec(t, `DELETE FROM telemetry_spans WHERE source = '_unscoped'`)
	sources, _ = f.query.Sources(ctx, telemetry.AllWorkspaces())
	if u := sources[1]; u.Key != "_unscoped" || u.Spans != 0 || u.OldestReceivedAt != nil || u.NewestReceivedAt != nil {
		t.Errorf("emptied bucket = %+v", u)
	}

	st, err := f.query.StoreState(ctx, telemetry.AllWorkspaces())
	if err != nil {
		t.Fatal(err)
	}
	cfg := f.ring.Config()
	if st.SourceCount != 3 || st.TotalBytes <= 0 || st.MaxSources != int32(cfg.MaxSourcePartitions) ||
		st.TotalBytesBound != int64(cfg.MaxSourcePartitions)*3*cfg.KindQuotaBytes || st.MaxBytesPerSource != 3*cfg.KindQuotaBytes {
		t.Errorf("store state = %+v", st)
	}
	if st.Caps.MetricSeriesPerSource != int32(cfg.MaxMetricSeries) || st.Caps.PointsPerSeries != int32(cfg.MaxPointsPerSeries) {
		t.Errorf("caps = %+v", st.Caps)
	}
	if st.DeclaredMetrics == nil || st.EvictedSpans != 0 || st.EvictedLogs != 0 {
		t.Errorf("store state = %+v", st)
	}
}

// Writing past the source limit and past each kind's byte quota leaves the store within the
// bound it reports.
func TestStoreStateStaysWithinTheReportedBound(t *testing.T) {
	const maxSources, sources = 3, 5
	f := newQueryFixture(t, telemetry.RingConfig{SegmentCount: 4, KindQuotaBytes: 8 * 1024, MaxSourcePartitions: maxSources})
	cfg := f.ring.Config()
	segment := cfg.KindQuotaBytes / int64(cfg.SegmentCount)

	payload := strings.Repeat("x", 100)
	for s := range sources {
		f.clk.advance(time.Second)
		service := fmt.Sprintf("svc-%d", s)
		for i := range 60 {
			recv := f.clk.Now().UnixMilli()
			span := makeSpan(service, fmt.Sprintf("%016x", i), "op", "OK", recv, payload)
			log := makeServiceLog(service, payload, 9, "INFO", recv)
			metric := makeGaugeMetric(service, "gauge", payload, float64(i), recv)
			for _, size := range []int32{telemetry.SpanBytes(span), telemetry.LogBytes(log), telemetry.MetricPointBytes(metric)} {
				if int64(size) >= segment {
					t.Fatalf("a record of %d bytes does not fit a segment of %d", size, segment)
				}
			}
			f.spans(t, span)
			f.logs(t, log)
			f.metrics(t, metric)
		}
	}

	st, err := f.query.StoreState(context.Background(), telemetry.AllWorkspaces())
	if err != nil {
		t.Fatal(err)
	}
	if st.EvictedSpans <= 0 || st.EvictedLogs <= 0 || st.EvictedMetricPoints <= 0 {
		t.Errorf("every kind must have rotated: %+v", st)
	}
	if st.MaxSources != maxSources || st.TotalBytesBound != int64(st.MaxSources)*st.MaxBytesPerSource {
		t.Errorf("reported limits: %+v", st)
	}
	if st.TotalBytes <= 0 || st.TotalBytes > st.TotalBytesBound {
		t.Errorf("totalBytes %d, bound %d", st.TotalBytes, st.TotalBytesBound)
	}
	if st.SourceCount != st.MaxSources {
		t.Errorf("sourceCount %d, maxSources %d", st.SourceCount, st.MaxSources)
	}
}

// A key of the form before qits-5124 names no parts and still lists.
func TestSourcesListAnOldKeyAsAWorkspace(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	f.exec(t, `INSERT INTO telemetry_ring_state (source, kind, partition_key, segment_bytes, segment_counts, last_seen_at, created_at)
	           VALUES ('odd', 'spans', 's_odd', '{0}', '{0}', now(), now())`)
	sources, err := f.query.Sources(context.Background(), telemetry.AllWorkspaces())
	if err != nil || len(sources) != 1 {
		t.Fatalf("sources = %v %v", sources, err)
	}
	if s := sources[0]; s.Kind != apigen.TelemetrySourceKindWorkspace || s.Label != "odd" || s.RepositoryID != nil || s.RepoName != nil || s.WorkspaceID != nil {
		t.Errorf("odd = %+v", s)
	}
}

// --- the small parsers --------------------------------------------------------------------------

func TestSeverityFloor(t *testing.T) {
	for raw, want := range map[string]int32{
		"TRACE": 1, "debug": 5, " Info ": 9, "WARN": 13, "warning": 13, "ERROR": 17, "FATAL": 21, "1": 1, "24": 24,
	} {
		got, err := telemetry.SeverityFloor(raw)
		if err != nil || got == nil || *got != want {
			t.Errorf("SeverityFloor(%q) = %v %v, want %d", raw, got, err, want)
		}
	}
	if got, err := telemetry.SeverityFloor("  "); got != nil || err != nil {
		t.Errorf("blank = %v %v", got, err)
	}
	for _, raw := range []string{"LOUD", "0", "25", "1.5"} {
		if _, err := telemetry.SeverityFloor(raw); !errors.Is(err, telemetry.ErrBadRequest) {
			t.Errorf("SeverityFloor(%q) = %v", raw, err)
		}
	}
}

func TestFingerprintFilter(t *testing.T) {
	ok := strings.Repeat("0a", 16)
	if got, err := telemetry.FingerprintFilter(ok); got != ok || err != nil {
		t.Errorf("valid = %q %v", got, err)
	}
	if got, err := telemetry.FingerprintFilter(""); got != "" || err != nil {
		t.Errorf("blank = %q %v", got, err)
	}
	for _, raw := range []string{strings.Repeat("0A", 16), "abc", strings.Repeat("g", 32)} {
		if _, err := telemetry.FingerprintFilter(raw); !errors.Is(err, telemetry.ErrBadRequest) {
			t.Errorf("FingerprintFilter(%q) = %v", raw, err)
		}
	}
}

// --- failures surface as errors -----------------------------------------------------------------

func TestQueriesSurfaceDatabaseFailures(t *testing.T) {
	res := map[string]string{"service.name": "svc"}
	const key = "_service/svc"
	f := newQueryFixture(t, telemetry.RingConfig{})
	f.spans(t, qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 5, res, 1))
	f.logs(t, qLog(traceIDA, "svc", "b", 17, 1e9, res, 1))
	f.metrics(t, qPoint("m", nil, res, 1))
	everythingFilter, _ := telemetry.ParseFilterGroups([]byte(`[{"conditions":[]}]`))

	// A cancelled context fails the first statement of every query.
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	calls := map[string]func(ctx context.Context) error{
		"StoreState": func(ctx context.Context) error {
			_, err := f.query.StoreState(ctx, telemetry.AllWorkspaces())
			return err
		},
		"Sources": func(ctx context.Context) error { _, err := f.query.Sources(ctx, telemetry.AllWorkspaces()); return err },
		"ErrorsIn": func(ctx context.Context) error {
			_, err := f.query.ErrorsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", nil, 10)
			return err
		},
		"TracesIn": func(ctx context.Context) error {
			_, err := f.query.TracesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortDuration, 10)
			return err
		},
		"TraceIn": func(ctx context.Context) error {
			_, err := f.query.TraceIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, traceIDA)
			return err
		},
		"SlowSpansIn": func(ctx context.Context) error {
			_, err := f.query.SlowSpansIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortDuration, 10)
			return err
		},
		"SearchLogsIn all": func(ctx context.Context) error {
			_, err := f.query.SearchLogsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{}, "", nil, "", nil, "", "", 10)
			return err
		},
		"SearchLogsIn source": func(ctx context.Context) error {
			_, err := f.query.SearchLogsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", nil, "", nil, "", "", 10)
			return err
		},
		"MetricsIn": func(ctx context.Context) error {
			_, err := f.query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", "")
			return err
		},
		"MetricSeriesIn": func(ctx context.Context) error {
			_, err := f.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "m", "", nil)
			return err
		},
		"MetricHistoryIn": func(ctx context.Context) error {
			_, err := f.query.MetricHistoryIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "m", nil)
			return err
		},
		"SearchRecords": func(ctx context.Context) error {
			_, err := f.query.SearchRecords(ctx, telemetry.AllWorkspaces(), everythingFilter, "", nil, qT0, 10)
			return err
		},
	}
	for name, call := range calls {
		if err := call(context.Background()); err != nil {
			t.Fatalf("%s on a healthy store: %v", name, err)
		}
		if err := call(dead); err == nil {
			t.Errorf("%s with a cancelled context succeeded", name)
		}
	}

	// A row that no longer decodes fails the read rather than returning half a record.
	type corruption struct{ name, sql string }
	for _, c := range []corruption{
		{"span attributes", `UPDATE telemetry_spans SET attributes = '[1]'`},
		{"span resource", `UPDATE telemetry_spans SET resource_attributes = '[1]'`},
		{"span events", `UPDATE telemetry_spans SET events = '{"a":1}'`},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := newQueryFixture(t, telemetry.RingConfig{})
			g.spans(t, qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 5, res, 1))
			g.exec(t, c.sql)
			ctx := context.Background()
			if _, err := g.query.TraceIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, traceIDA); err == nil {
				t.Error("TraceIn decoded a corrupt span")
			}
			if _, err := g.query.SlowSpansIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", 0, nil, telemetry.SortDuration, 10); err == nil {
				t.Error("SlowSpansIn decoded a corrupt span")
			}
			if _, err := g.query.SearchRecords(ctx, telemetry.AllWorkspaces(), everythingFilter, "", nil, qT0, 10); err == nil {
				t.Error("SearchRecords decoded a corrupt span")
			}
		})
	}
	for _, c := range []corruption{
		{"log attributes", `UPDATE telemetry_logs SET attributes = '[1]'`},
		{"log resource", `UPDATE telemetry_logs SET resource_attributes = '[1]'`},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := newQueryFixture(t, telemetry.RingConfig{})
			g.spans(t, qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 5, res, 1))
			g.logs(t, qLog(traceIDA, "svc", "b", 17, 1e9, res, 1))
			g.exec(t, c.sql)
			ctx := context.Background()
			if _, err := g.query.SearchLogsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{}, "", nil, "", nil, "", "", 10); err == nil {
				t.Error("SearchLogsIn (all) decoded a corrupt log")
			}
			if _, err := g.query.SearchLogsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", nil, "", nil, "", "", 10); err == nil {
				t.Error("SearchLogsIn decoded a corrupt log")
			}
			if _, err := g.query.ErrorsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", nil, 10); err == nil {
				t.Error("ErrorsIn decoded a corrupt log")
			}
			if _, err := g.query.TraceIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, traceIDA); err == nil {
				t.Error("TraceIn decoded a corrupt log")
			}
			if _, err := g.query.SearchRecords(ctx, telemetry.AllWorkspaces(), everythingFilter, "", nil, qT0, 10); err == nil {
				t.Error("SearchRecords decoded a corrupt log")
			}
		})
	}
	for _, c := range []corruption{
		{"metric attributes", `UPDATE telemetry_metrics SET attributes = '[1]'`},
		{"metric resource", `UPDATE telemetry_metrics SET resource_attributes = '[1]'`},
		{"metric histogram", `UPDATE telemetry_metrics SET histogram = '"x"'`},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := newQueryFixture(t, telemetry.RingConfig{})
			g.metrics(t, qPoint("m", nil, res, 1))
			g.exec(t, c.sql)
			ctx := context.Background()
			if _, err := g.query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", ""); err == nil {
				t.Error("MetricsIn decoded a corrupt point")
			}
			if _, err := g.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "m", "", nil); err == nil {
				t.Error("MetricSeriesIn decoded a corrupt point")
			}
			if _, err := g.query.SearchRecords(ctx, telemetry.AllWorkspaces(), everythingFilter, "", nil, qT0, 10); err == nil {
				t.Error("SearchRecords decoded a corrupt point")
			}
		})
	}

	// A missing table fails the later statements of the multi-step reads.
	type dropped struct {
		name, sql string
		call      func(q *telemetry.QueryService) error
	}
	for _, d := range []dropped{
		{"span stats", `DROP TABLE telemetry_spans`, func(q *telemetry.QueryService) error {
			_, err := q.Sources(context.Background(), telemetry.AllWorkspaces())
			return err
		}},
		{"log stats", `DROP TABLE telemetry_logs`, func(q *telemetry.QueryService) error {
			_, err := q.Sources(context.Background(), telemetry.AllWorkspaces())
			return err
		}},
		{"metric stats", `DROP TABLE telemetry_metrics`, func(q *telemetry.QueryService) error {
			_, err := q.Sources(context.Background(), telemetry.AllWorkspaces())
			return err
		}},
		{"declarations of the store state", `DROP TABLE telemetry_metric_declarations`, func(q *telemetry.QueryService) error {
			_, err := q.StoreState(context.Background(), telemetry.AllWorkspaces())
			return err
		}},
		{"declarations of the latest points", `DROP TABLE telemetry_metric_declarations`, func(q *telemetry.QueryService) error {
			_, err := q.MetricsIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", "")
			return err
		}},
		{"declarations of the history", `DROP TABLE telemetry_metric_declarations`, func(q *telemetry.QueryService) error {
			_, err := q.MetricHistoryIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "m", nil)
			return err
		}},
		{"declarations of the search", `DROP TABLE telemetry_metric_declarations`, func(q *telemetry.QueryService) error {
			_, err := q.SearchRecords(context.Background(), telemetry.AllWorkspaces(), everythingFilter, "", nil, qT0, 10)
			return err
		}},
		{"logs of the errors", `DROP TABLE telemetry_logs`, func(q *telemetry.QueryService) error {
			_, err := q.ErrorsIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, "", nil, 10)
			return err
		}},
		{"logs of a trace", `DROP TABLE telemetry_logs`, func(q *telemetry.QueryService) error {
			_, err := q.TraceIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, traceIDA)
			return err
		}},
	} {
		t.Run(d.name, func(t *testing.T) {
			g := newQueryFixture(t, telemetry.RingConfig{})
			g.spans(t, qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 5, res, 1))
			g.logs(t, qLog(traceIDA, "svc", "b", 17, 1e9, res, 1))
			g.metrics(t, qPoint("m", nil, res, 1))
			g.exec(t, d.sql+" CASCADE")
			if err := d.call(g.query); err == nil {
				t.Errorf("succeeded without the table (%s)", d.sql)
			}
		})
	}
}

// Search over a store whose per-source span or metric read fails while the source stats still answer.
func TestSearchRecordsSurfacesAFailingSpanAndMetricRead(t *testing.T) {
	res := wsResource("svc", "repo", "ws-1")
	everythingFilter, _ := telemetry.ParseFilterGroups([]byte(`[{"conditions":[]}]`))
	for _, alter := range []string{
		`ALTER TABLE telemetry_spans RENAME COLUMN events TO events_gone`,
		`ALTER TABLE telemetry_metrics RENAME COLUMN histogram TO histogram_gone`,
	} {
		t.Run(alter, func(t *testing.T) {
			g := newQueryFixture(t, telemetry.RingConfig{})
			g.logs(t, qLog(traceIDA, "svc", "b", 17, 1e9, res, 1))
			g.exec(t, alter)
			if _, err := g.query.SearchRecords(context.Background(), telemetry.AllWorkspaces(), everythingFilter, "_workspace/proj/repo/ws-1", nil, qT0, 10); err == nil {
				t.Errorf("SearchRecords succeeded after %s", alter)
			}
		})
	}
}

// JSON null in a stored map or event list reads as empty; a stored declaration that is no object fails.
func TestStoredNullsReadAsEmptyAndABrokenDeclarationFails(t *testing.T) {
	const key = "_workspace/proj/repo/ws-1"
	res := wsResource("svc", "repo", "ws-1")
	f := newQueryFixture(t, telemetry.RingConfig{})
	f.spans(t, qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 5, res, 1))
	f.exec(t, `UPDATE telemetry_spans SET events = 'null', attributes = 'null'`)
	tr, err := f.query.TraceIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: key}, traceIDA)
	if err != nil || len(tr.Spans) != 1 || tr.Spans[0].Events == nil || tr.Spans[0].Attributes == nil {
		t.Errorf("null events/attributes = %+v %v", tr, err)
	}

	m := qPoint("m", nil, res, 1)
	m.Metadata = map[string]string{telemetry.SeriesLimitKey: "3"}
	f.metrics(t, m)
	f.exec(t, `UPDATE telemetry_metric_declarations SET metadata = '[1]'`)
	if _, err := f.query.StoreState(context.Background(), telemetry.AllWorkspaces()); err == nil {
		t.Error("StoreState decoded a broken declaration")
	}
}
