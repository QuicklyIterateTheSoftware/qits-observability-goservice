package rules_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// The Service directly: listing, the graph, the ingest tap, the queued
// releases, the purge, and how it behaves when its peers (githost through the
// DeclarationSource, qits-projects through the IssueDesk) or its store fail.

const svcRules = `rules:
  - id: latency
    metric: lat
    where: { route: a }
    aggregation: p50
    window: 5m
    crit: 1
  - id: gauge
    metric: g
    aggregation: max
    window: 5m
    crit: 10
`

func svcRelease(repo, version string) rules.Release {
	return rules.Release{RepositoryID: repo, ProjectID: issProject, RepoName: repo + "-service", Version: version, PackageType: "maven", PackageName: "x"}
}

func svcSource(versions ...string) *ruleSource {
	src := newRuleSource()
	for _, v := range versions {
		src.deployments(v, "application: qits-svc\n").rules(v, svcRules)
	}
	return src
}

func TestServiceReleaseJSONAndIncompleteReleases(t *testing.T) {
	var rel rules.Release
	if err := json.Unmarshal([]byte(`{"version": 1}`), &rel); err == nil {
		t.Fatal("a numeric version decoded")
	}
	st := rules.NewStore(testkit.OpenDB(t))
	src := newRuleSource()
	svc := rules.NewService(st, nil, src, nil, nil, "", 0, nil, nil)
	if tr, err := svc.HandleRelease(context.Background(), rules.Release{}, nil); tr != nil || err != nil {
		t.Fatalf("an empty release: %+v %v", tr, err)
	}
	if src.readCount() != 0 {
		t.Fatal("an empty release read declarations")
	}
}

func TestServiceListSortsByStateThenNewestAndFilters(t *testing.T) {
	ctx := context.Background()
	st := rules.NewStore(testkit.OpenDB(t))
	svc := rules.NewService(st, nil, nil, nil, nil, "", 0, nil, nil)
	b1 := newBook(t, st, "00000000-0000-4000-8000-0000000000c1", "v1")
	b2 := newBook(t, st, "00000000-0000-4000-8000-0000000000c2", "v1")
	b1.put("ok", apigen.MetricRuleStateOk, f64Ptr(0), nil, issT0)
	b1.put("crit-old", apigen.MetricRuleStateCrit, f64Ptr(2), nil, issT0)
	b1.put("crit-new", apigen.MetricRuleStateCrit, f64Ptr(2), nil, issT0.Add(time.Minute))
	b1.put("crit-tie-b", apigen.MetricRuleStateCrit, f64Ptr(2), nil, issT0)
	b2.put("crit-old", apigen.MetricRuleStateCrit, f64Ptr(2), nil, issT0)
	b1.put("warn", apigen.MetricRuleStateWarn, f64Ptr(0.7), nil, issT0)
	b1.put("no-data", apigen.MetricRuleStateNoData, nil, nil, issT0)
	// Last: a later Replace takes a valid declaration's INVALID rule back to NO_DATA.
	b1.put("invalid", apigen.MetricRuleStateInvalid, nil, nil, issT0)

	list, err := svc.List(ctx, nil, nil, apigen.MetricRuleState{})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range list {
		got = append(got, r.RepositoryID[len(r.RepositoryID)-2:]+"/"+r.RuleID)
	}
	want := []string{"c1/crit-new", "c1/crit-old", "c1/crit-tie-b", "c2/crit-old", "c1/warn", "c1/no-data", "c1/invalid", "c1/ok"}
	if len(got) != len(want) {
		t.Fatalf("list: %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("list order: %v, want %v", got, want)
		}
	}
	if crit, _ := svc.List(ctx, []string{issProject}, strPtr(b2.repo), apigen.MetricRuleStateCrit); len(crit) != 1 {
		t.Fatalf("filtered: %+v", crit)
	}
	if _, err := svc.List(cancelled(), nil, nil, apigen.MetricRuleState{}); err == nil {
		t.Fatal("List on a cancelled context")
	}
}

func TestServiceGetAnswersMissingInvalidAndUnfedRules(t *testing.T) {
	ctx := context.Background()
	st := rules.NewStore(testkit.OpenDB(t))
	svc := rules.NewService(st, nil, nil, nil, nil, "", 0, func() time.Time { return issT0.Add(time.Hour) }, nil)
	if _, _, _, err := svc.Get(ctx, issRepo, "missing"); !errors.Is(err, rules.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	b := newBook(t, st, issRepo, "v1")
	b.put("fed-nothing", apigen.MetricRuleStateNoData, nil, nil, issT0)
	broken := issDef("broken")
	broken.Aggregation = strPtr("median")
	b.putDef(broken, apigen.MetricRuleStateInvalid, nil, nil, issT0)
	for _, id := range []string{"fed-nothing", "broken"} {
		_, trs, graph, err := svc.Get(ctx, issRepo, id)
		if err != nil || graph == nil || len(graph) != 0 || len(trs) == 0 {
			t.Fatalf("%s: graph %+v transitions %+v err %v", id, graph, trs, err)
		}
	}
	// A point only in the future of now draws nothing either.
	if _, err := st.InsertPoints(ctx, []rules.RulePoint{{SourceKey: "_service/qits-ruled", SeriesKey: "s", ObservedAt: issT0.Add(2 * time.Hour),
		Metric: "http.server.request.duration", Type: "GAUGE"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, graph, err := svc.Get(ctx, issRepo, "fed-nothing"); err != nil || len(graph) != 0 {
		t.Fatalf("future point: %+v %v", graph, err)
	}
}

func TestServiceOfferKeepsOnlyWhatALiveRuleReadsAndFlushes(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	st := rules.NewStore(pool)
	now := issT0
	svc := rules.NewService(st, nil, svcSource("2026.1210.1"), nil, nil, "", 0, func() time.Time { return now }, nil)

	var nilSvc *rules.Service
	nilSvc.Offer([]telemetry.MetricPoint{{Name: "lat"}})
	if nilSvc.FlushPoints(ctx) != 0 {
		t.Fatal("a nil service flushed")
	}
	svc.Offer(nil)
	svc.Offer([]telemetry.MetricPoint{{Name: "lat"}}) // no live rule yet
	if svc.FlushPoints(ctx) != 0 {
		t.Fatal("kept a point no rule reads")
	}

	if _, err := svc.HandleRelease(ctx, svcRelease(issRepo, "2026.1210.1"), nil); err != nil {
		t.Fatal(err)
	}
	res := map[string]string{"service.name": "qits-svc"}
	exp := &telemetry.HistogramData{Count: 2, Sum: f64Ptr(3), Scale: int32Ptr(0), ZeroCount: int64Ptr(0),
		Positive: &telemetry.ExponentialBuckets{Offset: 0, Counts: []int64{2}}, Negative: &telemetry.ExponentialBuckets{Offset: 1, Counts: []int64{0}}}
	explicit := &telemetry.HistogramData{Count: 1, Sum: f64Ptr(0.5), Bounds: []float64{1}, Counts: []int64{1, 0}}
	at := now.Add(-time.Minute)
	workspace := map[string]string{"service.name": "qits-svc", "qits.project.id": "00000000-0000-4000-8000-0000000000a1",
		"qits.project.slug": "proj", "qits.repository.name": "repo", "qits.workspace.id": "ws-1"}
	program := map[string]string{"service.name": "qits-svc", "qits.workspace.program": "true"}
	for k, v := range workspace {
		program[k] = v
	}
	unnamed := map[string]string{"service.name": "qits-svc", "qits.workspace.id": "ws-1"}
	svc.Offer([]telemetry.MetricPoint{
		{Name: "g", Type: "GAUGE", ResourceAttributes: workspace, EpochNanos: at.UnixNano(), Value: 9},
		{Name: "g", Type: "GAUGE", ResourceAttributes: program, EpochNanos: at.UnixNano(), Value: 9},
		{Name: "g", Type: "GAUGE", ResourceAttributes: unnamed, EpochNanos: at.UnixNano(), Value: 9},
		{Name: "lat", Type: "HISTOGRAM", ResourceAttributes: map[string]string{"service.name": "someone-else"}, Attributes: map[string]string{"route": "a"}},
		{Name: "other", Type: "GAUGE", ResourceAttributes: res},
		{Name: "lat", Type: "HISTOGRAM", ResourceAttributes: res, Attributes: map[string]string{"route": "b"}, Histogram: explicit},
	})
	if svc.FlushPoints(ctx) != 0 {
		t.Fatal("kept a point of a workspace, or of another source, metric or route")
	}
	svc.Offer([]telemetry.MetricPoint{
		{Name: "lat", Type: "EXPONENTIAL_HISTOGRAM", Temporality: strPtr("DELTA"), ResourceAttributes: res,
			Attributes: map[string]string{"route": "a"}, ReceivedAtMillis: at.UnixMilli(), Histogram: exp},
		{Name: "lat", Type: "HISTOGRAM", Temporality: strPtr("DELTA"), ResourceAttributes: res,
			Attributes: map[string]string{"route": "a"}, EpochNanos: at.Add(time.Second).UnixNano(), Histogram: explicit},
		{Name: "g", Type: "GAUGE", ResourceAttributes: res, EpochNanos: at.UnixNano(), Value: 3},
	})
	svc.MaxPending = 2
	svc.Offer([]telemetry.MetricPoint{{Name: "g", Type: "GAUGE", ResourceAttributes: res, EpochNanos: at.Add(time.Second).UnixNano(), Value: 4}})
	if n := svc.FlushPoints(ctx); n != 3 {
		t.Fatalf("flushed %d, want 3 kept (one over the pending cap dropped)", n)
	}
	pts, err := st.Points(ctx, "_service/qits-svc", "lat", time.Time{})
	if err != nil || len(pts) != 2 {
		t.Fatalf("points: %+v %v", pts, err)
	}
	h := pts[0].Histogram
	if !pts[0].ObservedAt.Equal(at) || h == nil || !h.Exponential() || h.PositiveCounts[0] != 2 || h.NegativeOffset != 1 {
		t.Fatalf("exponential point: %+v %+v", pts[0], h)
	}
	if pts[1].Histogram == nil || pts[1].Histogram.Exponential() || pts[1].Histogram.Bounds[0] != 1 {
		t.Fatalf("explicit point: %+v", pts[1].Histogram)
	}
	if ev, _ := svc.EvaluateAll(ctx); len(ev) != 2 {
		t.Fatalf("both rules judged: %+v", ev)
	}

	// A flush that the store refuses is counted and dropped, never retried forever.
	refuse(t, pool, "metric_rule_point", "INSERT")
	svc.Offer([]telemetry.MetricPoint{{Name: "g", Type: "GAUGE", ResourceAttributes: res, EpochNanos: now.UnixNano(), Value: 5}})
	if n := svc.FlushPoints(ctx); n != 1 {
		t.Fatalf("flushed %d", n)
	}
	allow(t, pool, "metric_rule_point", "INSERT")
	if pts, _ := st.Points(ctx, "_service/qits-svc", "g", time.Time{}); len(pts) != 1 {
		t.Fatalf("g points: %+v", pts)
	}
}

func TestServiceApplyPendingReleasesSettlesOrKeeps(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	st := rules.NewStore(pool)
	src := svcSource("2026.1210.1", "2026.1210.2", "2026.1210.3", "2026.1210.4")
	svc := rules.NewService(st, nil, src, nil, nil, "", 0, nil, nil)
	pending := func() int {
		p, err := st.PendingReleases(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return len(p)
	}

	// githost answers for good that the files cannot be read: settled unloaded.
	if err := svc.QueueRelease(ctx, svcRelease(issRepo, "2026.1210.1")); err != nil {
		t.Fatal(err)
	}
	src.failure = &peers.ReadError{Msg: "404", Retryable: false}
	if n, err := svc.ApplyPendingReleases(ctx); n != 1 || err != nil || pending() != 0 {
		t.Fatalf("non-retryable: %d %v pending %d", n, err, pending())
	}

	// githost is down: the release stays queued for the next pass.
	if err := svc.QueueRelease(ctx, svcRelease(issRepo, "2026.1210.2")); err != nil {
		t.Fatal(err)
	}
	src.failure = &peers.ReadError{Msg: "503", Retryable: true}
	if n, err := svc.ApplyPendingReleases(ctx); n != 0 || err == nil || pending() != 1 {
		t.Fatalf("retryable: %d %v pending %d", n, err, pending())
	}
	// Any other error is no verdict either.
	src.failure = errors.New("connection reset")
	if n, err := svc.ApplyPendingReleases(ctx); n != 0 || err == nil || pending() != 1 {
		t.Fatalf("other error: %d %v", n, err)
	}

	// The queue entry cannot be dropped: the pass stops after the load.
	src.failure = nil
	refuse(t, pool, "metric_rule_pending_release", "DELETE")
	if n, err := svc.ApplyPendingReleases(ctx); n != 0 || err == nil {
		t.Fatalf("drop refused: %d %v", n, err)
	}
	allow(t, pool, "metric_rule_pending_release", "DELETE")
	if n, err := svc.ApplyPendingReleases(ctx); n != 1 || err != nil || pending() != 0 {
		t.Fatalf("drained: %d %v", n, err)
	}
	if _, err := svc.ApplyPendingReleases(cancelled()); err == nil {
		t.Fatal("ApplyPendingReleases on a cancelled context")
	}
	if err := svc.QueueRelease(cancelled(), svcRelease(issRepo, "2026.1210.4")); err == nil {
		t.Fatal("QueueRelease on a cancelled context")
	}
}

func TestServicePurgeDropsWhatNoRuleReadsAndWhatIsTooOld(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	st := rules.NewStore(pool)
	now := issT0
	src := svcSource("2026.1210.1")
	src.rules("2026.1210.9", svcRules) // a repository that deploys nothing
	svc := rules.NewService(st, nil, src, nil, nil, "", 0, func() time.Time { return now }, nil)
	if _, err := svc.HandleRelease(ctx, svcRelease(issRepo, "2026.1210.1"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.HandleRelease(ctx, svcRelease("00000000-0000-4000-8000-0000000000d9", "2026.1210.9"), nil); err != nil {
		t.Fatal(err)
	}
	now = issT0.Add(2 * time.Hour)
	point := func(metric string, at time.Time) rules.RulePoint {
		return rules.RulePoint{SourceKey: "_service/qits-svc", SeriesKey: metric, ObservedAt: at, Metric: metric, Type: "GAUGE", Value: 1}
	}
	insert := func(pts ...rules.RulePoint) {
		if _, err := st.InsertPoints(ctx, pts); err != nil {
			t.Fatal(err)
		}
	}
	insert(point("g", now.Add(-time.Hour)), point("g", now.Add(-time.Minute)), point("unread", now.Add(-time.Minute)))

	// A refused delete fails the purge, at whichever step it comes.
	refuse(t, pool, "metric_rule_point", "DELETE")
	if err := svc.Purge(ctx, 0); err == nil {
		t.Fatal("the unread purge was refused, yet no error")
	}
	allow(t, pool, "metric_rule_point", "DELETE")
	if err := svc.Purge(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if pts, _ := st.Points(ctx, "_service/qits-svc", "g", time.Time{}); len(pts) != 1 {
		t.Fatalf("g after purge: %+v", pts)
	}
	if pts, _ := st.Points(ctx, "_service/qits-svc", "unread", time.Time{}); len(pts) != 0 {
		t.Fatalf("unread after purge: %+v", pts)
	}
	if countRows(t, pool, "metric_rule_transition") == 0 {
		t.Fatal("a purge without retention dropped transitions")
	}

	insert(point("g", now.Add(-time.Hour)))
	refuse(t, pool, "metric_rule_point", "DELETE")
	if err := svc.Purge(ctx, 0); err == nil {
		t.Fatal("the age purge was refused, yet no error")
	}
	allow(t, pool, "metric_rule_point", "DELETE")

	refuse(t, pool, "metric_rule_transition", "DELETE")
	if err := svc.Purge(ctx, time.Hour); err == nil {
		t.Fatal("the transition purge was refused, yet no error")
	}
	allow(t, pool, "metric_rule_transition", "DELETE")
	if err := svc.Purge(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, pool, "metric_rule_transition"); n != 0 {
		t.Fatalf("transitions older than the retention kept: %d", n)
	}
	if err := svc.Purge(cancelled(), time.Hour); err == nil {
		t.Fatal("Purge on a cancelled context")
	}
}

func TestServiceSurvivesAFailingStore(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	st := rules.NewStore(pool)
	now := issT0
	desk := newIssueDesk()
	src := svcSource("2026.1210.1", "2026.1210.2")
	svc := rules.NewService(st, nil, src, desk, nil, "", 0, func() time.Time { return now }, nil)

	// Every entry point reports a store that cannot be reached.
	if _, err := svc.HandleRelease(cancelled(), svcRelease(issRepo, "2026.1210.1"), nil); err == nil {
		t.Fatal("HandleRelease")
	}
	if _, err := svc.EvaluateAll(cancelled()); err == nil {
		t.Fatal("EvaluateAll")
	}
	if err := svc.RefreshInterests(cancelled()); err == nil {
		t.Fatal("RefreshInterests")
	}
	if _, _, _, err := svc.Get(cancelled(), issRepo, "latency"); err == nil {
		t.Fatal("Get")
	}
	if o, r, f := svc.ReconcileIssues(cancelled()); o != 0 || r != 0 || f != 1 {
		t.Fatalf("ReconcileIssues: %d %d %d", o, r, f)
	}

	// A refused rule insert fails the release.
	refuse(t, pool, "metric_rule", "INSERT")
	if _, err := svc.HandleRelease(ctx, svcRelease(issRepo, "2026.1210.1"), nil); err == nil {
		t.Fatal("refused insert")
	}
	allow(t, pool, "metric_rule", "INSERT")
	if _, err := svc.HandleRelease(ctx, svcRelease(issRepo, "2026.1210.1"), nil); err != nil {
		t.Fatal(err)
	}

	// A refused rename fails the docker release of the same version.
	undeclared := "00000000-0000-4000-8000-0000000000e2"
	src.deployments("2026.1210.5", "memory: 1m\n").rules("2026.1210.5", svcRules)
	if _, err := svc.HandleRelease(ctx, svcRelease(undeclared, "2026.1210.5"), nil); err != nil {
		t.Fatal(err)
	}
	refuse(t, pool, "metric_rule_source", "UPDATE")
	docker := svcRelease(undeclared, "2026.1210.5")
	docker.PackageType, docker.PackageName = "docker", "qits/qits-renamed"
	if _, err := svc.HandleRelease(ctx, docker, nil); err == nil {
		t.Fatal("a refused rename was not reported")
	}
	allow(t, pool, "metric_rule_source", "UPDATE")

	// Another repository's unreadable rule stops the interest refresh, not the release.
	exec(t, pool, `INSERT INTO metric_rule_source (repository_id, project_id, repo_name, version, application_declared, deploys, loaded_at)
		VALUES ('corrupt', 'p', 'corrupt', '1', false, false, now())`)
	exec(t, pool, `INSERT INTO metric_rule (repository_id, rule_id, project_id, repo_name, version, definition, state, state_since, updated_at)
		VALUES ('corrupt', 'r', 'p', 'corrupt', '1', '{"warn":"high"}', 'NO_DATA', now(), now())`)
	if _, err := svc.HandleRelease(ctx, svcRelease(issRepo, "2026.1210.2"), nil); err != nil {
		t.Fatalf("release with a corrupt neighbour: %v", err)
	}
	if _, err := svc.EvaluateAll(ctx); err == nil {
		t.Fatal("EvaluateAll listed a corrupt rule")
	}
	exec(t, pool, `DELETE FROM metric_rule_source WHERE repository_id = 'corrupt'`)

	// Points that cannot be loaded, and an evaluation that cannot be recorded,
	// skip the rule and keep the pass going.
	if _, err := st.InsertPoints(ctx, []rules.RulePoint{{SourceKey: "_service/qits-svc", SeriesKey: "g", ObservedAt: now.Add(-time.Minute), Metric: "g", Type: "GAUGE", Value: 50}}); err != nil {
		t.Fatal(err)
	}
	exec(t, pool, "ALTER TABLE metric_rule_point RENAME TO metric_rule_point_moved")
	if tr, err := svc.EvaluateAll(ctx); err != nil || len(tr) != 0 {
		t.Fatalf("points unreadable: %+v %v", tr, err)
	}
	exec(t, pool, "ALTER TABLE metric_rule_point_moved RENAME TO metric_rule_point")
	refuse(t, pool, "metric_rule", "UPDATE")
	if tr, err := svc.EvaluateAll(ctx); err != nil || len(tr) != 0 {
		t.Fatalf("record refused: %+v %v", tr, err)
	}
	allow(t, pool, "metric_rule", "UPDATE")
	if tr, err := svc.EvaluateAll(ctx); err != nil || len(tr) != 1 {
		t.Fatalf("recovered: %+v %v", tr, err)
	}

	// The issue cannot be stored on the rule: counted as failed, filed again next pass.
	desk.onOpen = func(string) { refuse(t, pool, "metric_rule", "UPDATE") }
	if o, _, f := svc.ReconcileIssues(ctx); o != 0 || f != 1 {
		t.Fatalf("store refused the issue: opened %d failed %d", o, f)
	}
	desk.onOpen = nil
	allow(t, pool, "metric_rule", "UPDATE")
	if o, _, f := svc.ReconcileIssues(ctx); o != 1 || f != 0 {
		t.Fatalf("filed again: opened %d failed %d", o, f)
	}
}

func TestServiceSeedingThatCannotBeStoredDoesNotFailTheRelease(t *testing.T) {
	f := newFlow(t)
	f.ingest(f.now.Add(-time.Minute), 1, 0, 0, 0)
	refuse(t, f.env.Pool, "metric_rule_point", "INSERT")
	f.handle(flowRelease(flowV1, "maven", "x"), flowSource())
	allow(t, f.env.Pool, "metric_rule_point", "INSERT")
	if n := f.points(); n != 0 {
		t.Fatalf("seeded despite the refusal: %d", n)
	}
	if len(f.byID()) != 2 {
		t.Fatal("rules not loaded")
	}
}

func TestServiceIssueDescriptionWithMissingParts(t *testing.T) {
	f := newIssueFixture(t)
	def := issDef("partial")
	def.Crit, def.Window, def.Description = nil, nil, strPtr("  ")
	f.book.putDef(def, apigen.MetricRuleStateCrit, f64Ptr(math.NaN()), nil, issT0)
	f.reconcile()
	if len(f.desk.opened) != 1 {
		t.Fatal("no issue")
	}
	want := "p95 of http.server.request.duration over  is NaN, above crit -, warn 0.5. Released " + issVersion + ". "
	if d := f.desk.opened[0].description; !strings.HasPrefix(d, want) {
		t.Fatalf("description: %s", d)
	}
}
