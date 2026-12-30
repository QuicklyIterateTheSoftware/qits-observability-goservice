package rules_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// Ported from Java control/MetricRulesFlowTest, control/RuleIssuesFlowTest,
// control/RuleStateAnnouncerTest and control/RuleReleaseClaimTransactionTest:
// the metric rules end to end against postgres.

const (
	flowRepo     = "00000000-0000-4000-8000-0000000000aa"
	flowProject  = "qits" // the slug, as a live SoftwareRelease names it
	flowRepoName = "qits-ruled-service"
	flowApp      = "qits-ruled"
	flowV1       = "2026.1210.93919"
	flowV2       = "2026.1210.140655"
	flowMetric   = "http.server.request.duration"
)

const flowRulesV1 = `
rules:
  - id: api-latency-p95
    description: API p95 latency
    metric: http.server.request.duration
    where: { http.route: /invoices }
    aggregation: p95
    window: 5m
    warn: 0.2
    crit: 0.4
  - id: broken
    metric: http.server.request.duration
    aggregation: rate
    window: 5m
    crit: lots
`

const flowRulesV2 = `
rules:
  - id: api-latency-p95
    description: API p95 latency
    metric: http.server.request.duration
    where: { http.route: /invoices }
    aggregation: p95
    window: 5m
    warn: 0.2
    crit: 0.4
`

func flowRelease(version, typ, pkg string) rules.Release {
	return rules.Release{RepositoryID: flowRepo, ProjectID: flowProject, RepoName: flowRepoName, Version: version, PackageType: typ, PackageName: pkg}
}

func flowSource() *ruleSource {
	return newRuleSource().
		deployments(flowV1, "memory: 256m\n").rules(flowV1, flowRulesV1).
		deployments(flowV2, "memory: 256m\n").rules(flowV2, flowRulesV2)
}

type flow struct {
	t    *testing.T
	ctx  context.Context
	env  *testkit.Env
	st   *rules.Store
	svc  *rules.Service
	desk *issueDesk
	pub  *eventLog
	now  time.Time
}

// newFlow wires a Service over a whole test environment (ring, query, store)
// so a new rule can be seeded from the telemetry buffer.
func newFlow(t *testing.T) *flow {
	env := testkit.Start(t)
	f := &flow{t: t, ctx: context.Background(), env: env, st: env.RuleStore, desk: newIssueDesk(), pub: &eventLog{}}
	f.now = time.Now().UTC().Truncate(time.Second)
	env.Clock.FixAt(f.now)
	f.svc = rules.NewService(f.st, env.Query, nil, f.desk, f.pub, "https://qits.example", 0, env.Clock.Now, nil)
	return f
}

func (f *flow) handle(rel rules.Release, src rules.DeclarationSource) []rules.Transition {
	f.t.Helper()
	tr, err := f.svc.HandleRelease(f.ctx, rel, src)
	if err != nil {
		f.t.Fatalf("HandleRelease %s: %v", rel.Version, err)
	}
	return tr
}

func (f *flow) byID() map[string]rules.MetricRule {
	f.t.Helper()
	list, err := f.st.List(f.ctx, nil, strPtr(flowRepo), apigen.MetricRuleState{})
	if err != nil {
		f.t.Fatal(err)
	}
	out := map[string]rules.MetricRule{}
	for _, r := range list {
		out[r.RuleID] = r
	}
	return out
}

// latency is one export of qits-ruled: http.server.request.duration of route
// with these cumulative buckets over (…,0.1], (0.1,0.5], (0.5,1.0], (1.0,…).
func latency(route string, at time.Time, buckets ...int64) telemetry.MetricPoint {
	var count int64
	for _, b := range buckets {
		count += b
	}
	sum := 0.2 * float64(count)
	return telemetry.MetricPoint{
		Name: flowMetric, Unit: "s", Type: "HISTOGRAM", Temporality: strPtr("CUMULATIVE"),
		EpochNanos: at.UnixNano(), ReceivedAtMillis: at.UnixMilli(),
		Attributes:         map[string]string{"http.route": route},
		ServiceName:        flowApp,
		ResourceAttributes: map[string]string{"service.name": flowApp},
		Histogram: &telemetry.HistogramData{
			Count: count, Sum: &sum, Min: f64Ptr(0.05), Max: f64Ptr(2.0),
			Bounds: []float64{0.1, 0.5, 1.0}, Counts: buckets,
		},
	}
}

// ingest writes an export into the telemetry buffer, as the OTLP endpoint does.
func (f *flow) ingest(at time.Time, invoices ...int64) {
	f.t.Helper()
	pts := []telemetry.MetricPoint{latency("/invoices", at, invoices...), latency("/health", at, 1, 0, 0, 0)}
	if err := f.env.Ring.AddMetrics(f.ctx, pts); err != nil {
		f.t.Fatal(err)
	}
	f.svc.Offer(pts)
}

func (f *flow) points() int {
	f.t.Helper()
	pts, err := f.st.Points(f.ctx, "_service/"+flowApp, flowMetric, time.Time{})
	if err != nil {
		f.t.Fatal(err)
	}
	return len(pts)
}

func TestFlowReleaseLoadsItsRulesAndAnInvalidOneDoesNotCostTheOther(t *testing.T) {
	f := newFlow(t)
	tr := f.handle(flowRelease(flowV1, "maven", "x"), flowSource())
	if len(tr) != 2 {
		t.Fatalf("transitions: %+v", tr)
	}
	for _, x := range tr {
		if x.Cause != rules.CauseAppeared || x.From != nil {
			t.Fatalf("not an appearance: %+v", x)
		}
	}
	got := f.byID()
	lat := got["api-latency-p95"]
	if deref(lat.Application) != flowApp || lat.State != apigen.MetricRuleStateNoData || deref(lat.Note) != rules.NoteNotEvaluated ||
		deref(lat.CommitSHA) != "sha-"+flowV1 || lat.Version != flowV1 {
		t.Fatalf("latency: %+v", lat)
	}
	broken := got["broken"]
	if broken.State != apigen.MetricRuleStateInvalid || !strings.Contains(deref(broken.Error), "crit must be a number") {
		t.Fatalf("broken: %+v", broken)
	}
	if n := countRows(t, f.env.Pool, "metric_rule_transition"); n != 2 {
		t.Fatalf("transitions stored: %d", n)
	}
	// RuleStateChanged: one per appearance.
	if len(f.pub.events) != 2 {
		t.Fatalf("events: %v", f.pub.names)
	}
}

func TestFlowDuplicateAndOlderVersionReadNothing(t *testing.T) {
	f := newFlow(t)
	src := flowSource()
	f.handle(flowRelease(flowV2, "maven", "x"), src)
	reads := src.readCount()
	if tr := f.handle(flowRelease(flowV2, "npm", "@qits/x"), src); tr != nil {
		t.Fatalf("duplicate: %+v", tr)
	}
	if tr := f.handle(flowRelease(flowV1, "maven", "x"), src); tr != nil {
		t.Fatalf("older: %+v", tr)
	}
	if src.readCount() != reads {
		t.Fatalf("neither went to the git host: %v", src.reads)
	}
}

func TestFlowDockerReleaseOfTheSameVersionNamesTheApplication(t *testing.T) {
	f := newFlow(t)
	src := flowSource()
	f.handle(flowRelease(flowV1, "maven", "x"), src)
	f.handle(flowRelease(flowV1, "docker", "qits/qits-ruled-app"), src)
	if app := deref(f.byID()["api-latency-p95"].Application); app != "qits-ruled-app" {
		t.Fatalf("renamed: %s", app)
	}
	held, err := f.st.Source(f.ctx, flowRepo)
	if err != nil || deref(held.Application) != "qits-ruled-app" || held.ApplicationDeclared || !held.Deploys {
		t.Fatalf("source: %+v %v", held, err)
	}
	// The same docker release again is a no-op.
	f.handle(flowRelease(flowV1, "docker", "qits/qits-ruled-app"), src)
}

func TestFlowDeclaredApplicationWins(t *testing.T) {
	f := newFlow(t)
	src := flowSource().deployments(flowV1, "application: qits-elsewhere\n")
	f.handle(flowRelease(flowV1, "docker", "qits/qits-ruled"), src)
	if app := deref(f.byID()["api-latency-p95"].Application); app != "qits-elsewhere" {
		t.Fatalf("declared: %s", app)
	}
	f.handle(flowRelease(flowV1, "docker", "qits/qits-other"), src)
	if app := deref(f.byID()["api-latency-p95"].Application); app != "qits-elsewhere" {
		t.Fatalf("a docker duplicate renamed a declared application: %s", app)
	}
}

func TestFlowDockerReleaseNamesTheApplicationFromItsImage(t *testing.T) {
	f := newFlow(t)
	f.handle(flowRelease(flowV1, "DOCKER", "qits/qits-from-image"), flowSource())
	if app := deref(f.byID()["api-latency-p95"].Application); app != "qits-from-image" {
		t.Fatalf("from image: %s", app)
	}
}

func TestFlowRepositoryThatDeploysNothingListsItsRulesAsNoData(t *testing.T) {
	f := newFlow(t)
	f.handle(flowRelease(flowV1, "maven", "x"), newRuleSource().rules(flowV1, flowRulesV2))
	r := f.byID()["api-latency-p95"]
	if r.Application != nil || r.State != apigen.MetricRuleStateNoData || deref(r.Note) != rules.NoteDeploysNothing {
		t.Fatalf("deploys nothing: %+v", r)
	}
	if _, err := f.svc.EvaluateAll(f.ctx); err != nil {
		t.Fatal(err)
	}
	if r := f.byID()["api-latency-p95"]; deref(r.Note) != rules.NoteDeploysNothing || r.State != apigen.MetricRuleStateNoData {
		t.Fatalf("after evaluation: %+v", r)
	}
	// Deploying later turns it into a live rule waiting for data.
	f.handle(flowRelease(flowV2, "maven", "x"), flowSource())
	if r := f.byID()["api-latency-p95"]; deref(r.Application) != flowApp || deref(r.Note) != rules.NoteNotEvaluated {
		t.Fatalf("deployed: %+v", r)
	}
}

func TestFlowNewerVersionReplacesTheSetAndReportsTheRemoval(t *testing.T) {
	f := newFlow(t)
	src := flowSource()
	f.handle(flowRelease(flowV1, "maven", "x"), src)
	tr := f.handle(flowRelease(flowV2, "maven", "x"), src)
	if len(tr) != 1 {
		t.Fatalf("transitions: %+v", tr)
	}
	rm := tr[0]
	if rm.Cause != rules.CauseRemoved || rm.RuleID != "broken" || deref(rm.From) != apigen.MetricRuleStateInvalid.String() || rm.To != nil || rm.Version != flowV2 {
		t.Fatalf("removal: %+v", rm)
	}
	got := f.byID()
	if len(got) != 1 || got["api-latency-p95"].Version != flowV2 {
		t.Fatalf("rules: %+v", got)
	}
}

func TestFlowAFixedRuleLeavesInvalidAndABrokenOneEntersIt(t *testing.T) {
	f := newFlow(t)
	fixed := strings.Replace(flowRulesV1, "crit: lots", "crit: 1", 1)
	src := flowSource().rules(flowV2, fixed)
	f.handle(flowRelease(flowV1, "maven", "x"), src)
	tr := f.handle(flowRelease(flowV2, "maven", "x"), src)
	if len(tr) != 1 || tr[0].RuleID != "broken" || deref(tr[0].From) != apigen.MetricRuleStateInvalid.String() || deref(tr[0].To) != apigen.MetricRuleStateNoData.String() ||
		tr[0].Cause != rules.CauseEvaluated {
		t.Fatalf("fixed: %+v", tr)
	}
	broken := strings.Replace(flowRulesV2, "crit: 0.4", "crit: lots", 1)
	src.rules("2026.1211.1", broken).deployments("2026.1211.1", "memory: 1m\n")
	tr = f.handle(flowRelease("2026.1211.1", "maven", "x"), src)
	var latencyTr *rules.Transition
	for i := range tr {
		if tr[i].RuleID == "api-latency-p95" {
			latencyTr = &tr[i]
		}
	}
	if latencyTr == nil || deref(latencyTr.To) != apigen.MetricRuleStateInvalid.String() {
		t.Fatalf("broken: %+v", tr)
	}
}

func TestFlowIncompleteReleasesAndUnreadableFilesChangeNothing(t *testing.T) {
	f := newFlow(t)
	if tr := f.handle(rules.Release{RepositoryID: flowRepo, Version: flowV1, PackageType: "maven", PackageName: "x"}, flowSource()); tr != nil {
		t.Fatalf("incomplete: %+v", tr)
	}
	for _, path := range []string{deploymentsPath, rulesPath} {
		failing := flowSource()
		failing.failure = &peers.ReadError{Msg: "git host down", Retryable: true}
		failing.failOn = path
		_, err := f.svc.HandleRelease(f.ctx, flowRelease(flowV1, "maven", "x"), failing)
		var re *peers.ReadError
		if !errors.As(err, &re) {
			t.Fatalf("%s: err %v", path, err)
		}
	}
	if list, _ := f.st.List(f.ctx, nil, nil, apigen.MetricRuleState{}); len(list) != 0 {
		t.Fatalf("stored: %+v", list)
	}
}

func TestFlowWithoutASourceLoadsNothing(t *testing.T) {
	f := newFlow(t)
	if tr := f.handle(flowRelease(flowV1, "docker", "qits/qits-ruled"), nil); tr != nil {
		t.Fatalf("loaded without a source: %+v", tr)
	}
	if list, _ := f.st.List(f.ctx, nil, nil, apigen.MetricRuleState{}); len(list) != 0 {
		t.Fatalf("stored: %+v", list)
	}
}

func TestFlowNewRuleIsSeededFromTheBufferRecordsOnlyItsSeriesAndIsJudged(t *testing.T) {
	f := newFlow(t)
	// Two exports before the rule exists: /invoices and /health.
	f.ingest(f.now.Add(-120*time.Second), 10, 0, 0, 0)
	f.ingest(f.now.Add(-60*time.Second), 20, 0, 5, 0)
	f.handle(flowRelease(flowV1, "maven", "x"), flowSource())
	if n := f.points(); n != 2 {
		t.Fatalf("seeded: /invoices only, got %d points", n)
	}

	transitions, err := f.svc.EvaluateAll(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	judged := f.byID()["api-latency-p95"]
	// the window added 10 + 5 observations; p95 falls in (0.5, 1.0]
	if judged.State != apigen.MetricRuleStateCrit || judged.LastValue == nil || !judged.WarmingUp {
		t.Fatalf("judged: %+v note=%s", judged, deref(judged.Note))
	}
	found := false
	for _, x := range transitions {
		if x.RuleID == "api-latency-p95" && deref(x.From) == apigen.MetricRuleStateNoData.String() && deref(x.To) == apigen.MetricRuleStateCrit.String() {
			found = true
		}
	}
	if !found {
		t.Fatalf("no NO_DATA -> CRIT transition: %+v", transitions)
	}

	// The graph shows the rule's history.
	dto, trs, graph, err := f.svc.Get(f.ctx, flowRepo, "api-latency-p95")
	if err != nil || dto.State != apigen.MetricRuleStateCrit || len(trs) != 2 || len(graph) != 60 {
		t.Fatalf("get: %+v %d %d %v", dto, len(trs), len(graph), err)
	}
	if graph[len(graph)-1].State != apigen.MetricRuleStateCrit {
		t.Fatalf("graph ends %+v", graph[len(graph)-1])
	}

	// A later export is recorded through ingest; /health is not.
	f.ingest(f.now.Add(-1*time.Second), 120, 0, 5, 0)
	if n := f.svc.FlushPoints(f.ctx); n != 1 {
		t.Fatalf("pending: %d", n)
	}
	if n := f.points(); n != 3 {
		t.Fatalf("recorded: %d", n)
	}
	// Mostly fast now: 100 more under 0.1
	if _, err := f.svc.EvaluateAll(f.ctx); err != nil {
		t.Fatal(err)
	}
	if s := f.byID()["api-latency-p95"].State; s != apigen.MetricRuleStateOk {
		t.Fatalf("state %s", s)
	}
	if trs, _ := f.st.Transitions(f.ctx, flowRepo, "api-latency-p95", 50); len(trs) != 3 {
		t.Fatalf("transitions: %+v", trs)
	}

	// The rule removed: its series no longer read, so the purge drops them.
	f.handle(flowRelease(flowV2, "maven", "x"), newRuleSource().deployments(flowV2, "memory: 1m\n"))
	if len(f.byID()) != 0 {
		t.Fatal("rules left")
	}
	if err := f.svc.Purge(f.ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if n := f.points(); n != 0 {
		t.Fatalf("points left: %d", n)
	}
}

func TestFlowCritRuleIsFiledOnceAndResolvedWhenItRecovers(t *testing.T) {
	f := newFlow(t)
	f.ingest(f.now.Add(-120*time.Second), 10, 0, 0, 0)
	f.ingest(f.now.Add(-60*time.Second), 20, 0, 5, 0)
	f.handle(flowRelease(flowV1, "maven", "x"), newRuleSource().deployments(flowV1, "memory: 256m\n").rules(flowV1, flowRulesV2))
	if _, err := f.svc.EvaluateAll(f.ctx); err != nil {
		t.Fatal(err)
	}
	if o, _, _ := f.svc.ReconcileIssues(f.ctx); o != 1 || len(f.desk.opened) != 1 {
		t.Fatalf("opened %d", o)
	}
	o := f.desk.opened[0]
	if o.projectID != flowProject || o.title != flowRepoName+": api-latency-p95 is CRIT" ||
		!strings.HasSuffix(o.description, "[Open rule](/projects/"+flowProject+"/observability/rules/"+flowRepoName+"/api-latency-p95)") {
		t.Fatalf("opened: %+v", o)
	}
	issue := o.qualifiedID
	if got := deref(f.byID()["api-latency-p95"].OpenIssue); got != issue {
		t.Fatalf("stored issue %s", got)
	}
	if o, _, _ := f.svc.ReconcileIssues(f.ctx); o != 0 {
		t.Fatal("at most one per rule")
	}

	f.ingest(f.now.Add(-time.Second), 120, 0, 5, 0)
	if _, err := f.svc.EvaluateAll(f.ctx); err != nil {
		t.Fatal(err)
	}
	if _, r, _ := f.svc.ReconcileIssues(f.ctx); r != 1 {
		t.Fatalf("resolved %d", r)
	}
	if len(f.desk.comments) != 1 || !strings.HasPrefix(f.desk.comments[0], issue+": Left CRIT at ") || !strings.HasSuffix(f.desk.comments[0], "; now OK.") {
		t.Fatalf("comments: %v", f.desk.comments)
	}
	if len(f.desk.resolved) != 1 || f.byID()["api-latency-p95"].OpenIssue != nil {
		t.Fatalf("resolved: %v", f.desk.resolved)
	}
}

func TestFlowRemovedCritRuleHasItsIssueResolved(t *testing.T) {
	f := newFlow(t)
	f.ingest(f.now.Add(-120*time.Second), 10, 0, 0, 0)
	f.ingest(f.now.Add(-60*time.Second), 20, 0, 5, 0)
	f.handle(flowRelease(flowV1, "maven", "x"), newRuleSource().deployments(flowV1, "memory: 256m\n").rules(flowV1, flowRulesV2))
	if _, err := f.svc.EvaluateAll(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.svc.ReconcileIssues(f.ctx)
	issue := deref(f.byID()["api-latency-p95"].OpenIssue)

	f.handle(flowRelease(flowV2, "maven", "x"), newRuleSource().deployments(flowV2, "memory: 1m\n"))
	if len(f.byID()) != 0 {
		t.Fatal("rule not removed")
	}
	if _, r, _ := f.svc.ReconcileIssues(f.ctx); r != 1 {
		t.Fatalf("resolved %d", r)
	}
	if f.desk.comments[0] != issue+": Rule removed in "+flowV2+"." || !strings.HasPrefix(f.desk.resolved[0], issue+": api-latency-p95 of "+flowRepoName) {
		t.Fatalf("comments %v resolved %v", f.desk.comments, f.desk.resolved)
	}
}

// RuleStateAnnouncerTest: every change of state is one RuleStateChanged event
// carrying the transition.
func TestFlowEveryChangeOfStateIsOneEvent(t *testing.T) {
	f := newFlow(t)
	f.ingest(f.now.Add(-120*time.Second), 10, 0, 0, 0)
	f.ingest(f.now.Add(-60*time.Second), 20, 0, 5, 0)
	f.handle(flowRelease(flowV1, "maven", "x"), newRuleSource().deployments(flowV1, "memory: 256m\n").rules(flowV1, flowRulesV2))
	if _, err := f.svc.EvaluateAll(f.ctx); err != nil {
		t.Fatal(err)
	}
	// A second evaluation without a change publishes nothing.
	if tr, _ := f.svc.EvaluateAll(f.ctx); len(tr) != 0 {
		t.Fatalf("no change, yet %+v", tr)
	}
	f.handle(flowRelease(flowV2, "maven", "x"), newRuleSource().deployments(flowV2, "memory: 1m\n"))

	if len(f.pub.events) != 3 {
		t.Fatalf("events: %v", f.pub.names)
	}
	for _, n := range f.pub.names {
		if n != "RuleStateChanged" {
			t.Fatalf("event name %s", n)
		}
	}
	appeared := f.pub.events[0].(rules.RuleStateChangedEvent)
	if appeared.From != nil || deref(appeared.To) != apigen.MetricRuleStateNoData.String() || appeared.Cause != rules.CauseAppeared {
		t.Fatalf("appeared: %+v", appeared)
	}
	crit := f.pub.events[1].(rules.RuleStateChangedEvent)
	if deref(crit.From) != apigen.MetricRuleStateNoData.String() || deref(crit.To) != apigen.MetricRuleStateCrit.String() || crit.Value == nil ||
		!crit.At.Equal(crit.OccurredAt) || crit.RepositoryID != flowRepo || crit.ProjectID != flowProject ||
		crit.RepoName != flowRepoName || crit.RuleID != "api-latency-p95" || deref(crit.Description) != "API p95 latency" ||
		crit.Version != flowV1 || crit.EventID == "" {
		t.Fatalf("crit: %+v", crit)
	}
	removed := f.pub.events[2].(rules.RuleStateChangedEvent)
	if deref(removed.From) != apigen.MetricRuleStateCrit.String() || removed.To != nil || removed.Cause != rules.CauseRemoved {
		t.Fatalf("removed: %+v", removed)
	}

	// A publisher that fails does not fail the release.
	f.pub.failing = true
	f.handle(flowRelease("2026.1211.1", "maven", "x"), newRuleSource().deployments("2026.1211.1", "memory: 1m\n").rules("2026.1211.1", flowRulesV2))
}

// RuleReleaseClaimTransactionTest: the JTA mechanics are Java-only; what
// carries over is that a release handled inside the event claim loads and
// persists the rules and its source, and a replay of the same frame is a
// duplicate that keeps them.
func TestFlowReleaseHandledAsAClaimedFrameStoresTheRulesAndAReplayIsADuplicate(t *testing.T) {
	f := newFlow(t)
	src := flowSource()
	if tr := f.handle(flowRelease(flowV1, "maven", "x"), src); len(tr) != 2 {
		t.Fatalf("loaded: %+v", tr)
	}
	if list, _ := f.st.List(f.ctx, nil, nil, apigen.MetricRuleState{}); len(list) != 2 {
		t.Fatalf("rules: %+v", list)
	}
	if held, err := f.st.Source(f.ctx, flowRepo); err != nil || held == nil || held.Version != flowV1 {
		t.Fatalf("source: %+v %v", held, err)
	}
	if tr := f.handle(flowRelease(flowV1, "maven", "x"), src); tr != nil {
		t.Fatalf("replay: %+v", tr)
	}
	if n := countRows(t, f.env.Pool, "metric_rule_transition"); n < 2 {
		t.Fatalf("transitions: %d", n)
	}
}
