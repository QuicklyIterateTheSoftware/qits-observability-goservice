package rules_test

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func strPtr(s string) *string   { return &s }
func f64Ptr(v float64) *float64 { return &v }
func int32Ptr(v int32) *int32   { return &v }
func int64Ptr(v int64) *int64   { return &v }

func TestParseRuleFileValidationAndDuplicates(t *testing.T) {
	yaml := `rules:
  - id: good-rule
    description: heap usage
    metric: jvm.memory.used
    where: { pool: heap }
    aggregation: max
    window: 5m
    warn: 100
    crit: 200
  - id: bad-agg
    metric: jvm.memory.used
    aggregation: median
    window: 5m
    crit: 10
  - id: dup-rule
    metric: m1
    aggregation: avg
    window: 5m
    crit: 1
  - id: dup-rule
    metric: m2
    aggregation: avg
    window: 5m
    crit: 2
`
	parsed := rules.ParseRuleFile(yaml)
	if len(parsed.Rules) != 3 {
		t.Fatalf("expected 3 deduplicated rules, got %d (%+v)", len(parsed.Rules), parsed.Rules)
	}
	if parsed.Rules[0].Error != "" {
		t.Fatalf("expected good-rule valid, got error %q", parsed.Rules[0].Error)
	}
	if parsed.Rules[1].Error == "" {
		t.Fatalf("expected bad-agg invalid")
	}
	if parsed.Rules[2].Error == "" {
		t.Fatalf("expected dup-rule flagged as duplicate")
	}
}

func TestEvaluateGaugeCounterAndHistograms(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	// 1. Gauge avg with direction=below.
	gaugeDef := rules.Definition{
		ID:          "free-mem",
		Metric:      strPtr("mem.free"),
		Aggregation: strPtr("avg"),
		Window:      strPtr("5m"),
		Warn:        f64Ptr(50),
		Crit:        f64Ptr(20),
		Direction:   strPtr("below"),
	}
	gaugePts := []rules.RulePoint{
		{SeriesKey: "s1", ObservedAt: now.Add(-2 * time.Minute), Metric: "mem.free", Type: "GAUGE", Value: 10},
		{SeriesKey: "s1", ObservedAt: now.Add(-1 * time.Minute), Metric: "mem.free", Type: "GAUGE", Value: 20},
	}
	ev := rules.Evaluate(gaugeDef, gaugePts, now)
	if ev.State != apigen.MetricRuleStateCrit || ev.Value == nil || math.Abs(*ev.Value-15) > 1e-9 {
		t.Fatalf("gauge below crit: got state=%s val=%v", ev.State, ev.Value)
	}

	// 2. Cumulative counter increase with counter reset (100 -> 120 -> reset to 30 -> 50 => delta = 20 + 30 + 20 = 70).
	cum := "CUMULATIVE"
	counterDef := rules.Definition{
		ID:          "err-count",
		Metric:      strPtr("errors.total"),
		Aggregation: strPtr("increase"),
		Window:      strPtr("5m"),
		Warn:        f64Ptr(50),
		Crit:        f64Ptr(100),
	}
	counterPts := []rules.RulePoint{
		{SeriesKey: "c1", ObservedAt: now.Add(-4 * time.Minute), Metric: "errors.total", Type: "COUNTER", Temporality: &cum, Value: 100},
		{SeriesKey: "c1", ObservedAt: now.Add(-3 * time.Minute), Metric: "errors.total", Type: "COUNTER", Temporality: &cum, Value: 120},
		{SeriesKey: "c1", ObservedAt: now.Add(-2 * time.Minute), Metric: "errors.total", Type: "COUNTER", Temporality: &cum, Value: 30},
		{SeriesKey: "c1", ObservedAt: now.Add(-1 * time.Minute), Metric: "errors.total", Type: "COUNTER", Temporality: &cum, Value: 50},
	}
	ev = rules.Evaluate(counterDef, counterPts, now)
	if ev.State != apigen.MetricRuleStateWarn || ev.Value == nil || math.Abs(*ev.Value-70) > 1e-9 {
		t.Fatalf("cumulative counter reset: want WARN 70, got state=%s val=%v note=%v", ev.State, ev.Value, ev.Note)
	}

	// 3. Exponential histogram p95.
	delta := "DELTA"
	expDef := rules.Definition{
		ID:          "exp-p95",
		Metric:      strPtr("rpc.duration"),
		Aggregation: strPtr("p95"),
		Window:      strPtr("5m"),
		Warn:        f64Ptr(1.0),
		Crit:        f64Ptr(2.0),
	}
	expPts := []rules.RulePoint{
		{
			SeriesKey:   "e1",
			ObservedAt:  now.Add(-1 * time.Minute),
			Metric:      "rpc.duration",
			Type:        "EXPONENTIAL_HISTOGRAM",
			Temporality: &delta,
			Histogram: &rules.Distribution{
				Count:          10,
				Sum:            f64Ptr(15),
				Scale:          int32Ptr(0),
				ZeroCount:      int64Ptr(0),
				PositiveOffset: 0,
				PositiveCounts: []int64{8, 2}, // [1,2) has 8, [2,4) has 2 -> p95 falls in [2,4) -> CRIT!
			},
		},
	}
	ev = rules.Evaluate(expDef, expPts, now)
	if ev.State != apigen.MetricRuleStateCrit || ev.Value == nil || *ev.Value < 2.0 {
		t.Fatalf("exp histogram p95: want CRIT >=2.0, got state=%s val=%v", ev.State, ev.Value)
	}
}

type fakeDecl map[string]*peers.Blob

func (f fakeDecl) Read(_ context.Context, _, _, ver, path string) (*peers.Blob, error) {
	return f[ver+"|"+path], nil
}

type fakeDesk struct {
	mu       sync.Mutex
	opened   int
	comments []string
	resolved []string
}

func (d *fakeDesk) Open(_ context.Context, _, _, _ string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.opened++
	return "qits-9001", nil
}

func (d *fakeDesk) Comment(_ context.Context, qid, body string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.comments = append(d.comments, qid+":"+body)
	return true, nil
}

func (d *fakeDesk) Resolve(_ context.Context, qid, reason string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.resolved = append(d.resolved, qid+":"+reason)
	return true, nil
}

type fakeRulePub struct {
	mu     sync.Mutex
	events []string
}

func (p *fakeRulePub) Publish(_ context.Context, name string, _ any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, name)
	return nil
}

func TestRuleLifecycleCritIssueOpenAndResolve(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	st := rules.NewStore(pool)
	desk := &fakeDesk{}
	pub := &fakeRulePub{}
	decl := fakeDecl{
		"2026.0501.100000|.config/qits/deployments.yml": {Text: "application: qits-demo\n", CommitSHA: "sha1"},
		"2026.0501.100000|.config/qits/observability.yml": {Text: `rules:
  - id: cpu-high
    description: CPU saturation
    metric: process.cpu.usage
    aggregation: max
    window: 5m
    warn: 0.7
    crit: 0.9
`, CommitSHA: "sha1"},
	}

	svc := rules.NewService(st, nil, decl, desk, pub, "https://qits.example", 1000, func() time.Time { return now }, nil)

	if _, err := svc.HandleRelease(ctx, rules.Release{
		RepositoryID: "00000000-0000-4000-8000-000000000011",
		ProjectID:    "00000000-0000-4000-8000-000000000022",
		RepoName:     "qits-demo-service",
		Version:      "2026.0501.100000",
		PackageType:  "docker",
		PackageName:  "qits/qits-demo",
	}, nil); err != nil {
		t.Fatalf("HandleRelease: %v", err)
	}

	// Insert a CRIT gauge point -> EvaluateAll -> ReconcileIssues opens a work issue.
	if _, err := st.InsertPoints(ctx, []rules.RulePoint{{
		SourceKey:  "_service/qits-demo",
		SeriesKey:  "cpu|{}",
		ObservedAt: now.Add(-10 * time.Second),
		Metric:     "process.cpu.usage",
		Attributes: map[string]string{},
		Type:       "GAUGE",
		Value:      0.95,
	}}); err != nil {
		t.Fatalf("InsertPoints crit: %v", err)
	}

	if _, err := svc.EvaluateAll(ctx); err != nil {
		t.Fatalf("EvaluateAll crit: %v", err)
	}
	if opened, _, failed := svc.ReconcileIssues(ctx); opened != 1 || failed != 0 {
		t.Fatalf("ReconcileIssues crit: opened=%d failed=%d", opened, failed)
	}
	if desk.opened != 1 {
		t.Fatalf("expected 1 CRIT work issue opened, got %d", desk.opened)
	}

	// Advance 6 minutes and insert an OK gauge point -> EvaluateAll transitions to OK -> ReconcileIssues resolves issue!
	now = now.Add(6 * time.Minute)
	if _, err := st.InsertPoints(ctx, []rules.RulePoint{{
		SourceKey:  "_service/qits-demo",
		SeriesKey:  "cpu|{}",
		ObservedAt: now.Add(-10 * time.Second),
		Metric:     "process.cpu.usage",
		Attributes: map[string]string{},
		Type:       "GAUGE",
		Value:      0.20,
	}}); err != nil {
		t.Fatalf("InsertPoints ok: %v", err)
	}
	if _, err := svc.EvaluateAll(ctx); err != nil {
		t.Fatalf("EvaluateAll ok: %v", err)
	}
	if _, resolved, failed := svc.ReconcileIssues(ctx); resolved != 1 || failed != 0 {
		t.Fatalf("ReconcileIssues ok: resolved=%d failed=%d", resolved, failed)
	}
	if len(desk.resolved) != 1 {
		t.Fatalf("expected CRIT work issue resolved on recovery, got %v", desk.resolved)
	}
	if len(pub.events) < 3 {
		t.Fatalf("expected RuleStateChanged events on appear/crit/ok, got %v", pub.events)
	}
}
