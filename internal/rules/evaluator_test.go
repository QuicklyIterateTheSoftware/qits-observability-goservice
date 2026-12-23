package rules_test

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
)

// Ported from Java rules/RuleEvaluatorTest: every aggregation, the merge,
// resets, coverage and the thresholds.

var evalNow = time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)

const (
	cumulative = "CUMULATIVE"
	deltaTemp  = "DELTA"
)

func evRule(metric, aggregation string, warn, crit *float64) rules.Definition {
	return evRuleFull(metric, nil, aggregation, "5m", warn, crit, nil)
}

func evRuleFull(metric string, where map[string]string, aggregation, window string, warn, crit *float64, direction *string) rules.Definition {
	if where == nil {
		where = map[string]string{}
	}
	return rules.Definition{
		ID: "r", Description: strPtr("a rule"), Metric: strPtr(metric), Where: where,
		Aggregation: strPtr(aggregation), Window: strPtr(window), Warn: warn, Crit: crit, Direction: direction,
	}
}

func gaugePt(series string, secondsAgo int, value float64) rules.RulePoint {
	return numberPt(series, "GAUGE", "", secondsAgo, value)
}

func numberPt(series, typ, temporality string, secondsAgo int, value float64) rules.RulePoint {
	var temp *string
	if temporality != "" {
		temp = strPtr(temporality)
	}
	return rules.RulePoint{
		SourceKey: "_service/qits-example", SeriesKey: "m|s=" + series,
		ObservedAt: evalNow.Add(-time.Duration(secondsAgo) * time.Second), Metric: "m",
		Attributes: map[string]string{"s": series}, Type: typ, Temporality: temp, Value: value,
	}
}

func explicitPt(series, temporality string, secondsAgo int, sum float64, counts ...int64) rules.RulePoint {
	var count int64
	for _, c := range counts {
		count += c
	}
	p := numberPt(series, "HISTOGRAM", temporality, secondsAgo, 0)
	if count > 0 {
		p.Value = sum / float64(count)
	}
	p.Histogram = &rules.Distribution{Count: count, Sum: f64Ptr(sum), Bounds: []float64{0.1, 0.5, 1.0}, Counts: counts}
	return p
}

func expPt(temporality string, secondsAgo int, count int64, sum *float64, minV, maxV *float64, offset int32, positive []int64) rules.RulePoint {
	p := numberPt("a", "EXPONENTIAL_HISTOGRAM", temporality, secondsAgo, 0)
	p.Histogram = &rules.Distribution{
		Count: count, Sum: sum, Min: minV, Max: maxV, Scale: int32Ptr(0), ZeroCount: int64Ptr(0),
		PositiveOffset: offset, PositiveCounts: positive,
	}
	return p
}

func evValue(t *testing.T, def rules.Definition, pts []rules.RulePoint) float64 {
	t.Helper()
	ev := rules.Evaluate(def, pts, evalNow)
	if ev.Value == nil {
		t.Fatalf("no value for %s: state=%s note=%v", *def.Aggregation, ev.State, deref(ev.Note))
	}
	return *ev.Value
}

func evState(def rules.Definition, pts []rules.RulePoint) apigen.MetricRuleState {
	return rules.Evaluate(def, pts, evalNow).State
}

// deref is what s points to, as text.
func deref[T any](s *T) string {
	if s == nil {
		return "<nil>"
	}
	return fmt.Sprint(*s)
}

func near(t *testing.T, what string, want, got, eps float64) {
	t.Helper()
	if math.Abs(want-got) > eps {
		t.Fatalf("%s = %v, want %v (±%v)", what, got, want, eps)
	}
}

func TestEvaluatorGaugesAggregateOverEveryPointOfEveryMatchingSeries(t *testing.T) {
	pts := []rules.RulePoint{
		gaugePt("a", 400, 100), // before the window: ignored
		gaugePt("a", 200, 4),
		gaugePt("b", 100, 8),
		gaugePt("a", 10, 6),
	}
	for agg, want := range map[string]float64{"avg": 6, "min": 4, "max": 8, "last": 6} {
		near(t, agg, want, evValue(t, evRule("m", agg, nil, f64Ptr(10)), pts), 0)
	}
}

func TestEvaluatorWhereNarrowsToTheMatchingSeries(t *testing.T) {
	pts := []rules.RulePoint{gaugePt("a", 200, 4), gaugePt("b", 100, 8)}
	onlyB := evRuleFull("m", map[string]string{"s": "b"}, "avg", "5m", nil, f64Ptr(10), nil)
	near(t, "avg of b", 8, evValue(t, onlyB, pts), 0)
}

func TestEvaluatorUpDownCountersReadLikeGauges(t *testing.T) {
	pts := []rules.RulePoint{
		numberPt("a", "UP_DOWN_COUNTER", cumulative, 100, 5),
		numberPt("a", "UP_DOWN_COUNTER", cumulative, 50, 3),
	}
	near(t, "last", 3, evValue(t, evRule("m", "last", nil, f64Ptr(10)), pts), 0)
	near(t, "max", 5, evValue(t, evRule("m", "max", nil, f64Ptr(10)), pts), 0)
}

func TestEvaluatorCumulativeCounterIncreasesFromTheBaselineBeforeTheWindow(t *testing.T) {
	pts := []rules.RulePoint{
		numberPt("a", "COUNTER", cumulative, 330, 10), // the baseline
		numberPt("a", "COUNTER", cumulative, 200, 40),
		numberPt("a", "COUNTER", cumulative, 10, 70),
	}
	near(t, "increase", 60, evValue(t, evRule("m", "increase", nil, f64Ptr(1000)), pts), 0)
	// covered: the baseline reaches before the window, so the rate is over the five minutes
	near(t, "rate", 60.0/300, evValue(t, evRule("m", "rate", nil, f64Ptr(1000)), pts), 1e-9)
}

func TestEvaluatorCounterResetIsARestartNotANegativeStep(t *testing.T) {
	pts := []rules.RulePoint{
		numberPt("a", "COUNTER", cumulative, 330, 100),
		numberPt("a", "COUNTER", cumulative, 200, 150),
		numberPt("a", "COUNTER", cumulative, 100, 20), // restarted: 20 since the restart
		numberPt("a", "COUNTER", cumulative, 10, 50),
	}
	near(t, "increase", 50+20+30, evValue(t, evRule("m", "increase", nil, f64Ptr(1000)), pts), 0)
}

func TestEvaluatorDeltaCountersSumTheirValuesAndSeriesAreSummed(t *testing.T) {
	pts := []rules.RulePoint{
		numberPt("a", "COUNTER", deltaTemp, 400, 99), // before the window
		numberPt("a", "COUNTER", deltaTemp, 200, 3),
		numberPt("a", "COUNTER", deltaTemp, 100, 4),
		numberPt("b", "COUNTER", deltaTemp, 50, 5),
	}
	near(t, "increase", 12, evValue(t, evRule("m", "increase", nil, f64Ptr(1000)), pts), 0)
}

func TestEvaluatorRateWhileWarmingUpIsOverTheCoveredSpan(t *testing.T) {
	pts := []rules.RulePoint{
		numberPt("a", "COUNTER", cumulative, 100, 10),
		numberPt("a", "COUNTER", cumulative, 0, 30),
	}
	ev := rules.Evaluate(evRule("m", "rate", nil, f64Ptr(1000)), pts, evalNow)
	if !ev.WarmingUp || ev.CoveredFrom == nil || !ev.CoveredFrom.Equal(evalNow.Add(-100*time.Second)) {
		t.Fatalf("warming=%v coveredFrom=%v", ev.WarmingUp, ev.CoveredFrom)
	}
	near(t, "rate", 20.0/100, *ev.Value, 1e-9)

	// A rate over less than a second is over one second, never a division by ~0.
	single := []rules.RulePoint{numberPt("a", "COUNTER", deltaTemp, 0, 7)}
	near(t, "rate over an instant", 7, evValue(t, evRule("m", "rate", nil, f64Ptr(1000)), single), 1e-9)
}

func TestEvaluatorCumulativeHistogramReadsTheWindowsBucketIncrease(t *testing.T) {
	// Before the window 10 observations, all under 0.1; in it 100 more: 50 / 40 / 10 / 0.
	pts := []rules.RulePoint{
		explicitPt("a", cumulative, 330, 0.5, 10, 0, 0, 0),
		explicitPt("a", cumulative, 100, 20.5, 40, 30, 0, 0),
		explicitPt("a", cumulative, 10, 30.5, 60, 40, 10, 0),
	}
	for _, c := range []struct {
		agg  string
		want float64
	}{
		{"count", 100}, {"avg", 0.30}, {"p50", 0.1}, {"p90", 0.5}, {"p95", 0.75}, {"p99", 0.95},
	} {
		near(t, c.agg, c.want, evValue(t, evRule("m", c.agg, nil, f64Ptr(1000)), pts), 1e-9)
	}
}

func TestEvaluatorHistogramResetIsARestart(t *testing.T) {
	pts := []rules.RulePoint{
		explicitPt("a", cumulative, 330, 10, 100, 100, 0, 0),
		explicitPt("a", cumulative, 10, 1.0, 0, 0, 2, 0), // restarted: 2 observations since
	}
	near(t, "count", 2, evValue(t, evRule("m", "count", nil, f64Ptr(1000)), pts), 0)
	near(t, "p99", 1.0, evValue(t, evRule("m", "p99", nil, f64Ptr(1000)), pts), 0.02)
}

func TestEvaluatorDeltaHistogramsOfTwoSeriesMergeTheirBuckets(t *testing.T) {
	pts := []rules.RulePoint{
		explicitPt("a", deltaTemp, 100, 1, 10, 0, 0, 0),
		explicitPt("b", deltaTemp, 50, 1, 0, 10, 0, 0),
	}
	near(t, "count", 20, evValue(t, evRule("m", "count", nil, f64Ptr(1000)), pts), 0)
	// the 10th of 20 is the last of (−∞, 0.1], closed at 0 on the left
	near(t, "p50", 0.1, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), pts), 1e-9)
	// the 18th: 8 of the 10 in (0.1, 0.5]
	near(t, "p90", 0.42, evValue(t, evRule("m", "p90", nil, f64Ptr(1000)), pts), 1e-9)
}

func TestEvaluatorOpenLastBucketIsClosedByTheMax(t *testing.T) {
	over := numberPt("a", "HISTOGRAM", deltaTemp, 10, 2)
	over.Histogram = &rules.Distribution{Count: 2, Sum: f64Ptr(4), Min: f64Ptr(1.5), Max: f64Ptr(3), Bounds: []float64{1.0}, Counts: []int64{0, 2}}
	pts := []rules.RulePoint{over}
	near(t, "p50", 2.0, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), pts), 1e-9)
	near(t, "p99", 3.0, evValue(t, evRule("m", "p99", nil, f64Ptr(1000)), pts), 0.03)

	// Without a max the open bucket collapses onto its lower bound.
	noMax := numberPt("a", "HISTOGRAM", deltaTemp, 10, 2)
	noMax.Histogram = &rules.Distribution{Count: 2, Sum: f64Ptr(4), Bounds: []float64{1.0}, Counts: []int64{0, 2}}
	near(t, "p99 without max", 1.0, evValue(t, evRule("m", "p99", nil, f64Ptr(1000)), []rules.RulePoint{noMax}), 1e-9)

	// The open first bucket is closed by the min, else by 0 (positive upper), else its upper.
	first := numberPt("a", "HISTOGRAM", deltaTemp, 10, 2)
	first.Histogram = &rules.Distribution{Count: 2, Sum: f64Ptr(1), Min: f64Ptr(0.5), Bounds: []float64{1.0}, Counts: []int64{2, 0}}
	near(t, "p50 closed by min", 0.75, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), []rules.RulePoint{first}), 1e-9)
	negative := numberPt("a", "HISTOGRAM", deltaTemp, 10, 2)
	negative.Histogram = &rules.Distribution{Count: 2, Sum: f64Ptr(-4), Bounds: []float64{-1.0}, Counts: []int64{2, 0}}
	near(t, "p50 of a negative open bucket", -1.0, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), []rules.RulePoint{negative}), 1e-9)
}

func TestEvaluatorExponentialHistogramInterpolatesWithinItsBuckets(t *testing.T) {
	// scale 0: bucket i is (2^i, 2^(i+1)]. Offset 1: (2,4] holds 2, (4,8] holds 2.
	exp := []rules.RulePoint{expPt(deltaTemp, 10, 4, f64Ptr(20), f64Ptr(3), f64Ptr(7), 1, []int64{2, 2})}
	near(t, "p50", 4.0, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), exp), 1e-9)
	// the 3.6th: 1.6 of the 2 in (4, 8]
	near(t, "p90", 7.2, evValue(t, evRule("m", "p90", nil, f64Ptr(1000)), exp), 1e-9)
	near(t, "avg", 5.0, evValue(t, evRule("m", "avg", nil, f64Ptr(1000)), exp), 1e-9)
	near(t, "count", 4.0, evValue(t, evRule("m", "count", nil, f64Ptr(1000)), exp), 1e-9)
}

func TestEvaluatorExponentialHistogramZeroAndNegativeBuckets(t *testing.T) {
	p := numberPt("a", "EXPONENTIAL_HISTOGRAM", deltaTemp, 10, 0)
	p.Histogram = &rules.Distribution{
		Count: 4, Sum: f64Ptr(-3), Scale: int32Ptr(0), ZeroCount: int64Ptr(2),
		NegativeOffset: 0, NegativeCounts: []int64{2}, // (-2, -1]
	}
	pts := []rules.RulePoint{p}
	// sorted by upper: (-2,-1] then [0,0]; the 2nd of 4 is the top of (-2,-1]
	near(t, "p50", -1.0, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), pts), 1e-9)
	near(t, "p99", 0, evValue(t, evRule("m", "p99", nil, f64Ptr(1000)), pts), 1e-9)
}

func TestEvaluatorCumulativeExponentialHistogramDiffsByBucketIndex(t *testing.T) {
	before := expPt(cumulative, 200, 2, f64Ptr(6), nil, nil, 1, []int64{2})
	after := expPt(cumulative, 10, 4, f64Ptr(20), nil, nil, 1, []int64{2, 2})
	pts := []rules.RulePoint{before, after}
	// the window added two observations, both in (4, 8]
	near(t, "count", 2, evValue(t, evRule("m", "count", nil, f64Ptr(1000)), pts), 0)
	near(t, "avg", 7, evValue(t, evRule("m", "avg", nil, f64Ptr(1000)), pts), 1e-9)
	near(t, "p50", 6, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), pts), 1e-9)

	// A bucket the earlier point held and the later lost is a restart: the later counts whole.
	lost := expPt(cumulative, 10, 4, f64Ptr(20), nil, nil, 2, []int64{4})
	near(t, "count after a lost bucket", 4, evValue(t, evRule("m", "count", nil, f64Ptr(1000)), []rules.RulePoint{before, lost}), 0)

	// Without a sum on either side the step's sum is unknown, and avg has no value.
	noSum := expPt(cumulative, 10, 4, nil, nil, nil, 1, []int64{2, 2})
	ev := rules.Evaluate(evRule("m", "avg", nil, f64Ptr(1000)), []rules.RulePoint{before, noSum}, evalNow)
	if ev.State != apigen.MetricRuleStateNoData || ev.Value != nil || !strings.Contains(deref(ev.Note), "no sum") {
		t.Fatalf("avg without a sum: state=%s value=%v note=%s", ev.State, ev.Value, deref(ev.Note))
	}
}

func TestEvaluatorWindowWithNoObservationHasNoPercentile(t *testing.T) {
	pts := []rules.RulePoint{
		explicitPt("a", cumulative, 100, 1, 2, 0, 0, 0),
		explicitPt("a", cumulative, 10, 1, 2, 0, 0, 0),
	}
	ev := rules.Evaluate(evRule("m", "p95", nil, f64Ptr(1)), pts, evalNow)
	if ev.State != apigen.MetricRuleStateNoData || !strings.Contains(deref(ev.Note), "no observation") {
		t.Fatalf("p95 of an empty window: state=%s note=%s", ev.State, deref(ev.Note))
	}
	near(t, "count", 0, evValue(t, evRule("m", "count", nil, f64Ptr(1000)), pts), 0)

	// A histogram-typed point carrying no distribution counts for nothing.
	bare := numberPt("a", "HISTOGRAM", deltaTemp, 10, 1)
	near(t, "count of a bare point", 0, evValue(t, evRule("m", "count", nil, f64Ptr(1000)), []rules.RulePoint{bare}), 0)
}

func TestEvaluatorThresholdsAboveAndBelow(t *testing.T) {
	pts := []rules.RulePoint{gaugePt("a", 10, 5)}
	cases := []struct {
		name string
		def  rules.Definition
		want apigen.MetricRuleState
	}{
		{"under both", evRule("m", "last", f64Ptr(6), f64Ptr(8)), apigen.MetricRuleStateOk},
		{"over warn", evRule("m", "last", f64Ptr(4), f64Ptr(8)), apigen.MetricRuleStateWarn},
		{"over crit", evRule("m", "last", f64Ptr(2), f64Ptr(4)), apigen.MetricRuleStateCrit},
		{"at is not beyond", evRule("m", "last", f64Ptr(5), nil), apigen.MetricRuleStateOk},
		{"below warn", evRuleFull("m", nil, "last", "5m", f64Ptr(6), f64Ptr(4), strPtr("below")), apigen.MetricRuleStateWarn},
		{"below crit", evRuleFull("m", nil, "last", "5m", f64Ptr(8), f64Ptr(6), strPtr("below")), apigen.MetricRuleStateCrit},
		{"crit only, upper case direction", evRuleFull("m", nil, "last", "5m", nil, f64Ptr(1), strPtr(" ABOVE ")), apigen.MetricRuleStateCrit},
	}
	for _, c := range cases {
		if got := evState(c.def, pts); got != c.want {
			t.Errorf("%s: state %s, want %s", c.name, got, c.want)
		}
	}
}

func TestEvaluatorNoPointInTheWindowIsNoDataNeverOK(t *testing.T) {
	ev := rules.Evaluate(evRule("m", "last", f64Ptr(6), f64Ptr(8)), []rules.RulePoint{gaugePt("a", 400, 1)}, evalNow)
	if ev.State != apigen.MetricRuleStateNoData || ev.Value != nil {
		t.Fatalf("stale point: %+v", ev)
	}
	if s := evState(evRule("m", "last", f64Ptr(6), f64Ptr(8)), nil); s != apigen.MetricRuleStateNoData {
		t.Fatalf("no point at all: %s", s)
	}
	// A point of another metric, and one from the future, are not the rule's.
	other := gaugePt("a", 10, 1)
	other.Metric = "other"
	future := gaugePt("a", -10, 1)
	if s := evState(evRule("m", "last", f64Ptr(6), f64Ptr(8)), []rules.RulePoint{other, future}); s != apigen.MetricRuleStateNoData {
		t.Fatalf("foreign and future points: %s", s)
	}
}

func TestEvaluatorAggregationThatDoesNotFitTheTypeIsInvalid(t *testing.T) {
	ev := rules.Evaluate(evRule("m", "p95", nil, f64Ptr(1)), []rules.RulePoint{gaugePt("a", 10, 1)}, evalNow)
	if ev.State != apigen.MetricRuleStateInvalid || !strings.Contains(deref(ev.Note), "p95") {
		t.Fatalf("p95 of a gauge: %s %s", ev.State, deref(ev.Note))
	}
	if s := evState(evRule("m", "rate", nil, f64Ptr(1)), []rules.RulePoint{numberPt("a", "UP_DOWN_COUNTER", cumulative, 10, 1)}); s != apigen.MetricRuleStateInvalid {
		t.Fatalf("rate of an up-down counter: %s", s)
	}
	// Series of several types cannot be judged together.
	mixed := []rules.RulePoint{gaugePt("a", 10, 1), numberPt("b", "COUNTER", deltaTemp, 10, 1)}
	ev = rules.Evaluate(evRule("m", "avg", nil, f64Ptr(1)), mixed, evalNow)
	if ev.State != apigen.MetricRuleStateInvalid || !strings.Contains(deref(ev.Note), "[COUNTER, GAUGE]") {
		t.Fatalf("mixed types: %s %s", ev.State, deref(ev.Note))
	}
	// A definition that does not validate is INVALID before any point is read.
	ev = rules.Evaluate(rules.Definition{ID: "x"}, nil, evalNow)
	if ev.State != apigen.MetricRuleStateInvalid || deref(ev.Note) != "metric is required" {
		t.Fatalf("invalid definition: %s %s", ev.State, deref(ev.Note))
	}
}

func TestEvaluatorCoverageSaysWhetherTheDataReachesTheWindowsStart(t *testing.T) {
	covered := rules.Evaluate(evRule("m", "avg", nil, f64Ptr(10)), []rules.RulePoint{gaugePt("a", 301, 1), gaugePt("a", 10, 1)}, evalNow)
	if covered.WarmingUp || !covered.CoveredFrom.Equal(evalNow.Add(-300*time.Second)) {
		t.Fatalf("covered: %+v", covered)
	}
	warming := rules.Evaluate(evRule("m", "avg", nil, f64Ptr(10)), []rules.RulePoint{gaugePt("a", 60, 1)}, evalNow)
	if !warming.WarmingUp || !warming.CoveredFrom.Equal(evalNow.Add(-60*time.Second)) {
		t.Fatalf("warming: %+v", warming)
	}
}

func TestEvaluatorStepsEvaluateAsOfEachStep(t *testing.T) {
	pts := []rules.RulePoint{gaugePt("a", 600, 1), gaugePt("a", 300, 2), gaugePt("a", 0, 3)}
	def := evRuleFull("m", nil, "last", "1m", f64Ptr(1.5), nil, nil)
	steps := rules.Steps(def, pts, evalNow.Add(-600*time.Second), evalNow, 2)
	if len(steps) != 2 {
		t.Fatalf("steps: %+v", steps)
	}
	if *steps[0].Value != 2 || steps[0].State != apigen.MetricRuleStateWarn || *steps[1].Value != 3 {
		t.Fatalf("steps: %+v %+v", steps[0], steps[1])
	}
	if got := rules.Steps(def, pts, evalNow, evalNow, 2); len(got) != 0 {
		t.Fatalf("an empty span has no steps: %+v", got)
	}
	if got := rules.Steps(def, pts, evalNow.Add(-time.Hour), evalNow, 0); len(got) != 0 {
		t.Fatalf("zero steps asked: %+v", got)
	}
}

func TestEvaluatorMarginIsATenthAndAtLeastFiveMinutes(t *testing.T) {
	if m := rules.Margin(5 * time.Minute); m != 5*time.Minute {
		t.Fatalf("margin(5m) = %v", m)
	}
	if m := rules.Margin(24 * time.Hour); m != 144*time.Minute {
		t.Fatalf("margin(24h) = %v", m)
	}
}

func TestAggregationParsingAndFit(t *testing.T) {
	if a, ok := rules.ParseAggregation(" P95 "); !ok || a != rules.AggP95 {
		t.Fatalf("ParseAggregation(P95) = %q %v", a, ok)
	}
	if _, ok := rules.ParseAggregation("median"); ok {
		t.Fatal("median parsed")
	}
	fits := map[rules.Aggregation][]string{
		rules.AggAvg:      {"GAUGE", "UP_DOWN_COUNTER", "HISTOGRAM", "EXPONENTIAL_HISTOGRAM"},
		rules.AggMin:      {"GAUGE", "UP_DOWN_COUNTER"},
		rules.AggMax:      {"GAUGE", "UP_DOWN_COUNTER"},
		rules.AggLast:     {"GAUGE", "UP_DOWN_COUNTER"},
		rules.AggRate:     {"COUNTER"},
		rules.AggIncrease: {"COUNTER"},
		rules.AggCount:    {"HISTOGRAM", "EXPONENTIAL_HISTOGRAM"},
		rules.AggP50:      {"HISTOGRAM", "EXPONENTIAL_HISTOGRAM"},
		rules.AggP90:      {"HISTOGRAM", "EXPONENTIAL_HISTOGRAM"},
		rules.AggP95:      {"HISTOGRAM", "EXPONENTIAL_HISTOGRAM"},
		rules.AggP99:      {"HISTOGRAM", "EXPONENTIAL_HISTOGRAM"},
	}
	all := []string{"GAUGE", "UP_DOWN_COUNTER", "COUNTER", "HISTOGRAM", "EXPONENTIAL_HISTOGRAM", "SUMMARY"}
	for agg, ok := range fits {
		allowed := map[string]bool{}
		for _, typ := range ok {
			allowed[typ] = true
		}
		for _, typ := range all {
			if agg.Fits(typ) != allowed[typ] {
				t.Errorf("%s.Fits(%s) = %v", agg, typ, agg.Fits(typ))
			}
		}
	}
	if rules.Aggregation("bogus").Fits("GAUGE") {
		t.Error("an unknown aggregation fits")
	}
}

func TestJudgeWithoutThresholdsIsOK(t *testing.T) {
	if s := rules.Judge(rules.Definition{}, 1e9); s != apigen.MetricRuleStateOk {
		t.Fatalf("Judge = %s", s)
	}
}

func TestEvaluatorEdgeShapes(t *testing.T) {
	// min of a falling gauge is its latest point.
	falling := []rules.RulePoint{gaugePt("a", 100, 9), gaugePt("a", 50, 3)}
	near(t, "min", 3, evValue(t, evRule("m", "min", nil, f64Ptr(10)), falling), 0)

	// A delta counter series wholly before the window adds nothing.
	counters := []rules.RulePoint{numberPt("old", "COUNTER", deltaTemp, 400, 99), numberPt("a", "COUNTER", deltaTemp, 10, 2)}
	near(t, "increase", 2, evValue(t, evRule("m", "increase", nil, f64Ptr(1000)), counters), 0)

	// Two series with different bounds share an upper edge: (−∞,1] and (0.5,1].
	wide := numberPt("a", "HISTOGRAM", deltaTemp, 10, 0)
	wide.Histogram = &rules.Distribution{Count: 2, Sum: f64Ptr(1), Bounds: []float64{1}, Counts: []int64{2, 0}}
	narrow := numberPt("b", "HISTOGRAM", deltaTemp, 10, 0)
	narrow.Histogram = &rules.Distribution{Count: 2, Sum: f64Ptr(1.5), Bounds: []float64{0.5, 1}, Counts: []int64{0, 2, 0}}
	near(t, "p50 over shared edges", 1, evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), []rules.RulePoint{wide, narrow}), 1e-9)

	// A count with no bucket behind it has no percentile to read.
	hollow := numberPt("a", "HISTOGRAM", deltaTemp, 10, 0)
	hollow.Histogram = &rules.Distribution{Count: 3, Sum: f64Ptr(1), Bounds: []float64{1}, Counts: []int64{0, 0}}
	if v := evValue(t, evRule("m", "p50", nil, f64Ptr(1000)), []rules.RulePoint{hollow}); !math.IsNaN(v) {
		t.Fatalf("hollow p50 = %v", v)
	}
}
