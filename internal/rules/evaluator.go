package rules

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
)

// Aggregation names the supported rule aggregations.
type Aggregation string

const (
	AggAvg      Aggregation = "avg"
	AggMin      Aggregation = "min"
	AggMax      Aggregation = "max"
	AggLast     Aggregation = "last"
	AggRate     Aggregation = "rate"
	AggIncrease Aggregation = "increase"
	AggCount    Aggregation = "count"
	AggP50      Aggregation = "p50"
	AggP90      Aggregation = "p90"
	AggP95      Aggregation = "p95"
	AggP99      Aggregation = "p99"
)

// ParseAggregation parses an aggregation string case-insensitively.
func ParseAggregation(raw string) (Aggregation, bool) {
	switch Aggregation(strings.ToLower(strings.TrimSpace(raw))) {
	case AggAvg, AggMin, AggMax, AggLast, AggRate, AggIncrease, AggCount, AggP50, AggP90, AggP95, AggP99:
		return Aggregation(strings.ToLower(strings.TrimSpace(raw))), true
	default:
		return "", false
	}
}

// Fits reports whether a can be evaluated on metricType.
func (a Aggregation) Fits(metricType string) bool {
	switch a {
	case AggAvg:
		return metricType == "GAUGE" || metricType == "UP_DOWN_COUNTER" || metricType == "HISTOGRAM" || metricType == "EXPONENTIAL_HISTOGRAM"
	case AggMin, AggMax, AggLast:
		return metricType == "GAUGE" || metricType == "UP_DOWN_COUNTER"
	case AggRate, AggIncrease:
		return metricType == "COUNTER"
	case AggCount, AggP50, AggP90, AggP95, AggP99:
		return metricType == "HISTOGRAM" || metricType == "EXPONENTIAL_HISTOGRAM"
	default:
		return false
	}
}

func (a Aggregation) quantile() float64 {
	switch a {
	case AggP50:
		return 0.50
	case AggP90:
		return 0.90
	case AggP95:
		return 0.95
	case AggP99:
		return 0.99
	default:
		return math.NaN()
	}
}

// Margin returns max(window/10, 5m).
func Margin(window time.Duration) time.Duration {
	tenth := window / 10
	if tenth > MinMargin {
		return tenth
	}
	return MinMargin
}

// Evaluation is the result of evaluating a rule at a given instant.
type Evaluation struct {
	State       apigen.MetricRuleState
	Value       *float64
	WarmingUp   bool
	CoveredFrom *time.Time
	Note        *string
}

// Step is one point on a rule's graph.
type Step struct {
	At    time.Time
	Value *float64
	State apigen.MetricRuleState
}

// Evaluate evaluates def over points at now, matching Java RuleEvaluator verbatim.
func Evaluate(def Definition, points []RulePoint, now time.Time) Evaluation {
	if msg := def.Validate(); msg != "" {
		return evalInvalid(msg)
	}
	agg, _ := ParseAggregation(*def.Aggregation)
	window, _ := def.WindowDuration()
	windowStart := now.Add(-window)
	metric := *def.Metric

	var matching []RulePoint
	for _, pt := range points {
		if pt.Metric == metric && pt.Matches(def.Where) && !pt.ObservedAt.After(now) {
			matching = append(matching, pt)
		}
	}
	sort.SliceStable(matching, func(i, j int) bool {
		return matching[i].ObservedAt.Before(matching[j].ObservedAt)
	})
	var inWindow []RulePoint
	for _, pt := range matching {
		if pt.ObservedAt.After(windowStart) {
			inWindow = append(inWindow, pt)
		}
	}
	if len(inWindow) == 0 {
		return evalNoData("no point of " + metric + " in the window")
	}

	typeSet := map[string]struct{}{}
	for _, pt := range inWindow {
		typeSet[pt.Type] = struct{}{}
	}
	if len(typeSet) > 1 {
		types := make([]string, 0, len(typeSet))
		for t := range typeSet {
			types = append(types, t)
		}
		sort.Strings(types)
		return evalInvalid(fmt.Sprintf("the series of %s carry several types [%s]", metric, strings.Join(types, ", ")))
	}
	var typ string
	for t := range typeSet {
		typ = t
	}
	if !agg.Fits(typ) {
		return evalInvalid(fmt.Sprintf("aggregation %s does not fit a %s metric", agg, typ))
	}

	earliest := matching[0].ObservedAt
	warmingUp := earliest.After(windowStart)
	coveredFrom := windowStart
	if warmingUp {
		coveredFrom = earliest
	}

	var val *float64
	var note string
	switch typ {
	case "COUNTER":
		val, note = evalCounter(agg, matching, windowStart, now, coveredFrom)
	case "HISTOGRAM", "EXPONENTIAL_HISTOGRAM":
		val, note = evalHistogram(agg, matching, windowStart)
	default:
		val = evalGauge(agg, inWindow)
	}
	if val == nil {
		n := note
		cf := coveredFrom.UTC()
		return Evaluation{State: apigen.MetricRuleStateNoData, WarmingUp: warmingUp, CoveredFrom: &cf, Note: &n}
	}
	cf := coveredFrom.UTC()
	return Evaluation{
		State:       Judge(def, *val),
		Value:       val,
		WarmingUp:   warmingUp,
		CoveredFrom: &cf,
	}
}

// Steps evaluates def at count evenly spaced instants over (from, to].
func Steps(def Definition, points []RulePoint, from, to time.Time, count int) []Step {
	if count < 1 || !to.After(from) {
		return []Step{}
	}
	spanMs := to.Sub(from).Milliseconds()
	out := make([]Step, 0, count)
	for i := 1; i <= count; i++ {
		at := from.Add(time.Duration(spanMs*int64(i)/int64(count)) * time.Millisecond).UTC()
		ev := Evaluate(def, points, at)
		out = append(out, Step{At: at, Value: ev.Value, State: ev.State})
	}
	return out
}

// Judge maps a computed value against def's warn/crit thresholds.
func Judge(def Definition, value float64) apigen.MetricRuleState {
	above := def.EffectiveDirection() != DirectionBelow
	if def.Crit != nil && beyond(value, *def.Crit, above) {
		return apigen.MetricRuleStateCrit
	}
	if def.Warn != nil && beyond(value, *def.Warn, above) {
		return apigen.MetricRuleStateWarn
	}
	return apigen.MetricRuleStateOk
}

func beyond(v, threshold float64, above bool) bool {
	if above {
		return v > threshold
	}
	return v < threshold
}

func evalInvalid(msg string) Evaluation {
	return Evaluation{State: apigen.MetricRuleStateInvalid, Note: &msg}
}

func evalNoData(msg string) Evaluation {
	return Evaluation{State: apigen.MetricRuleStateNoData, Note: &msg}
}

func evalGauge(agg Aggregation, inWindow []RulePoint) *float64 {
	var res float64
	switch agg {
	case AggMin:
		res = inWindow[0].Value
		for _, p := range inWindow[1:] {
			if p.Value < res {
				res = p.Value
			}
		}
	case AggMax:
		res = inWindow[0].Value
		for _, p := range inWindow[1:] {
			if p.Value > res {
				res = p.Value
			}
		}
	case AggLast:
		res = inWindow[len(inWindow)-1].Value
	default: // avg
		sum := 0.0
		for _, p := range inWindow {
			sum += p.Value
		}
		res = sum / float64(len(inWindow))
	}
	return &res
}

func evalCounter(agg Aggregation, matching []RulePoint, windowStart, now, coveredFrom time.Time) (*float64, string) {
	increase := 0.0
	for _, series := range groupBySeries(matching) {
		used := windowWithBaseline(series, windowStart)
		if len(used) == 0 {
			continue
		}
		if used[0].Cumulative() {
			for i := 1; i < len(used); i++ {
				before := used[i-1].Value
				after := used[i].Value
				if after >= before {
					increase += after - before
				} else {
					increase += after
				}
			}
		} else {
			for _, pt := range used {
				if pt.ObservedAt.After(windowStart) {
					increase += pt.Value
				}
			}
		}
	}
	if agg == AggIncrease {
		return &increase, ""
	}
	secs := float64(now.Sub(coveredFrom).Milliseconds()) / 1000.0
	if secs < 1.0 {
		secs = 1.0
	}
	rate := increase / secs
	return &rate, ""
}

type bucketRange struct {
	lower float64
	upper float64
}

func evalHistogram(agg Aggregation, matching []RulePoint, windowStart time.Time) (*float64, string) {
	buckets := map[bucketRange]float64{}
	count := 0.0
	sum := 0.0
	sumKnown := true
	var minV, maxV *float64

	for _, series := range groupBySeries(matching) {
		used := windowWithBaseline(series, windowStart)
		if len(used) == 0 || used[0].Histogram == nil {
			continue
		}
		cum := used[0].Cumulative()
		for i, pt := range used {
			after := pt.Histogram
			if after == nil || !pt.ObservedAt.After(windowStart) {
				continue
			}
			if after.Min != nil {
				if minV == nil || *after.Min < *minV {
					v := *after.Min
					minV = &v
				}
			}
			if after.Max != nil {
				if maxV == nil || *after.Max > *maxV {
					v := *after.Max
					maxV = &v
				}
			}
			if cum && i == 0 {
				continue
			}
			var before *Distribution
			if cum && i > 0 {
				before = used[i-1].Histogram
			}
			step := distRanges(*after)
			stepCount := float64(after.Count)
			stepSum := after.Sum
			if before != nil {
				diff := diffRanges(step, distRanges(*before))
				if diff != nil && after.Count >= before.Count {
					step = diff
					stepCount = float64(after.Count - before.Count)
					if after.Sum != nil && before.Sum != nil {
						d := *after.Sum - *before.Sum
						stepSum = &d
					} else {
						stepSum = nil
					}
				}
			}
			for r, n := range step {
				buckets[r] += n
			}
			count += stepCount
			if stepSum == nil {
				sumKnown = false
			} else {
				sum += *stepSum
			}
		}
	}

	if agg == AggCount {
		return &count, ""
	}
	if count <= 0 {
		return nil, "no observation in the window"
	}
	if agg == AggAvg {
		if !sumKnown {
			return nil, "the histogram carries no sum"
		}
		v := sum / count
		return &v, ""
	}
	v := evalQuantile(buckets, agg.quantile(), minV, maxV)
	return &v, ""
}

func distRanges(d Distribution) map[bucketRange]float64 {
	out := map[bucketRange]float64{}
	if !d.Exponential() {
		for i, c := range d.Counts {
			lower := math.Inf(-1)
			if i > 0 && i-1 < len(d.Bounds) {
				lower = d.Bounds[i-1]
			}
			upper := math.Inf(1)
			if i < len(d.Bounds) {
				upper = d.Bounds[i]
			}
			out[bucketRange{lower: lower, upper: upper}] += float64(c)
		}
		return out
	}
	base := math.Pow(2, math.Pow(2, -float64(*d.Scale)))
	if d.ZeroCount != nil && *d.ZeroCount > 0 {
		out[bucketRange{lower: 0, upper: 0}] += float64(*d.ZeroCount)
	}
	for i, c := range d.PositiveCounts {
		idx := float64(int(d.PositiveOffset) + i)
		out[bucketRange{lower: math.Pow(base, idx), upper: math.Pow(base, idx+1)}] += float64(c)
	}
	for i, c := range d.NegativeCounts {
		idx := float64(int(d.NegativeOffset) + i)
		out[bucketRange{lower: -math.Pow(base, idx+1), upper: -math.Pow(base, idx)}] += float64(c)
	}
	return out
}

func diffRanges(after, before map[bucketRange]float64) map[bucketRange]float64 {
	out := make(map[bucketRange]float64, len(after))
	for r, av := range after {
		d := av - before[r]
		if d < 0 {
			return nil
		}
		out[r] = d
	}
	for r, bv := range before {
		if bv > 0 {
			if _, ok := after[r]; !ok {
				return nil
			}
		}
	}
	return out
}

func evalQuantile(buckets map[bucketRange]float64, q float64, minV, maxV *float64) float64 {
	type entry struct {
		r bucketRange
		n float64
	}
	entries := make([]entry, 0, len(buckets))
	total := 0.0
	for r, n := range buckets {
		entries = append(entries, entry{r: r, n: n})
		total += n
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].r.upper != entries[j].r.upper {
			return entries[i].r.upper < entries[j].r.upper
		}
		return entries[i].r.lower < entries[j].r.lower
	})
	target := q * total
	seen := 0.0
	var last *entry
	for i := range entries {
		e := entries[i]
		if e.n <= 0 {
			continue
		}
		cp := e
		last = &cp
		if seen+e.n >= target {
			return interpolate(e.r, (target-seen)/e.n, minV, maxV)
		}
		seen += e.n
	}
	if last == nil {
		return math.NaN()
	}
	return interpolate(last.r, 1, minV, maxV)
}

func interpolate(r bucketRange, fraction float64, minV, maxV *float64) float64 {
	lower, upper := r.lower, r.upper
	if math.IsInf(lower, -1) {
		if minV != nil && *minV <= upper {
			lower = *minV
		} else if upper > 0 {
			lower = 0
		} else {
			lower = upper
		}
	}
	if math.IsInf(upper, 1) {
		if maxV != nil && *maxV >= lower {
			upper = *maxV
		} else {
			upper = lower
		}
	}
	if fraction < 0 {
		fraction = 0
	}
	if fraction > 1 {
		fraction = 1
	}
	return lower + (upper-lower)*fraction
}

func groupBySeries(sorted []RulePoint) [][]RulePoint {
	byKey := map[string][]RulePoint{}
	var order []string
	for _, pt := range sorted {
		if _, exists := byKey[pt.SeriesKey]; !exists {
			order = append(order, pt.SeriesKey)
		}
		byKey[pt.SeriesKey] = append(byKey[pt.SeriesKey], pt)
	}
	out := make([][]RulePoint, 0, len(order))
	for _, k := range order {
		out = append(out, byKey[k])
	}
	return out
}

func windowWithBaseline(series []RulePoint, windowStart time.Time) []RulePoint {
	var used []RulePoint
	var baseline *RulePoint
	for i := range series {
		pt := series[i]
		if pt.ObservedAt.After(windowStart) {
			used = append(used, pt)
		} else {
			cp := pt
			baseline = &cp
		}
	}
	if baseline != nil && baseline.Cumulative() && len(used) > 0 {
		used = append([]RulePoint{*baseline}, used...)
	}
	return used
}
