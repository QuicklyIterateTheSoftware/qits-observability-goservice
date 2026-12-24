package rules_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
)

// Ported from Java control/RuleFileParserTest: the file format, and one bad
// rule costing only itself; plus the model helpers the parser leans on.

const parserFile = `
rules:
  - id: api-latency-p95
    description: API p95 latency
    metric: http.server.request.duration
    where: { http.route: "/api/work", http.request.method: GET }
    aggregation: p95
    window: 5m
    warn: 0.5
    crit: 1.0
  - id: queue-low
    description: work queue drained
    metric: queue.depth
    aggregation: min
    window: 1h
    warn: "10"
    direction: below
`

func TestParserReadsEveryField(t *testing.T) {
	parsed := rules.ParseRuleFile(parserFile)
	if len(parsed.Rules) != 2 || len(parsed.Problems) != 0 {
		t.Fatalf("parsed: %+v", parsed)
	}
	latency := parsed.Rules[0]
	if latency.Error != "" {
		t.Fatalf("latency error: %s", latency.Error)
	}
	d := latency.Definition
	if d.ID != "api-latency-p95" || *d.Description != "API p95 latency" || *d.Metric != "http.server.request.duration" {
		t.Fatalf("definition: %+v", d)
	}
	if !reflect.DeepEqual(d.Where, map[string]string{"http.route": "/api/work", "http.request.method": "GET"}) {
		t.Fatalf("where: %v", d.Where)
	}
	if a, _ := rules.ParseAggregation(*d.Aggregation); a != rules.AggP95 {
		t.Fatalf("aggregation: %s", *d.Aggregation)
	}
	if w, ok := d.WindowDuration(); !ok || w != 5*time.Minute {
		t.Fatalf("window: %v %v", w, ok)
	}
	if *d.Warn != 0.5 || *d.Crit != 1.0 || d.EffectiveDirection() != rules.DirectionAbove {
		t.Fatalf("thresholds: %+v", d)
	}

	queue := parsed.Rules[1]
	if queue.Error != "" {
		t.Fatalf("queue error: %s", queue.Error)
	}
	if *queue.Definition.Warn != 10 {
		t.Fatalf("a quoted number reads: %v", *queue.Definition.Warn)
	}
	if queue.Definition.Crit != nil || queue.Definition.EffectiveDirection() != rules.DirectionBelow {
		t.Fatalf("queue: %+v", queue.Definition)
	}
}

func TestParserBadRuleIsInvalidAndTheOthersStillLoad(t *testing.T) {
	parsed := rules.ParseRuleFile(`
rules:
  - id: fine
    metric: m
    aggregation: avg
    window: 5m
    crit: 1
  - id: unknown-aggregation
    metric: m
    aggregation: p42
    window: 5m
    crit: 1
  - id: bad-threshold
    metric: m
    aggregation: avg
    window: 5m
    crit: lots
  - id: too-long
    metric: m
    aggregation: avg
    window: 2d
    crit: 1
  - id: no-threshold
    metric: m
    aggregation: avg
    window: 5m
  - id: upside-down
    metric: m
    aggregation: avg
    window: 5m
    warn: 2
    crit: 1
  - id: Not_An_Id
    metric: m
  - just a string
  - id: fine
    metric: other
    aggregation: avg
    window: 5m
    crit: 1
`)
	errs := map[string]string{}
	for _, r := range parsed.Rules {
		errs[r.Definition.ID] = r.Error
	}
	if len(errs) != 6 {
		t.Fatalf("rules: %v", errs)
	}
	for id, want := range map[string]string{
		"fine":                "more than once",
		"unknown-aggregation": "p42",
		"bad-threshold":       "crit must be a number",
		"too-long":            "between 1m and 24h",
		"no-threshold":        "at least one",
		"upside-down":         "beyond crit",
	} {
		if !strings.Contains(errs[id], want) {
			t.Errorf("%s: error %q, want it to mention %q", id, errs[id], want)
		}
	}
	if len(parsed.Problems) != 2 {
		t.Fatalf("problems: %v", parsed.Problems)
	}
	if !strings.Contains(parsed.Problems[0], "`Not_An_Id`") || !strings.Contains(parsed.Problems[1], "rule #8 is not a mapping") {
		t.Fatalf("problems: %v", parsed.Problems)
	}
}

func TestParserFieldShapeErrors(t *testing.T) {
	parsed := rules.ParseRuleFile(`
rules:
  - id: where-list
    metric: m
    aggregation: avg
    window: 5m
    crit: 1
    where: [a, b]
  - id: where-nested
    metric: m
    aggregation: avg
    window: 5m
    crit: 1
    where: { a: { b: c } }
  - id: where-null-value
    metric: m
    aggregation: avg
    window: 5m
    crit: 1
    where: { a: ~ }
  - id: warn-list
    metric: m
    aggregation: avg
    window: 5m
    warn: [1]
    crit: 2
  - id: where-null
    metric: m
    aggregation: avg
    window: 5m
    crit: 1
    where: ~
    warn: ~
  - metric: no-id
`)
	want := map[string]string{
		"where-list":       "where must be a mapping of attribute to value",
		"where-nested":     "where.a must be a single value",
		"where-null-value": "where.a must be a single value",
		"warn-list":        "warn must be a number",
		"where-null":       "",
	}
	if len(parsed.Rules) != len(want) {
		t.Fatalf("rules: %+v", parsed.Rules)
	}
	for _, r := range parsed.Rules {
		if r.Error != want[r.Definition.ID] {
			t.Errorf("%s: error %q, want %q", r.Definition.ID, r.Error, want[r.Definition.ID])
		}
	}
	if len(parsed.Problems) != 1 || !strings.Contains(parsed.Problems[0], "rule #6 has no usable id (none;") {
		t.Fatalf("problems: %v", parsed.Problems)
	}
}

func TestParserUnreadableOrEmptyFileDeclaresNothing(t *testing.T) {
	for _, text := range []string{"", "  \n", "rules:\n", "~\n", "# only a comment\n", "other: 1\n"} {
		if p := rules.ParseRuleFile(text); len(p.Rules) != 0 || len(p.Problems) != 0 {
			t.Errorf("%q: %+v", text, p)
		}
	}
	broken := rules.ParseRuleFile("rules: [\n  - {")
	if len(broken.Rules) != 0 || len(broken.Problems) != 1 || !strings.HasPrefix(broken.Problems[0], "observability.yml is not YAML: ") ||
		strings.Contains(broken.Problems[0], "\n") {
		t.Fatalf("broken: %+v", broken)
	}
	if p := rules.ParseRuleFile("rules: nope"); len(p.Problems) != 1 || p.Problems[0] != "`rules` must be a list" {
		t.Fatalf("scalar rules: %+v", p)
	}
	if p := rules.ParseRuleFile("- a\n- b\n"); len(p.Problems) != 1 || !strings.Contains(p.Problems[0], "must be a mapping") {
		t.Fatalf("a list document: %+v", p)
	}
}

func TestParserDeploymentsFilesApplication(t *testing.T) {
	cases := map[string]string{
		"application: qits-ci\nmemory: 512m\n": "qits-ci",
		"application:  spaced  \n":             "spaced",
		"memory: 512m\n":                       "",
		"":                                     "",
		": : :":                                "",
		"application: ~\n":                     "",
	}
	for text, want := range cases {
		if got := rules.ParseDeploymentsApplication(text); got != want {
			t.Errorf("%q: %q, want %q", text, got, want)
		}
	}
}

func TestApplicationFromTheImageOrTheRepositoryName(t *testing.T) {
	if got := rules.ApplicationOfPackage("qits/qits-observability"); got != "qits-observability" {
		t.Fatalf("ofPackage: %q", got)
	}
	if got := rules.ApplicationOfPackage("bare"); got != "bare" {
		t.Fatalf("ofPackage(bare): %q", got)
	}
	if got := rules.ApplicationOfPackage("  "); got != "" {
		t.Fatalf("ofPackage(blank): %q", got)
	}
	for repo, want := range map[string]string{
		"qits-ci-service":         "qits-ci",
		"qits-githost-goservice":  "qits-githost",
		"qits-mirror-node-daemon": "qits-mirror-node",
		"qits-landing-app":        "qits-landing",
		"plain":                   "plain",
		"-service":                "-service",
		"":                        "",
	} {
		if got := rules.ApplicationOfRepository(repo); got != want {
			t.Errorf("ofRepository(%q) = %q, want %q", repo, got, want)
		}
	}
}

func TestCalverOrdersByNumberNotByText(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"2026.1210.93919", "2026.1210.140655", -1},
		{"2026.1210.140655", "2026.919.235959", 1},
		{"2026.1210.1", "2026.1210.1", 0},
		{"2026.1210", "2026.1210.1", -1},
		{"2026.1210.1", "2026.1210", 1},
		{"2026.abc", "2026.abd", -1},
		{"2026.abd", "2026.abc", 1},
		{"2026.x", "2026.x", 0},
	}
	for _, c := range cases {
		if got := rules.CompareCalver(c.a, c.b); got != c.want {
			t.Errorf("CompareCalver(%s, %s) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

func TestDefinitionValidate(t *testing.T) {
	base := func() rules.Definition {
		return rules.Definition{ID: "ok", Metric: strPtr("m"), Aggregation: strPtr("avg"), Window: strPtr("5m"), Crit: f64Ptr(1)}
	}
	cases := []struct {
		name string
		mut  func(*rules.Definition)
		want string
	}{
		{"valid", func(*rules.Definition) {}, ""},
		{"bad id", func(d *rules.Definition) { d.ID = "Bad" }, "id must match"},
		{"no metric", func(d *rules.Definition) { d.Metric = strPtr(" ") }, "metric is required"},
		{"no aggregation", func(d *rules.Definition) { d.Aggregation = nil }, "aggregation is required"},
		{"unknown aggregation", func(d *rules.Definition) { d.Aggregation = strPtr("p42") }, "unknown aggregation `p42`"},
		{"no window", func(d *rules.Definition) { d.Window = strPtr("") }, "window is required"},
		{"unreadable window", func(d *rules.Definition) { d.Window = strPtr("5 minutes") }, "does not read as a duration"},
		{"short window", func(d *rules.Definition) { d.Window = strPtr("30s") }, "between 1m and 24h"},
		{"bad direction", func(d *rules.Definition) { d.Direction = strPtr("sideways") }, "direction must be above or below"},
		{"no threshold", func(d *rules.Definition) { d.Crit = nil }, "at least one of warn and crit"},
		{"above upside down", func(d *rules.Definition) { d.Warn = f64Ptr(2) }, "for direction above"},
		{"below upside down", func(d *rules.Definition) { d.Warn = f64Ptr(0); d.Direction = strPtr("below") }, "for direction below"},
		{"below in order", func(d *rules.Definition) { d.Warn = f64Ptr(2); d.Direction = strPtr("below") }, ""},
		{"blank direction is above", func(d *rules.Definition) { d.Direction = strPtr(" ") }, ""},
	}
	for _, c := range cases {
		d := base()
		c.mut(&d)
		got := d.Validate()
		if (c.want == "" && got != "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

func TestParseWindow(t *testing.T) {
	for raw, want := range map[string]time.Duration{
		"30s": 30 * time.Second, "5m": 5 * time.Minute, "2h": 2 * time.Hour, "1d": 24 * time.Hour, " 10m ": 10 * time.Minute,
	} {
		if got, ok := rules.ParseWindow(raw); !ok || got != want {
			t.Errorf("ParseWindow(%q) = %v %v", raw, got, ok)
		}
	}
	for _, raw := range []string{"", "5", "m", "5w", "123456m", "-5m"} {
		if _, ok := rules.ParseWindow(raw); ok {
			t.Errorf("ParseWindow(%q) parsed", raw)
		}
	}
	if _, ok := (rules.Definition{}).WindowDuration(); ok {
		t.Error("a nil window parsed")
	}
}

func TestStateRank(t *testing.T) {
	order := []apigen.MetricRuleState{apigen.MetricRuleStateCrit, apigen.MetricRuleStateWarn, apigen.MetricRuleStateNoData, apigen.MetricRuleStateInvalid, apigen.MetricRuleStateOk, {}}
	for i, s := range order {
		if rules.StateRank(s) != i {
			t.Errorf("StateRank(%s) = %d, want %d", s, rules.StateRank(s), i)
		}
	}
}

func TestDefinitionJSONRoundTripAndEquality(t *testing.T) {
	d := rules.Definition{
		ID: "r", Description: strPtr("d"), Metric: strPtr("m"), Aggregation: strPtr("avg"), Window: strPtr("5m"),
		Warn: f64Ptr(1), Crit: f64Ptr(2), Direction: strPtr("above"), Where: map[string]string{"a": "b"},
	}
	raw, err := d.MarshalJSONBytes()
	if err != nil {
		t.Fatal(err)
	}
	back, err := rules.ParseDefinitionJSON(raw)
	if err != nil || !rules.DefinitionsEqual(d, back) {
		t.Fatalf("round trip: %+v %v", back, err)
	}
	// A nil where is written and read as an empty map.
	bare := rules.Definition{ID: "r"}
	raw, _ = bare.MarshalJSONBytes()
	if !strings.Contains(string(raw), `"where":{}`) {
		t.Fatalf("nil where: %s", raw)
	}
	if back, _ := rules.ParseDefinitionJSON([]byte(`{"id":"r"}`)); back.Where == nil {
		t.Fatal("a stored definition without where reads a nil map")
	}
	if _, err := rules.ParseDefinitionJSON([]byte(`{`)); err == nil {
		t.Fatal("broken json parsed")
	}

	variants := []func(*rules.Definition){
		func(x *rules.Definition) { x.ID = "other" },
		func(x *rules.Definition) { x.Description = nil },
		func(x *rules.Definition) { x.Metric = strPtr("n") },
		func(x *rules.Definition) { x.Warn = nil },
		func(x *rules.Definition) { x.Crit = f64Ptr(3) },
		func(x *rules.Definition) { x.Where = map[string]string{"a": "c"} },
		func(x *rules.Definition) { x.Where = map[string]string{} },
	}
	for i, mut := range variants {
		x := d
		x.Where = map[string]string{"a": "b"}
		mut(&x)
		if rules.DefinitionsEqual(d, x) {
			t.Errorf("variant %d compared equal", i)
		}
	}
}

func TestRulePointAndMetricRuleHelpers(t *testing.T) {
	p := rules.RulePoint{Attributes: map[string]string{"a": "1", "b": "2"}}
	if !p.Matches(map[string]string{"a": "1"}) || p.Matches(map[string]string{"a": "2"}) || !p.Matches(nil) {
		t.Fatal("Matches")
	}
	if p.Cumulative() {
		t.Fatal("no temporality is not cumulative")
	}
	p.Temporality = strPtr("CUMULATIVE")
	if !p.Cumulative() {
		t.Fatal("cumulative")
	}
	if (rules.Distribution{}).Exponential() || !(rules.Distribution{Scale: int32Ptr(1)}).Exponential() {
		t.Fatal("Exponential")
	}

	r := rules.MetricRule{}
	if r.Live() || r.SourceKey() != "" {
		t.Fatal("a rule without an application is not live")
	}
	r.Application = strPtr("app")
	if !r.Live() || r.SourceKey() != "_service/app" {
		t.Fatalf("live: %v %s", r.Live(), r.SourceKey())
	}
	r.Error = strPtr("bad")
	if r.Live() {
		t.Fatal("an invalid rule is not live")
	}
}

func TestDtoOfMapsEveryFieldAndDefaults(t *testing.T) {
	since := time.Date(2026, 12, 10, 10, 0, 0, 0, time.FixedZone("x", 3600))
	covered := since.Add(time.Minute)
	r := rules.MetricRule{
		RepositoryID: "repo", RuleID: "r", ProjectID: "p", RepoName: "n", Application: strPtr("app"),
		Version: "v", CommitSHA: strPtr("sha"), State: apigen.MetricRuleStateWarn, StateSince: since,
		LastValue: f64Ptr(1), WarmingUp: true, CoveredFrom: &covered, OpenIssue: strPtr("q-1"),
		Definition: rules.Definition{ID: "r", Metric: strPtr("m"), Direction: strPtr("below")},
	}
	dto := rules.DtoOf(r, nil)
	if dto.Direction != "below" || dto.Where == nil || dto.Since.Location() != time.UTC || dto.CoveredFrom.Location() != time.UTC ||
		dto.OpenIssue == nil || *dto.CommitSha != "sha" || !dto.WarmingUp {
		t.Fatalf("dto: %+v", dto)
	}
	r.Definition.Direction = nil
	r.CoveredFrom = nil
	dto = rules.DtoOf(r, nil)
	if dto.Direction != "above" || dto.CoveredFrom != nil {
		t.Fatalf("defaults: %+v", dto)
	}
	raw, _ := json.Marshal(dto)
	for _, key := range []string{`"repoName":"n"`, `"coveredFrom":null`, `"where":{}`, `"state":"WARN"`} {
		if !strings.Contains(string(raw), key) {
			t.Errorf("wire json lacks %s: %s", key, raw)
		}
	}
	if strings.Contains(string(raw), "repositoryId") {
		t.Errorf("the repository's technical id is answered: %s", raw)
	}
}
