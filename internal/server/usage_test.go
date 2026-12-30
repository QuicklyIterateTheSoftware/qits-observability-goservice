package server_test

import (
	"bytes"
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
	"qits.wohlben.eu/qits-observability-goservice/internal/usage"
)

const usageBase = "/observability/api/memory/containers"

// measured is a container as one of the samplers sends it.
type measured struct {
	id, service, kind, owner, node, state string
	version                               string // 1 without one
	at                                    time.Time
	anon, peak, limit, kills, cpu         float64
	disk                                  bool
}

func (m measured) metrics() *metricspb.ResourceMetrics {
	res := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{attr("service.name", m.service), attr("container.id", m.id), attr("container.name", "box-"+m.id),
		attr("container.state", m.state), attr("service.version", cmp.Or(m.version, "1"))}}
	if m.kind != "" {
		res.Attributes = append(res.Attributes, attr("host.name", m.node), attr("qits.owner.kind", m.kind), attr("qits.owner.id", m.owner))
	}
	point := func(name string, v float64, attrs ...*commonpb.KeyValue) *metricspb.Metric {
		return &metricspb.Metric{Name: name, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
			TimeUnixNano: uint64(m.at.UnixNano()), Attributes: attrs, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: v}}}}}}
	}
	list := []*metricspb.Metric{point(memory.EventsMetric, m.kills, attr("event", "oom_kill"))}
	if m.anon > 0 {
		list = append(list, point("container.memory.usage", m.anon+50), point(memory.AnonMetric, m.anon), point(memory.PeakMetric, m.peak))
	}
	if m.limit > 0 {
		list = append(list, point(memory.LimitMetric, m.limit))
	}
	if m.kind != "" && m.anon > 0 {
		list = append(list, point("container.memory.in_use", m.anon+10), point("container.memory.anon.highest", m.anon+5), point(usage.CPUMetric, m.cpu))
		if m.disk {
			list = append(list, point(usage.DiskMetric, 100, attr("disk.io.direction", "read")), point(usage.DiskMetric, 200, attr("disk.io.direction", "write")))
		}
	}
	return &metricspb.ResourceMetrics{Resource: res, ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: list}}}
}

func sends(t *testing.T, env *testkit.Env, base, sampler string, list ...measured) {
	t.Helper()
	req := metricsOf(nil)
	req.ResourceMetrics = nil
	for _, m := range list {
		req.ResourceMetrics = append(req.ResourceMetrics, m.metrics())
	}
	svc(t, env, base, sampler).ingest("metrics", pb(req))
}

// Every container is told of with whose it is, and summed by that and by node.
func TestWhatContainersUse(t *testing.T) {
	env := testkit.Start(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(now)
	person := as(t, env.URL, env.Idp.Mint(t, "somebody", "qits:admin"))
	list := func(at time.Time, cpu float64) []measured {
		return []measured{
			{id: "a", service: "shop", kind: "deployment", owner: "shop", node: "alpha", state: "running", at: at, anon: 100, peak: 300, limit: 1000, cpu: cpu, disk: true},
			{id: "b", service: "shop", kind: "deployment", owner: "shop", node: "beta", state: "running", at: at, anon: 200, peak: 250, limit: 1000, cpu: cpu, kills: 1},
			{id: "w", service: "nodes-containers", kind: "workspace", owner: "ws-7", node: "alpha", state: "running", at: at, anon: 400, peak: 500, cpu: cpu, disk: true},
			{id: "u", service: "nodes-containers", kind: "unknown", owner: "box-u", node: "alpha", state: "running", at: at, anon: 1, peak: 1, cpu: cpu, disk: true},
		}
	}
	sends(t, env, env.URL, "nodes-control", list(now.Add(-time.Minute), 10)...)
	sends(t, env, env.URL, "nodes-control", list(now, 40)...)

	v := person.ok(usageBase)
	shop := find(v, "id", "shop", "owners")
	for path, want := range map[string]any{"running": 2, "workingSetBytes": 300, "usageBytes": 400, "limitBytes": 2000, "peakBytes": 300, "workingSetPeakBytes": 205, "inUseBytes": 320,
		"oomKills": 1, "cpuCores": 1, "diskReadBytes": nil} { // one of its nodes does not know the disk use
		eq(t, "shop "+path, at(shop, "use", path), want)
	}
	eq(t, "its containers", size(shop, "containers"), 2)
	eq(t, "one of them", at(find(shop, "id", "a", "containers"), "use", "diskReadBytes"), 100)
	eq(t, "its deployment's node", at(find(shop, "id", "b", "containers"), "node"), "beta")
	eq(t, "the unknown one", at(find(v, "id", "box-u", "owners"), "kind"), "unknown")
	alpha := find(v, "name", "alpha", "nodes")
	eq(t, "sum of a node", at(alpha, "containers", "workingSetBytes"), 501)
	eq(t, "sum of all", at(v, "total", "workingSetBytes"), 701)
	eq(t, "a sum with a container without a limit", at(v, "total", "limitBytes"), nil)

	one := person.ok(usageBase + "?kind=workspace&id=ws-7")
	eq(t, "one owner", size(one, "owners"), 1)
	eq(t, "its use", at(one, "total", "workingSetBytes"), 400)
	eq(t, "nobody's", size(person.ok(usageBase+"?kind=workspace&id=ws-8"), "owners"), 0)
	person.status(usageBase+"?kind=house", http.StatusBadRequest)
	person.status(usageBase+"?id=ws-7", http.StatusBadRequest)
	as(t, env.URL, env.Idp.Mint(t, "reader", "qits:reader")).status(usageBase, http.StatusForbidden)
	anon(t, env.URL).status(usageBase, http.StatusUnauthorized)

	// A caller of one project does not learn of workspaces.
	agent := as(t, env.URL, env.Idp.MintWith(t, "agent", map[string]any{"context_kind": "workspace", "project": testkit.ProjectID}, "qits:agent"))
	eq(t, "owners for an agent", size(agent.ok(usageBase), "owners"), 1)
	theirs := agent.ok(usageBase + "?kind=workspace&id=ws-7")
	eq(t, "a workspace for an agent", size(theirs, "owners"), 0)
	eq(t, "and it says so", at(theirs, "deploymentsOnly"), true)
	eq(t, "a person is told of all", at(one, "deploymentsOnly"), false)
}

// The machine itself has what it uses beside the sum of its containers.
func TestWhatANodeUses(t *testing.T) {
	env := testkit.Start(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(now)
	sends(t, env, env.URL, "nodes-control", measured{id: "a", service: "shop", kind: "deployment", owner: "shop", node: "alpha", state: "running", at: now, anon: 100, peak: 300, cpu: 1})
	stamp := func(m *metricspb.Metric) *metricspb.Metric {
		m.GetGauge().DataPoints[0].TimeUnixNano = uint64(now.UnixNano())
		return m
	}
	svc(t, env, env.URL, "nodes-control").ingest("metrics", pb(metricsOf(&resourcepb.Resource{Attributes: []*commonpb.KeyValue{attr("host.name", "alpha")}},
		stamp(gauge("node.memory.total", 8000)), stamp(gauge("node.memory.used", 5000)), stamp(gauge("node.cpu.cores", 4)))))
	n := find(as(t, env.URL, env.Idp.Mint(t, "somebody", "qits:admin")).ok(usageBase), "name", "alpha", "nodes")
	eq(t, "used", at(n, "usedBytes"), 5000)
	eq(t, "cores", at(n, "cores"), 4)
	eq(t, "disk", at(n, "diskReadBytes"), nil)
	eq(t, "containers", at(n, "containers", "workingSetBytes"), 100)
}

// A closing record without figures keeps the last ones, a container that is not heard of does not run, and all of it goes after a day.
func TestAContainerThatEnded(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(now)
	person := as(t, env.URL, env.Idp.Mint(t, "somebody", "qits:admin"))
	box := measured{id: "r", service: "nodes-containers", kind: "release", owner: "qits-1", node: "alpha", state: "running", at: now, anon: 100, peak: 300, limit: 500}
	sends(t, env, env.URL, "nodes-control", box)
	killed := measured{id: "r", service: "nodes-containers", kind: "other", owner: "qits-release", node: "alpha", state: "exited", at: now.Add(time.Second), kills: 1}
	for range 2 { // it may arrive twice
		sends(t, env, env.URL, "nodes-control", killed)
	}
	sends(t, env, env.URL, "nodes-control", box) // late
	r := find(person.ok(usageBase), "id", "qits-1", "owners")
	eq(t, "kills", at(r, "use", "oomKills"), 1)
	eq(t, "running", at(r, "use", "running"), 0)
	eq(t, "uses now", at(r, "use", "workingSetBytes"), nil)
	eq(t, "the last reading", at(r, "containers", 0, "use", "workingSetBytes"), 100)
	eq(t, "its limit", at(r, "containers", 0, "use", "limitBytes"), 500)

	sends(t, env, env.URL, "nodes-control", measured{id: "s", service: "shop", kind: "deployment", owner: "shop", node: "alpha", state: "running", at: now, anon: 5, peak: 5})
	env.Clock.FixAt(now.Add(6 * time.Minute))
	eq(t, "not heard of", at(find(person.ok(usageBase), "id", "shop", "owners"), "use", "running"), 0)
	env.Clock.FixAt(now.Add(25 * time.Hour))
	if err := env.Usage.Prune(ctx); err != nil {
		t.Fatal(err)
	}
	env.Clock.FixAt(now)
	eq(t, "after a day", size(person.ok(usageBase), "owners"), 0)
}

// While both measure, the memory table and the metrics have the containers of one of them only, whichever is chosen.
func TestNobodyAddsBothSamplersUp(t *testing.T) {
	ctx := context.Background()
	for chosen, want := range map[string]float64{usage.FromSystem: 100, usage.FromNodes: 170} {
		t.Run(chosen, func(t *testing.T) {
			env := testkit.Start(t)
			now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
			env.Clock.FixAt(now)
			d := depsOf(env)
			var err error
			if d.Usage, err = usage.New(env.Pool, chosen, env.Clock.Now, nil); err != nil {
				t.Fatal(err)
			}
			base := serve(t, d)
			sends(t, env, base, "qits-system-go", measured{id: "a", service: "shop", state: "running", at: now, anon: 100, peak: 300, limit: 1000, kills: 1})
			sends(t, env, base, "nodes-control",
				measured{id: "a", service: "shop", kind: "deployment", owner: "shop", node: "alpha", state: "running", at: now, anon: 170, peak: 300, limit: 1000, kills: 1, cpu: 3},
				measured{id: "w", service: "nodes-containers", kind: "workspace", owner: "ws-7", node: "alpha", state: "running", at: now, anon: 400, peak: 500})
			eq(t, "rows of the memory table", env.Memory.Flush(ctx), 1)
			person := as(t, base, env.Idp.Mint(t, "somebody", "qits:admin"))
			shop := find(person.ok("/observability/api/memory"), "service", "shop", "services")
			eq(t, "the working set", at(shop, "workingSetPeakBytes"), want)
			eq(t, "kills", at(shop, "oomKills"), 1)
			eq(t, "services", size(person.ok("/observability/api/memory"), "services"), 1)
			sources := sourceKeys(person)
			if len(sources) != 1 || sources[0] != "_service/shop" {
				t.Errorf("the metrics are of %v", sources)
			}
			series := person.ok(queryBase + "/metrics?source=_service/shop")
			if m := find(series, "name", memory.AnonMetric, "metrics"); m == nil {
				t.Errorf("no %s in %v", memory.AnonMetric, series)
			}
			if m := find(series, "name", usage.CPUMetric, "metrics"); m != nil {
				t.Errorf("%v is kept twice", m)
			}
			eq(t, "what it uses now", at(find(person.ok(usageBase), "id", "shop", "owners"), "use", "workingSetBytes"), 170)
		})
	}
	if _, err := usage.New(nil, "both", nil, nil); err == nil {
		t.Error("a sampler that is none is taken")
	}
}

// A run that ended and the next one of the same container can be in one report: the peak and the kill of the first stay, and the figures are the second's.
func TestTwoRunsInOneReport(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	killed := measured{id: "a", service: "shop", kind: "deployment", owner: "shop", node: "alpha", state: "exited", at: now.Add(-30 * time.Second), anon: 900, peak: 1000, limit: 1000, kills: 1, cpu: 50}
	next := killed
	next.state, next.at, next.anon, next.peak, next.cpu = "running", now, 100, 150, 1
	for name, list := range map[string][]measured{"in order": {killed, next}, "the other way round": {next, killed}} {
		t.Run(name, func(t *testing.T) {
			env := testkit.Start(t)
			env.Clock.FixAt(now)
			sends(t, env, env.URL, "nodes-control", list...)
			shop := find(as(t, env.URL, env.Idp.Mint(t, "somebody", "qits:admin")).ok(usageBase), "id", "shop", "owners")
			for path, want := range map[string]any{"running": 1, "workingSetBytes": 100, "workingSetPeakBytes": 905, "peakBytes": 1000, "oomKills": 1} {
				eq(t, path, at(shop, "use", path), want)
			}
		})
	}
}

const mib = 1 << 20

// The switch from one sampler to the other is decided by this line.
func TestTheSamplersAreCompared(t *testing.T) {
	now := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	box := func(id string, anon, peak, kills float64) measured {
		return measured{id: id, service: "shop", state: "running", at: now, anon: anon * mib, peak: peak * mib, limit: 1000 * mib, kills: kills}
	}
	atTime := func(m measured, at time.Time) measured { m.at = at; return m }
	hours := func(n int) time.Time { return now.Add(time.Duration(n) * time.Hour) }
	both := func(system, nodes measured) [2][]measured { return [2][]measured{{system}, {nodes}} }
	same := box("same", 100, 300, 0)
	noLimit, blind := same, same
	noLimit.limit = 0
	blind.anon, blind.limit = 0, 1000*mib
	old := box("old", 10, 20, 0)
	const agree = `containers=1 missing=0 "only nodes-control"=0 "not read any more"=0 "without a figure"=0 "peak lower"=0 "peak higher"=0 "anon lower"=0 "anon higher"=0 "limit differs"=0 "kills lower"=0 "kills higher"=0 most=""`
	for name, c := range map[string]struct {
		sent    [2][]measured // by qits-system-go, by nodes-control
		want    []string
		nothing bool
	}{
		"they agree": {both(same, same), []string{"level=INFO", agree}, false},
		"nodes-control is silent": {[2][]measured{{same}, nil},
			[]string{"level=WARN", "nothing arrives from nodes-control"}, true},
		"nodes-control has become silent": {both(same, atTime(same, now.Add(-6*time.Minute))),
			[]string{"level=WARN", "nothing arrives from nodes-control", "last=2026-06-02T11:54:00"}, true},
		"qits-system is silent": {[2][]measured{nil, {same}}, []string{"level=WARN", "nothing arrives from qits-system-go"}, true},
		"one is missing": {[2][]measured{{same, atTime(box("m", 1, 1, 0), hours(-1))}, {atTime(same, hours(-20)), same}},
			[]string{"containers=1 missing=1", `most="shop m is missing"`}, false},
		"one is only at nodes-control":  {[2][]measured{{same}, {same, atTime(box("x", 1, 1, 0), hours(-1))}}, []string{`"only nodes-control"=1`, "shop box-x is only at"}, false},
		"one has just begun, at either": {[2][]measured{{same, box("m", 1, 1, 0)}, {atTime(same, hours(-20)), same, box("x", 1, 1, 0)}}, []string{agree}, false},
		"one agent has stopped":         {[2][]measured{{same, old}, {same, atTime(old, now.Add(-11*time.Minute))}}, []string{`"not read any more"=1`, "shop box-old is not read any more since 2026-06-02T11:49:00Z"}, false},
		"no figure":                     {both(same, blind), []string{`"without a figure"=1`, "shop box-same has no figure"}, false},
		"no figure at either":           {both(blind, blind), []string{"containers=1", `"without a figure"=1`}, false},
		"peak lower":                    {both(same, box("same", 100, 200, 0)), []string{`"peak lower"=1 "peak higher"=0`, "shop box-same peak 209715200, not 314572800"}, false},
		"peak higher":                   {both(same, box("same", 100, 400, 0)), []string{`"peak lower"=0 "peak higher"=1`}, false},
		"anon lower":                    {both(same, box("same", 50, 300, 0)), []string{`"anon lower"=1 "anon higher"=0`}, false},
		"anon higher":                   {both(same, box("same", 200, 300, 0)), []string{`"anon lower"=0 "anon higher"=1`}, false},
		"kills lower":                   {both(box("same", 100, 300, 2), box("same", 100, 300, 1)), []string{`"kills lower"=1 "kills higher"=0`}, false},
		"kills higher":                  {both(box("same", 100, 300, 1), box("same", 100, 300, 2)), []string{`"kills lower"=0 "kills higher"=1`}, false},
		"the limit":                     {both(same, noLimit), []string{`"limit differs"=1`, "has the limit none, not 1048576000"}, false},
		// Yesterday morning is in the table's day, and more than a day ago: nodes-control has forgotten a container that ended then.
		"one that ended before the span":            {[2][]measured{{atTime(box("e", 1, 1, 0), hours(-30)), same}, {atTime(same, hours(-34)), same}}, []string{agree}, false},
		"one that ended before nodes-control began": {[2][]measured{{atTime(box("e", 1, 1, 0), hours(-5)), same}, {atTime(same, hours(-2)), same}}, []string{agree}, false},
		// qits-system saw a peak before nodes-control began, on the same day. The next day's peaks count again.
		"a peak before nodes-control began": {[2][]measured{{atTime(box("same", 500, 300, 0), hours(-3)), same}, {atTime(same, hours(-2)), same}}, []string{agree}, false},
		"a peak on a day that both have": {[2][]measured{{atTime(same, hours(-40)), atTime(box("same", 500, 300, 0), hours(-3)), same}, {atTime(same, hours(-39)), same}},
			[]string{`"anon lower"=1`}, false},
		"a peak before qits-system began": {[2][]measured{{same}, {atTime(box("same", 500, 300, 0), hours(-3)), same}}, []string{agree}, false},
	} {
		t.Run(name, func(t *testing.T) {
			text := compared(t, usage.FromSystem, now, c.sent)
			for _, want := range c.want {
				if !strings.Contains(text, want) {
					t.Errorf("no %s in %s", want, text)
				}
			}
			if c.nothing && strings.Contains(text, "compared the memory") || strings.Count(text, "\n") != 1 {
				t.Errorf("said %s", text)
			}
		})
	}

	// The worst five are named, the most different first.
	var sent [2][]measured
	for i := range 7 {
		id := string(rune('a' + i))
		sent[0], sent[1] = append(sent[0], box(id, 100, 300, 0)), append(sent[1], box(id, 100, 300-float64(30*(i+1)), 0))
	}
	text := compared(t, usage.FromSystem, now, sent)
	if !strings.Contains(text, `"peak lower"=7`) || strings.Contains(text, "box-b ") || !strings.Contains(text, `most="shop box-g `) || !strings.Contains(text, "box-c ") {
		t.Errorf("the worst: %s", text)
	}
	if text := compared(t, usage.FromNodes, now, both(same, box("same", 1, 1, 0))); text != "" {
		t.Errorf("with one sampler left: %s", text)
	}
}

// compared is what the log says after both have sent: each entry is taken in at its own time.
func compared(t *testing.T, from string, now time.Time, sent [2][]measured) string {
	t.Helper()
	ctx := context.Background()
	env := testkit.Start(t)
	for i, sampler := range []string{usage.FromSystem, usage.FromNodes} {
		for _, m := range sent[i] {
			if sampler == usage.FromNodes {
				m.kind, m.owner, m.node = "deployment", "shop", "alpha"
			}
			env.Clock.FixAt(m.at)
			sends(t, env, env.URL, sampler, m)
			env.Memory.Flush(ctx)
		}
	}
	env.Clock.FixAt(now)
	var log bytes.Buffer
	s, err := usage.New(env.Pool, from, env.Clock.Now, slog.New(slog.NewTextHandler(&log, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Compare(ctx); err != nil {
		t.Fatal(err)
	}
	return log.String()
}

// A container that is not heard of has ended only when its node reported without it. While the node is away too, nobody knows, and the sum says that it is not in it.
func TestSilentIsNotEnded(t *testing.T) {
	env := testkit.Start(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(now)
	person := as(t, env.URL, env.Idp.Mint(t, "somebody", "qits:admin"))
	eq(t, "measured, before any report", at(person.ok(usageBase), "measuredAt"), nil)
	node := func(name string, when time.Time) {
		m := gauge("node.memory.total", 8000)
		m.GetGauge().DataPoints[0].TimeUnixNano = uint64(when.UnixNano())
		svc(t, env, env.URL, "nodes-control").ingest("metrics", pb(metricsOf(&resourcepb.Resource{Attributes: []*commonpb.KeyValue{attr("host.name", name)}}, m)))
	}
	box := func(id, on string, anon float64) measured {
		return measured{id: id, service: "shop", kind: "deployment", owner: "shop", node: on, state: "running", at: now, anon: anon, peak: anon, limit: 1000, cpu: 1}
	}
	sends(t, env, env.URL, "nodes-control", box("a", "alpha", 100), box("b", "beta", 200), box("c", "alpha", 400))
	node("alpha", now)
	node("beta", now)

	later := now.Add(6 * time.Minute)
	env.Clock.FixAt(later)
	still := box("a", "alpha", 100)
	still.at = later
	sends(t, env, env.URL, "nodes-control", still)
	node("alpha", later)

	v := person.ok(usageBase + "?kind=deployment&id=shop")
	shop := find(v, "id", "shop", "owners")
	for id, want := range map[string]string{"a": "running", "b": "silent", "c": "ended"} {
		c := find(shop, "id", id, "containers")
		eq(t, id, at(c, "state"), want)
		eq(t, id+" runs", at(c, "running"), want == "running")
	}
	eq(t, "running", at(shop, "use", "running"), 1)
	eq(t, "silent", at(shop, "use", "silent"), 1)
	eq(t, "the sum is without it", at(shop, "use", "workingSetBytes"), 100)
	eq(t, "last heard of", at(find(shop, "id", "b", "containers"), "seenAt"), "2026-06-01T12:00:00Z")
	eq(t, "measured", at(person.ok(usageBase+"?kind=workspace&id=ws-9"), "measuredAt"), "2026-06-01T12:06:00Z")
}

// Each version of a deployment has its own sum: a new one has no kill of the one before.
func TestTheUseOfAVersion(t *testing.T) {
	env := testkit.Start(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(now)
	box := func(id, version, state string, at time.Time, anon, kills float64) measured {
		return measured{id: id, service: "shop", kind: "deployment", owner: "shop", version: version, node: "alpha", state: state, at: at, anon: anon, peak: anon, kills: kills}
	}
	sends(t, env, env.URL, "nodes-control", box("a", "9", "exited", now.Add(-time.Hour), 300, 2), box("b", "10", "running", now, 100, 0), box("c", "10", "running", now, 50, 0),
		measured{id: "w", service: "nodes-containers", kind: "workspace", owner: "ws-7", node: "alpha", state: "running", at: now, anon: 1, peak: 1})
	v := as(t, env.URL, env.Idp.Mint(t, "somebody", "qits:admin")).ok(usageBase)
	shop := find(v, "id", "shop", "owners")
	eq(t, "versions", size(shop, "versions"), 2)
	eq(t, "the newest first", at(shop, "versions", 0, "version"), "10")
	eq(t, "its use", at(shop, "versions", 0, "use", "workingSetBytes"), 150)
	eq(t, "its kills", at(shop, "versions", 0, "use", "oomKills"), 0)
	eq(t, "its highest", at(shop, "versions", 0, "use", "workingSetPeakBytes"), 105)
	eq(t, "the kills of the one before", at(shop, "versions", 1, "use", "oomKills"), 2)
	eq(t, "all kills", at(shop, "use", "oomKills"), 2)
	eq(t, "a workspace has none", size(find(v, "id", "ws-7", "owners"), "versions"), 0)
}
