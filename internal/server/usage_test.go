package server_test

import (
	"bytes"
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
	at                                    time.Time
	anon, peak, limit, kills, cpu         float64
	disk                                  bool
}

func (m measured) metrics() *metricspb.ResourceMetrics {
	res := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{attr("service.name", m.service), attr("container.id", m.id), attr("container.name", "box-"+m.id),
		attr("container.state", m.state), attr("service.version", "1")}}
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
	eq(t, "a workspace for an agent", size(agent.ok(usageBase+"?kind=workspace&id=ws-7"), "owners"), 0)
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

// The log says how the two agree, and says nothing once there is one.
func TestTheSamplersAreCompared(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(now)
	const mib = 1 << 20
	service := func(id string, anon, peak, kills float64) measured {
		return measured{id: id, service: "shop", state: "running", at: now, anon: anon * mib, peak: peak * mib, limit: 1000 * mib, kills: kills}
	}
	sends(t, env, env.URL, "qits-system-go", service("same", 100, 300, 0), service("other", 100, 300, 2), service("missing", 100, 300, 0))
	env.Memory.Flush(ctx)
	for _, m := range []measured{service("same", 101, 300, 0), service("other", 50, 400, 1)} {
		m.kind, m.owner, m.node = "deployment", "shop", "alpha"
		sends(t, env, env.URL, "nodes-control", m)
	}
	for from, want := range map[string]string{usage.FromSystem: `containers=2 missing=1 "peak differs"=1 "anon lower"=1 "limit differs"=0 "kills differ"=1`, usage.FromNodes: ""} {
		var log bytes.Buffer
		s, err := usage.New(env.Pool, from, env.Clock.Now, slog.New(slog.NewTextHandler(&log, nil)))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Compare(ctx); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(log.String(), want) || want == "" && log.Len() > 0 {
			t.Errorf("%s: %s, not %s", from, log.String(), want)
		}
	}
}
