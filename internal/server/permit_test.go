package server_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/ingress"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// refusals holds what qits.telemetry.sender.refusals counted, each as
// "<reason> <signal> <source>".
type refusals struct {
	mu   sync.Mutex
	seen []string
}

type (
	refusalsProvider struct {
		noop.MeterProvider
		to *refusals
	}
	refusalsMeter struct {
		noop.Meter
		to *refusals
	}
	refusalsCounter struct {
		noop.Int64Counter
		to *refusals
	}
)

func (p refusalsProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return refusalsMeter{to: p.to}
}

func (m refusalsMeter) Int64Counter(name string, _ ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if name != "qits.telemetry.sender.refusals" {
		return noop.Int64Counter{}, nil
	}
	return refusalsCounter{to: m.to}, nil
}

func (c refusalsCounter) Add(_ context.Context, n int64, opts ...metric.AddOption) {
	set := metric.NewAddConfig(opts).Attributes()
	reason, _ := set.Value("reason")
	signal, _ := set.Value("signal")
	source, _ := set.Value("source")
	c.to.mu.Lock()
	defer c.to.mu.Unlock()
	for range n {
		c.to.seen = append(c.to.seen, reason.AsString()+" "+signal.AsString()+" "+source.AsString())
	}
}

// take answers what was counted since the last take, sorted.
func (r *refusals) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.seen
	r.seen = nil
	slices.Sort(out)
	return out
}

// countRefusals is for the servers made after it.
func countRefusals(t *testing.T) *refusals {
	r := &refusals{}
	otel.SetMeterProvider(refusalsProvider{to: r})
	t.Cleanup(func() { otel.SetMeterProvider(noop.NewMeterProvider()) })
	return r
}

// sent is one resource with a record; its metrics are those of export, or
// gauges with these names.
type sent struct {
	attrs   []*commonpb.KeyValue
	metrics []string
}

func named(service string, more ...*commonpb.KeyValue) sent {
	return sent{attrs: append([]*commonpb.KeyValue{attr("service.name", service)}, more...)}
}

func (s sent) with(metrics ...string) sent { return sent{s.attrs, metrics} }

func exportOf(signal string, resources ...sent) proto.Message {
	out := export(signal)
	for _, s := range resources {
		res := &resourcepb.Resource{Attributes: s.attrs}
		one := export(signal, [3]string{"x"})
		switch one := one.(type) {
		case *coltracepb.ExportTraceServiceRequest:
			one.ResourceSpans[0].Resource = res
		case *collogspb.ExportLogsServiceRequest:
			one.ResourceLogs[0].Resource = res
		case *colmetricspb.ExportMetricsServiceRequest:
			if s.metrics != nil {
				var gauges []*metricspb.Metric
				for _, name := range s.metrics {
					gauges = append(gauges, &metricspb.Metric{Name: name, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
						DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: 1_000_000_000, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 1}}}}}})
				}
				one = metricsOf(res, gauges...)
			}
			one.ResourceMetrics[0].Resource = res
			proto.Merge(out, one)
			continue
		}
		proto.Merge(out, one)
	}
	return out
}

func gated(env *testkit.Env, h http.Handler) http.Handler {
	return ingress.Wrap(h, ingress.Options{Gate: &auth.Normalizer{Validator: env.Idp.Validator(), IdpURL: env.Idp.URL}})
}

// Every row of the rule (README.md, "Who may send them"), for every signal,
// behind the gate and without it: what is refused is answered and counted, and
// is neither stored nor shown live, opens no issue and does not go upstream.
func TestTheRule(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	operator := env.Idp.Mint(t, "operator", "qits:admin")
	admin := as(t, env.URL, operator)
	up := newUpstream(t)
	counted := countRefusals(t)
	live := dialStream(t, env.URL, operator, env.LiveFeed)
	live.subscribe(groups(group()))
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
	bases := map[bool]string{}
	for _, gate := range []bool{true, false} {
		h := server.New(d)
		if gate {
			h = gated(env, h)
		}
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		bases[gate] = srv.URL
	}

	mint := func(sub string, claims map[string]any, roles ...string) string {
		return env.Idp.MintWith(t, sub, claims, roles...)
	}
	const target, system = "3f2a9c1e", "qits:system"
	service := mint("dev-svc", nil, system)
	landing := mint("dev-qits-landing", nil, system)
	sampler := mint("dev-qits-system-go", nil, system)
	nodes := mint("dev-nodes-control", nil, system)
	runnerClaims := map[string]any{"context_kind": "target-runner", "context_id": target}
	runner := mint("dyn-runner", runnerClaims, "qits:target-runner")
	runnerID := func(id string) *commonpb.KeyValue { return attr("qits.system.runner.id", id) }
	const all = "" // every signal
	other := map[string][]string{all: {"_service/other"}}

	for name, tc := range map[string]struct {
		token, header string
		resources     []sent
		// status is that of a request refused whole.
		status int
		// refused are the sources refused one by one, per signal or for all.
		refused map[string][]string
		// name is what a resource without one gets.
		name string
	}{
		"nobody":                              {resources: []sent{named("svc")}, status: 401},
		"nobody, no resource":                 {status: 401},
		"nobody, as the browser":              {header: "browser", resources: []sent{named("qits-landing-browser")}, status: 401},
		"a forged token":                      {token: service[:len(service)-8] + "AAAAAAAA", resources: []sent{named("svc")}, status: 401},
		"no JWT":                              {token: "secret", resources: []sent{named("svc")}, status: 401},
		"an expired token":                    {token: mint("dev-svc", map[string]any{"exp": time.Now().Add(-time.Hour).Unix()}, system), resources: []sent{named("svc")}, status: 401},
		"a service":                           {token: service, resources: []sent{named("svc")}},
		"a service, blanks":                   {token: service, resources: []sent{named(" svc ")}},
		"a service, no name":                  {token: service, resources: []sent{{}}, name: "svc"},
		"a service, an empty name":            {token: service, resources: []sent{named(" ", attr("service.version", "1"))}, name: "svc"},
		"a service, no resource":              {token: service},
		"a service, another name":             {token: service, resources: []sent{named("other")}, refused: other},
		"a service, its client id":            {token: service, resources: []sent{named("dev-svc")}, refused: map[string][]string{all: {"_service/dev-svc"}}},
		"a service, mixed":                    {token: service, resources: []sent{named("svc"), named("other")}, refused: other},
		"a service, the foreign one first":    {token: service, resources: []sent{named("other"), named("svc")}, refused: other},
		"a service, no name beside a foreign": {token: service, resources: []sent{named("other"), {}}, refused: other, name: "svc"},
		"a service, the name twice":           {token: service, resources: []sent{named("svc", attr("service.name", "other"))}, refused: other},
		"a service, container memory":         {token: service, resources: []sent{named("other").with("container.memory.peak")}, refused: other},
		"a service with the browser's header": {token: service, header: "browser", resources: []sent{named("qits-landing-browser")},
			refused: map[string][]string{all: {"_service/qits-landing-browser"}}},
		"the browser":          {token: landing, header: "browser", resources: []sent{named("qits-landing-browser")}},
		"the browser, no name": {token: landing, header: "browser", resources: []sent{{}}, name: "qits-landing-browser"},
		"the browser, another name": {token: landing, header: "browser", resources: []sent{named("qits-landing"), named("svc")},
			refused: map[string][]string{all: {"_service/qits-landing", "_service/svc"}}},
		"the landing": {token: landing, resources: []sent{named("qits-landing")}},
		"the landing, as the browser": {token: landing, resources: []sent{named("qits-landing-browser")},
			refused: map[string][]string{all: {"_service/qits-landing-browser"}}},
		"the sampler, itself": {token: sampler, resources: []sent{named("qits-system-go")}},
		"the sampler, others": {token: sampler, resources: []sent{named("other").with("container.memory.peak", "container.memory.anon")},
			refused: map[string][]string{"traces": {"_service/other"}, "logs": {"_service/other"}, "metrics": nil}},
		"the sampler, one other metric": {token: sampler, resources: []sent{named("other").with("container.memory.peak", "container.cpu.time")}, refused: other},
		"nodes-control, itself":         {token: nodes, resources: []sent{named("nodes-control")}},
		"nodes-control, others": {token: nodes, resources: []sent{named("other").with("container.memory.peak", "container.cpu.time", "container.disk.io")},
			refused: map[string][]string{"traces": {"_service/other"}, "logs": {"_service/other"}, "metrics": nil}},
		"nodes-control, one other metric":     {token: nodes, resources: []sent{named("other").with("container.memory.peak", "container.cpu.limit")}, refused: other},
		"nodes-control, a metric of a node":   {token: nodes, resources: []sent{named("other").with("node.cpu.time")}, refused: other},
		"another environment's nodes-control": {token: mint("prod-nodes-control", nil, system), resources: []sent{named("other").with("container.memory.peak")}, status: 403},
		"a runner":                            {token: runner, resources: []sent{named("qits-target-" + target), named("qits-system-runner", runnerID(target))}},
		"a runner, others": {token: runner, resources: []sent{named("qits-target-other"), named("qits-system-runner", runnerID("other")), named("svc"), {}},
			refused: map[string][]string{all: {"_service/qits-system-runner", "_service/qits-target-other", "_service/svc", "_unscoped"}}},
		"a runner, no id beside it": {token: runner, resources: []sent{named("qits-system-runner")},
			refused: map[string][]string{all: {"_service/qits-system-runner"}}},
		"a runner without an id":             {token: mint("dyn-runner", map[string]any{"context_kind": "target-runner"}, "qits:target-runner"), resources: []sent{named("qits-target-")}, status: 403},
		"a runner's claims without its role": {token: mint("dyn-runner", runnerClaims, system), resources: []sent{named("qits-target-" + target)}, status: 403},
		"a person":                           {token: mint("dev-svc", map[string]any{"credential_type": "cli"}, "qits:admin", system), resources: []sent{named("svc")}, status: 403},
		"a person, no resource":              {token: mint("someone", nil, "qits:admin"), status: 403},
		"a desk":                             {token: mint("dyn-desk", map[string]any{"context_kind": "desk"}, "qits:desk-admin"), resources: []sent{named("svc")}, status: 403},
		"a release step":                     {token: mint("dyn-step", map[string]any{"context_kind": "release-step"}, system), resources: []sent{named("svc")}, status: 403},
		"another environment's service":      {token: mint("prod-svc", nil, system), resources: []sent{named("svc")}, status: 403},
		"only the environment":               {token: mint("dev-", nil, system), resources: []sent{{}}, status: 403},
	} {
		t.Run(name, func(t *testing.T) {
			counted.take()
			for _, signal := range signals {
				refused, ok := tc.refused[signal]
				if !ok {
					refused = tc.refused[all]
				}
				var left []sent
				sources, counts, records := map[string]bool{}, []string{}, 0
				for _, s := range tc.resources {
					source := s.source()
					if slices.Contains(refused, source) {
						counts = append(counts, "foreign_name "+signal+" "+source)
						records += s.records(signal)
						continue
					}
					if source == telemetry.UnscopedKey {
						s = s.renamed(tc.name)
					}
					left = append(left, s)
					sources[s.source()] = true
				}
				slices.Sort(counts)
				if tc.status != 0 {
					left, sources = nil, map[string]bool{}
					counts = []string{map[int]string{401: "unsigned ", 403: "no_sender_role "}[tc.status] + signal + " none"}
				}

				stored := 0
				for _, gate := range []bool{true, false} {
					what := fmt.Sprintf("%s, gate %v, ", signal, gate)
					r := as(t, bases[gate], tc.token).do(http.MethodPost, ingestBase+signal, protobufCT,
						pb(exportOf(signal, tc.resources...)), map[string]string{"X-Qits-Telemetry-Source": tc.header})
					got := fmt.Sprintf("%q", counted.take())
					if gate && tc.status == 401 {
						eq(t, what+"status", r.status, 401)
						eq(t, what+"counted", got, "[]")
						continue
					}
					eq(t, what+"counted", got, fmt.Sprintf("%q", counts))
					if tc.status != 0 {
						eq(t, what+"status", r.status, tc.status)
						continue
					}
					eq(t, what+"status", r.status, 200)
					n, why := partial(t, signal, r.raw, proto.Unmarshal)
					eq(t, what+"refused records", n, records)
					if records == 0 {
						eq(t, what+"answer", string(r.raw), "")
					} else {
						mustContain(t, what+"answer", why, "this token may write only service.name=")
					}
					if len(left) > 0 || len(tc.resources) == 0 {
						if f := up.await(t); !bytes.Equal(f.body, pb(exportOf(signal, left...))) {
							t.Errorf("%supstream: %q", what, f.body)
						}
					}
					stored += len(left)
				}

				v := sourcesOf(admin)
				eq(t, signal+" sources", len(v), len(sources))
				for key := range sources {
					if held([]any{find(v, "key", key)}, signal) == 0 {
						t.Errorf("%s: nothing stored for %s", signal, key)
					}
				}
				if signal != "metrics" { // which are counted as series
					eq(t, signal+" stored", held(v, signal), stored)
				}
				issues := 0
				if signal == "logs" {
					issues = len(sources)
				}
				eq(t, signal+" issues", env.IssueAgg.Flush(ctx), issues)

				// One connection keeps the order: all that is shown comes before the end.
				env.LiveFeed.PublishLogs(telemetry.DecodeLogs(export("logs", [3]string{"end"}).(*collogspb.ExportLogsServiceRequest), 0))
				shown := map[string]bool{}
				for f := live.must(); f["source"] != "_service/end"; f = live.must() {
					shown[fmt.Sprint(f["source"])] = true
				}
				eq(t, signal+" live", fmt.Sprint(shown), fmt.Sprint(sources))
				if len(v) > 0 {
					env.Reset(t)
				}
			}
			up.quiet(t)
		})
	}
}

func (s sent) source() string {
	attrs := map[string]string{}
	for _, kv := range s.attrs {
		attrs[kv.Key] = kv.Value.GetStringValue()
	}
	return telemetry.KeyFor(attrs)
}

func (s sent) records(signal string) int {
	switch {
	case signal != "metrics":
		return 1
	case s.metrics == nil:
		return 2 // of metricsRequest
	}
	return len(s.metrics)
}

// renamed is s with name as its only service.name.
func (s sent) renamed(name string) sent {
	attrs := slices.DeleteFunc(slices.Clone(s.attrs), func(kv *commonpb.KeyValue) bool { return kv.Key == "service.name" })
	return sent{append(attrs, attr("service.name", name)), s.metrics}
}

func sourcesOf(c client) []any {
	v, _ := at(c.ok(queryBase+"/sources"), "sources").([]any)
	return v
}

// held is how much of signal these sources have.
func held(sources []any, signal string) (n float64) {
	for _, s := range sources {
		n += num(at(s, map[string]string{"traces": "spans", "logs": "logs", "metrics": "metricSeries"}[signal]))
	}
	return n
}

// A body with another's name and a workspace's in it has one count and both
// reasons; the rest is taken. What the rules of workspaces and agents refuse is
// not counted here.
func TestRefusedForBothReasons(t *testing.T) {
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	up := newUpstream(t)
	counted := countRefusals(t)
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
	base := serve(t, d)
	own, other, posing := [3]string{"svc"}, [3]string{"other"}, [3]string{"svc", "shop", "ws-1"}
	agent := as(t, base, env.Idp.Mint(t, "dyn-agent", "qits:agent"))
	for _, signal := range signals {
		env.Reset(t)
		r := svc(t, env, base, "svc").post(ingestBase+signal, protobufCT, pb(export(signal, posing, other, own, posing)))
		n, why := partial(t, signal, r.raw, proto.Unmarshal)
		eq(t, signal+" refused", n, map[string]int{"traces": 3, "logs": 3, "metrics": 6}[signal])
		mustContain(t, signal, why, "qits.workspace.id")
		mustContain(t, signal, why, "this token may write only service.name=svc")
		if f := up.await(t); !bytes.Equal(f.body, pb(export(signal, own))) {
			t.Errorf("%s upstream: %q", signal, f.body)
		}
		eq(t, signal+" sources", fmt.Sprint(sourceKeys(admin)), "[_service/svc]")
		eq(t, signal+" counted", fmt.Sprint(counted.take()), "[foreign_name "+signal+" _service/other]")

		eq(t, "an agent", agent.post(ingestBase+signal, protobufCT, pb(export(signal, other))).status, http.StatusForbidden)
		inContract(t, env, base, "shop", "ws-7").ingest(signal, pb(export(signal, other)))
		eq(t, "agents counted", len(counted.take()), 0)
	}
	up.quiet(t)
}

// Refused metrics reach neither the metric rules nor the memory table.
func TestRefusedMetricsAreNotJudged(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	at0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at0)
	const file = "rules:\n  - id: peak\n    metric: container.memory.peak\n    aggregation: max\n    window: 5m\n    crit: 1000\n"
	if _, err := env.Rules.HandleRelease(ctx, rules.Release{RepositoryID: "00000000-0000-4000-8000-0000000000a1", ProjectID: testkit.ProjectID,
		RepoName: "qits-idp", Version: "1", PackageType: "docker", PackageName: "qits/qits-idp"},
		declarations{"1|.config/qits/deployments.yml": {Text: "memory: 1m\n", CommitSHA: "sha"}, "1|.config/qits/observability.yml": {Text: file, CommitSHA: "sha"}}); err != nil {
		t.Fatal(err)
	}
	res := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{attr("service.name", "qits-idp"), attr("container.id", "c")}}
	req := metricsOf(res, &metricspb.Metric{Name: "container.memory.peak", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
		DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: uint64(at0.UnixNano()), Value: &metricspb.NumberDataPoint_AsInt{AsInt: 9e9}}}}}})
	for _, tc := range []struct {
		sender string
		want   int
	}{{"svc", 0}, {"qits-system-go", 1}} {
		svc(t, env, env.URL, tc.sender).ingest("metrics", pb(req))
		eq(t, tc.sender+" rule values", env.Rules.FlushPoints(ctx), tc.want)
		eq(t, tc.sender+" memory rows", env.Memory.Flush(ctx), tc.want)
	}
}

// With the idp away, or nothing to ask it with, no token is taken for good.
func TestNobodyCanCheckTheToken(t *testing.T) {
	env := testkit.Start(t)
	counted := countRefusals(t)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	for name, validator := range map[string]*auth.Validator{"the idp is away": {IdpURL: gone.URL}, "no validator": nil} {
		d := depsOf(env)
		d.Auth = validator
		base := serve(t, d)
		for _, signal := range signals {
			body := pb(export(signal, [3]string{"svc"}))
			for _, c := range []client{svc(t, env, base, "svc"), inContract(t, env, base, "shop", "ws-7"), as(t, base, "secret")} {
				eq(t, name+", "+signal, c.post(ingestBase+signal, protobufCT, body).status, http.StatusServiceUnavailable)
			}
			eq(t, name+", counted", len(counted.take()), 0)
			eq(t, name+", without a token", anon(t, base).post(ingestBase+signal, protobufCT, body).status, http.StatusUnauthorized)
			eq(t, name+", counted", fmt.Sprint(counted.take()), "[unsigned "+signal+" none]")
		}
	}
	eq(t, "sources", len(sourceKeys(as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin")))), 0)
}

// Made up names do not make series without end.
func TestCountedSourcesAreBounded(t *testing.T) {
	env := testkit.Start(t)
	counted := countRefusals(t)
	c := svc(t, env, serve(t, depsOf(env)), "svc")
	c.ingest("logs", pb(export("logs", [3]string{strings.Repeat("x", 200)})))
	eq(t, "a long name", fmt.Sprint(counted.take()), "[foreign_name logs other]")
	var many [][3]string
	for i := range 50 {
		many = append(many, [3]string{fmt.Sprintf("made-up-%d", i)})
	}
	for range 2 {
		c.ingest("logs", pb(export("logs", many...)))
		got := counted.take()
		eq(t, "counted", len(got), 50)
		eq(t, "sources", len(slices.Compact(got)), 31)
	}
}

// A sender's refusals have a line of their own, at most once a minute, which
// says whose client it was and what it may write, but never who a person is.
func TestASendersRefusalIsSaidOnceAMinute(t *testing.T) {
	env := testkit.Start(t)
	at0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at0)
	var log bytes.Buffer
	d := depsOf(env)
	d.Log = slog.New(slog.NewTextHandler(&log, nil))
	base := serve(t, d)
	person := `reason=no_sender_role signal=logs source=none sender="a person" answer="only a service with a client`
	for minute, tc := range []struct{ token, want string }{
		{env.Idp.Mint(t, "dev-svc", "qits:system"), `reason=foreign_name signal=logs source=_service/other sender=dev-svc answer="this token may write only service.name=svc"`},
		{env.Idp.MintWith(t, "dyn-runner", map[string]any{"context_kind": "target-runner", "context_id": "7"}, "qits:target-runner"),
			`source=_service/other sender=dyn-runner answer="this token may write only service.name=qits-target-7, and qits-system-runner with qits.system.runner.id=7"`},
		{env.Idp.MintWith(t, "jane", map[string]any{"credential_type": "cli"}, "qits:admin", "qits:system"), person},
		{env.Idp.Mint(t, "jane", "qits:admin"), person},
		{env.Idp.MintWith(t, "jane-step", map[string]any{"context_kind": "release-step"}, "qits:system"), "reason=no_sender_role signal=logs source=none sender=release-step "},
		{"", `reason=unsigned signal=logs source=none answer="a bearer token is required"`},
	} {
		log.Reset()
		env.Clock.FixAt(at0.Add(time.Duration(minute) * time.Minute))
		send := func() {
			as(t, base, tc.token).post(ingestBase+"logs", protobufCT, pb(export("logs", [3]string{"other"})))
			// A workspace's refusal has its own line, whatever this one said.
			svc(t, env, base, "svc").ingest("logs", pb(export("logs", [3]string{"svc", "shop", "ws-7"})))
		}
		send()
		send()
		lines := strings.Split(strings.TrimSpace(log.String()), "\n")
		eq(t, "lines", len(lines), 2)
		mustContain(t, "sender", lines[0], `level=WARN msg="refused telemetry of a sender who may not write it" `)
		mustContain(t, "sender", lines[0], tc.want)
		mustContain(t, "workspace", lines[1], `msg="refused telemetry" reason=`)
		for _, secret := range []string{"jane", "eyJ", "ws-7"} {
			if strings.Contains(log.String(), secret) {
				t.Errorf("the log names %q: %s", secret, log.String())
			}
		}
	}
}
