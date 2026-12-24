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
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// reports holds what qits.telemetry.sender.refusals counted, each as
// "<reason> <signal> <source>".
type reports struct {
	mu   sync.Mutex
	seen []string
}

type (
	reportsProvider struct {
		noop.MeterProvider
		to *reports
	}
	reportsMeter struct {
		noop.Meter
		to *reports
	}
	reportsCounter struct {
		noop.Int64Counter
		to *reports
	}
)

func (p reportsProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return reportsMeter{to: p.to}
}

func (m reportsMeter) Int64Counter(name string, _ ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if name != "qits.telemetry.sender.refusals" {
		return noop.Int64Counter{}, nil
	}
	return reportsCounter{to: m.to}, nil
}

func (c reportsCounter) Add(_ context.Context, n int64, opts ...metric.AddOption) {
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
func (r *reports) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.seen
	r.seen = nil
	slices.Sort(out)
	return out
}

// countReports is for the servers made after it.
func countReports(t *testing.T) *reports {
	r := &reports{}
	otel.SetMeterProvider(reportsProvider{to: r})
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
// behind the gate and without it: what would be refused is counted, and all is
// taken as before.
func TestWhatTheRuleWouldRefuse(t *testing.T) {
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	up := newUpstream(t)
	counted := countReports(t)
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
	runnerClaims := map[string]any{"context_kind": "target-runner", "context_id": target}
	runner := mint("dyn-runner", runnerClaims, "qits:target-runner")
	runnerID := func(id string) *commonpb.KeyValue { return attr("qits.system.runner.id", id) }
	const all = "" // every signal

	for name, tc := range map[string]struct {
		token, header string
		resources     []sent
		// want is "<reason> <source>" of each report, per signal or for all.
		want map[string][]string
		// refused: the gate answers 401.
		refused bool
	}{
		"nobody":                  {resources: []sent{named("svc")}, want: map[string][]string{all: {"unsigned _service/svc"}}},
		"nobody, two resources":   {resources: []sent{named("svc"), named("other")}, want: map[string][]string{all: {"unsigned _service/other", "unsigned _service/svc"}}},
		"nobody, no name":         {resources: []sent{{}}, want: map[string][]string{all: {"unsigned _unscoped"}}},
		"nobody, no resource":     {want: map[string][]string{all: {"unsigned none"}}},
		"nobody, as the browser":  {header: "browser", resources: []sent{named("qits-landing-browser")}, want: map[string][]string{all: {"unsigned _service/qits-landing-browser"}}},
		"a forged token":          {token: service[:len(service)-8] + "AAAAAAAA", resources: []sent{named("svc")}, want: map[string][]string{all: {"unsigned _service/svc"}}, refused: true},
		"no JWT":                  {token: "secret", resources: []sent{named("svc")}, want: map[string][]string{all: {"unsigned _service/svc"}}, refused: true},
		"an expired token":        {token: mint("dev-svc", map[string]any{"exp": time.Now().Add(-time.Hour).Unix()}, system), resources: []sent{named("svc")}, want: map[string][]string{all: {"unsigned _service/svc"}}, refused: true},
		"a service":               {token: service, resources: []sent{named("svc")}},
		"a service, blanks":       {token: service, resources: []sent{named(" svc ")}},
		"a service, no name":      {token: service, resources: []sent{{}, named("")}},
		"a service, no resource":  {token: service},
		"a service, another name": {token: service, resources: []sent{named("other")}, want: map[string][]string{all: {"foreign_name _service/other"}}},
		"a service, its client id": {token: service, resources: []sent{named("dev-svc")},
			want: map[string][]string{all: {"foreign_name _service/dev-svc"}}},
		"a service, mixed": {token: service, resources: []sent{named("svc"), named("other")}, want: map[string][]string{all: {"foreign_name _service/other"}}},
		"a service, the foreign one first": {token: service, resources: []sent{named("other"), named("svc")},
			want: map[string][]string{all: {"foreign_name _service/other"}}},
		"a service, the name twice": {token: service, resources: []sent{named("svc", attr("service.name", "other"))},
			want: map[string][]string{all: {"foreign_name _service/other"}}},
		"a service, container memory": {token: service, resources: []sent{named("other").with("container.memory.peak")},
			want: map[string][]string{all: {"foreign_name _service/other"}}},
		"a service with the browser's header": {token: service, header: "browser", resources: []sent{named("qits-landing-browser")},
			want: map[string][]string{all: {"foreign_name _service/qits-landing-browser"}}},
		"the browser": {token: landing, header: "browser", resources: []sent{named("qits-landing-browser"), {}}},
		"the browser, another name": {token: landing, header: "browser", resources: []sent{named("qits-landing"), named("svc")},
			want: map[string][]string{all: {"foreign_name _service/qits-landing", "foreign_name _service/svc"}}},
		"the landing": {token: landing, resources: []sent{named("qits-landing")}},
		"the landing, as the browser": {token: landing, resources: []sent{named("qits-landing-browser")},
			want: map[string][]string{all: {"foreign_name _service/qits-landing-browser"}}},
		"the sampler, itself": {token: sampler, resources: []sent{named("qits-system-go")}},
		"the sampler, others": {token: sampler, resources: []sent{named("svc").with("container.memory.peak", "container.memory.anon")},
			want: map[string][]string{"traces": {"foreign_name _service/svc"}, "logs": {"foreign_name _service/svc"}, "metrics": nil}},
		"the sampler, one other metric": {token: sampler, resources: []sent{named("svc").with("container.memory.peak", "container.cpu.time")},
			want: map[string][]string{all: {"foreign_name _service/svc"}}},
		"a runner": {token: runner, resources: []sent{named("qits-target-" + target), named("qits-system-runner", runnerID(target))}},
		"a runner, others": {token: runner, resources: []sent{named("qits-target-other"), named("qits-system-runner", runnerID("other")), named("svc"), {}},
			want: map[string][]string{all: {"foreign_name _service/qits-system-runner", "foreign_name _service/qits-target-other", "foreign_name _service/svc", "foreign_name _unscoped"}}},
		"a runner, no id beside it": {token: runner, resources: []sent{named("qits-system-runner")},
			want: map[string][]string{all: {"foreign_name _service/qits-system-runner"}}},
		"a runner without an id": {token: mint("dyn-runner", map[string]any{"context_kind": "target-runner"}, "qits:target-runner"), resources: []sent{named("qits-target-")},
			want: map[string][]string{all: {"no_sender_role _service/qits-target-"}}},
		"a runner's claims without its role": {token: mint("dyn-runner", runnerClaims, system), resources: []sent{named("qits-target-" + target)},
			want: map[string][]string{all: {"no_sender_role _service/qits-target-" + target}}},
		"a person": {token: mint("dev-svc", map[string]any{"credential_type": "cli"}, "qits:admin", system), resources: []sent{named("svc")},
			want: map[string][]string{all: {"no_sender_role _service/svc"}}},
		"a person, no resource": {token: mint("someone", nil, "qits:admin"), want: map[string][]string{all: {"no_sender_role none"}}},
		"a desk": {token: mint("dyn-desk", map[string]any{"context_kind": "desk"}, "qits:desk-admin"), resources: []sent{named("svc")},
			want: map[string][]string{all: {"no_sender_role _service/svc"}}},
		"a release step": {token: mint("dyn-step", map[string]any{"context_kind": "release-step"}, system), resources: []sent{named("svc")},
			want: map[string][]string{all: {"no_sender_role _service/svc"}}},
		"another environment's service": {token: mint("prod-svc", nil, system), resources: []sent{named("svc")},
			want: map[string][]string{all: {"no_sender_role _service/svc"}}},
		"only the environment": {token: mint("dev-", nil, system), resources: []sent{named("")},
			want: map[string][]string{all: {"no_sender_role _unscoped"}}},
	} {
		t.Run(name, func(t *testing.T) {
			env.Reset(t)
			counted.take()
			sources := map[string]bool{}
			for _, s := range tc.resources {
				attrs := map[string]string{}
				for _, kv := range s.attrs {
					attrs[kv.Key] = kv.Value.GetStringValue()
				}
				sources[telemetry.KeyFor(attrs)] = true
			}
			for _, signal := range signals {
				body := pb(exportOf(signal, tc.resources...))
				reasons, ok := tc.want[signal]
				if !ok {
					reasons = tc.want[all]
				}
				want := []string{}
				for _, w := range reasons {
					reason, source, _ := strings.Cut(w, " ")
					want = append(want, reason+" "+signal+" "+source)
				}
				stored := 0.0
				for _, gate := range []bool{true, false} {
					what := fmt.Sprintf("%s, gate %v, ", signal, gate)
					r := as(t, bases[gate], tc.token).do(http.MethodPost, ingestBase+signal, protobufCT, body, map[string]string{"X-Qits-Telemetry-Source": tc.header})
					got := counted.take()
					if gate && tc.refused {
						eq(t, what+"answer", r.status, http.StatusUnauthorized)
						eq(t, what+"reports", len(got), 0)
						eq(t, what+"stored", held(sourcesOf(admin), signal), stored)
						continue
					}
					eq(t, what+"answer", fmt.Sprintf("%d %q", r.status, r.raw), `200 ""`)
					if f := up.await(t); !bytes.Equal(f.body, body) {
						t.Errorf("%swent upstream changed", what)
					}
					eq(t, what+"reports", fmt.Sprintf("%q", got), fmt.Sprintf("%q", want))
					v := sourcesOf(admin)
					eq(t, what+"sources", len(v), len(sources))
					for key := range sources {
						if n := held([]any{find(v, "key", key)}, signal); n == 0 {
							t.Errorf("%snothing stored for %s", what, key)
						}
					}
					if signal != "metrics" { // which are counted as series
						stored += float64(len(tc.resources))
						eq(t, what+"stored", held(v, signal), stored)
					}
				}
			}
		})
	}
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

// What RefuseWorkspace* and the rule of agents refuse is not reported again;
// the rest of the same body is.
func TestWorkspacesAreNotReported(t *testing.T) {
	env := testkit.Start(t)
	counted := countReports(t)
	base := serve(t, depsOf(env))
	posing := [3]string{"svc", "shop", "ws-1"}
	agent := as(t, base, env.Idp.Mint(t, "dyn-agent", "qits:agent"))
	for _, signal := range signals {
		inContract(t, env, base, "shop", "ws-7").ingest(signal, pb(export(signal, [3]string{"other"})))
		eq(t, "an agent", agent.post(ingestBase+signal, protobufCT, pb(export(signal, [3]string{"other"}))).status, http.StatusForbidden)
		anon(t, base).ingest(signal, pb(export(signal, posing)))
		eq(t, signal, len(counted.take()), 0)
		anon(t, base).ingest(signal, pb(export(signal, posing, [3]string{"svc"})))
		eq(t, signal+", mixed", fmt.Sprint(counted.take()), "[unsigned "+signal+" _service/svc]")
	}
	// A body nobody can read is still a request without a token.
	eq(t, "malformed", anon(t, base).post(ingestBase+"logs", protobufCT, []byte("no protobuf")).status, http.StatusBadRequest)
	eq(t, "malformed", fmt.Sprint(counted.take()), "[unsigned logs none]")
}

// Without the gate a token is checked for the report only: with the idp away
// the request is taken and nothing is said about it.
func TestTheIdpIsAway(t *testing.T) {
	env := testkit.Start(t)
	counted := countReports(t)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	d := depsOf(env)
	d.Auth = &auth.Validator{IdpURL: gone.URL}
	base := serve(t, d)
	body := pb(export("logs", [3]string{"other"}))
	as(t, base, env.Idp.Mint(t, "dev-svc", "qits:system")).ingest("logs", body)
	eq(t, "reports", len(counted.take()), 0)
	anon(t, base).ingest("logs", body)
	eq(t, "without a token", len(counted.take()), 1)
	eq(t, "an agent", as(t, base, env.Idp.Mint(t, "dyn-agent", "qits:agent")).post(ingestBase+"logs", protobufCT, body).status, http.StatusServiceUnavailable)
}

// Made up names do not make series without end.
func TestReportedSourcesAreBounded(t *testing.T) {
	env := testkit.Start(t)
	counted := countReports(t)
	c := anon(t, serve(t, depsOf(env)))
	c.ingest("logs", pb(export("logs", [3]string{strings.Repeat("x", 200)})))
	eq(t, "a long name", fmt.Sprint(counted.take()), "[unsigned logs other]")
	var many [][3]string
	for i := range 35 {
		many = append(many, [3]string{fmt.Sprintf("made-up-%d", i)})
	}
	for range 2 {
		c.ingest("logs", pb(export("logs", many...)))
		got := counted.take()
		eq(t, "reports", len(got), 35)
		eq(t, "sources", len(slices.Compact(got)), 31)
	}
	c.ingest("logs", nil)
	eq(t, "no resource", fmt.Sprint(counted.take()), "[unsigned logs none]")
}

// The report has a line of its own, at most once a minute, which says that the
// records were taken and whose client it was, but never who a person is.
func TestAReportIsSaidOnceAMinute(t *testing.T) {
	env := testkit.Start(t)
	at0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at0)
	var log bytes.Buffer
	d := depsOf(env)
	d.Log = slog.New(slog.NewTextHandler(&log, nil))
	base := serve(t, d)
	minute := 0
	for _, tc := range []struct{ token, reason, sender string }{
		{env.Idp.Mint(t, "dev-svc", "qits:system"), "foreign_name", "sender=dev-svc "},
		{env.Idp.MintWith(t, "dyn-runner", map[string]any{"context_kind": "target-runner", "context_id": "7"}, "qits:target-runner"), "foreign_name", "sender=dyn-runner "},
		{env.Idp.MintWith(t, "jane", map[string]any{"credential_type": "cli"}, "qits:admin", "qits:system"), "no_sender_role", `sender="a person" `},
		{env.Idp.Mint(t, "jane", "qits:admin"), "no_sender_role", `sender="a person" `},
		{env.Idp.MintWith(t, "jane-step", map[string]any{"context_kind": "release-step"}, "qits:system"), "no_sender_role", "sender=release-step "},
		{"", "unsigned", ""},
	} {
		log.Reset()
		env.Clock.FixAt(at0.Add(time.Duration(minute) * time.Minute))
		c := as(t, base, tc.token)
		c.ingest("logs", pb(export("logs", [3]string{"other"}, [3]string{"other"})))
		// A refusal has its own line, whatever the report said.
		c.ingest("logs", pb(export("logs", [3]string{"other", "shop", "ws-7"})))
		c.ingest("logs", pb(export("logs", [3]string{"other"})))
		lines := strings.Split(strings.TrimSpace(log.String()), "\n")
		eq(t, "lines", len(lines), 2)
		mustContain(t, "report", lines[0], "level=WARN")
		mustContain(t, "report", lines[0], `msg="took telemetry that a later release will refuse" reason=`+tc.reason+" signal=logs source=_service/other "+tc.sender+"refusals=")
		mustContain(t, "refusal", lines[1], `msg="refused telemetry" reason=`)
		for _, secret := range []string{"jane", "eyJ", "ws-7"} {
			if strings.Contains(log.String(), secret) {
				t.Errorf("the log names %q: %s", secret, log.String())
			}
		}
		minute++
	}
}
