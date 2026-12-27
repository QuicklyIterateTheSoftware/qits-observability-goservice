package server_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/ingress"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

var signals = []string{"traces", "logs", "metrics"}

// export is one request of signal with a record of each resource given as
// {service, repository, workspace}.
func export(signal string, resources ...[3]string) proto.Message {
	traces, logs, metrics := &coltracepb.ExportTraceServiceRequest{}, &collogspb.ExportLogsServiceRequest{}, &colmetricspb.ExportMetricsServiceRequest{}
	for _, r := range resources {
		traces.ResourceSpans = append(traces.ResourceSpans, errorTraceRequest(r[0], r[1], r[2], traceIDA, spanIDA).ResourceSpans...)
		logs.ResourceLogs = append(logs.ResourceLogs, logsRequest(r[0], r[1], r[2], logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "broken", traceIDA).ResourceLogs...)
		metrics.ResourceMetrics = append(metrics.ResourceMetrics, metricsRequest(r[0], r[1], r[2], 1, 2).ResourceMetrics...)
	}
	return map[string]proto.Message{"traces": traces, "logs": logs, "metrics": metrics}[signal]
}

// partial is the partial success of an answer: how many records were refused, and why.
func partial(t *testing.T, signal string, raw []byte, unmarshal func([]byte, proto.Message) error) (int64, string) {
	t.Helper()
	traces, logs, metrics := &coltracepb.ExportTraceServiceResponse{}, &collogspb.ExportLogsServiceResponse{}, &colmetricspb.ExportMetricsServiceResponse{}
	if err := unmarshal(raw, map[string]proto.Message{"traces": traces, "logs": logs, "metrics": metrics}[signal]); err != nil {
		t.Fatal(err)
	}
	return traces.GetPartialSuccess().GetRejectedSpans() + logs.GetPartialSuccess().GetRejectedLogRecords() + metrics.GetPartialSuccess().GetRejectedDataPoints(),
		traces.GetPartialSuccess().GetErrorMessage() + logs.GetPartialSuccess().GetErrorMessage() + metrics.GetPartialSuccess().GetErrorMessage()
}

func sourceKeys(c client) []any { return pluck(c.ok(queryBase+"/sources"), "key", "sources") }

func (u *upstream) quiet(t *testing.T) {
	t.Helper()
	select {
	case f := <-u.ch:
		t.Fatalf("%s went upstream: %d bytes", f.path, len(f.body))
	case <-time.After(150 * time.Millisecond):
	}
}

// Behind the credential gate, as the service runs, and without it: who sends
// is told by the token, for every route. permit_test.go has all but workspaces.
func TestWhoSends(t *testing.T) {
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	up := newUpstream(t)
	up.set("/v1/logs", func(w http.ResponseWriter) { w.WriteHeader(http.StatusOK) })
	names := func(project, workspace any) map[string]any {
		return map[string]any{"context_kind": "workspace", "project": project, "workspace": workspace}
	}
	const own = "contract/shop/ws-7"
	expired := names(testkit.ProjectID, own)
	expired["exp"] = time.Now().Add(-time.Hour).Unix()
	mint := func(claims map[string]any, roles ...string) string {
		return env.Idp.MintWith(t, "someone", claims, roles...)
	}
	good := mint(names(testkit.ProjectID, own), "qits:agent")

	service, posing := [3]string{"qits-idp", "", ""}, [3]string{"qits-idp", "shop", "ws-1"}
	type want struct {
		status   int
		sources  []any // where a service's resource and one that names a workspace end up
		upstream bool
	}
	taken := want{http.StatusOK, []any{"_service/qits-idp"}, true}
	refused := func(status int) want { return want{status: status} }

	for _, gated := range []bool{true, false} {
		for _, on := range []bool{true, false} {
			d := depsOf(env)
			d.WorkspaceIngest = on
			d.Projects = func(context.Context) ([]peers.Project, error) {
				return []peers.Project{{Slug: "contract", ID: testkit.ProjectID}}, nil
			}
			d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
			h := server.New(d)
			if gated {
				h = ingress.Wrap(h, ingress.Options{Gate: &auth.Normalizer{Validator: env.Idp.Validator(), IdpURL: env.Idp.URL}})
			}
			srv := httptest.NewServer(h)
			t.Cleanup(srv.Close)
			workspace := refused(http.StatusForbidden)
			if on {
				workspace = want{http.StatusOK, []any{"_workspace/" + own}, false}
			}
			for name, tc := range map[string]struct {
				token string
				want  want
			}{
				"nobody":               {"", refused(http.StatusUnauthorized)},
				"a service":            {env.Idp.MintWith(t, "dev-qits-idp", map[string]any{"project": "*"}, "qits:system"), taken},
				"a target runner":      {mint(map[string]any{"context_kind": "target-runner"}, "qits:target-runner"), refused(http.StatusForbidden)},
				"a person":             {mint(nil, "qits:admin"), refused(http.StatusForbidden)},
				"a workspace":          {good, workspace},
				"an admin's workspace": {mint(names(testkit.ProjectID, own), "qits:agent", "qits:admin-agent"), workspace},
				"an agent":             {mint(map[string]any{"context_kind": "named-agent", "project": testkit.ProjectID}, "qits:agent"), refused(http.StatusForbidden)},
				"a desk":               {mint(map[string]any{"project": testkit.ProjectID}, "qits:agent", "qits:desk", "qits:desk-admin"), refused(http.StatusForbidden)},
				"no project":           {mint(map[string]any{"context_kind": "workspace", "workspace": own}, "qits:agent"), workspace},
				"project null":         {mint(names(nil, own), "qits:agent"), workspace},
				"a blank project":      {mint(names(" ", own), "qits:agent"), workspace},
				"a list of projects":   {mint(names([]string{testkit.ProjectID}, own), "qits:agent"), refused(http.StatusForbidden)},
				"an empty list":        {mint(names([]string{}, own), "qits:agent"), refused(http.StatusForbidden)},
				"a number":             {mint(names(7, own), "qits:agent"), refused(http.StatusForbidden)},
				"every project":        {mint(names("*", own), "qits:agent"), refused(http.StatusForbidden)},
				"an unknown slug":      {mint(names(nil, "nobody/shop/ws-7"), "qits:agent"), refused(http.StatusForbidden)},
				"a slug in upper case": {mint(names(nil, "CONTRACT/shop/ws-7"), "qits:agent"), refused(http.StatusForbidden)},
				"a slug alone":         {mint(names(nil, "contract"), "qits:agent"), refused(http.StatusForbidden)},
				"neither":              {mint(map[string]any{"context_kind": "workspace"}, "qits:agent"), refused(http.StatusForbidden)},
				"a project's slug":     {mint(names("contract", own), "qits:agent"), refused(http.StatusForbidden)},
				"a list of workspaces": {mint(names(testkit.ProjectID, []string{own}), "qits:agent"), refused(http.StatusForbidden)},
				"another form":         {mint(names(testkit.ProjectID, "ws-7"), "qits:agent"), refused(http.StatusForbidden)},
				"one name more":        {mint(names(testkit.ProjectID, own+"/x"), "qits:agent"), refused(http.StatusForbidden)},
				"a source's key":       {mint(names(testkit.ProjectID, own+"/programs"), "qits:agent"), refused(http.StatusForbidden)},
				"an expired token":     {mint(expired, "qits:agent"), refused(http.StatusUnauthorized)},
				"a forged token":       {good[:len(good)-8] + "AAAAAAAA", refused(http.StatusUnauthorized)},
			} {
				t.Run(fmt.Sprintf("%s, gate %v, switch %v", name, gated, on), func(t *testing.T) {
					c := as(t, srv.URL, tc.token)
					for _, signal := range signals {
						r := c.post(ingestBase+signal, protobufCT, pb(export(signal, service, posing)))
						eq(t, signal, r.status, tc.want.status)
						wantSources := tc.want.sources
						if signal == "metrics" && !tc.want.upstream {
							wantSources = nil // a workspace has none
						}
						eq(t, signal+" sources", fmt.Sprint(sourceKeys(admin)), fmt.Sprint(append([]any{}, wantSources...)))
						if r.status == http.StatusOK {
							n, why := partial(t, signal, r.raw, proto.Unmarshal)
							switch {
							case tc.want.upstream:
								eq(t, signal+" refused", n, map[string]int{"metrics": 2}[signal]+map[bool]int{true: 1}[signal != "metrics"])
								mustContain(t, signal, why, "qits.workspace.id")
							case signal == "metrics":
								eq(t, "refused points", n, 4)
							default:
								eq(t, signal+" refused", fmt.Sprint(n)+why, "0")
							}
						}
						if r.status == http.StatusOK {
							env.Reset(t)
						}
						if tc.want.upstream {
							if f := up.await(t); !bytes.Equal(f.body, pb(export(signal, service))) {
								t.Errorf("%s upstream: %q", signal, f.body)
							}
						}
					}
					if !tc.want.upstream {
						up.quiet(t)
					}
				})
			}
		}
	}
}

// A sender writes for itself and for nobody else, in every form of a body. What
// it may write goes upstream as it came.
func TestNobodyWritesForAnother(t *testing.T) {
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	up := newUpstream(t)
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
	base := serve(t, d)
	own, browsers := [3]string{"svc"}, [3]string{"qits-landing-browser"}
	for name, tc := range map[string]struct {
		c      client
		status int
	}{
		"nobody":    {anon(t, base), http.StatusUnauthorized},
		"a service": {svc(t, env, base, "svc"), http.StatusOK},
		"a runner":  {as(t, base, env.Idp.Mint(t, "runner", "qits:target-runner")), http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			env.Reset(t)
			for _, signal := range signals {
				alone, both := export(signal, own), export(signal, own, browsers)
				for _, form := range []struct {
					ct, ce string
					body   func(proto.Message) []byte
				}{
					{protobufCT, "", pb},
					{protobufCT, "gzip", func(m proto.Message) []byte { return gzipped(pb(m)) }},
					{"application/json", "", mustJSON},
				} {
					send := func(m proto.Message) reply {
						r := tc.c.do(http.MethodPost, ingestBase+signal, form.ct, form.body(m), map[string]string{"Content-Encoding": form.ce})
						eq(t, "status", r.status, tc.status)
						return r
					}
					r, mixed := send(alone), reply{}
					if tc.status == http.StatusOK {
						eq(t, "answer", string(r.raw), map[string]string{"application/json": "{}"}[form.ct])
						if f := up.await(t); !bytes.Equal(f.body, form.body(alone)) || f.contentType != form.ct || f.contentEncoding != form.ce {
							t.Errorf("%s %s %q went upstream changed", signal, form.ct, form.ce)
						}
					}
					if mixed = send(both); tc.status != http.StatusOK {
						continue
					}
					unmarshal := proto.Unmarshal
					if form.ct != protobufCT {
						unmarshal = protojson.Unmarshal
					}
					n, why := partial(t, signal, mixed.raw, unmarshal)
					eq(t, "refused", n, map[string]int{"traces": 1, "logs": 1, "metrics": 2}[signal])
					eq(t, "why", why, "this token may write only service.name=svc")
					f, got := up.await(t), export(signal)
					if err := unmarshal(f.body, got); err != nil || !proto.Equal(got, alone) || f.contentEncoding != "" {
						t.Errorf("%s %s %q upstream: %v %s", signal, form.ct, form.ce, err, f.body)
					}
				}
			}
			want := "[]"
			if tc.status == http.StatusOK {
				want = "[_service/svc]"
			}
			eq(t, "sources", fmt.Sprint(sourceKeys(admin)), want)
			up.quiet(t)
		})
	}
}

// What is left of a mixed body goes upstream in the form it came, unpacked.
func TestMixedBodyUpstream(t *testing.T) {
	env := testkit.Start(t)
	up := newUpstream(t)
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
	c := svc(t, env, serve(t, d), "svc")
	service, workspace := [3]string{"svc"}, [3]string{"svc", "shop", "ws-1"}
	for _, signal := range signals {
		r := c.do(http.MethodPost, ingestBase+signal, protobufCT, gzipped(pb(export(signal, workspace, service))), map[string]string{"Content-Encoding": "gzip"})
		eq(t, "status", r.status, http.StatusOK)
		if f := up.await(t); f.contentEncoding != "" || !bytes.Equal(f.body, pb(export(signal, service))) {
			t.Errorf("%s: %q %q", signal, f.contentEncoding, f.body)
		}
		r = c.post(ingestBase+signal, "application/json", mustJSON(export(signal, workspace, service)))
		n, _ := partial(t, signal, r.raw, protojson.Unmarshal)
		if n == 0 {
			t.Errorf("%s: %s", signal, r.raw)
		}
		f := up.await(t)
		got := export(signal)
		if err := protojson.Unmarshal(f.body, got); err != nil || !proto.Equal(got, export(signal, service)) {
			t.Errorf("%s as JSON: %v %s", signal, err, f.body)
		}
		if bytes.Contains(f.body, []byte("SPAN_KIND")) {
			t.Errorf("OTLP/JSON has enums as numbers: %s", f.body)
		}
		eq(t, "only a workspace's", c.post(ingestBase+signal, protobufCT, pb(export(signal, workspace))).status, http.StatusOK)
		up.quiet(t)
	}
}

// A workspace that says everywhere it is a service, of another project, with a
// fingerprint of its own: it stays in its source and changes nothing else.
func TestAWorkspaceCannotPoseAsAService(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	at0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at0)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	const file = "rules:\n  - id: used\n    metric: jvm.memory.used\n    aggregation: max\n    window: 5m\n    crit: 1000\n"
	if _, err := env.Rules.HandleRelease(ctx, rules.Release{RepositoryID: "00000000-0000-4000-8000-0000000000a1", ProjectID: testkit.ProjectID,
		RepoName: "qits-idp", Version: "1", PackageType: "docker", PackageName: "qits/qits-idp"},
		declarations{"1|.config/qits/observability.yml": {Text: file, CommitSHA: "sha"}}); err != nil {
		t.Fatal(err)
	}
	false4 := []*commonpb.KeyValue{attr("qits.project.id", otherProject), attr("qits.project.slug", "other"), attr("qits.repository.name", "x"),
		attr("qits.workspace.id", "ws-99"), attr("service.name", "qits-idp"), attr(telemetry.FingerprintAttribute, strings.Repeat("a", 32))}
	c := inContract(t, env, env.URL, "shop", "ws-7")

	for name, resource := range map[string][]*commonpb.KeyValue{
		"without":    {attr("service.name", "qits-idp")},
		"false":      false4,
		"twice":      append(append([]*commonpb.KeyValue{}, false4...), attr("qits.workspace.id", "ws-98"), attr("qits.project.id", "")),
		"none":       nil,
		"program":    append(append([]*commonpb.KeyValue{}, false4...), attr(telemetry.ProgramAttribute, "true")),
		"no program": append(append([]*commonpb.KeyValue{}, false4...), attr(telemetry.ProgramAttribute, "false")),
	} {
		t.Run(name, func(t *testing.T) {
			source := "_workspace/contract/shop/ws-7"
			if name == "program" {
				source += "/programs"
			}
			env.IssueAgg.Flush(ctx)
			if err := env.Ring.Clear(ctx); err != nil {
				t.Fatal(err)
			}
			traces := export("traces", [3]string{"x"}).(*coltracepb.ExportTraceServiceRequest)
			logs := export("logs", [3]string{"x"}).(*collogspb.ExportLogsServiceRequest)
			metrics := memoryMetrics("x", "", "", at0, 9e9)
			traces.ResourceSpans[0].Resource.Attributes = resource
			traces.ResourceSpans[0].ScopeSpans[0].Scope.Attributes = false4
			traces.ResourceSpans[0].ScopeSpans[0].Spans[0].Attributes = false4
			logs.ResourceLogs[0].Resource.Attributes = resource
			logs.ResourceLogs[0].ScopeLogs[0].Scope = &commonpb.InstrumentationScope{Name: "qits-idp", Attributes: false4}
			logs.ResourceLogs[0].ScopeLogs[0].LogRecords[0].Attributes = false4
			metrics.ResourceMetrics[0].Resource.Attributes = append(append([]*commonpb.KeyValue{}, resource...), attr("container.id", "c"))
			if name == "none" {
				traces.ResourceSpans[0].Resource, logs.ResourceLogs[0].Resource = nil, nil
			}
			c.ingest("traces", pb(traces))
			c.ingest("logs", pb(logs))
			c.ingest("metrics", pb(metrics))

			eq(t, "sources", sourceKeys(admin), []any{source})
			v := admin.ok(queryBase + "/logs?source=" + source)
			for k, want := range map[string]string{"qits.project.id": testkit.ProjectID, "qits.project.slug": "contract", "qits.repository.name": "shop", "qits.workspace.id": "ws-7"} {
				eq(t, k, at(v, "logs", 0, "resourceAttributes", k), want)
			}
			eq(t, "issues", env.IssueAgg.Flush(ctx), 0)
			eq(t, "rule values", env.Rules.FlushPoints(ctx), 0)
			env.Memory.Flush(ctx)
			eq(t, "memory", size(admin.ok("/observability/api/memory"), "services"), 0)
		})
	}
}

// The attribute of a program needs a workspace's token as the workspace does,
// also alone, where the record would otherwise be a service's; and what a
// program sent does not go upstream.
func TestAProgramSendsOnlyThroughItsWorkspace(t *testing.T) {
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	up := newUpstream(t)
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
	base := serve(t, d)
	request := func(service string, attrs ...*commonpb.KeyValue) *collogspb.ExportLogsServiceRequest {
		req := export("logs", [3]string{service}).(*collogspb.ExportLogsServiceRequest)
		req.ResourceLogs[0].Resource.Attributes = append(req.ResourceLogs[0].Resource.Attributes, attrs...)
		return req
	}
	program := attr(telemetry.ProgramAttribute, "true")
	whole := append(resource("", "shop", "ws-7").Attributes[1:], program)
	c := svc(t, env, base, "svc")
	for form, attrs := range map[string][]*commonpb.KeyValue{"whole": whole, "alone": {program}} {
		r := c.post(ingestBase+"logs", protobufCT, pb(request("svc", attrs...)))
		n, why := partial(t, "logs", r.raw, proto.Unmarshal)
		eq(t, form, fmt.Sprint(r.status, n), "200 1")
		mustContain(t, form, why, telemetry.ProgramAttribute)
		eq(t, form+" sources", len(sourceKeys(admin)), 0)
	}
	inContract(t, env, base, "shop", "ws-7").ingest("logs", pb(request("svc", program)))
	// The boolean is the string.
	inContract(t, env, base, "shop", "ws-7").ingest("logs", pb(request("svc", &commonpb.KeyValue{Key: telemetry.ProgramAttribute,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}})))
	v := admin.ok(queryBase + "/sources")
	eq(t, "sources", fmt.Sprint(pluck(v, "key", "sources")), "[_workspace/contract/shop/ws-7/programs]")
	eq(t, "logs", fmt.Sprint(at(v, "sources", 0, "logs")), "2")
	up.quiet(t)
	eq(t, "issues", env.IssueAgg.Flush(context.Background()), 0)
}

// A program that floods with errors, more than its source holds, displaces and
// sheds nothing of its workspace's daemon.
func TestAFloodOfAProgram(t *testing.T) {
	const requests, perRequest, own, programs = 50, 100, "_workspace/contract/shop/ws-7", "_workspace/contract/shop/ws-7/programs"
	env := testkit.Start(t)
	env.Clock.FixAt(time.Now())
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	c := inContract(t, env, env.URL, "shop", "ws-7")
	daemon := func(body string) {
		c.ingest("logs", pb(logsRequest("qits-workspace-godaemon", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, body, "")))
	}
	daemon("before")
	flood := logsRequest("qits-workspace-godaemon", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, strings.Repeat("x", 8<<10), "")
	flood.ResourceLogs[0].Resource.Attributes = append(flood.ResourceLogs[0].Resource.Attributes, attr(telemetry.ProgramAttribute, "true"))
	records := &flood.ResourceLogs[0].ScopeLogs[0].LogRecords
	for len(*records) < perRequest {
		*records = append(*records, (*records)[0])
	}
	body := pb(flood)
	for range requests {
		c.ingest("logs", body)
	}
	daemon("after")

	v := admin.ok(queryBase + "/sources")
	of := func(key, field string) any { return at(find(v, "key", key, "sources"), field) }
	eq(t, "the daemon's", fmt.Sprint(of(own, "logs"), of(own, "shedCount")), "2 <nil>")
	eq(t, "the program's shed", fmt.Sprint(of(programs, "shedCount")), fmt.Sprint(requests*perRequest-telemetry.WorkspaceRecordsPerMinute))
	if n, _ := of(programs, "logs").(float64); n == 0 || n >= telemetry.WorkspaceRecordsPerMinute {
		t.Errorf("the program's source holds %v records, want some and not all it took: the flood must fill it", n)
	}
	got := fmt.Sprint(pluck(admin.ok(queryBase+"/logs?source="+own), "body", "logs"))
	mustContain(t, "logs", got, "before")
	mustContain(t, "logs", got, "after")
}

func TestWorkspaceBodyLimit(t *testing.T) {
	const mib = 1 << 20
	env := testkit.Start(t)
	workspace, service := inContract(t, env, env.URL, "shop", "ws-7"), svc(t, env, env.URL, "svc")
	sized := func(signal string, n int) []byte {
		body := pb(export(signal, [3]string{"svc"}))
		// An unknown field, which a reader skips, brings it to n bytes.
		pad := n - len(body) - 5
		body = append(body, 0xfa, 0x3f, byte(pad)|0x80, byte(pad>>7)|0x80, byte(pad>>14))
		return append(body, make([]byte, pad)...)
	}
	for _, signal := range signals {
		for name, tc := range map[string]struct {
			body               []byte
			workspace, service int
		}{
			"exactly 1 MiB":     {sized(signal, mib), 200, 200},
			"a byte more":       {sized(signal, mib+1), 413, 200},
			"1 MiB packed":      {gzipped(sized(signal, mib)), 200, 200},
			"a byte more in it": {gzipped(sized(signal, mib+1)), 413, 200},
		} {
			eq(t, signal+" "+name, workspace.post(ingestBase+signal, protobufCT, tc.body).status, tc.workspace)
			eq(t, signal+" "+name+", a service", service.post(ingestBase+signal, protobufCT, tc.body).status, tc.service)
		}
		eq(t, signal+" bomb", workspace.post(ingestBase+signal, protobufCT, gzipped(make([]byte, 50*mib))).status, 413)
	}
}

// Of a flood of errors a workspace keeps 1000 records a minute, logs and spans
// together; another workspace and a service of the same name lose nothing.
func TestWorkspaceFlood(t *testing.T) {
	env := testkit.Start(t)
	env.Clock.FixAt(time.Now())
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	flood := logsRequest("svc", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "again", "")
	records := &flood.ResourceLogs[0].ScopeLogs[0].LogRecords
	for len(*records) < 600 {
		*records = append(*records, (*records)[0])
	}
	noisy := inContract(t, env, env.URL, "shop", "ws-7")
	for range 3 {
		noisy.ingest("logs", pb(flood))
		svc(t, env, env.URL, "svc").ingest("logs", pb(flood))
	}
	noisy.ingest("traces", pb(export("traces", [3]string{"svc"})))
	inContract(t, env, env.URL, "shop", "ws-8").ingest("logs", pb(flood))
	held := func(key string) string {
		s := find(admin.ok(queryBase+"/sources"), "key", key, "sources")
		return fmt.Sprint(at(s, "logs"), at(s, "spans"), at(s, "shedCount"))
	}
	eq(t, "the noisy one", held("_workspace/contract/shop/ws-7"), "1000 0 801")
	eq(t, "the other", strings.Fields(held("_workspace/contract/shop/ws-8"))[0], "600")
	eq(t, "the service", strings.Fields(held("_service/svc"))[0], "1800")

	env.Clock.FixAt(time.Now().Add(61 * time.Second))
	noisy.ingest("traces", pb(export("traces", [3]string{"svc"})))
	eq(t, "a minute later", held("_workspace/contract/shop/ws-7"), "1000 1 801")
}

func TestARefusalIsSaidOnceAMinute(t *testing.T) {
	env := testkit.Start(t)
	at0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at0)
	var log bytes.Buffer
	d := depsOf(env)
	d.Log = slog.New(slog.NewTextHandler(&log, nil))
	d.WorkspaceIngest = false
	base := serve(t, d)
	workspace := inContract(t, env, base, "shop", "ws-7")
	send := func() {
		workspace.post(ingestBase+"logs", protobufCT, pb(export("logs", [3]string{"svc"})))
		svc(t, env, base, "svc").post(ingestBase+"logs", protobufCT, pb(export("logs", [3]string{"svc", "shop", "ws-7"})))
	}
	send()
	send()
	eq(t, "lines", strings.Count(log.String(), "\n"), 1)
	env.Clock.FixAt(at0.Add(time.Minute))
	send()
	eq(t, "lines", strings.Count(log.String(), "\n"), 2)
	mustContain(t, "log", log.String(), "refusals=4")
	for _, secret := range []string{"ws-7", "shop", "contract", testkit.ProjectID, "eyJ"} {
		if strings.Contains(log.String(), secret) {
			t.Errorf("the log names %q: %s", secret, log.String())
		}
	}
}
