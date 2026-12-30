package server_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"gopkg.in/yaml.v3"

	"qits.wohlben.eu/qits-observability-goservice/docs"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

const otherProject = "00000000-0000-4000-8000-0000000000d4"

// caller is a kind of token and the projects whose workspaces it reads.
type caller struct {
	name     string
	claims   map[string]any
	roles    []string
	own      bool // the project testkit.ProjectID
	other    bool // otherProject
	platform bool // the project qits
}

func callers() []caller {
	in := func(kind, project string) map[string]any {
		return map[string]any{"context_kind": kind, "project": project}
	}
	agent, desk := []string{"qits:agent"}, []string{"qits:agent", "qits:desk", "qits:desk-admin"}
	return []caller{
		{name: "person", roles: []string{"qits:admin"}, own: true, other: true, platform: true},
		{name: "admin agent of another project", claims: in("workspace-admin", otherProject), roles: []string{"qits:agent", "qits:admin-agent"}, own: true, other: true, platform: true},
		{name: "service", claims: map[string]any{"project": "*"}, roles: []string{"qits:system"}, own: true, other: true, platform: true},
		{name: "agent of the project", claims: in("workspace", testkit.ProjectID), roles: agent, own: true},
		{name: "agent of another project", claims: in("workspace", otherProject), roles: agent, other: true},
		{name: "agent without a context", roles: agent},
		{name: "agent of two projects", claims: map[string]any{"project": []string{testkit.ProjectID, otherProject}}, roles: agent, own: true, other: true},
		{name: "agent of every project", claims: in("node-mirror", "*"), roles: agent},
		{name: "agent whose project is a slug", claims: in("workspace", testkit.ProjectSlug), roles: agent},
		{name: "agent of qits", claims: in("workspace", testkit.PlatformID), roles: agent, platform: true},
		{name: "agent without a project", claims: map[string]any{"context_kind": "workspace"}, roles: agent, own: true, other: true, platform: true},
		{name: "node mirror without a project", claims: map[string]any{"context_kind": "node-mirror"}, roles: agent},
		{name: "desk of another project", claims: in("desk-delivery", otherProject), roles: desk, other: true},
		{name: "desk without a project", claims: map[string]any{"context_kind": "desk-delivery"}, roles: desk, own: true, other: true, platform: true},
		{name: "desk of every project", claims: in("desk-delivery", "*"), roles: desk},
		{name: "desk without a project, of another kind", claims: map[string]any{"context_kind": "desk-session"}, roles: desk},
		{name: "desk without a project or a kind", roles: desk},
		{name: "desk-admin alone, without a project", claims: map[string]any{"context_kind": "desk-delivery"}, roles: []string{"qits:desk-admin"}},
		{name: "desk of qits", claims: in("desk-delivery", testkit.PlatformID), roles: desk, own: true, other: true, platform: true},
		{name: "desk whose project is the slug qits", claims: in("desk-delivery", "qits"), roles: desk},
		{name: "desk-admin alone, of qits", claims: in("desk-delivery", testkit.PlatformID), roles: []string{"qits:desk-admin"}, platform: true},
	}
}

func (c caller) sees(project string) bool {
	return map[string]bool{testkit.ProjectID: c.own, otherProject: c.other, testkit.PlatformID: c.platform}[project]
}

type workspace struct {
	projectID, project, repository, id string
	programs                           bool // what the programs in it send
}

func (w workspace) source() string {
	key := "_workspace/" + w.project + "/" + w.repository + "/" + w.id
	if w.programs {
		key += "/programs"
	}
	return key
}

// request is one way to call an operation.
type request struct {
	method, path, body string
	status             int
	// of is the workspace the request names; nil when it names none.
	of *workspace
	// programs: it names those of the workspace too.
	programs bool
	// listed: the answer tells of every workspace the caller sees, unnamed.
	listed bool
}

// doors are the requests of every operation of docs/openapi.yml; the stream has
// a test of its own.
func doors(workspaces []workspace) map[string][]request {
	get := func(path string) request { return request{method: http.MethodGet, path: path, status: http.StatusOK} }
	named := func(path string) []request {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		out := []request{get(path + sep + "source=_service/svc")}
		for i := range workspaces {
			w := &workspaces[i]
			queries := []string{"source=" + url.QueryEscape(w.source())}
			if !w.programs {
				queries = append(queries, "repositoryId="+w.repository+"&workspaceId="+w.id,
					"repositoryId="+w.project+"/"+w.repository+"&workspaceId="+strings.TrimPrefix(w.id, "ws-"))
			}
			for _, q := range queries {
				r := get(path + sep + q)
				r.of = w
				out = append(out, r)
			}
		}
		return append(out, get(path+sep+"repositoryId="+workspaces[0].projectID+"&workspaceId="+workspaces[0].id))
	}
	records := func(conditions, source string, of *workspace) request {
		return request{method: http.MethodPost, path: queryBase + "/records/search", status: http.StatusOK, of: of,
			body: fmt.Sprintf(`{"subscribe":[{"conditions":[%s]}],"source":%q}`, conditions, source)}
	}
	search := []request{records("", "", nil), records("", "_service/svc", nil), records(cond("body", "contains", "secret"), "", nil)}
	for i := range workspaces {
		w := &workspaces[i]
		search = append(search, records("", w.source(), w))
		if !w.programs {
			byID := records(byWorkspace(w.id), "", w)
			byID.programs = true
			search = append(search, byID)
		}
	}
	anyWorkspace := records(`{"field":"resource","key":"qits.workspace.id","op":"exists","value":true}`, "", nil)
	anyWorkspace.listed = true
	search = append(search, anyWorkspace)
	store, sources := get(queryBase+"/store"), get(queryBase+"/sources")
	store.listed, sources.listed = true, true

	const nobodys = "0123456789abcdef0123456789abcdef"
	issue := request{method: http.MethodGet, path: issuesBase + "/" + nobodys, status: http.StatusNotFound}
	return map[string][]request{
		"getTelemetryStore":         {store},
		"listTelemetrySources":      {sources},
		"listTelemetryErrors":       named(queryBase + "/errors"),
		"listTelemetryTraces":       append(named(queryBase+"/traces"), get(queryBase+"/traces")),
		"getTelemetryTrace":         append(named(queryBase+"/traces/"+traceIDA), get(queryBase+"/traces/"+traceIDA)),
		"listSlowSpans":             named(queryBase + "/slow-spans?thresholdMs=1"),
		"searchTelemetryLogs":       append(named(queryBase+"/logs"), get(queryBase+"/logs"), get(queryBase+"/logs?query=secret"), get(queryBase+"/logs?traceId="+traceIDA)),
		"listTelemetryMetrics":      named(queryBase + "/metrics"),
		"listTelemetryMetricSeries": named(queryBase + "/metrics/series?name=jvm.memory.used"),
		"searchTelemetryRecords":    search,
		"listErrorIssues":           {get(issuesBase), get(issuesBase + "?service=svc")},
		"getErrorIssue":             {issue},
		// Who may read may not all dismiss; that has nothing to do with workspaces.
		"dismissErrorIssue": {{method: http.MethodPost, path: issuesBase + "/" + nobodys + "/dismiss"}},
		"getMemoryReport":   {get("/observability/api/memory")},
		"getContainerUsage": {get(usageBase), get(usageBase + "?kind=workspace&id=ws-1")},
		"listMetricRules":   {get(rulesBase)},
		"getMetricRule":     {get(rulesBase + "/00000000-0000-4000-8000-0000000000a1/used")},
		// Who may read may not all send; TestWhoSends has that.
		"exportTelemetry": {{method: http.MethodPost, path: ingestBase + "logs"}},
		"probes":          {get("/observability/q/health/started"), get("/observability/q/openapi")},
		"streamTelemetry": nil, // TestTheStreamKeepsAWorkspaceToItsProject
	}
}

func byWorkspace(id string) string {
	return fmt.Sprintf(`{"field":"resource","key":"qits.workspace.id","op":"exact","value":%q}`, id)
}

func operations(t *testing.T) []string {
	t.Helper()
	var doc struct {
		Paths map[string]map[string]yaml.Node `yaml:"paths"`
	}
	if err := yaml.Unmarshal(docs.OpenAPI, &doc); err != nil {
		t.Fatal(err)
	}
	var out []string
	for path, methods := range doc.Paths {
		for method, node := range methods {
			var op struct {
				ID string `yaml:"operationId"`
			}
			if node.Kind != yaml.MappingNode {
				continue
			}
			if err := node.Decode(&op); err != nil || op.ID == "" {
				t.Fatalf("%s %s has no operationId: %v", method, path, err)
			}
			out = append(out, op.ID)
		}
	}
	return out
}

// seedWorkspace sends one of each signal of w. Its service.name is that of a
// service with a rule, an issue and a memory row, which must all stay as they are.
func seedWorkspace(t *testing.T, env *testkit.Env, w workspace) {
	t.Helper()
	exporter := inWorkspace(t, env, env.URL, w)
	traces := errorTraceRequest("svc", w.repository, w.id, traceIDA, spanIDA)
	logs := logsRequest("svc", w.repository, w.id, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "secret of "+w.id, traceIDA)
	metrics := memoryMetrics("svc", w.repository, w.id, env.Clock.Now(), 9e9)
	if w.programs {
		for _, r := range []*resourcepb.Resource{traces.ResourceSpans[0].Resource, logs.ResourceLogs[0].Resource, metrics.ResourceMetrics[0].Resource} {
			r.Attributes = append(r.Attributes, attr(telemetry.ProgramAttribute, "true"))
		}
	}
	exporter.ingest("traces", pb(traces))
	exporter.ingest("logs", pb(logs))
	for _, a := range metrics.ResourceMetrics[0].Resource.Attributes {
		switch a.Key {
		case telemetry.ProjectIDAttribute:
			a.Value = strBody(w.projectID)
		case telemetry.ProjectAttribute:
			a.Value = strBody(w.project)
		}
	}
	hold(t, env, metrics)
}

// memoryMetrics are a metric with a declaration, which has a rule, and a
// container's memory reading.
func memoryMetrics(service, repo, ws string, at time.Time, value float64) *colmetricspb.ExportMetricsServiceRequest {
	gauge := func(name string) *metricspb.Metric {
		return &metricspb.Metric{Name: name, Unit: "By", Metadata: []*commonpb.KeyValue{attr(telemetry.SeriesLimitKey, "3")},
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
				TimeUnixNano: uint64(at.UnixNano()), Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: value}}}}}}
	}
	res := resource(service, repo, ws)
	res.Attributes = append(res.Attributes, attr("container.id", "c-"+service+ws), attr("service.version", "1"))
	return metricsOf(res, gauge("jvm.memory.used"), gauge("container.memory.peak"))
}

// Every door, for every kind of caller: what a workspace of a project the
// caller may not read has sent changes nothing in any answer, byte for byte.
// An answer to its name is therefore the one from before it was there, that of
// an unknown workspace.
func TestEveryDoorKeepsAWorkspaceToItsProject(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	at := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at)
	exporter := svc(t, env, env.URL, "svc")
	workspaces := []workspace{
		{testkit.ProjectID, testkit.ProjectSlug, "shop", "ws-1", false},
		{testkit.ProjectID, testkit.ProjectSlug, "shop", "ws-1", true},
		{otherProject, "other", "shop", "ws-2", false},
		{otherProject, "other", "shop", "ws-2", true},
		{testkit.PlatformID, "qits", "qits-qits", "ws-3", false},
	}
	table := doors(workspaces)
	for _, id := range operations(t) {
		if _, ok := table[id]; !ok {
			t.Errorf("operation %s of docs/openapi.yml is not in the table: say what it tells of a foreign workspace", id)
		}
	}

	const file = `rules:
  - id: used
    metric: jvm.memory.used
    aggregation: max
    window: 5m
    crit: 1000
`
	if _, err := env.Rules.HandleRelease(ctx, rules.Release{RepositoryID: "00000000-0000-4000-8000-0000000000a1", ProjectID: testkit.ProjectID,
		RepoName: "svc", Version: "1", PackageType: "docker", PackageName: "qits/svc"}, declarations{
		"1|.config/qits/deployments.yml":   {Text: "memory: 1m\n", CommitSHA: "sha"},
		"1|.config/qits/observability.yml": {Text: file, CommitSHA: "sha"},
	}); err != nil {
		t.Fatal(err)
	}
	settle := func() {
		env.IssueAgg.Flush(ctx)
		env.Memory.Flush(ctx)
		env.Rules.FlushPoints(ctx)
		if _, err := env.Rules.EvaluateAll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	exporter.ingest("traces", pb(errorTraceRequest("svc", "", "", traceIDB, spanIDB)))
	exporter.ingest("logs", pb(logsRequest("svc", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "a service's", traceIDB)))
	exporter.ingest("metrics", pb(memoryMetrics("svc", "", "", at, 10)))
	settle()

	all := callers()
	tokens := make([]client, len(all))
	for i, c := range all {
		tokens[i] = as(t, env.URL, env.Idp.MintWith(t, "someone", c.claims, c.roles...))
	}
	before := map[string]string{}
	ask := func(check func(c caller, op string, r request, was, is string)) {
		for i, c := range all {
			for op, requests := range table {
				for _, r := range requests {
					var body []byte
					if r.body != "" {
						body = []byte(r.body)
					}
					got := tokens[i].do(r.method, r.path, "application/json", body, nil)
					if op == "exportTelemetry" {
						got = tokens[i].do(r.method, r.path, protobufCT, []byte{}, nil)
					}
					if r.status != 0 && got.status != r.status {
						t.Fatalf("%s, %s %s: %d %s", c.name, r.method, r.path, got.status, got.raw)
					}
					key := fmt.Sprint(i, r.method, r.path, r.body)
					is := fmt.Sprint(got.status, " ", got.header.Get("ETag"), " ", string(got.raw))
					if check != nil {
						check(c, op, r, before[key], is)
					}
					before[key] = is
				}
			}
		}
	}
	ask(nil)
	for _, w := range workspaces {
		seedWorkspace(t, env, w)
		if err := env.Ring.RecordShed(ctx, telemetry.KindLogs, map[telemetry.Source]int64{{Key: w.source(), ProjectID: w.projectID}: 5}); err != nil {
			t.Fatal(err)
		}
		settle()
		ask(func(c caller, op string, r request, was, is string) {
			shown := c.sees(w.projectID) && (r.listed || r.of != nil && (*r.of == w || r.programs && r.of.id == w.id))
			if shown == (was == is) {
				t.Errorf("%s of %s, for the %s, %s %s: changed %v, want %v\n%.600s", op, w.source(), c.name, r.method, r.path+r.body, was != is, shown, is)
			}
		})
	}
}

func TestTheStreamKeepsAWorkspaceToItsProject(t *testing.T) {
	env := testkit.Start(t)
	w := workspace{testkit.ProjectID, testkit.ProjectSlug, "shop", "ws-1", false}
	for _, c := range callers() {
		t.Run(c.name, func(t *testing.T) {
			end := unique("end")
			s := dialStream(t, env.URL, env.Idp.MintWith(t, "someone", c.claims, c.roles...), env.LiveFeed)
			s.subscribe(groups(group(byWorkspace(w.id)), group(cond("body", "contains", "secret")), group(cond("service", "exact", end))))
			programs := w
			programs.programs = true
			seedWorkspace(t, env, w)
			seedWorkspace(t, env, programs)
			svc(t, env, env.URL, end).ingest("logs", pb(logsRequest(end, "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "end", "")))
			frames := map[any]int{}
			for f := s.must(); f["source"] != "_service/"+end; f = s.must() {
				frames[f["source"]]++
			}
			want := map[any]int{}
			if c.own {
				want = map[any]int{w.source(): 4, programs.source(): 4}
			}
			if !maps.Equal(frames, want) {
				t.Errorf("frames %v, want %v", frames, want)
			}
		})
	}
}

// Which project is the platform's is what qits-projects says, by the slug.
func TestThePlatformsDeskIsTheOneOfTheProjectQits(t *testing.T) {
	env := testkit.Start(t)
	w := workspace{testkit.ProjectID, testkit.ProjectSlug, "shop", "ws-1", false}
	seedWorkspace(t, env, w)
	// Records that say another project were qits do not make it so.
	seedWorkspace(t, env, workspace{otherProject, "qits", "shop", "ws-2", false})
	desk := []string{"qits:agent", "qits:desk", "qits:desk-admin"}
	// As qits-projects does, it takes an id, a slug or a name.
	slugs := map[string]string{testkit.PlatformID: "qits", "qits": "qits", "The platform": "qits", otherProject: "impostor", "impostor": "impostor"}
	with := func(id, slug string) map[string]string {
		m := maps.Clone(slugs)
		m[id] = slug
		return m
	}
	down := errors.New("down")
	for name, tc := range map[string]struct {
		slugs   map[string]string
		project any
		roles   []string
		fail    []error // of each read; the last goes on
		sees    []bool
	}{
		"the platform's":                    {slugs, testkit.PlatformID, desk, nil, []bool{true, true}},
		"of two projects, one the platform": {slugs, []string{otherProject, testkit.PlatformID}, desk, nil, []bool{true}},
		"an agent of the platform":          {slugs, testkit.PlatformID, []string{"qits:agent"}, nil, []bool{false}},
		"desk-admin alone":                  {slugs, testkit.PlatformID, []string{"qits:agent", "qits:desk-admin"}, nil, []bool{false}},
		"of a project only named qits":      {slugs, otherProject, desk, nil, []bool{false, false}},
		"of a slug in other case":           {with(otherProject, "QITS"), otherProject, desk, nil, []bool{false}},
		"of a slug with a space":            {with(otherProject, "qits "), otherProject, desk, nil, []bool{false}},
		"of an unknown project":             {nil, testkit.PlatformID, desk, nil, []bool{false, false}},
		"whose claim is the slug":           {slugs, "qits", desk, nil, []bool{false}},
		"whose claim is the name":           {slugs, "The platform", desk, nil, []bool{false}},
		"whose claim is in upper case":      {with(strings.ToUpper(testkit.PlatformID), "qits"), strings.ToUpper(testkit.PlatformID), desk, nil, []bool{false}},
		"without a claim":                   {nil, nil, desk, []error{down}, []bool{true, true}},
		"whose claim is empty":              {nil, "", desk, []error{down}, []bool{true}},
		"whose claim is an empty list":      {slugs, []string{}, desk, nil, []bool{false}},
		"desk-admin alone, without a claim": {slugs, nil, []string{"qits:agent", "qits:desk-admin"}, nil, []bool{false}},
		"whose claim is every project":      {with("*", "qits"), "*", desk, nil, []bool{false}},
		"qits-projects down":                {slugs, testkit.PlatformID, desk, []error{down}, []bool{false, false}},
		"qits-projects down after a read":   {slugs, testkit.PlatformID, desk, []error{nil, down}, []bool{true, true}},
		"another desk, down after a read":   {slugs, otherProject, desk, []error{nil, down}, []bool{false, false}},
		"qits-projects back after a pause":  {slugs, testkit.PlatformID, desk, []error{down, nil}, []bool{false, true}},
	} {
		t.Run(name, func(t *testing.T) {
			now, reads := time.Now(), 0
			d := depsOf(env)
			d.Now = func() time.Time { return now }
			d.ProjectSlug = func(_ context.Context, id string) (string, error) {
				reads++
				if n := len(tc.fail); n > 0 {
					if err := tc.fail[min(reads, n)-1]; err != nil {
						return "", err
					}
				}
				return tc.slugs[id], nil
			}
			c := as(t, serve(t, d), env.Idp.MintWith(t, "desk", map[string]any{"context_kind": "desk-delivery", "project": tc.project}, tc.roles...))
			for i, sees := range tc.sees {
				for range 2 {
					eq(t, fmt.Sprint("sees, round ", i), find(c.ok(queryBase+"/sources"), "key", w.source(), "sources") != nil, sees)
				}
				now = now.Add(2 * time.Minute)
			}
			if tc.project == nil || tc.project == "" {
				eq(t, "reads", reads, 0)
			}
		})
	}
	t.Run("without qits-projects", func(t *testing.T) {
		c := as(t, serve(t, depsOf(env)), env.Idp.MintWith(t, "desk", map[string]any{"project": testkit.PlatformID}, desk...))
		eq(t, "sees", find(c.ok(queryBase+"/sources"), "key", w.source(), "sources") != nil, false)
	})
}

// While qits-projects is slow, many desks wait for one call, and later ones for
// none; its late answer still counts.
func TestDesksShareOneCallToASlowQitsProjects(t *testing.T) {
	env := testkit.Start(t)
	w := workspace{testkit.ProjectID, testkit.ProjectSlug, "shop", "ws-1", false}
	seedWorkspace(t, env, w)
	var calls atomic.Int32
	answer := make(chan struct{})
	d := depsOf(env)
	d.ProjectSlug = func(context.Context, string) (string, error) {
		calls.Add(1)
		<-answer
		return "qits", nil
	}
	c := as(t, serve(t, d), env.Idp.MintWith(t, "desk", map[string]any{"project": testkit.PlatformID}, "qits:agent", "qits:desk"))
	sees := func() bool { return find(c.ok(queryBase+"/sources"), "key", w.source(), "sources") != nil }
	var all sync.WaitGroup
	for range 8 {
		all.Go(func() {
			if sees() {
				t.Error("a desk nobody confirmed sees every project")
			}
		})
	}
	all.Wait()
	before := time.Now()
	eq(t, "after the first gave up", sees(), false)
	if waited := time.Since(before); waited > time.Second {
		t.Errorf("it waited %s", waited)
	}
	close(answer)
	for end := time.Now().Add(10 * time.Second); !sees(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the late answer was lost")
		}
	}
	eq(t, "calls", calls.Load(), int32(1))
}
