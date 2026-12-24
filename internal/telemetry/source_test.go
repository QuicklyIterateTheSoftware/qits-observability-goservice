package telemetry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

func workspaceAttrs(projectID, project, repository, workspace string) map[string]string {
	return map[string]string{
		"service.name": "svc", "qits.project.id": projectID, "qits.project.slug": project,
		"qits.repository.name": repository, "qits.workspace.id": workspace,
	}
}

func programAttrs(mark string, attrs map[string]string) map[string]string {
	attrs["qits.workspace.program"] = mark
	return attrs
}

func TestSourceOf(t *testing.T) {
	const nobodys = telemetry.WorkspaceKey
	long := strings.Repeat("a", 129)
	for name, c := range map[string]struct {
		attrs   map[string]string
		key     string
		project string
	}{
		"a workspace wins over the service": {workspaceAttrs(projectA, "proj", "repo", "ws-1"), "_workspace/proj/repo/ws-1", projectA},
		"trimmed":                           {workspaceAttrs(" "+projectA+" ", " proj ", " repo ", " ws-1 "), "_workspace/proj/repo/ws-1", projectA},
		"the id in upper case":              {workspaceAttrs(strings.ToUpper(projectA), "proj", "repo", "ws-1"), "_workspace/proj/repo/ws-1", projectA},
		"every character a claim may hold":  {workspaceAttrs(projectA, "a.b_c", "R.e:p@o+1-_", "ws-1"), "_workspace/a.b_c/R.e:p@o+1-_/ws-1", projectA},
		"a program":                         {programAttrs("true", workspaceAttrs(projectA, "proj", "repo", "ws-1")), "_workspace/proj/repo/ws-1/programs", projectA},
		"no program":                        {programAttrs("false", workspaceAttrs(projectA, "proj", "repo", "ws-1")), "_workspace/proj/repo/ws-1", projectA},
		"a program in upper case":           {programAttrs("TRUE", workspaceAttrs(projectA, "proj", "repo", "ws-1")), "_workspace/proj/repo/ws-1", projectA},
		"a blank program":                   {programAttrs("", workspaceAttrs(projectA, "proj", "repo", "ws-1")), "_workspace/proj/repo/ws-1", projectA},
		"a program of no project":           {programAttrs("true", workspaceAttrs("", "proj", "repo", "ws-1")), nobodys, ""},
		"a program of no workspace":         {programAttrs("true", map[string]string{"service.name": "svc"}), nobodys, ""},
		"a workspace called programs":       {workspaceAttrs(projectA, "proj", "repo", "ws-1/programs"), nobodys, ""},
		"no project id":                     {workspaceAttrs("", "proj", "repo", "ws-1"), nobodys, ""},
		"a project id that is a slug":       {workspaceAttrs("proj", "proj", "repo", "ws-1"), nobodys, ""},
		"every project":                     {workspaceAttrs("*", "proj", "repo", "ws-1"), nobodys, ""},
		"the nil project id":                {workspaceAttrs("00000000-0000-0000-0000-000000000000", "proj", "repo", "ws-1"), nobodys, ""},
		"no slug":                           {workspaceAttrs(projectA, "", "repo", "ws-1"), nobodys, ""},
		"no repository":                     {workspaceAttrs(projectA, "proj", "", "ws-1"), nobodys, ""},
		"no workspace, but the attribute":   {workspaceAttrs(projectA, "proj", "repo", ""), nobodys, ""},
		"a bare workspace id":               {workspaceAttrs(projectA, "proj", "repo", "1"), nobodys, ""},
		"a slash in the slug":               {workspaceAttrs(projectA, "other/repo", "ws-1", "ws-1"), nobodys, ""},
		"a slash in the repository":         {workspaceAttrs(projectA, "proj", "a/b", "ws-1"), nobodys, ""},
		"a slash in the workspace":          {workspaceAttrs(projectA, "proj", "repo", "ws-1/ws-2"), nobodys, ""},
		"a space in the repository":         {workspaceAttrs(projectA, "proj", "a b", "ws-1"), nobodys, ""},
		"an umlaut in the slug":             {workspaceAttrs(projectA, "prüf", "repo", "ws-1"), nobodys, ""},
		"a line break in the slug":          {workspaceAttrs(projectA, "a\nb", "repo", "ws-1"), nobodys, ""},
		"a name too long":                   {workspaceAttrs(projectA, "proj", long, "ws-1"), nobodys, ""},
		"the attributes of before qits-5124": {map[string]string{"service.name": "svc", "qits.repository.id": projectB,
			"qits.workspace.id": "wt"}, nobodys, ""},
		"no workspace attribute":     {map[string]string{"service.name": "qits-ci", "qits.repository.name": "repo"}, "_service/qits-ci", ""},
		"a service":                  {map[string]string{"service.name": "qits-ci"}, "_service/qits-ci", ""},
		"a service named like a key": {map[string]string{"service.name": "_workspace/proj/repo/ws-1"}, "_service/_workspace/proj/repo/ws-1", ""},
		"a blank service":            {map[string]string{"service.name": " "}, telemetry.UnscopedKey, ""},
		"nothing":                    {nil, telemetry.UnscopedKey, ""},
	} {
		if got := telemetry.SourceOf(c.attrs); got != (telemetry.Source{Key: c.key, ProjectID: c.project}) {
			t.Errorf("%s: %+v, want %q of %q", name, got, c.key, c.project)
		}
		if got := telemetry.KeyFor(c.attrs); got != c.key {
			t.Errorf("%s: KeyFor = %q", name, got)
		}
	}
	if a, b := telemetry.WorkspaceSource("proj/repo/ws-1", projectA), telemetry.SourceOf(workspaceAttrs(projectA, "proj", "repo", "ws-1")); a != b {
		t.Errorf("a token's claims and the attributes name different sources: %+v, %+v", a, b)
	}
	if got := telemetry.WorkspaceSource("proj/repo/ws-1/programs", projectA); got != (telemetry.Source{Key: nobodys}) {
		t.Errorf("a token that names a source of programs is %+v", got)
	}
	for key, want := range map[string]bool{
		"_workspace/proj/repo/ws-1/programs": true,
		"_workspace/proj/repo/ws-1":          true, telemetry.WorkspaceKey: true, "repo/wt": true, "odd": true, "": true,
		"_service/qits-ci": false, telemetry.UnscopedKey: false,
	} {
		if got := telemetry.IsWorkspaceSource(key); got != want {
			t.Errorf("IsWorkspaceSource(%q) = %v", key, got)
		}
	}
}

func inProject(id string) telemetry.Scope {
	return telemetry.WorkspacesIn(func(projectID string) bool { return projectID == id })
}

func TestScopeSees(t *testing.T) {
	ofA := telemetry.Source{Key: "_workspace/proj/repo/ws-1", ProjectID: projectA}
	unknown := telemetry.Source{Key: telemetry.WorkspaceKey}
	service := telemetry.Source{Key: "_service/svc"}
	anything := telemetry.WorkspacesIn(func(string) bool { return true })
	for name, c := range map[string]struct {
		scope telemetry.Scope
		want  [3]bool // of A, of no known project, a service's
	}{
		"all": {telemetry.AllWorkspaces(), [3]bool{true, true, true}}, "none": {telemetry.NoWorkspaces(), [3]bool{false, false, true}},
		"zero": {telemetry.Scope{}, [3]bool{false, false, true}}, "A": {inProject(projectA), [3]bool{true, false, true}},
		"B": {inProject(projectB), [3]bool{false, false, true}}, "blank project": {anything, [3]bool{true, false, true}},
	} {
		if got := [3]bool{c.scope.Sees(ofA), c.scope.Sees(unknown), c.scope.Sees(service)}; got != c.want {
			t.Errorf("%s sees %v, want %v", name, got, c.want)
		}
	}
}

func TestAWorkspaceIsFoundByItsReadableNames(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	ctx := context.Background()
	for _, attrs := range []map[string]string{
		workspaceAttrs(projectA, "proj", "repo", "ws-1"), workspaceAttrs(projectB, "other", "repo", "ws-2"),
		{"service.name": "svc"},
	} {
		f.logs(t, qLog("", "svc", telemetry.KeyFor(attrs), 9, 1, attrs, 1))
	}
	const one, two = "_workspace/proj/repo/ws-1", "_workspace/other/repo/ws-2"
	for _, c := range []struct {
		scope telemetry.Scope
		b     telemetry.Bucket
		want  string // "" finds nothing
	}{
		{telemetry.AllWorkspaces(), telemetry.Bucket{Repository: "repo", Workspace: "ws-1"}, one},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Repository: " repo ", Workspace: " 1 "}, one},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Repository: "proj/repo", Workspace: "1"}, one},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Repository: "other/repo", Workspace: "ws-2"}, two},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Repository: "other/repo", Workspace: "ws-1"}, ""},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Repository: projectB, Workspace: "ws-1"}, ""},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Repository: "repo"}, ""},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Workspace: "ws-1"}, ""},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Source: one, Repository: "repo", Workspace: "ws-2"}, one},
		{telemetry.AllWorkspaces(), telemetry.Bucket{Source: "_service/svc"}, "_service/svc"},
		{inProject(projectA), telemetry.Bucket{Repository: "repo", Workspace: "ws-1"}, one},
		{inProject(projectA), telemetry.Bucket{Repository: "repo", Workspace: "ws-2"}, ""},
		{inProject(projectA), telemetry.Bucket{Source: two}, ""},
		{telemetry.NoWorkspaces(), telemetry.Bucket{Source: one}, ""},
		{telemetry.AllWorkspaces(), telemetry.Bucket{}, "_service/svc"},
	} {
		page, err := f.query.SearchLogsIn(ctx, c.scope, c.b, "", nil, "", nil, "", "", 10)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		for _, l := range page.Items {
			got += l.Body
		}
		if got != c.want {
			t.Errorf("%+v finds %q, want %q", c.b, got, c.want)
		}
	}
}

func TestASourceOfTwoProjectsIsNobodys(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	ctx := context.Background()
	log := func(project string) {
		t.Helper()
		f.logs(t, qLog("", "svc", "b", 9, 1, workspaceAttrs(project, "proj", "repo", "ws-1"), 1))
	}
	seenBy := func(s telemetry.Scope) int {
		t.Helper()
		got, err := f.query.Sources(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		return len(got)
	}
	log(projectA)
	log(projectA)
	if seenBy(inProject(projectA)) != 1 || seenBy(inProject(projectB)) != 0 {
		t.Fatal("a workspace belongs to the project its records name")
	}
	log(projectB)
	log(projectA)
	if seenBy(inProject(projectA)) != 0 || seenBy(inProject(projectB)) != 0 || seenBy(telemetry.AllWorkspaces()) != 1 {
		t.Fatal("a workspace whose records name two projects is shown to a bound caller")
	}
	// Another process, with an empty cache, does not give it back.
	again := newRingOn(f)
	if err := again.AddLogs(ctx, []telemetry.StoredLog{qLog("", "svc", "b", 9, 1, workspaceAttrs(projectA, "proj", "repo", "ws-1"), 1)}); err != nil {
		t.Fatal(err)
	}
	if seenBy(inProject(projectA)) != 0 {
		t.Fatal("a restart gave the workspace back to a project")
	}
}

func TestSourcesStoredBeforeTheProjectColumn(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	ctx := context.Background()
	const old = projectB + "/ws-1"
	f.logs(t, qLog("", "svc", "b", 9, 1, map[string]string{"service.name": "svc"}, 1))
	f.exec(t, `INSERT INTO telemetry_ring_state (source, kind, partition_key, segment_bytes, segment_counts, is_workspace, last_seen_at, created_at)
	           VALUES ('`+old+`', 'logs', 's_old', '{0}', '{0}', true, '2020-01-01', '2020-01-01')`)
	if got, err := f.query.Sources(ctx, inProject(projectB)); err != nil || len(got) != 1 || got[0].Key != "_service/svc" {
		t.Errorf("a bound caller sees %+v %v", got, err)
	}
	if got, err := f.query.Sources(ctx, telemetry.AllWorkspaces()); err != nil || len(got) != 2 {
		t.Errorf("an unbound caller sees %+v %v", got, err)
	}
	page, err := f.query.SearchLogsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Repository: projectB, Workspace: "ws-1"}, "", nil, "", nil, "", "", 10)
	if err != nil || len(page.Items) != 0 {
		t.Errorf("an old id finds %+v %v", page, err)
	}
	if dropped, err := f.ring.CleanupIdleWorkspaces(ctx); err != nil || !reflect.DeepEqual(dropped, []string{old}) {
		t.Errorf("idle: %v %v", dropped, err)
	}
}

func newRingOn(f *queryFixture) *telemetry.RingStore {
	cfg := f.ring.Config()
	return telemetry.NewRingStore(f.pool, cfg)
}

func TestLogsAndErrorsDoNotNameAWorkspace(t *testing.T) {
	var out bytes.Buffer
	f := newQueryFixture(t, telemetry.RingConfig{MaxMetricSeries: 1, Log: slog.New(slog.NewTextHandler(&out, nil))})
	attrs := workspaceAttrs(projectA, "secretproj", "secretrepo", "ws-77")
	key := telemetry.SourceOf(attrs)
	point := func(name string, res map[string]string) telemetry.MetricPoint {
		p := qPoint(name, map[string]string{"n": name}, res, 1)
		p.Metadata = map[string]string{telemetry.SeriesLimitKey: "secretvalue"}
		return p
	}
	secret := func(what, text string) {
		t.Helper()
		if strings.Contains(text, "secret") || strings.Contains(text, "ws-77") || strings.Contains(text, "s_") {
			t.Errorf("%s names the workspace: %s", what, text)
		}
	}
	f.metrics(t, point("secretone", attrs), point("secrettwo", attrs))
	secret("the log", out.String())
	f.metrics(t, point("one", map[string]string{"service.name": "svc"}), point("two", map[string]string{"service.name": "svc"}))
	if !strings.Contains(out.String(), "_service/svc") {
		t.Errorf("a service's warnings are gone: %s", out.String())
	}

	dead, cancel := context.WithCancel(context.Background())
	cancel()
	f.exec(t, `DROP TABLE telemetry_ring_state`)
	for name, call := range map[string]func(context.Context) error{
		"AddSpans": func(ctx context.Context) error {
			return newRingOn(f).AddSpans(ctx, []telemetry.StoredSpan{qSpan("t", "s", "", "n", "svc", 1, 1, attrs, 1)})
		},
		"AddLogs": func(ctx context.Context) error {
			return f.ring.AddLogs(ctx, []telemetry.StoredLog{qLog("", "svc", "b", 9, 1, attrs, 1)})
		},
		"AddMetrics": func(ctx context.Context) error {
			return f.ring.AddMetrics(ctx, []telemetry.MetricPoint{point("m", attrs)})
		},
		"RecordShed": func(ctx context.Context) error {
			return newRingOn(f).RecordShed(ctx, telemetry.KindLogs, map[telemetry.Source]int64{key: 1})
		},
		"DropSource": func(ctx context.Context) error { return f.ring.DropSource(ctx, key.Key, "") },
	} {
		if err := call(context.Background()); err == nil {
			t.Errorf("%s without the state table succeeded", name)
		} else {
			secret(name, err.Error())
			if !strings.Contains(err.Error(), "SQLSTATE 42P01") {
				t.Errorf("%s does not say what failed: %v", name, err)
			}
		}
		if err := call(dead); !errors.Is(err, context.Canceled) {
			t.Errorf("%s hides its cause: %v", name, err)
		}
	}
}

func TestRecordSearchFindsWorkspacesOnlyWhenAsked(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	f.logs(t,
		qLog("", "svc", "service", 9, 100, map[string]string{"service.name": "svc"}, 100),
		qLog("", "svc", "ofA", 9, 2, workspaceAttrs(projectA, "proj", "repo", "ws-1"), 20),
		qLog("", "svc", "ofB", 9, 1, workspaceAttrs(projectB, "other", "repo", "ws-2"), 10))
	const (
		all    = `{"conditions":[]}`
		ws1    = `{"conditions":[{"field":"resource","key":"qits.workspace.id","op":"exact","value":"ws-1"}]}`
		ws2    = `{"conditions":[{"field":"resource","key":"qits.workspace.id","op":"exact","value":"ws-2"}]}`
		anyWS  = `{"conditions":[{"field":"resource","key":"qits.workspace.id","op":"exists","value":true}]}`
		noWS   = `{"conditions":[{"field":"resource","key":"qits.workspace.id","op":"exists","value":false}]}`
		byName = `{"conditions":[{"field":"body","op":"contains","value":"of"}]}`
	)
	for _, c := range []struct {
		name, groups, source string
		scope                telemetry.Scope
		want                 string
		since                int64 // the oldest record the caller sees where the search looked
	}{
		{"everything", all, "", telemetry.AllWorkspaces(), "service", 100},
		{"by the body", byName, "", telemetry.AllWorkspaces(), "", 100},
		{"by the workspace", ws1, "", telemetry.AllWorkspaces(), "ofA", 10},
		{"every workspace", anyWS, "", telemetry.AllWorkspaces(), "ofB ofA", 10},
		{"every workspace of A", anyWS, "", inProject(projectA), "ofA", 20},
		{"no workspace", noWS, "", telemetry.AllWorkspaces(), "service", 100},
		{"everything or one workspace", all + "," + ws1, "", telemetry.AllWorkspaces(), "ofA service", 10},
		{"another project's", ws2, "", inProject(projectA), "", 20},
		{"by the source", all, "_workspace/proj/repo/ws-1", telemetry.AllWorkspaces(), "ofA", 20},
		{"by another project's source", all, "_workspace/other/repo/ws-2", inProject(projectA), "", 0},
	} {
		filter, err := telemetry.ParseFilterGroups(json.RawMessage("[" + c.groups + "]"))
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		res, err := f.query.SearchRecords(context.Background(), c.scope, filter, c.source, nil, f.clk.now, 10)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range res.Records {
			b, _ := json.Marshal(r)
			for _, body := range []string{"service", "ofA", "ofB"} {
				if strings.Contains(string(b), `"body":"`+body+`"`) {
					got = append(got, body)
				}
			}
		}
		if strings.Join(got, " ") != c.want {
			t.Errorf("%s finds %q, want %q", c.name, got, c.want)
		}
		since := int64(0)
		if res.BufferedSince != nil {
			since = res.BufferedSince.UnixMilli()
		}
		if since != c.since {
			t.Errorf("%s: bufferedSince %d, want %d", c.name, since, c.since)
		}
	}
}
