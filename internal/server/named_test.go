package server_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestBucketMustBeNamed(t *testing.T) {
	env := testkit.Start(t)
	c := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:agent"))
	for _, path := range []string{"/errors", "/slow-spans", "/metrics", "/metrics/series"} {
		for query, want := range map[string]string{"": "name the bucket", "?repositoryId=r": "go together", "?workspaceId=w": "go together", "?source=+": "name the bucket"} {
			r := c.get(queryBase + path + query)
			eq(t, path+query, r.status, http.StatusBadRequest)
			if !strings.Contains(string(r.raw), want) {
				t.Errorf("%s%s: %s", path, query, r.raw)
			}
		}
		eq(t, path, c.get(queryBase+path+"?name=m&repositoryId=r&workspaceId=w").status, http.StatusOK)
	}
}

func TestSourcesNameTheirRepository(t *testing.T) {
	const known, unknown = "00000000-0000-4000-8000-0000000000a1", "00000000-0000-4000-8000-0000000000a2"
	env := testkit.Start(t)
	if _, err := env.Rules.HandleRelease(context.Background(), rules.Release{RepositoryID: known, ProjectID: testkit.ProjectID, RepoName: "shop",
		Version: "2026.1222.100000", PackageType: "go", PackageName: "x"}, declarations{}); err != nil {
		t.Fatal(err)
	}
	c := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:agent"))
	c.ingest("traces", pb(okTraceRequest("svc", "", "", traceIDA, spanIDA)))
	c.ingest("traces", pb(okTraceRequest("svc", known, "one", traceIDA, spanIDA)))
	c.ingest("traces", pb(okTraceRequest("svc", known, "two", traceIDA, spanIDA)))
	c.ingest("traces", pb(okTraceRequest("svc", unknown, "one", traceIDA, spanIDA)))
	names := func(c client, want map[string]any) {
		t.Helper()
		v := c.ok(queryBase + "/sources")
		eq(t, "sources", size(v, "sources"), len(want))
		for key, name := range want {
			eq(t, key, at(find(v, "key", key, "sources"), "repoName"), name)
		}
	}
	// A bucket of no workspace, or of a repository without a loaded release, has no name.
	names(c, map[string]any{"_service/svc": nil, known + "/one": "shop", known + "/two": "shop", unknown + "/one": nil})
	eq(t, "the id stays", at(find(c.ok(queryBase+"/sources"), "key", known+"/one", "sources"), "repositoryId"), known)

	// Without the rule store the list goes on without names.
	d := depsOf(env)
	d.Rules = nil
	names(as(t, serve(t, d), env.Idp.Mint(t, "operator", "qits:agent")),
		map[string]any{"_service/svc": nil, known + "/one": nil, known + "/two": nil, unknown + "/one": nil})
	_, err := env.Pool.Exec(context.Background(), "DROP TABLE metric_rule_source CASCADE")
	if err != nil {
		t.Fatal(err)
	}
	r := c.get(queryBase + "/sources")
	eq(t, "without the table", r.status, http.StatusInternalServerError)
	if !strings.Contains(string(r.raw), "failed listing sources") {
		t.Errorf("without the table: %s", r.raw)
	}
}

func TestRulesByName(t *testing.T) {
	const (
		one, two, three = "00000000-0000-4000-8000-0000000000a1", "00000000-0000-4000-8000-0000000000a2", "00000000-0000-4000-8000-0000000000a3"
		other           = "00000000-0000-4000-8000-0000000000b2"
		twin            = "00000000-0000-4000-8000-0000000000b3"
		version         = "2026.1222.100000"
	)
	env := testkit.Start(t)
	file := declarations{version + "|.config/qits/observability.yml": {CommitSHA: "sha", Text: "rules:\n  - id: r\n    metric: m\n    aggregation: max\n    window: 5m\n    crit: 1\n"}}
	for _, rel := range []rules.Release{
		{RepositoryID: one, ProjectID: testkit.ProjectID, RepoName: "shop"},
		{RepositoryID: two, ProjectID: testkit.ProjectID, RepoName: "alone"},
		{RepositoryID: three, ProjectID: other, RepoName: "shop"},
	} {
		rel.Version, rel.PackageType, rel.PackageName = version, "go", "x"
		if _, err := env.Rules.HandleRelease(context.Background(), rel, file); err != nil {
			t.Fatal(err)
		}
	}
	var fail error
	calls := 0
	now := time.Now()
	deps := server.Deps{Auth: env.Idp.Validator(), Rules: env.Rules, Now: func() time.Time { return now }, Projects: func(context.Context) ([]peers.Project, error) {
		calls++
		return []peers.Project{{ID: testkit.ProjectID, Slug: "contract", Name: "My Shop"}, {ID: other, Slug: "other", Name: "Twin"}, {ID: twin, Slug: "third", Name: "twin"}}, fail
	}}
	open := func(d server.Deps, roles ...string) client {
		return as(t, serve(t, d), env.Idp.Mint(t, "operator", roles...))
	}
	c := open(deps, "qits:agent")
	for path, want := range map[string]int{"": 3, "?project=contract": 2, "?project=CONTRACT": 2, "?project=my+shop": 2, "?project=" + testkit.ProjectID: 2,
		"?project=" + twin: 0, "?repositoryId=alone": 1, "?repositoryId=" + two: 1, "?project=other&repositoryId=shop": 1, "?project=" + other + "&repositoryId=" + three: 1} {
		eq(t, path, size(c.ok(rulesBase+path), "rules"), want)
	}
	eq(t, "calls for the project list", calls, 1)
	eq(t, "slug", at(c.ok(rulesBase+"?repositoryId=alone"), "rules", 0, "projectSlug"), "contract")
	for path, want := range map[string]string{"/alone/r": two, "/" + two + "/r": two, "/shop/r?project=other": three, "/shop/r?project=contract": one} {
		eq(t, path, at(c.ok(rulesBase+path), "rule", "repositoryId"), want)
	}
	refused := func(c client, path string, status int, says string) {
		t.Helper()
		r := c.get(rulesBase + path)
		eq(t, path, r.status, status)
		if !strings.Contains(string(r.raw), says) {
			t.Errorf("%s: %s", path, r.raw)
		}
	}
	refused(c, "?repositoryId=shop", 409, "name the project too: contract, other")
	refused(c, "/shop/r", 409, "name the project too: contract, other")
	refused(c, "?project=twin", 409, "by its slug: other, third")
	refused(c, "/alone/r?project=twin", 409, "by its slug")
	refused(c, "?repositoryId=nobody", 404, "is named nobody")
	refused(c, "?repositoryId=alone&project=other", 404, "is named alone")
	refused(c, "/a%2Fb/r", 404, "no such repository")
	refused(c, "/alone/none", 404, "no metric rule")
	calls = 0
	refused(c, "?project=nobody", 404, "no project nobody")
	eq(t, "an unknown project reads the list again", calls, 1)
	refused(c, "?project=a%2Fb", 404, "no such project")
	eq(t, "what is no name asks nobody", calls, 1)

	// Without the right, a name is refused as an id is.
	none := open(deps, "qits:nothing")
	for _, path := range []string{"?project=contract", "?repositoryId=shop", "/shop/r", "/" + one + "/r"} {
		refused(none, path, 403, "")
	}

	// Without qits-projects, ids and repository names go on, and the slug is null.
	fail, calls = errors.New("gone"), 0
	c = open(deps, "qits:agent")
	refused(c, "?project=contract", 503, "try again shortly")
	eq(t, "rules without slugs", at(c.ok(rulesBase+"?repositoryId=alone"), "rules", 0, "projectSlug"), nil)
	refused(c, "/shop/r", 409, testkit.ProjectID)
	eq(t, "after a failure it waits", calls, 1)
	now = now.Add(time.Minute)
	c.ok(rulesBase)
	eq(t, "then it asks again", calls, 2)
	deps.Projects = nil
	c = open(deps, "qits:agent")
	refused(c, "?project=contract", 503, "give its id")
	eq(t, "by the id", size(c.ok(rulesBase+"?project="+other), "rules"), 1)
}
