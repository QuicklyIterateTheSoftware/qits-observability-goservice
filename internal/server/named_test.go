package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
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

func TestSourcesNameTheirWorkspace(t *testing.T) {
	env := testkit.Start(t)
	c := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	svc(t, env, env.URL, "svc").ingest("traces", pb(okTraceRequest("svc", "", "", traceIDA, spanIDA)))
	inContract(t, env, env.URL, "shop", "ws-1").ingest("traces", pb(okTraceRequest("svc", "shop", "ws-1", traceIDA, spanIDA)))
	program := okTraceRequest("svc", "shop", "ws-1", traceIDB, spanIDB)
	program.ResourceSpans[0].Resource.Attributes = append(program.ResourceSpans[0].Resource.Attributes, attr(telemetry.ProgramAttribute, "true"))
	inContract(t, env, env.URL, "shop", "ws-1").ingest("traces", pb(program))
	// The ingest takes no such record any more; one from before may be there.
	if err := env.Ring.AddSpans(context.Background(), telemetry.DecodeSpans(okTraceRequest("svc", "no name", "ws-2", traceIDA, spanIDA), time.Now().UnixMilli())); err != nil {
		t.Fatal(err)
	}
	v := c.ok(queryBase + "/sources")
	eq(t, "sources", size(v, "sources"), 4)
	for key, want := range map[string][4]any{
		"_service/svc":                           {"svc", nil, nil, nil},
		"_workspace/contract/shop/ws-1":          {"contract/shop/ws-1", nil, "shop", "ws-1"},
		"_workspace/contract/shop/ws-1/programs": {"contract/shop/ws-1/programs", nil, "shop", "ws-1"},
		"_workspace":                             {"_workspace", nil, nil, nil},
	} {
		s := find(v, "key", key, "sources")
		if got := [4]any{at(s, "label"), at(s, "repositoryId"), at(s, "repoName"), at(s, "workspaceId")}; got != want {
			t.Errorf("%s: %v, want %v", key, got, want)
		}
	}
	// What the list says is what the parameters take; they find the daemon's
	// source, and the key that of the programs.
	for query, want := range map[string]string{"repositoryId=contract/shop&workspaceId=ws-1": traceIDA, "source=_workspace/contract/shop/ws-1/programs": traceIDB} {
		eq(t, query, fmt.Sprint(pluck(c.ok(queryBase+"/traces?"+query), "traceId", "traces")), "["+want+"]")
	}
}

func TestSourcesLabelTargets(t *testing.T) {
	const (
		liveID    = "00000000-0000-4000-8000-0000000000d1"
		deletedID = "00000000-0000-4000-8000-0000000000d2"
	)
	env := testkit.Start(t)
	now := time.Now()

	// Seed a non-target service source first; listing sources must not ask nodes-control.
	svc(t, env, env.URL, "svc").ingest("traces", pb(okTraceRequest("svc", "", "", traceIDA, spanIDA)))

	var fail error
	calls := 0
	targetList := []peers.Node{{ID: strings.ToUpper(liveID), Name: "ubuntu-16gb-fsn1-1"}}
	d := depsOf(env)
	d.Now = func() time.Time { return now }
	d.Nodes = func(context.Context) ([]peers.Node, error) {
		calls++
		if fail != nil {
			return nil, fail
		}
		return targetList, nil
	}
	c := as(t, serve(t, d), env.Idp.Mint(t, "operator", "qits:admin"))

	v := c.ok(queryBase + "/sources")
	eq(t, "no target sources asks nobody", calls, 0)
	eq(t, "regular service label", at(find(v, "key", "_service/svc", "sources"), "label"), "svc")

	// Add two target runner buckets: one live, one deleted.
	for _, id := range []string{liveID, deletedID} {
		if err := env.Ring.AddSpans(context.Background(), telemetry.DecodeSpans(okTraceRequest("qits-target-"+id, "", "", traceIDA, spanIDA), now.UnixMilli())); err != nil {
			t.Fatal(err)
		}
	}

	// Outage on first read: falls back to qits-target-<UUID> without failing and pauses retries.
	fail = errors.New("nodes-control down")
	v = c.ok(queryBase + "/sources")
	eq(t, "outage call", calls, 1)
	eq(t, "outage live label", at(find(v, "key", "_service/qits-target-"+liveID, "sources"), "label"), "qits-target-"+liveID)
	eq(t, "outage deleted label", at(find(v, "key", "_service/qits-target-"+deletedID, "sources"), "label"), "qits-target-"+deletedID)
	c.ok(queryBase + "/sources")
	eq(t, "paused during outage", calls, 1)

	// After pause and recovery: live target gets qits-target-<name>, deleted stays qits-target-<UUID>.
	fail = nil
	now = now.Add(time.Minute)
	v = c.ok(queryBase + "/sources")
	eq(t, "recovered call", calls, 2)
	eq(t, "live key stays uuid", at(find(v, "key", "_service/qits-target-"+liveID, "sources"), "key"), "_service/qits-target-"+liveID)
	eq(t, "live target label", at(find(v, "key", "_service/qits-target-"+liveID, "sources"), "label"), "qits-target-ubuntu-16gb-fsn1-1")
	eq(t, "deleted target label", at(find(v, "key", "_service/qits-target-"+deletedID, "sources"), "label"), "qits-target-"+deletedID)

	// Cached within TTL.
	c.ok(queryBase + "/sources")
	eq(t, "cached within ttl", calls, 2)

	// After TTL, a deleted target removed from nodes-control falls back cleanly to its UUID.
	targetList = nil
	now = now.Add(2 * time.Minute)
	v = c.ok(queryBase + "/sources")
	eq(t, "refreshed after ttl", calls, 3)
	eq(t, "removed target falls back", at(find(v, "key", "_service/qits-target-"+liveID, "sources"), "label"), "qits-target-"+liveID)

	// Unconfigured nodes-control (Nodes == nil) falls back cleanly.
	d.Nodes = nil
	c = as(t, serve(t, d), env.Idp.Mint(t, "operator", "qits:admin"))
	v = c.ok(queryBase + "/sources")
	eq(t, "unconfigured label", at(find(v, "key", "_service/qits-target-"+liveID, "sources"), "label"), "qits-target-"+liveID)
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
		{RepositoryID: one, ProjectID: "contract", RepoName: "shop"}, // as the live event has it: the slug
		{RepositoryID: two, ProjectID: testkit.ProjectID, RepoName: "alone"},
		{RepositoryID: three, ProjectID: "other", RepoName: "shop"},
	} {
		rel.Version, rel.PackageType, rel.PackageName = version, "go", "x"
		if _, err := env.Rules.HandleRelease(context.Background(), rel, file); err != nil {
			t.Fatal(err)
		}
	}
	var fail error
	calls, asked := 0, 0
	now := time.Now()
	deps := server.Deps{Auth: env.Idp.Validator(), Rules: env.Rules, Now: func() time.Time { return now }, Projects: func(context.Context) ([]peers.Project, error) {
		calls++
		return []peers.Project{{Slug: "contract", Name: "My Shop"}, {Slug: "other", Name: "Twin"}, {Slug: "third", Name: "twin"}}, fail
	}, ProjectSlug: func(_ context.Context, id string) (string, error) {
		asked++
		return map[string]string{testkit.ProjectID: "contract", other: "other", twin: "third"}[id], fail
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
	eq(t, "calls for the slugs of three ids", asked, 3)
	eq(t, "an id in upper case", size(c.ok(rulesBase+"?project="+strings.ToUpper(other)), "rules"), 1)
	eq(t, "it asks nobody", asked, 3)
	eq(t, "slug", at(c.ok(rulesBase+"?repositoryId=alone"), "rules", 0, "projectSlug"), "contract")
	for path, want := range map[string]string{"/alone/r": "contract/alone", "/" + two + "/r": "contract/alone", "/" + three + "/r": "other/shop",
		"/shop/r?project=other": "other/shop", "/shop/r?project=contract": "contract/shop"} {
		rule := at(c.ok(rulesBase+path), "rule")
		eq(t, path, fmt.Sprint(at(rule, "projectSlug"), "/", at(rule, "repoName")), want)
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
	refused(c, "/alone/none", 404, "no metric rule alone/none")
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

	// Without qits-projects, repository names go on, and so does a project's id
	// once it was seen; only a project held by an unresolved id has no slug.
	fail = errors.New("gone")
	c = open(deps, "qits:agent")
	refused(c, "?project=contract", 503, "try again shortly")
	refused(c, "?project="+other, 503, "try again shortly")
	calls, asked = 0, 0
	eq(t, "the slug at hand", at(c.ok(rulesBase+"?repositoryId="+one), "rules", 0, "projectSlug"), "contract")
	refused(c, "/shop/r", 409, "name the project too: contract, other")
	eq(t, "slugs at hand ask nobody", calls+asked, 0)
	eq(t, "an id without its slug", at(c.ok(rulesBase+"?repositoryId=alone"), "rules", 0, "projectSlug"), nil)
	eq(t, "after a failure it waits", asked, 0)
	now = now.Add(time.Minute)
	c.ok(rulesBase)
	eq(t, "then it asks again", asked, 1)
	fail, now = nil, now.Add(time.Minute)
	eq(t, "it answers again", at(c.ok(rulesBase+"?repositoryId=alone"), "rules", 0, "projectSlug"), "contract")
	fail, now = errors.New("gone"), now.Add(time.Hour)
	eq(t, "an id seen before", size(c.ok(rulesBase+"?project="+testkit.ProjectID), "rules"), 2)
	deps.Projects, deps.ProjectSlug = nil, nil
	c = open(deps, "qits:agent")
	refused(c, "?project=contract", 503, "cannot look up")
	refused(c, "?project="+other, 503, "cannot look up")
	eq(t, "every rule", size(c.ok(rulesBase), "rules"), 3)
}

// A SoftwareRelease names its project by the slug in projectId, by the id when
// qits-release does not know the slug (qits-5086).
func TestRulesOfAProjectAsTheEventNamesIt(t *testing.T) {
	const version = "2026.1224.2216"
	unknown := "00000000-0000-4000-8000-0000000000bf"
	file := declarations{version + "|.config/qits/observability.yml": {CommitSHA: "sha", Text: "rules:\n  - id: r\n    metric: m\n    aggregation: max\n    window: 5m\n    crit: 1\n"}}
	for _, tc := range []struct {
		name, projectID string
		slug            any
		finds           map[string]int
	}{
		{"the slug, as live", "contract", "contract", map[string]int{"contract": 1, "Contract": 1, testkit.ProjectID: 1, unknown: 0}},
		{"the id", testkit.ProjectID, "contract", map[string]int{"contract": 1, "Contract": 1, testkit.ProjectID: 1, unknown: 0}},
		{"an unknown project's id", unknown, nil, map[string]int{"contract": 0, testkit.ProjectID: 0, unknown: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := testkit.Start(t)
			const repo = "01a28455-f090-793a-bab3-49eb163fc950"
			var rel rules.Release
			if err := json.Unmarshal([]byte(`{"repository":"`+repo+`","projectId":"`+tc.projectID+`","repoId":"`+repo+`","repoName":"qits-system-goservice",`+
				`"version":"`+version+`","packageType":"docker","packageName":"qits/qits-system-go","section":"artifacts"}`), &rel); err != nil {
				t.Fatal(err)
			}
			if _, err := env.Rules.HandleRelease(context.Background(), rel, file); err != nil {
				t.Fatal(err)
			}
			c := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:agent"))
			eq(t, "slug in the list", at(c.ok(rulesBase), "rules", 0, "projectSlug"), tc.slug)
			for project, want := range tc.finds {
				eq(t, "?project="+project, size(c.ok(rulesBase+"?project="+project), "rules"), want)
				status := map[int]int{0: http.StatusNotFound, 1: http.StatusOK}[want]
				eq(t, "the rule in "+project, c.get(rulesBase+"/qits-system-goservice/r?project="+project).status, status)
			}
			eq(t, "slug of the rule", at(c.ok(rulesBase+"/qits-system-goservice/r"), "rule", "projectSlug"), tc.slug)
		})
	}
}

// A rule that holds its project's id is found by the slug, or the answer says
// that it cannot tell.
func TestRulesHeldByAnIDWhileItsSlugCannotBeRead(t *testing.T) {
	env := testkit.Start(t)
	file := declarations{"1|.config/qits/observability.yml": {CommitSHA: "sha", Text: "rules:\n  - id: r\n    metric: m\n    aggregation: max\n    window: 5m\n    crit: 1\n"}}
	release := func(repository, project string) {
		t.Helper()
		if _, err := env.Rules.HandleRelease(context.Background(), rules.Release{RepositoryID: repository, ProjectID: project, RepoName: "svc", Version: "1", PackageType: "go", PackageName: "x"}, file); err != nil {
			t.Fatal(err)
		}
	}
	fail, asked := errors.New("gone"), 0
	d := depsOf(env)
	d.Projects = func(context.Context) ([]peers.Project, error) {
		return []peers.Project{{Slug: testkit.ProjectSlug}}, nil
	}
	d.ProjectSlug = func(context.Context, string) (string, error) { asked++; return testkit.ProjectSlug, fail }
	c := as(t, serve(t, d), env.Idp.Mint(t, "operator", "qits:agent"))
	release("00000000-0000-4000-8000-0000000000a1", testkit.ProjectSlug)
	eq(t, "only slugs", size(c.ok(rulesBase+"?project="+testkit.ProjectSlug), "rules"), 1)
	eq(t, "they ask nobody", asked, 0)
	release("00000000-0000-4000-8000-0000000000a2", testkit.ProjectID)
	eq(t, "an unread slug", c.get(rulesBase+"?project="+testkit.ProjectSlug).status, http.StatusServiceUnavailable)
	fail = nil
	eq(t, "both", size(c.ok(rulesBase+"?project="+testkit.ProjectSlug), "rules"), 2)
}
