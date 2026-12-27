package server_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// unnamed is a workspace whose token names no project (qits-5404).
func unnamed(t *testing.T, env *testkit.Env, base, ref string) client {
	return as(t, base, env.Idp.MintWith(t, "dyn-workspace", map[string]any{"context_kind": "workspace", "workspace": ref}, "qits:agent"))
}

// Both kinds of token make one source of one project, in either order, and its
// project goes on reading it.
func TestAWorkspaceIsTheSameWithoutTheProjectInItsToken(t *testing.T) {
	const key = "_workspace/contract/shop/ws-7"
	env := testkit.Start(t)
	with, without := inContract(t, env, env.URL, "shop", "ws-7"), unnamed(t, env, env.URL, "contract/shop/ws-7")
	reader := func(project string) client {
		return as(t, env.URL, env.Idp.MintWith(t, "desk", map[string]any{"context_kind": "desk-delivery", "project": project}, "qits:agent", "qits:desk"))
	}
	for name, senders := range map[string][]client{"without": {without}, "with, then without": {with, without, with}, "without, then with": {without, with, without}} {
		t.Run(name, func(t *testing.T) {
			env.Reset(t)
			for i, c := range senders {
				// The daemon says its project's id itself; what the token says replaces it.
				c.ingest("logs", pb(export("logs", [3]string{"qits-workspace-godaemon", "shop", "ws-7"})))
				c.ingest("traces", pb(export("traces", [3]string{"qits-workspace-godaemon", "", ""})))
				eq(t, "sources of its project", len(sourceKeys(reader(testkit.ProjectID))), 1)
				v := reader(testkit.ProjectID).ok(queryBase + "/logs?source=" + key)
				eq(t, "logs", size(v, "logs"), i+1)
				eq(t, "project", at(v, "logs", 0, "resourceAttributes", telemetry.ProjectIDAttribute), testkit.ProjectID)
			}
			eq(t, "sources of another project", len(sourceKeys(reader(otherProject))), 0)
		})
	}
}

// projectList is a qits-projects that counts its answers.
type projectList struct {
	calls atomic.Int32
	mu    sync.Mutex
	list  []peers.Project
	fail  error
}

func (p *projectList) set(fail error, list ...peers.Project) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.list, p.fail = list, fail
}

func (p *projectList) read(context.Context) ([]peers.Project, error) {
	p.calls.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.list, p.fail
}

func TestTheProjectOfAWorkspaceIsReadAndKept(t *testing.T) {
	env := testkit.Start(t)
	contract, down := peers.Project{Slug: "contract", ID: testkit.ProjectID}, errors.New("down")
	now := time.Now()
	start := func(p *projectList) string {
		d := depsOf(env)
		d.Now, d.Projects = func() time.Time { return now }, p.read
		return serve(t, d)
	}
	send := func(what string, c client, status int) {
		t.Helper()
		for range 3 {
			eq(t, what, c.post(ingestBase+"logs", protobufCT, pb(export("logs", [3]string{"d"}))).status, status)
		}
	}

	p := &projectList{}
	base := start(p)
	known, other := unnamed(t, env, base, "contract/shop/ws-7"), unnamed(t, env, base, "other/shop/ws-8")
	p.set(down)
	send("never seen, qits-projects down", known, http.StatusServiceUnavailable)
	send("another one", other, http.StatusServiceUnavailable)
	eq(t, "calls in the pause", p.calls.Load(), int32(1))
	send("with the claim it asks nobody", inContract(t, env, base, "shop", "ws-7"), http.StatusOK)
	eq(t, "calls", p.calls.Load(), int32(1))

	p.set(nil, contract)
	now = now.Add(31 * time.Second)
	send("after the pause", known, http.StatusOK)
	eq(t, "calls", p.calls.Load(), int32(2))
	send("unknown", other, http.StatusForbidden)
	eq(t, "calls for an unknown one", p.calls.Load(), int32(3))

	p.set(down)
	now = now.Add(time.Hour)
	send("seen before, qits-projects down", known, http.StatusOK)
	eq(t, "calls", p.calls.Load(), int32(4))
	send("unknown before, qits-projects down", other, http.StatusServiceUnavailable)
	eq(t, "calls", p.calls.Load(), int32(4))

	p.set(nil, contract, peers.Project{Slug: "other", ID: otherProject})
	now = now.Add(time.Minute)
	send("a new project", other, http.StatusOK)
	send("beside it", known, http.StatusOK)
	eq(t, "calls", p.calls.Load(), int32(5))

	// An answer without an id is no project, never a source that nobody reads.
	p.set(nil, peers.Project{Slug: "contract"})
	now = now.Add(time.Hour)
	send("no id", known, http.StatusForbidden)

	// Without qits-projects nothing is known.
	send("no qits-projects", unnamed(t, env, serve(t, depsOf(env)), "contract/shop/ws-7"), http.StatusServiceUnavailable)
}

// While qits-projects hangs, many requests wait for one call and not for long,
// later ones not at all; its late answer still counts.
func TestWorkspacesShareOneCallToASlowQitsProjects(t *testing.T) {
	env := testkit.Start(t)
	var calls atomic.Int32
	answer := make(chan struct{})
	d := depsOf(env)
	d.Projects = func(context.Context) ([]peers.Project, error) {
		calls.Add(1)
		<-answer
		return []peers.Project{{Slug: "contract", ID: testkit.ProjectID}}, nil
	}
	// The desk's own question goes on.
	d.ProjectSlug = func(context.Context, string) (string, error) { return "qits", nil }
	base := serve(t, d)
	c := unnamed(t, env, base, "contract/shop/ws-7")
	status := func() int {
		return c.post(ingestBase+"logs", protobufCT, pb(export("logs", [3]string{"d"}))).status
	}
	begun := time.Now()
	var all sync.WaitGroup
	for range 8 {
		all.Go(func() {
			if got := status(); got != http.StatusServiceUnavailable {
				t.Errorf("status %d", got)
			}
		})
	}
	all.Wait()
	if waited := time.Since(begun); waited > 5*time.Second {
		t.Errorf("they waited %s", waited)
	}
	begun = time.Now()
	eq(t, "after the first gave up", status(), http.StatusServiceUnavailable)
	if waited := time.Since(begun); waited > time.Second {
		t.Errorf("it waited %s", waited)
	}
	seedWorkspace(t, env, workspace{otherProject, "other", "shop", "ws-1", false})
	desk := as(t, base, env.Idp.MintWith(t, "desk", map[string]any{"project": testkit.PlatformID}, "qits:agent", "qits:desk"))
	eq(t, "the platform's desk reads", len(sourceKeys(desk)), 1)
	close(answer)
	for end := time.Now().Add(10 * time.Second); status() != http.StatusOK; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the late answer was lost")
		}
	}
	eq(t, "calls", calls.Load(), int32(1))
}
