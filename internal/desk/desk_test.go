package desk_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"qits.wohlben.eu/qits-observability-goservice/internal/desk"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestTheRule(t *testing.T) {
	const platform, other = "00000000-0000-4000-8000-0000000000c3", "00000000-0000-4000-8000-0000000000d4"
	const agentID = "00000000-0000-4000-8000-0000000000e5"
	idp := testkit.NewIdp(t)
	roles := func(r ...string) []string { return r }
	full := roles("qits:agent", "qits:desk", "qits:desk-admin")
	delivery := func(project any) map[string]any {
		return map[string]any{"context_kind": "desk-delivery", "project": project}
	}
	of := func(project any) map[string]any { return map[string]any{"context_kind": "x", "project": project} }
	for name, c := range map[string]struct {
		claims                                map[string]any
		roles                                 []string
		unbound, bound, platform, inOther, in bool // in: a project that is neither
	}{
		"person":                   {nil, roles("qits:admin"), true, false, false, false, false},
		"admin agent":              {of(other), roles("qits:agent", "qits:admin-agent"), true, false, false, true, false},
		"service":                  {of("*"), roles("qits:system"), true, false, false, false, false},
		"agent":                    {of(other), roles("qits:agent"), false, false, false, true, false},
		"agent of qits":            {of(platform), roles("qits:agent"), false, false, false, false, false},
		"a role nobody thought of": {of(other), roles("qits:agent", "qits:new"), false, false, false, true, false},
		"desk":                     {of(other), roles("qits:agent", "qits:desk", "qits:desk-admin"), false, true, false, true, false},
		"desk of qits":             {of(platform), roles("qits:agent", "qits:desk", "qits:desk-admin"), false, true, true, true, true},
		"desk-admin of qits":       {of(platform), roles("qits:desk-admin"), false, true, false, false, false},
		"desk without a project":   {nil, roles("qits:agent", "qits:desk"), false, true, false, false, false},
		"admin at a desk":          {of(platform), roles("qits:admin", "qits:desk"), true, false, false, false, false},
		"project as a number":      {of(7), roles("qits:agent"), false, false, false, false, false},
		// A delivery token without a project claim is the platform's desk's (qits-5426).
		"no claim":                   {map[string]any{"context_kind": "desk-delivery"}, full, false, true, true, true, true},
		"a null claim":               {delivery(nil), full, false, true, true, true, true},
		"an empty claim":             {delivery(""), full, false, true, true, true, true},
		"a blank claim":              {delivery(" "), full, false, true, true, true, true},
		"an empty list":              {delivery([]string{}), full, false, true, false, false, false},
		"a list of a blank":          {delivery([]string{""}), full, false, true, false, false, false},
		"a number":                   {delivery(0), full, false, true, false, false, false},
		"another project's delivery": {delivery(other), full, false, true, false, true, false},
		"every project":              {delivery("*"), full, false, true, false, false, false},
		"no claim, another kind":     {map[string]any{"context_kind": "desk-session"}, full, false, true, false, false, false},
		"no claim, desk-admin alone": {map[string]any{"context_kind": "desk-delivery"}, roles("qits:agent", "qits:desk-admin"), false, true, false, false, false},
		"no claim, an agent":         {map[string]any{"context_kind": "desk-delivery"}, roles("qits:agent"), false, false, false, false, false},
		"no claim, an admin":         {map[string]any{"context_kind": "desk-delivery"}, roles("qits:admin", "qits:desk"), true, false, false, false, false},
		// An agent without a project claim reads every project (qits-5427).
		"no claim, a work agent":       {map[string]any{"context_kind": "workspace", "agent": agentID, "agent_id": agentID}, roles("qits:agent"), false, false, false, true, true},
		"no claim, a standing agent":   {map[string]any{"context_kind": "project-agent", "agent_id": agentID}, roles("qits:agent"), false, false, false, true, true},
		"no claim, a named agent":      {map[string]any{"context_kind": "named-agent"}, roles("qits:agent"), false, false, false, true, true},
		"no claim, a refinement":       {map[string]any{"context_kind": "refinement"}, roles("qits:agent"), false, false, false, true, true},
		"no claim, a desk session":     {map[string]any{"context_kind": "desk-session"}, roles("qits:agent"), false, false, false, true, true},
		"no claim, a workspace-admin":  {map[string]any{"context_kind": "workspace-admin"}, roles("qits:agent"), false, false, false, true, true},
		"a null claim, a work agent":   {map[string]any{"context_kind": "workspace", "project": nil}, roles("qits:agent"), false, false, false, true, true},
		"a blank claim, a work agent":  {map[string]any{"context_kind": "workspace", "project": " "}, roles("qits:agent"), false, false, false, true, true},
		"every project, a work agent":  {map[string]any{"context_kind": "workspace", "project": "*"}, roles("qits:agent"), false, false, false, false, false},
		"an empty list, a work agent":  {map[string]any{"context_kind": "workspace", "project": []string{}}, roles("qits:agent"), false, false, false, false, false},
		"no claim, a node mirror":      {map[string]any{"context_kind": "node-mirror"}, roles("qits:agent"), false, false, false, false, false},
		"no claim, an agent container": {map[string]any{"context_kind": "agent-container"}, roles("qits:agent"), false, false, false, false, false},
		"no claim, no kind":            {nil, roles("qits:agent"), false, false, false, false, false},
		"no claim, no agent":           {map[string]any{"context_kind": "workspace"}, roles("qits:new"), false, false, false, false, false},
		"no claim, two agents":         {map[string]any{"context_kind": "workspace", "agent": agentID, "agent_id": other}, roles("qits:agent"), false, false, false, false, false},
	} {
		h := idp.Validator().Middleware(c.roles...)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			ctx := desk.WithPlatform(r.Context(), platform)
			got := [5]bool{desk.Unbound(ctx), desk.Bound(ctx), desk.IsPlatform(ctx), desk.InProject(ctx, other), desk.InProject(ctx, "p")}
			if want := [5]bool{c.unbound, c.bound, c.platform, c.inOther, c.in}; got != want {
				t.Errorf("%s: %v, want %v", name, got, want)
			}
			if desk.InProject(ctx, " ") {
				t.Errorf("%s is in a project without a name", name)
			}
			for _, unknown := range []context.Context{r.Context(), desk.WithPlatform(r.Context(), "")} {
				project, named := c.claims["project"]
				unnamed := c.platform && (!named || project == nil || project == "" || project == " ")
				if desk.IsPlatform(unknown) != unnamed {
					t.Errorf("%s is the platform's desk while its project is unknown: %v", name, !unnamed)
				}
			}
		}))
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+idp.MintWith(t, "x", c.claims, c.roles...))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("%s: %d", name, w.Code)
		}
	}
	if ctx := context.Background(); desk.Unbound(ctx) || desk.Bound(ctx) || desk.IsPlatform(desk.WithPlatform(ctx, platform)) || desk.InProject(ctx, other) {
		t.Error("a caller without claims reads something")
	}
}
