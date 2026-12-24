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
	idp := testkit.NewIdp(t)
	roles := func(r ...string) []string { return r }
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
				if desk.IsPlatform(unknown) {
					t.Errorf("%s is the platform's desk while its project is unknown", name)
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
