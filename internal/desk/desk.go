// Package desk tells which project's workspaces a caller may read. It is the
// rule of agent sessions (qits-4739, qits-5058), with the names and the logic
// of internal/desk of qits-workspaces-goservice; change both together.
//
// qits:admin, qits:admin-agent and qits:system read every project, whatever
// context_kind their token has. Every other caller is bound to the project its
// token's project claim names. One desk is not: the platform's delivery desk
// (IsPlatform). Its token names the project PlatformProject, or no project at
// all (qits-5426). Nor is an agent whose token names no project
// (AgentWithoutProject, qits-5427).
package desk

import (
	"context"
	"slices"
	"strings"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
)

// The desk roles, and the roles that are never bound.
const (
	RoleDesk      = "qits:desk"
	RoleDeskAdmin = "qits:desk-admin"
)

var unbound = []string{auth.RoleAdmin, "qits:admin-agent", auth.RoleSystem}

// PlatformProject is the slug of the platform's own project.
const PlatformProject = "qits"

// KindDelivery is the context_kind of a delivery desk's token.
const KindDelivery = "desk-delivery"

// agentKinds are the context_kinds of the agents that need no project claim
// (qits-5427). A token of another kind, or of none, is no agent without it.
var agentKinds = []string{"workspace", "workspace-admin", "project-agent", "named-agent", "refinement", "desk-session"}

type platformKey struct{}

// WithPlatform is ctx with the id of the platform's own project, "" when it
// cannot be read.
func WithPlatform(ctx context.Context, projectID string) context.Context {
	return context.WithValue(ctx, platformKey{}, projectID)
}

// IsPlatform tells the platform's delivery desk: qits:desk (qits:desk-admin
// alone is none), bound (Bound), and a token that names the platform's own
// project, or a delivery token that names none (deliversForAll). While the
// platform's project is unknown, a desk that names a project is not the platform's.
func IsPlatform(ctx context.Context) bool {
	id, _ := ctx.Value(platformKey{}).(string)
	c := auth.ClaimsFrom(ctx)
	return c != nil && c.HasRole(RoleDesk) && Bound(ctx) &&
		(deliversForAll(c.Raw) || id != "" && claimMatches(c.Raw, "project", id))
}

// deliversForAll tells the token of the platform's desk that names no project: it
// has no project claim and its context_kind is KindDelivery.
func deliversForAll(raw string) bool {
	claims, ok := withoutProject(raw)
	return ok && claims["context_kind"] == KindDelivery
}

// withoutProject are the claims of a token that has no project claim: it is
// absent, null or blank. A claim of another type, an empty list too, is a claim.
func withoutProject(raw string) (jwt.MapClaims, bool) {
	claims := jwt.MapClaims{}
	if _, _, err := jwt.NewParser().ParseUnverified(raw, claims); err != nil {
		return nil, false
	}
	return claims, unsaid(claims["project"])
}

// unsaid tells a claim that is absent, null or blank.
func unsaid(claim any) bool {
	text, isText := claim.(string)
	return claim == nil || isText && strings.TrimSpace(text) == ""
}

// oneAgent is false for a token whose claims agent and agent_id name two
// agents: it is nobody's.
func oneAgent(claims jwt.MapClaims) bool {
	if unsaid(claims["agent"]) || unsaid(claims["agent_id"]) {
		return true
	}
	agent, ok := claims["agent"].(string)
	id, isText := claims["agent_id"].(string)
	return ok && isText && strings.EqualFold(strings.TrimSpace(agent), strings.TrimSpace(id))
}

// AgentWithoutProject tells an agent whose token names no project (qits-5427):
// it holds qits:agent, no desk role and no role that is never bound, its
// context_kind is one of agentKinds, and it names one agent at most.
func AgentWithoutProject(ctx context.Context) bool {
	if !HasAnyRole(ctx, auth.RoleAgent) || HasAnyRole(ctx, RoleDesk, RoleDeskAdmin) || Unbound(ctx) {
		return false
	}
	claims, ok := withoutProject(auth.ClaimsFrom(ctx).Raw)
	kind, _ := claims["context_kind"].(string)
	return ok && slices.Contains(agentKinds, kind) && oneAgent(claims)
}

// Bound tells whether the caller is a desk bound to its project.
func Bound(ctx context.Context) bool {
	return HasAnyRole(ctx, RoleDesk, RoleDeskAdmin) && !Unbound(ctx)
}

// Unbound tells whether the caller holds a role that reads every project. Bind
// every caller this is false for: a role nobody thought of is then bound too.
func Unbound(ctx context.Context) bool { return HasAnyRole(ctx, unbound...) }

// InProject tells whether the caller's token names project in its project
// claim, or is the platform's desk's or an agent's that names no project. An
// empty project matches nothing.
func InProject(ctx context.Context, project string) bool {
	c := auth.ClaimsFrom(ctx)
	if c == nil || strings.TrimSpace(project) == "" {
		return false
	}
	return claimMatches(c.Raw, "project", project) || IsPlatform(ctx) || AgentWithoutProject(ctx)
}

// claimMatches tells whether the validated token's claim name is value, or
// holds it.
func claimMatches(raw, name, value string) bool {
	claims := jwt.MapClaims{}
	if _, _, err := jwt.NewParser().ParseUnverified(raw, claims); err != nil {
		return false
	}
	switch v := claims[name].(type) {
	case string:
		return v == value
	case []any:
		return slices.Contains(v, any(value))
	}
	return false
}

// HasAnyRole tells whether the caller holds one of roles.
func HasAnyRole(ctx context.Context, roles ...string) bool {
	c := auth.ClaimsFrom(ctx)
	return c != nil && slices.ContainsFunc(roles, c.HasRole)
}
