// Package desk tells which project's workspaces a caller may read. It is the
// rule of agent sessions (qits-4739, qits-5058), with the names and the logic
// of internal/desk of qits-workspaces-goservice; change both together.
//
// qits:admin, qits:admin-agent and qits:system read every project, whatever
// context_kind their token has. Every other caller is bound to the project its
// token's project claim names. One desk is not: the platform's delivery desk,
// that of the project PlatformProject (IsPlatform).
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

type platformKey struct{}

// WithPlatform is ctx with the id of the platform's own project, "" when it
// cannot be read.
func WithPlatform(ctx context.Context, projectID string) context.Context {
	return context.WithValue(ctx, platformKey{}, projectID)
}

// IsPlatform tells the platform's delivery desk: qits:desk (qits:desk-admin
// alone is none), bound (Bound), and a token that names the platform's own
// project. While that project is unknown no desk is the platform's.
func IsPlatform(ctx context.Context) bool {
	id, _ := ctx.Value(platformKey{}).(string)
	c := auth.ClaimsFrom(ctx)
	return id != "" && c != nil && c.HasRole(RoleDesk) && Bound(ctx) && claimMatches(c.Raw, "project", id)
}

// Bound tells whether the caller is a desk bound to its project.
func Bound(ctx context.Context) bool {
	return HasAnyRole(ctx, RoleDesk, RoleDeskAdmin) && !Unbound(ctx)
}

// Unbound tells whether the caller holds a role that reads every project. Bind
// every caller this is false for: a role nobody thought of is then bound too.
func Unbound(ctx context.Context) bool { return HasAnyRole(ctx, unbound...) }

// InProject tells whether the caller's token names project in its project
// claim, or is the platform's desk's. An empty project matches nothing.
func InProject(ctx context.Context, project string) bool {
	c := auth.ClaimsFrom(ctx)
	if c == nil || strings.TrimSpace(project) == "" {
		return false
	}
	return claimMatches(c.Raw, "project", project) || IsPlatform(ctx)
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
