package server

import (
	"context"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/desk"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
)

const (
	// projectsKept is how long the project list is kept. A project it does not
	// hold is asked for again.
	projectsKept = time.Minute
	// projectsPause is how long an answer goes without slugs after
	// qits-projects did not answer.
	projectsPause = 30 * time.Second
	// slugWait is how long an answer waits for slugs.
	slugWait = 2 * time.Second
)

var (
	uuidForm = regexp.MustCompile(`^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)
	// A project's name may hold spaces; a repository's name may not.
	projectForm    = regexp.MustCompile(`^[\pL\pN][\pL\pN ._-]{0,99}$`)
	repositoryForm = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

// names turns the readable ids of a request into what the rules are stored
// with, before anything is read. A repository's id passes as it is and costs no
// call. A rule holds its project as the release named it, by the slug or by the
// id (qits-5086), so a project is looked for by both.
type names struct {
	projects func(context.Context) ([]peers.Project, error) // nil: this process does not know qits-projects
	rules    *rules.Service
	now      func() time.Time

	mu     sync.Mutex
	held   []peers.Project
	readAt time.Time
	failed time.Time
}

// refusal is why an id leads nowhere.
type refusal struct {
	status  int
	message string
}

func (r *refusal) Error() string { return r.message }

// list is the project list, at most projectsKept old, or read now.
func (n *names) list(ctx context.Context, fresh bool) ([]peers.Project, error) {
	n.mu.Lock()
	held, at := n.held, n.readAt
	n.mu.Unlock()
	if !fresh && !at.IsZero() && n.now().Sub(at) < projectsKept {
		return held, nil
	}
	read, err := n.projects(ctx)
	n.mu.Lock()
	defer n.mu.Unlock()
	if err != nil {
		n.failed = n.now()
		return held, err
	}
	n.held, n.readAt, n.failed = read, n.now(), time.Time{}
	return read, nil
}

// project is what a rule of the project ref names may hold as its project: the
// id and the slug; nil for a blank ref. ref is the project's slug, else its
// name, in any case; or its id.
func (n *names) project(ctx context.Context, ref string) ([]string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil, nil
	}
	if uuidForm.MatchString(ref) {
		return n.projectByID(ctx, ref)
	}
	if !projectForm.MatchString(ref) {
		return nil, &refusal{http.StatusNotFound, "no such project"}
	}
	if n.projects == nil {
		return nil, &refusal{http.StatusServiceUnavailable, "this process cannot look up the project " + ref}
	}
	for _, fresh := range []bool{false, true} {
		all, err := n.list(ctx, fresh)
		if err != nil {
			return nil, &refusal{http.StatusServiceUnavailable, "qits-projects could not be asked for the project " + ref + "; try again shortly"}
		}
		for _, field := range []func(peers.Project) string{
			func(p peers.Project) string { return p.Slug },
			func(p peers.Project) string { return p.Name },
		} {
			found := slices.DeleteFunc(slices.Clone(all), func(p peers.Project) bool { return !strings.EqualFold(field(p), ref) })
			if len(found) == 1 {
				return heldAs(found[0]), nil
			}
			if len(found) > 1 {
				slugs := make([]string, len(found))
				for i, p := range found {
					slugs[i] = p.Slug
				}
				return nil, &refusal{http.StatusConflict, "several projects are named " + ref + "; name one by its slug: " + strings.Join(slugs, ", ")}
			}
		}
	}
	return nil, &refusal{http.StatusNotFound, "no project " + ref}
}

// projectByID is project for an id. A project's slug never changes, so one seen
// before is not asked for again. One qits-projects does not know is looked for
// by the id alone.
func (n *names) projectByID(ctx context.Context, id string) ([]string, error) {
	n.mu.Lock()
	all := n.held
	n.mu.Unlock()
	has := func(p peers.Project) bool { return strings.EqualFold(p.ID, id) }
	i := slices.IndexFunc(all, has)
	if i < 0 {
		if n.projects == nil {
			return nil, &refusal{http.StatusServiceUnavailable, "this process cannot look up the project " + id}
		}
		var err error
		if all, err = n.list(ctx, true); err != nil {
			return nil, &refusal{http.StatusServiceUnavailable, "qits-projects could not be asked for the project " + id + "; try again shortly"}
		}
		if i = slices.IndexFunc(all, has); i < 0 {
			return []string{id}, nil
		}
	}
	return heldAs(all[i]), nil
}

// heldAs is what a rule of p may hold as its project.
func heldAs(p peers.Project) []string {
	if p.Slug == "" {
		return []string{p.ID}
	}
	return []string{p.ID, p.Slug}
}

// repository is the id of the repository ref names among those with metric
// rules, in the project (what project answered), or in all for nil; or ref, when
// it is an id.
func (n *names) repository(ctx context.Context, project []string, ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" || uuidForm.MatchString(ref) {
		return ref, nil
	}
	missing := &refusal{http.StatusNotFound, "no repository with metric rules is named " + ref}
	if !repositoryForm.MatchString(ref) {
		missing.message = "no such repository"
		return "", missing
	}
	found, err := n.rules.RepositoriesNamed(ctx, ref)
	if err != nil {
		return "", err
	}
	found = slices.DeleteFunc(found, func(r rules.Repository) bool { return project != nil && !slices.Contains(project, r.ProjectID) })
	switch len(found) {
	case 0:
		return "", missing
	case 1:
		return found[0].ID, nil
	}
	in := make([]string, len(found))
	for i, r := range found {
		in[i] = r.ProjectID
	}
	slugs := n.slugs(ctx, in)
	for i, r := range found {
		if slug := slugs[r.ProjectID]; slug != "" {
			in[i] = slug
		}
	}
	return "", &refusal{http.StatusConflict, "several projects have a repository named " + ref + "; name the project too: " + strings.Join(in, ", ")}
}

// slugs are the slugs of the projects that rules hold as held. A slug is its
// own and costs no call. The slug of an id is missing when qits-projects does
// not know the id or does not answer soon.
func (n *names) slugs(ctx context.Context, held []string) map[string]string {
	out := make(map[string]string, len(held))
	for _, h := range held {
		if !uuidForm.MatchString(h) {
			out[h] = h
		}
	}
	if n.projects == nil || !slices.ContainsFunc(held, uuidForm.MatchString) {
		return out
	}
	n.mu.Lock()
	all, pause := n.held, !n.failed.IsZero() && n.now().Sub(n.failed) < projectsPause
	n.mu.Unlock()
	if !pause {
		ctx, cancel := context.WithTimeout(ctx, slugWait)
		defer cancel()
		all, _ = n.list(ctx, false)
	}
	for _, p := range all {
		out[p.ID] = p.Slug
	}
	return out
}

// platformProject is the id of the project with the slug desk.PlatformProject,
// exactly; "" when there is none or the list cannot be read now.
func (n *names) platformProject(ctx context.Context) string {
	n.mu.Lock()
	pause := !n.failed.IsZero() && n.now().Sub(n.failed) < projectsPause
	n.mu.Unlock()
	if n.projects == nil || pause {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, slugWait)
	defer cancel()
	all, err := n.list(ctx, false)
	if err != nil {
		return ""
	}
	for _, p := range all {
		if p.Slug == desk.PlatformProject {
			return p.ID
		}
	}
	return ""
}

// shown are the answers for list, with their projects' slugs.
func (n *names) shown(ctx context.Context, list ...rules.MetricRule) []apigen.MetricRuleDto {
	out := make([]apigen.MetricRuleDto, len(list))
	if len(list) == 0 {
		return out
	}
	held := make([]string, len(list))
	for i, r := range list {
		held[i] = r.ProjectID
	}
	slugs := n.slugs(ctx, held)
	for i, r := range list {
		var slug *string
		if s := slugs[r.ProjectID]; s != "" {
			slug = &s
		}
		out[i] = rules.DtoOf(r, slug)
	}
	return out
}
