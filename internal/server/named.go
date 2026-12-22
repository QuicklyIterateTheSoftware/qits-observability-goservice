package server

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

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

// names turns the readable ids of a request into the technical ones, before
// anything is read. A technical id passes as it is and costs no call.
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

func writeRefusal(w http.ResponseWriter, d Deps, err error) {
	var refused *refusal
	if errors.As(err, &refused) {
		writeError(w, refused.status, refused.message)
		return
	}
	logWarn(d.Log, "an id could not be looked up", err)
	writeError(w, http.StatusInternalServerError, "failed looking up an id")
}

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

// project is the id of the project ref names: by its slug, else its name, in
// any case; or by its id.
func (n *names) project(ctx context.Context, ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" || uuidForm.MatchString(ref) {
		return ref, nil
	}
	if !projectForm.MatchString(ref) {
		return "", &refusal{http.StatusNotFound, "no such project"}
	}
	if n.projects == nil {
		return "", &refusal{http.StatusServiceUnavailable, "this process cannot look up the project " + ref + "; give its id"}
	}
	for _, fresh := range []bool{false, true} {
		all, err := n.list(ctx, fresh)
		if err != nil {
			return "", &refusal{http.StatusServiceUnavailable, "qits-projects could not be asked for the project " + ref + "; try again shortly"}
		}
		for _, field := range []func(peers.Project) string{
			func(p peers.Project) string { return p.Slug },
			func(p peers.Project) string { return p.Name },
		} {
			found := slices.DeleteFunc(slices.Clone(all), func(p peers.Project) bool { return !strings.EqualFold(field(p), ref) })
			if len(found) == 1 {
				return found[0].ID, nil
			}
			if len(found) > 1 {
				slugs := make([]string, len(found))
				for i, p := range found {
					slugs[i] = p.Slug
				}
				return "", &refusal{http.StatusConflict, "several projects are named " + ref + "; name one by its slug: " + strings.Join(slugs, ", ")}
			}
		}
	}
	return "", &refusal{http.StatusNotFound, "no project " + ref}
}

// repository is the id of the repository ref names among those with metric
// rules, in the project with the id, or in all; or ref, when it is an id.
func (n *names) repository(ctx context.Context, projectID, ref string) (string, error) {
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
	found = slices.DeleteFunc(found, func(r rules.Repository) bool { return projectID != "" && r.ProjectID != projectID })
	switch len(found) {
	case 0:
		return "", missing
	case 1:
		return found[0].ID, nil
	}
	in := make([]string, len(found))
	slugs := n.slugs(ctx)
	for i, r := range found {
		in[i] = r.ProjectID
		if slug := slugs[r.ProjectID]; slug != "" {
			in[i] = slug
		}
	}
	return "", &refusal{http.StatusConflict, "several projects have a repository named " + ref + "; name the project too: " + strings.Join(in, ", ")}
}

// slugs are the projects' slugs by id, for an answer that is right without
// them too: they are missing when qits-projects does not answer soon.
func (n *names) slugs(ctx context.Context) map[string]string {
	if n.projects == nil {
		return nil
	}
	n.mu.Lock()
	all, pause := n.held, !n.failed.IsZero() && n.now().Sub(n.failed) < projectsPause
	n.mu.Unlock()
	if !pause {
		ctx, cancel := context.WithTimeout(ctx, slugWait)
		defer cancel()
		all, _ = n.list(ctx, false)
	}
	out := make(map[string]string, len(all))
	for _, p := range all {
		out[p.ID] = p.Slug
	}
	return out
}

// shown adds the project's slug to rules.
func (n *names) shown(ctx context.Context, list []rules.MetricRuleDto) []rules.MetricRuleDto {
	if len(list) == 0 {
		return list
	}
	slugs := n.slugs(ctx)
	for i := range list {
		if slug := slugs[list[i].ProjectID]; slug != "" {
			list[i].ProjectSlug = &slug
		}
	}
	return list
}
