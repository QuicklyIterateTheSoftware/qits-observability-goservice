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

	"golang.org/x/sync/singleflight"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/desk"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
)

const (
	// projectsKept is how long the project list is kept, and that an id names no
	// project. A project the list does not hold is asked for again.
	projectsKept = time.Minute
	// projectsPause is how long an answer goes without slugs after
	// qits-projects did not answer.
	projectsPause = 30 * time.Second
	// slugWait is how long an answer waits for slugs, and an ingest for an id.
	slugWait = 2 * time.Second
	// slugLimit ends a call for a slug that nobody waits for any more.
	slugLimit = 10 * time.Second
	// slugsHeld is how many ids are kept with their slug, and as many without.
	slugsHeld = 1000
	// targetsKept is how long the target id-to-name map is kept.
	targetsKept = time.Minute
	// targetsPause is how long source labels go without target names after
	// nodes-control did not answer.
	targetsPause = 30 * time.Second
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
	slug     func(ctx context.Context, id string) (string, error)
	nodes    func(context.Context) ([]peers.Node, error) // nil: this process does not know nodes-control
	rules    *rules.Service
	now      func() time.Time
	asking   singleflight.Group // the calls for a slug, by id

	mu      sync.Mutex
	held    []peers.Project
	readAt  time.Time
	known   map[string]string    // id to slug, which never changes
	unknown map[string]time.Time // an id that names no project, and when that was said
	failed  time.Time            // when a slug could not be read, zero after one was

	// For idSoon, apart from the above, so that senders do not change who may read.
	listing  singleflight.Group
	nobodys  map[string]time.Time // a slug that no project has, and when that was said
	unlisted time.Time            // when the list could not be read, zero after it was

	// Target id-to-name lookup for /observability/api/telemetry/sources labels.
	targetsFlight singleflight.Group
	targetsMu     sync.Mutex
	targetNames   map[string]string // lower-case target id to name
	targetsReadAt time.Time
	targetsFailed time.Time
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
		return held, err
	}
	n.held, n.readAt = read, n.now()
	return read, nil
}

// slugOf is the slug of the project with the id, "" when there is none. For one
// id there is one call at a time, whoever waits for it.
func (n *names) slugOf(ctx context.Context, id string) (string, error) {
	id = strings.ToLower(id)
	if slug, ok := n.seen(id); ok {
		return slug, nil
	}
	answer := n.asking.DoChan(id, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), slugLimit)
		defer cancel()
		slug, err := n.slug(ctx, id)
		n.keep(id, slug, err)
		return slug, err
	})
	select {
	case a := <-answer:
		slug, _ := a.Val.(string)
		return slug, a.Err
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			n.keep(id, "", ctx.Err())
		}
		return "", ctx.Err()
	}
}

// slugSoon is slugOf, but asks nothing for a while after a failure.
func (n *names) slugSoon(ctx context.Context, id string) (string, error) {
	if slug, ok := n.seen(strings.ToLower(id)); ok {
		return slug, nil
	}
	n.mu.Lock()
	pause := !n.failed.IsZero() && n.now().Sub(n.failed) < projectsPause
	n.mu.Unlock()
	if n.slug == nil || pause {
		return "", errors.New("qits-projects is not asked now")
	}
	return n.slugOf(ctx, id)
}

// seen is what is known of id without a call.
func (n *names) seen(id string) (slug string, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if slug, ok = n.known[id]; ok {
		return slug, true
	}
	at, ok := n.unknown[id]
	return "", ok && n.now().Sub(at) < projectsKept
}

func (n *names) keep(id, slug string, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err != nil {
		n.failed = n.now()
		return
	}
	n.failed = time.Time{}
	if slug == "" {
		n.unknown = putBounded(n.unknown, id, n.now())
		return
	}
	n.known = putBounded(n.known, id, slug)
}

// idSoon is the id of the project with the slug, "" when there is none. It is
// read from the project list; one that is too old still counts while
// qits-projects does not answer. An error says that the id is not known now.
func (n *names) idSoon(ctx context.Context, slug string) (string, error) {
	if id, sure := n.idHeld(slug); sure {
		return id, nil
	}
	err := n.listSoon(ctx)
	id, _ := n.idHeld(slug)
	if id != "" {
		return id, nil
	}
	if err == nil {
		n.mu.Lock()
		n.nobodys = putBounded(n.nobodys, slug, n.now())
		n.mu.Unlock()
	}
	return "", err
}

// idHeld is what is known of slug without a call; sure is false when it is to
// be asked again.
func (n *names) idHeld(slug string) (id string, sure bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, p := range n.held {
		if p.Slug == slug && p.ID != "" {
			return p.ID, n.now().Sub(n.readAt) < projectsKept
		}
	}
	at, ok := n.nobodys[slug]
	return "", ok && n.now().Sub(at) < projectsKept
}

// listSoon reads the project list again: one call at a time, whoever waits for
// it, and none for a while after a failure.
func (n *names) listSoon(ctx context.Context) error {
	n.mu.Lock()
	pause := !n.unlisted.IsZero() && n.now().Sub(n.unlisted) < projectsPause
	n.mu.Unlock()
	if n.projects == nil || pause {
		return errors.New("qits-projects is not asked now")
	}
	ctx, cancel := context.WithTimeout(ctx, slugWait)
	defer cancel()
	answer := n.listing.DoChan("", func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), slugLimit)
		defer cancel()
		_, err := n.list(ctx, true)
		n.listed(err)
		return nil, err
	})
	select {
	case a := <-answer:
		return a.Err
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			n.listed(ctx.Err())
		}
		return ctx.Err()
	}
}

func (n *names) listed(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.unlisted = time.Time{}
	if err != nil {
		n.unlisted = n.now()
	}
}

// putBounded puts v into m, for any other entry when m is full.
func putBounded[V any](m map[string]V, id string, v V) map[string]V {
	if m == nil {
		m = map[string]V{}
	}
	if _, ok := m[id]; !ok && len(m) >= slugsHeld {
		for other := range m {
			delete(m, other)
			break
		}
	}
	m[id] = v
	return m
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
			return nil, notAsked(ref)
		}
		for _, field := range []func(peers.Project) string{
			func(p peers.Project) string { return p.Slug },
			func(p peers.Project) string { return p.Name },
		} {
			found := slices.DeleteFunc(slices.Clone(all), func(p peers.Project) bool { return !strings.EqualFold(field(p), ref) })
			if len(found) == 1 {
				return n.heldAs(ctx, found[0].Slug, ref)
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

// projectByID is project for an id. One qits-projects does not know is looked
// for by the id alone.
func (n *names) projectByID(ctx context.Context, id string) ([]string, error) {
	if n.slug == nil {
		return nil, &refusal{http.StatusServiceUnavailable, "this process cannot look up the project " + id}
	}
	id = strings.ToLower(id)
	slug, err := n.slugOf(ctx, id)
	if err != nil {
		return nil, notAsked(id)
	}
	if slug == "" {
		return []string{id}, nil
	}
	return []string{id, slug}, nil
}

// heldAs is what a rule of the project with the slug, which ref names, may hold
// as its project: the slug, and the id where a rule still has that.
func (n *names) heldAs(ctx context.Context, slug, ref string) ([]string, error) {
	held, err := n.rules.Projects(ctx)
	if err != nil {
		return nil, err
	}
	out := []string{slug}
	for _, h := range held {
		if !uuidForm.MatchString(h) {
			continue
		}
		of, err := n.slugOf(ctx, h)
		if err != nil {
			return nil, notAsked(ref)
		}
		if of == slug {
			out = append(out, h)
		}
	}
	return out, nil
}

func notAsked(ref string) *refusal {
	return &refusal{http.StatusServiceUnavailable, "qits-projects could not be asked for the project " + ref + "; try again shortly"}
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
	ctx, cancel := context.WithTimeout(ctx, slugWait)
	defer cancel()
	out := make(map[string]string, len(held))
	for _, h := range held {
		if !uuidForm.MatchString(h) {
			out[h] = h
		} else if slug, err := n.slugSoon(ctx, h); err == nil {
			out[h] = slug
		}
	}
	return out
}

// platformProject is the project id in the caller's token, when that project's
// slug is desk.PlatformProject, exactly; "" when it is not or cannot be read now.
// A token without a project asks nothing: package desk knows its desk by the token.
func (n *names) platformProject(ctx context.Context) string {
	c := auth.ClaimsFrom(ctx)
	if c == nil {
		return ""
	}
	var ids []any // a claim is one value or a list, as package desk reads it
	switch v := claimsIn(c.Raw)["project"].(type) {
	case string:
		ids = []any{v}
	case []any:
		ids = v
	}
	ctx, cancel := context.WithTimeout(ctx, slugWait)
	defer cancel()
	for _, v := range ids {
		// Only an id as qits-projects writes it: it also finds projects by name.
		id, _ := v.(string)
		if !uuidForm.MatchString(id) || id != strings.ToLower(id) {
			continue
		}
		if slug, err := n.slugSoon(ctx, id); err == nil && slug == desk.PlatformProject {
			return id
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

const (
	targetPrefix           = "qits-target-"
	targetServiceKeyPrefix = "_service/" + targetPrefix
)

// labelTargets rewrites the label of any _service/qits-target-<UUID> bucket to
// qits-target-<name> when nodes-control knows the machine: a target and its node have one id. Its key is left
// unchanged. Deleted machines and outages of nodes-control keep qits-target-<UUID>.
func (n *names) labelTargets(ctx context.Context, sources []apigen.TelemetrySource) {
	if n == nil || n.nodes == nil || len(sources) == 0 {
		return
	}
	hasTarget := false
	for _, s := range sources {
		if id, ok := strings.CutPrefix(s.Key, targetServiceKeyPrefix); ok && uuidForm.MatchString(id) {
			hasTarget = true
			break
		}
	}
	if !hasTarget {
		return
	}
	byID := n.targetsSoon(ctx)
	if len(byID) == 0 {
		return
	}
	for i := range sources {
		id, ok := strings.CutPrefix(sources[i].Key, targetServiceKeyPrefix)
		if !ok || !uuidForm.MatchString(id) {
			continue
		}
		if name := byID[strings.ToLower(id)]; name != "" {
			sources[i].Label = targetPrefix + name
		}
	}
}

// targetsSoon returns the cached target id-to-name map, refreshing it from
// nodes-control when stale unless a recent failure paused retries.
func (n *names) targetsSoon(ctx context.Context) map[string]string {
	n.targetsMu.Lock()
	held, readAt, failed := n.targetNames, n.targetsReadAt, n.targetsFailed
	now := n.now()
	fresh := !readAt.IsZero() && now.Sub(readAt) < targetsKept
	paused := !failed.IsZero() && now.Sub(failed) < targetsPause
	n.targetsMu.Unlock()
	if fresh || paused {
		return held
	}

	waitCtx, cancel := context.WithTimeout(ctx, slugWait)
	defer cancel()
	answer := n.targetsFlight.DoChan("", func() (any, error) {
		callCtx, callCancel := context.WithTimeout(context.WithoutCancel(ctx), slugLimit)
		defer callCancel()
		list, err := n.nodes(callCtx)
		n.targetsMu.Lock()
		defer n.targetsMu.Unlock()
		if err != nil {
			n.targetsFailed = n.now()
			return n.targetNames, err
		}
		next := make(map[string]string, len(list))
		for _, t := range list {
			if id := strings.ToLower(strings.TrimSpace(t.ID)); id != "" && strings.TrimSpace(t.Name) != "" {
				next[id] = strings.TrimSpace(t.Name)
			}
		}
		n.targetNames = next
		n.targetsReadAt = n.now()
		n.targetsFailed = time.Time{}
		return next, nil
	})
	select {
	case a := <-answer:
		if m, ok := a.Val.(map[string]string); ok {
			return m
		}
		return held
	case <-waitCtx.Done():
		if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
			n.targetsMu.Lock()
			n.targetsFailed = n.now()
			n.targetsMu.Unlock()
		}
		return held
	}
}
