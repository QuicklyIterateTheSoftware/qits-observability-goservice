package telemetry

import (
	"errors"
	"regexp"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	// UnscopedKey is the bucket for telemetry with neither workspace attributes nor service.name.
	UnscopedKey = "_unscoped"
	// ServiceKeyPrefix is the key prefix of per-service.name buckets.
	ServiceKeyPrefix = "_service/"
	// WorkspaceKey is the bucket of records that say they are a workspace's but
	// do not name it completely, and all that logs and metrics of this service
	// say about any workspace.
	WorkspaceKey = "_workspace"
	// WorkspaceKeyPrefix is the key prefix of a workspace's bucket:
	// _workspace/<project slug>/<repository name>/ws-<id>.
	WorkspaceKeyPrefix = WorkspaceKey + "/"
	// programsKeySuffix makes a workspace's key that of the programs in it.
	programsKeySuffix = "/programs"

	// ServiceNameAttribute is the OTel resource attribute for service bucketing.
	ServiceNameAttribute = "service.name"
	// The resource attributes that name a workspace (README.md, "Workspaces").
	// A record with WorkspaceAttribute or ProgramAttribute, whatever its value, is
	// a workspace's.
	ProjectIDAttribute      = "qits.project.id"
	ProjectAttribute        = "qits.project.slug"
	RepositoryNameAttribute = "qits.repository.name"
	WorkspaceAttribute      = "qits.workspace.id"
	// ProgramAttribute is "true" (or the boolean) on what a program in the
	// workspace sent; everything else is the workspace's daemon's.
	ProgramAttribute = "qits.workspace.program"
)

var (
	// What qits-idp takes in a claim, without the slash that parts the names.
	workspaceName = regexp.MustCompile(`^[A-Za-z0-9._:@+-]{1,128}$`)
	workspaceID   = regexp.MustCompile(`^ws-[0-9]{1,19}$`)
)

// workspaceMarks are the attributes that alone make a record a workspace's.
var workspaceMarks = []string{WorkspaceAttribute, ProgramAttribute}

// Source is a bucket and the project it belongs to.
type Source struct {
	Key string
	// ProjectID is empty for a service, and for a workspace of no known project.
	ProjectID string
}

// SourceOf is the source of a record with these resource attributes.
func SourceOf(resource map[string]string) Source {
	if IsWorkspaceRecord(resource) {
		src := WorkspaceSource(strings.TrimSpace(resource[ProjectAttribute])+"/"+
			strings.TrimSpace(resource[RepositoryNameAttribute])+"/"+
			strings.TrimSpace(resource[WorkspaceAttribute]), strings.TrimSpace(resource[ProjectIDAttribute]))
		// A source of their own, so that a flood of theirs displaces nothing of the
		// daemon's. It has the workspace's project, and so its readers.
		if src.Key != WorkspaceKey && resource[ProgramAttribute] == "true" {
			src.Key += programsKeySuffix
		}
		return src
	}
	if service := strings.TrimSpace(resource[ServiceNameAttribute]); service != "" {
		return Source{Key: ServiceKeyPrefix + service}
	}
	return Source{Key: UnscopedKey}
}

// WorkspaceSource is the only place a workspace's key is made; SourceOf adds the
// suffix of its programs. ref is
// <project slug>/<repository name>/ws-<id>, the form of a workspace token's
// workspace claim, and projectID the project's UUID. Anything else is
// WorkspaceKey, never a service's bucket: every project reads those.
func WorkspaceSource(ref, projectID string) Source {
	id, err := uuid.Parse(projectID)
	if _, _, _, ok := workspaceNames(WorkspaceKeyPrefix + ref); !ok || err != nil || id == uuid.Nil {
		return Source{Key: WorkspaceKey}
	}
	return Source{Key: WorkspaceKeyPrefix + ref, ProjectID: id.String()}
}

// ProjectSlugIn is the project's slug in ref, as WorkspaceSource takes it; ""
// when ref has another form.
func ProjectSlugIn(ref string) string {
	project, _, _, _ := workspaceNames(WorkspaceKeyPrefix + ref)
	return project
}

// workspaceNames are the names in a workspace's key; the key of its programs is none.
func workspaceNames(key string) (project, repository, workspace string, ok bool) {
	ref, ok := strings.CutPrefix(key, WorkspaceKeyPrefix)
	names := strings.Split(ref, "/")
	if !ok || len(names) != 3 || !workspaceName.MatchString(names[0]) || !workspaceName.MatchString(names[1]) ||
		!workspaceID.MatchString(names[2]) {
		return "", "", "", false
	}
	return names[0], names[1], names[2], true
}

// KeyFor derives the bucket source key from OTel resource attributes.
func KeyFor(resource map[string]string) string { return SourceOf(resource).Key }

// IsWorkspaceRecord reports whether a record with these resource attributes is a workspace's.
func IsWorkspaceRecord(resource map[string]string) bool {
	return slices.ContainsFunc(workspaceMarks, func(key string) bool {
		_, ok := resource[key]
		return ok
	})
}

// IsWorkspaceSource reports whether key is a workspace's bucket. Every key that
// is no service's is one, also <repository id>/<workspace id> as it was stored
// before qits-5124.
func IsWorkspaceSource(key string) bool {
	return key != UnscopedKey && !strings.HasPrefix(key, ServiceKeyPrefix)
}

// publicName is what this service's own logs, errors and metrics call a source:
// every project reads them.
func publicName(key string) string {
	if IsWorkspaceSource(key) {
		return WorkspaceKey
	}
	return key
}

// quietError is an error about a workspace whose text does not name it.
type quietError struct {
	text string
	err  error
}

func (e *quietError) Error() string { return e.text }

func (e *quietError) Unwrap() error { return e.err }

// quiet is err as it may be logged. An error about a workspace says neither its
// key nor its tables, whose names follow from the key.
func quiet(key string, err error) error {
	if err == nil || !IsWorkspaceSource(key) {
		return err
	}
	text := "a write or read of a workspace's telemetry failed"
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		text += " (SQLSTATE " + pg.Code + ")"
	}
	return &quietError{text: WorkspaceKey + ": " + text, err: err}
}

// Scope is whose workspaces a caller sees. The zero Scope sees none. Services
// are not its business: every caller sees them.
type Scope struct {
	all       bool
	inProject func(projectID string) bool
}

// AllWorkspaces is the scope of a caller bound to no project.
func AllWorkspaces() Scope { return Scope{all: true} }

// NoWorkspaces is the scope of what must never touch a workspace's records.
func NoWorkspaces() Scope { return Scope{} }

// WorkspacesIn is the scope of a caller who sees the projects inProject tells.
func WorkspacesIn(inProject func(projectID string) bool) Scope { return Scope{inProject: inProject} }

// All reports whether s sees every workspace.
func (s Scope) All() bool { return s.all }

// Sees reports whether s may read src.
func (s Scope) Sees(src Source) bool {
	return !IsWorkspaceSource(src.Key) || s.all || src.ProjectID != "" && s.inProject != nil && s.inProject(src.ProjectID)
}

// Bucket is how a request names a source: by its key, or a workspace by its
// readable names.
type Bucket struct {
	// Source is the key; it wins over the names.
	Source string
	// Repository is the repository's name, or <project slug>/<name>.
	Repository string
	// Workspace is ws-<id>, or the id alone.
	Workspace string
}

// Named reports whether b names anything.
func (b Bucket) Named() bool {
	return strings.TrimSpace(b.Source+b.Repository+b.Workspace) != ""
}

// matches reports whether b names the workspace source key. The names find the
// daemon's source, never that of the programs.
func (b Bucket) matches(key string) bool {
	if strings.TrimSpace(b.Source) != "" {
		return b.Source == key
	}
	project, repository, workspace, ok := workspaceNames(key)
	asked := strings.TrimSpace(b.Repository)
	return ok && (asked == repository || asked == project+"/"+repository) &&
		"ws-"+strings.TrimPrefix(strings.TrimSpace(b.Workspace), "ws-") == workspace
}
