package rules

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	deploymentsFile       = ".config/qits/deployments.yml"
	rulesFile             = ".config/qits/observability.yml"
	issueDescriptionLimit = 280
)

// DeclarationSource reads files at a released tag (GitHostBlobs in production).
type DeclarationSource interface {
	Read(ctx context.Context, projectID, repoName, version, path string) (*peers.Blob, error)
}

// IssueDesk manages CRIT work issues (ProjectsIssueDoors in production).
type IssueDesk interface {
	Open(ctx context.Context, projectID, title, description string) (string, error)
	Comment(ctx context.Context, qualifiedID, text string) (bool, error)
	Resolve(ctx context.Context, qualifiedID, reason string) (bool, error)
}

// EventRuleStateChanged is the event of a rule's change of state.
const EventRuleStateChanged = "RuleStateChanged"

// EventPublisher publishes RuleStateChanged events.
type EventPublisher interface {
	Publish(ctx context.Context, name string, payload any) error
}

// Release describes a SoftwareRelease event payload.
//
// The repository's id arrives as `repoId`, with `repository` carrying the same
// id (qits-release-service's events.SoftwareRelease). No publisher has ever sent
// `repositoryId`: reading that key is what kept every metric rule from loading
// since the Go port (qits-4266).
//
// `projectId` is the project's slug, or its id when qits-release-service does
// not know the slug (qits-5086). It is stored as it came; the git host,
// qits-projects and the web app's addresses take both.
type Release struct {
	RepositoryID string `json:"-"`
	ProjectID    string `json:"projectId"`
	RepoName     string `json:"repoName"`
	Version      string `json:"version"`
	PackageType  string `json:"packageType"`
	PackageName  string `json:"packageName"`
}

// UnmarshalJSON reads a SoftwareRelease payload: the repository id from
// `repoId`, else from `repository`.
func (r *Release) UnmarshalJSON(b []byte) error {
	type plain Release
	var wire struct {
		plain
		RepoID     string `json:"repoId"`
		Repository string `json:"repository"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	*r = Release(wire.plain)
	r.RepositoryID = strings.TrimSpace(wire.RepoID)
	if r.RepositoryID == "" {
		r.RepositoryID = strings.TrimSpace(wire.Repository)
	}
	return nil
}

// complete reports whether rel names everything a load needs, and logs a WARN
// naming what is missing when it does not.
func (s *Service) complete(rel Release) bool {
	var missing []string
	if strings.TrimSpace(rel.RepositoryID) == "" {
		missing = append(missing, "repoId")
	}
	if strings.TrimSpace(rel.ProjectID) == "" {
		missing = append(missing, "projectId")
	}
	if strings.TrimSpace(rel.RepoName) == "" {
		missing = append(missing, "repoName")
	}
	if strings.TrimSpace(rel.Version) == "" {
		missing = append(missing, "version")
	}
	if len(missing) == 0 {
		return true
	}
	s.Log.Warn("SoftwareRelease skipped: metric rules cannot be loaded without these fields",
		"missing", strings.Join(missing, ","), "repoName", rel.RepoName, "version", rel.Version,
		"packageName", rel.PackageName)
	return false
}

func (r Release) isDocker() bool {
	return strings.EqualFold(r.PackageType, "docker")
}

// Service coordinates metric rule release loading, ingest recording, evaluation,
// graphing, RuleStateChanged publishing, CRIT issue reconciliation, and purging.
type Service struct {
	Store      *Store
	Query      *telemetry.QueryService
	DeclSource DeclarationSource
	Desk       IssueDesk
	Publisher  EventPublisher
	BoardURL   string
	MaxPending int
	Now        func() time.Time
	Log        *slog.Logger

	interestMu sync.RWMutex
	interests  map[string][]ruleInterest

	releaseMu sync.Mutex

	pendingMu sync.Mutex
	flushMu   sync.Mutex
	pending   []RulePoint
	dropped   atomic.Int64

	reconcileMu sync.Mutex
	removals    map[string]Transition
	leftCrit    map[string]Transition
	commented   map[string]bool
}

type ruleInterest struct {
	metric string
	where  map[string]string
}

func (ri ruleInterest) wants(pt telemetry.MetricPoint) bool {
	if pt.Name != ri.metric {
		return false
	}
	for k, v := range ri.where {
		if pt.Attributes[k] != v {
			return false
		}
	}
	return true
}

// NewService constructs a rules Service.
func NewService(st *Store, query *telemetry.QueryService, decl DeclarationSource, desk IssueDesk, pub EventPublisher, boardURL string, maxPending int, now func() time.Time, log *slog.Logger) *Service {
	if maxPending <= 0 {
		maxPending = 10000
	}
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	return &Service{
		Store:      st,
		Query:      query,
		DeclSource: decl,
		Desk:       desk,
		Publisher:  pub,
		BoardURL:   strings.TrimRight(strings.TrimSpace(boardURL), "/"),
		MaxPending: maxPending,
		Now:        now,
		Log:        log,
		interests:  make(map[string][]ruleInterest),
		removals:   make(map[string]Transition),
		leftCrit:   make(map[string]Transition),
		commented:  make(map[string]bool),
	}
}

// List implements GET /observability/api/rules.
func (s *Service) List(ctx context.Context, projects []string, repositoryID *string, state apigen.MetricRuleState) ([]MetricRule, error) {
	items, err := s.Store.List(ctx, projects, repositoryID, state)
	if err != nil {
		return nil, err
	}
	sort.SliceStable(items, func(i, j int) bool {
		ri, rj := StateRank(items[i].State), StateRank(items[j].State)
		if ri != rj {
			return ri < rj
		}
		if !items[i].StateSince.Equal(items[j].StateSince) {
			return items[i].StateSince.After(items[j].StateSince)
		}
		if items[i].RepositoryID != items[j].RepositoryID {
			return items[i].RepositoryID < items[j].RepositoryID
		}
		return items[i].RuleID < items[j].RuleID
	})
	return items, nil
}

// Repository is a repository that has metric rules.
type Repository struct {
	ID, ProjectID string
}

// Projects are what rules hold as their project, a slug or an id, each once.
func (s *Service) Projects(ctx context.Context) ([]string, error) { return s.Store.Projects(ctx) }

// RepositoriesNamed are the repositories with metric rules that have the name.
func (s *Service) RepositoriesNamed(ctx context.Context, name string) ([]Repository, error) {
	return s.Store.RepositoriesNamed(ctx, name)
}

// Get implements GET /observability/api/rules/{repositoryId}/{ruleId}.
func (s *Service) Get(ctx context.Context, repositoryID, ruleID string) (MetricRule, []MetricRuleTransitionDto, []MetricRuleValueDto, error) {
	rule, err := s.Store.Find(ctx, repositoryID, ruleID)
	if err != nil {
		return MetricRule{}, nil, nil, err
	}
	transitions, err := s.Store.Transitions(ctx, repositoryID, ruleID, 50)
	if err != nil {
		return MetricRule{}, nil, nil, err
	}
	graph, err := s.graph(ctx, rule, s.Now().UTC())
	if err != nil {
		return MetricRule{}, nil, nil, err
	}
	return rule, transitions, graph, nil
}

func (s *Service) graph(ctx context.Context, rule MetricRule, now time.Time) ([]MetricRuleValueDto, error) {
	if !rule.Live() || rule.Definition.Validate() != "" {
		return []MetricRuleValueDto{}, nil
	}
	metric := *rule.Definition.Metric
	oldest, err := s.Store.OldestPoint(ctx, rule.SourceKey(), metric)
	if err != nil || oldest == nil || !now.After(*oldest) {
		return []MetricRuleValueDto{}, err
	}
	window, _ := rule.Definition.WindowDuration()
	pts, err := s.Store.Points(ctx, rule.SourceKey(), metric, oldest.Add(-window).Add(-Margin(window)))
	if err != nil {
		return nil, err
	}
	steps := Steps(rule.Definition, pts, *oldest, now, 60)
	out := make([]MetricRuleValueDto, len(steps))
	for i, st := range steps {
		out[i] = MetricRuleValueDto{At: st.At.UTC(), Value: st.Value, State: st.State}
	}
	return out, nil
}

// RefreshInterests reloads the in-memory filter map from stored live rules.
func (s *Service) RefreshInterests(ctx context.Context) error {
	all, err := s.Store.List(ctx, nil, nil, apigen.MetricRuleState{})
	if err != nil {
		return err
	}
	next := map[string][]ruleInterest{}
	for _, r := range all {
		if r.Live() && r.Definition.Metric != nil {
			next[r.SourceKey()] = append(next[r.SourceKey()], ruleInterest{
				metric: *r.Definition.Metric,
				where:  r.Definition.Where,
			})
		}
	}
	s.interestMu.Lock()
	s.interests = next
	s.interestMu.Unlock()
	return nil
}

// Offer captures incoming metric points matching any live rule without blocking ingest.
func (s *Service) Offer(points []telemetry.MetricPoint) {
	if s == nil || len(points) == 0 {
		return
	}
	s.interestMu.RLock()
	wanted := s.interests
	s.interestMu.RUnlock()
	if len(wanted) == 0 {
		return
	}
	var kept []RulePoint
	for _, pt := range points {
		src := telemetry.KeyFor(pt.ResourceAttributes)
		list := wanted[src]
		if len(list) == 0 {
			continue
		}
		for _, ri := range list {
			if ri.wants(pt) {
				kept = append(kept, toRulePoint(src, pt))
				break
			}
		}
	}
	if len(kept) == 0 {
		return
	}
	s.pendingMu.Lock()
	for _, rp := range kept {
		if len(s.pending) >= s.MaxPending {
			s.dropped.Add(1)
			continue
		}
		s.pending = append(s.pending, rp)
	}
	s.pendingMu.Unlock()
}

// FlushPoints writes pending metric rule points to PostgreSQL.
func (s *Service) FlushPoints(ctx context.Context) int {
	if s == nil {
		return 0
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.pendingMu.Lock()
	if len(s.pending) == 0 {
		s.pendingMu.Unlock()
		return 0
	}
	batch := s.pending
	s.pending = nil
	s.pendingMu.Unlock()

	if _, err := s.Store.InsertPoints(ctx, batch); err != nil {
		s.Log.Warn("metric-rule point flush failed", "count", len(batch), "error", err)
	}
	return len(batch)
}

// HandleRelease processes a SoftwareRelease event using src (or s.DeclSource if src is nil).
// An incomplete release is logged at WARN and skipped. Loads are serialised, so
// a live release and a drained queued one cannot race past each other's
// version check.
func (s *Service) HandleRelease(ctx context.Context, rel Release, src DeclarationSource) ([]Transition, error) {
	if !s.complete(rel) {
		return nil, nil
	}
	s.releaseMu.Lock()
	defer s.releaseMu.Unlock()
	if src == nil {
		src = s.DeclSource
	}
	if src == nil {
		return nil, nil
	}
	held, err := s.Store.Source(ctx, rel.RepositoryID)
	if err != nil {
		return nil, err
	}
	if held != nil {
		cmp := CompareCalver(rel.Version, held.Version)
		if cmp < 0 {
			return nil, nil
		}
		if cmp == 0 {
			packaged := ApplicationOfPackage(rel.PackageName)
			if rel.isDocker() && !held.ApplicationDeclared && held.Deploys && packaged != "" && (held.Application == nil || *held.Application != packaged) {
				if err := s.Store.RenameApplication(ctx, rel.RepositoryID, packaged, s.Now()); err != nil {
					return nil, err
				}
				s.refreshAndSeed(ctx, rel.RepositoryID)
			}
			return nil, nil
		}
	}

	// A release from before a rename has the old name, under which nothing is
	// found any more.
	repoName, err := s.Store.PresentName(ctx, rel.RepositoryID, rel.RepoName)
	if err != nil {
		return nil, err
	}
	deployments, err := src.Read(ctx, rel.ProjectID, repoName, rel.Version, deploymentsFile)
	if err != nil {
		return nil, err
	}
	rulesBlob, err := src.Read(ctx, rel.ProjectID, repoName, rel.Version, rulesFile)
	if err != nil {
		return nil, err
	}

	var declaredApp string
	if deployments != nil {
		declaredApp = ParseDeploymentsApplication(deployments.Text)
	}
	var app *string
	if deployments != nil {
		name := declaredApp
		if name == "" {
			if rel.isDocker() {
				name = ApplicationOfPackage(rel.PackageName)
			}
			if name == "" {
				name = ApplicationOfRepository(rel.RepoName)
			}
		}
		if name != "" {
			app = &name
		}
	}
	var commitSHA *string
	if rulesBlob != nil && rulesBlob.CommitSHA != "" {
		sha := rulesBlob.CommitSHA
		commitSHA = &sha
	} else if deployments != nil && deployments.CommitSHA != "" {
		sha := deployments.CommitSHA
		commitSHA = &sha
	}

	now := s.Now().UTC()
	ruleSource := RuleSource{
		RepositoryID:        rel.RepositoryID,
		ProjectID:           rel.ProjectID,
		RepoName:            repoName,
		Version:             rel.Version,
		CommitSHA:           commitSHA,
		Application:         app,
		ApplicationDeclared: declaredApp != "",
		Deploys:             deployments != nil,
		LoadedAt:            now,
	}
	rulesText := ""
	if rulesBlob != nil {
		rulesText = rulesBlob.Text
	}
	parsed := ParseRuleFile(rulesText)
	declared := make([]MetricRule, 0, len(parsed.Rules))
	for _, d := range parsed.Rules {
		var errPtr *string
		if d.Error != "" {
			e := d.Error
			errPtr = &e
		}
		declared = append(declared, MetricRule{
			RepositoryID: rel.RepositoryID,
			RuleID:       d.Definition.ID,
			ProjectID:    rel.ProjectID,
			RepoName:     repoName,
			Application:  app,
			Version:      rel.Version,
			CommitSHA:    commitSHA,
			Definition:   d.Definition,
			Error:        errPtr,
		})
	}
	changed, err := s.Store.Replace(ctx, ruleSource, declared, now)
	if err != nil {
		return nil, err
	}
	s.refreshAndSeed(ctx, rel.RepositoryID)
	s.onTransitions(ctx, changed)
	return changed, nil
}

// QueueRelease holds a SoftwareRelease that arrived during a catch-up, keeping
// only the newest per repository; ApplyPendingReleases loads it later. An
// incomplete release is logged at WARN and skipped.
func (s *Service) QueueRelease(ctx context.Context, rel Release) error {
	if !s.complete(rel) {
		return nil
	}
	_, err := s.Store.QueueRelease(ctx, rel, s.Now())
	return err
}

// ApplyPendingReleases loads every queued release (one per repository, the
// newest seen) and returns how many it settled. A release whose declarations
// cannot be read for good (a non-retryable githost answer) is logged and
// settled; a retryable failure stops the pass and keeps the rest queued.
func (s *Service) ApplyPendingReleases(ctx context.Context) (int, error) {
	pending, err := s.Store.PendingReleases(ctx)
	if err != nil {
		return 0, err
	}
	settled := 0
	for _, rel := range pending {
		if _, err := s.HandleRelease(ctx, rel, nil); err != nil {
			var re *peers.ReadError
			if !errors.As(err, &re) || re.Retryable {
				return settled, err
			}
			s.Log.Warn("queued release settled without loading: non-retryable githost read error",
				"repositoryId", rel.RepositoryID, "repoName", rel.RepoName, "version", rel.Version, "error", err)
		}
		if err := s.Store.DropPendingRelease(ctx, rel); err != nil {
			return settled, err
		}
		settled++
	}
	return settled, nil
}

func (s *Service) refreshAndSeed(ctx context.Context, repositoryID string) {
	if err := s.RefreshInterests(ctx); err != nil {
		s.Log.Warn("failed refreshing metric-rule interests", "error", err)
		return
	}
	if s.Query == nil {
		return
	}
	list, err := s.Store.List(ctx, nil, &repositoryID, apigen.MetricRuleState{})
	if err != nil {
		return
	}
	var pts []RulePoint
	for _, r := range list {
		if !r.Live() || r.Definition.Metric == nil {
			continue
		}
		history, err := s.Query.MetricHistoryIn(ctx, telemetry.NoWorkspaces(), telemetry.Bucket{Source: r.SourceKey()}, *r.Definition.Metric, r.Definition.Where)
		if err != nil {
			continue
		}
		for _, series := range history {
			for _, p := range series {
				pts = append(pts, toRulePoint(r.SourceKey(), p))
			}
		}
	}
	if len(pts) > 0 {
		if _, err := s.Store.InsertPoints(ctx, pts); err != nil {
			s.Log.Warn("failed seeding metric-rule points", "repositoryId", repositoryID, "error", err)
		}
	}
}

// EvaluateAll flushes pending points and evaluates every stored rule.
func (s *Service) EvaluateAll(ctx context.Context) ([]Transition, error) {
	s.FlushPoints(ctx)
	now := s.Now().UTC()
	all, err := s.Store.List(ctx, nil, nil, apigen.MetricRuleState{})
	if err != nil {
		return nil, err
	}
	reach := map[string]time.Duration{}
	for _, r := range all {
		if r.Live() && r.Definition.Metric != nil {
			if w, ok := r.Definition.WindowDuration(); ok {
				k := r.SourceKey() + "\n" + *r.Definition.Metric
				span := w + Margin(w)
				if span > reach[k] {
					reach[k] = span
				}
			}
		}
	}
	cache := map[string][]RulePoint{}
	var changed []Transition
	for _, r := range all {
		var ev Evaluation
		if r.Error != nil {
			ev = evalInvalid(*r.Error)
		} else if r.Application == nil {
			ev = evalNoData(NoteDeploysNothing)
		} else {
			k := r.SourceKey() + "\n" + *r.Definition.Metric
			pts, ok := cache[k]
			if !ok {
				pts, err = s.Store.Points(ctx, r.SourceKey(), *r.Definition.Metric, now.Add(-reach[k]))
				if err != nil {
					s.Log.Warn("failed loading points for rule evaluation", "ruleId", r.RuleID, "error", err)
					continue
				}
				cache[k] = pts
			}
			ev = Evaluate(r.Definition, pts, now)
		}
		tr, err := s.Store.Record(ctx, r, ev, now)
		if err != nil {
			s.Log.Warn("failed recording rule evaluation", "ruleId", r.RuleID, "error", err)
			continue
		}
		if tr != nil {
			changed = append(changed, *tr)
		}
	}
	s.onTransitions(ctx, changed)
	return changed, nil
}

// Purge deletes unread rule series, expired points, and old transitions.
func (s *Service) Purge(ctx context.Context, transitionRetention time.Duration) error {
	all, err := s.Store.List(ctx, nil, nil, apigen.MetricRuleState{})
	if err != nil {
		return err
	}
	liveRead := map[string]map[string]bool{}
	maxReach := time.Duration(0)
	for _, r := range all {
		if !r.Live() || r.Definition.Metric == nil {
			continue
		}
		if liveRead[r.SourceKey()] == nil {
			liveRead[r.SourceKey()] = map[string]bool{}
		}
		liveRead[r.SourceKey()][*r.Definition.Metric] = true
		if w, ok := r.Definition.WindowDuration(); ok {
			if span := w + Margin(w); span > maxReach {
				maxReach = span
			}
		}
	}
	if _, err := s.Store.PurgeUnread(ctx, liveRead); err != nil {
		return err
	}
	now := s.Now().UTC()
	if maxReach > 0 {
		if _, err := s.Store.PurgePointsBefore(ctx, now.Add(-maxReach)); err != nil {
			return err
		}
	}
	if transitionRetention > 0 {
		if _, err := s.Store.PurgeTransitionsBefore(ctx, now.Add(-transitionRetention)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) onTransitions(ctx context.Context, transitions []Transition) {
	if len(transitions) == 0 {
		return
	}
	s.reconcileMu.Lock()
	for _, tr := range transitions {
		if tr.OpenIssue != nil && *tr.OpenIssue != "" {
			if tr.Cause == CauseRemoved {
				s.removals[*tr.OpenIssue] = tr
			} else if tr.From != nil && *tr.From == apigen.MetricRuleStateCrit && (tr.To == nil || *tr.To != apigen.MetricRuleStateCrit) {
				s.leftCrit[*tr.OpenIssue] = tr
			}
		}
	}
	s.reconcileMu.Unlock()

	if s.Publisher == nil {
		return
	}
	for _, tr := range transitions {
		name := func(state *apigen.MetricRuleState) *string {
			if state == nil {
				return nil
			}
			return new(state.String())
		}
		ev := RuleStateChangedEvent{
			EventID:      ids.New().String(),
			OccurredAt:   tr.At.UTC(),
			RepositoryID: tr.RepositoryID,
			ProjectID:    tr.ProjectID,
			RepoName:     tr.RepoName,
			RuleID:       tr.RuleID,
			Description:  tr.Description,
			From:         name(tr.From),
			To:           name(tr.To),
			Value:        tr.Value,
			At:           tr.At.UTC(),
			Cause:        tr.Cause,
			Version:      tr.Version,
		}
		if err := s.Publisher.Publish(ctx, EventRuleStateChanged, ev); err != nil {
			s.Log.Debug("failed to publish RuleStateChanged", "ruleId", tr.RuleID, "error", err)
		}
	}
}

// ReconcileIssues files work ISSUEs for CRIT rules and resolves issues for rules
// that left CRIT or were removed.
func (s *Service) ReconcileIssues(ctx context.Context) (opened, resolved, failed int) {
	if s.Desk == nil {
		return 0, 0, 0
	}
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()

	all, err := s.Store.List(ctx, nil, nil, apigen.MetricRuleState{})
	if err != nil {
		return 0, 0, 1
	}
	for _, r := range all {
		if r.State == apigen.MetricRuleStateCrit && r.OpenIssue == nil {
			title := fmt.Sprintf("%s: %s is CRIT", r.RepoName, r.RuleID)
			desc := formatIssueDescription(r)
			qid, err := s.Desk.Open(ctx, r.ProjectID, title, desc)
			if err != nil {
				s.Log.Warn("failed filing CRIT metric rule issue", "ruleId", r.RuleID, "error", err)
				failed++
				continue
			}
			ok, err := s.Store.SetOpenIssue(ctx, r.RepositoryID, r.RuleID, &qid)
			if err != nil {
				failed++
				continue
			}
			if !ok {
				from := r.State
				s.removals[qid] = Transition{
					RepositoryID: r.RepositoryID,
					ProjectID:    r.ProjectID,
					RepoName:     r.RepoName,
					RuleID:       r.RuleID,
					From:         &from,
					Cause:        CauseRemoved,
					Version:      r.Version,
					OpenIssue:    &qid,
				}
			}
			opened++
		} else if r.State == apigen.MetricRuleStateCrit && r.OpenIssue != nil {
			delete(s.leftCrit, *r.OpenIssue)
		} else if r.OpenIssue != nil {
			issueID := *r.OpenIssue
			at := r.StateSince
			val := r.LastValue
			if tr, ok := s.leftCrit[issueID]; ok {
				at = tr.At
				val = tr.Value
			}
			comment := fmt.Sprintf("Left CRIT at %s with %s; now %s.", at.UTC().Truncate(time.Second).Format(time.RFC3339), formatValText(val), r.State)
			reason := fmt.Sprintf("%s of %s is %s since %s, no longer CRIT.", r.RuleID, r.RepoName, r.State, at.UTC().Truncate(time.Second).Format(time.RFC3339))
			if s.closeIssue(ctx, issueID, comment, reason) {
				_, _ = s.Store.SetOpenIssue(ctx, r.RepositoryID, r.RuleID, nil)
				delete(s.leftCrit, issueID)
				delete(s.commented, issueID)
				resolved++
			} else {
				failed++
			}
		}
	}
	for issueID, rem := range s.removals {
		ver := rem.Version
		if ver == "" {
			ver = "a later release"
		}
		comment := fmt.Sprintf("Rule removed in %s.", ver)
		reason := fmt.Sprintf("%s of %s was removed in %s.", rem.RuleID, rem.RepoName, ver)
		if s.closeIssue(ctx, issueID, comment, reason) {
			delete(s.removals, issueID)
			delete(s.leftCrit, issueID)
			delete(s.commented, issueID)
			resolved++
		} else {
			failed++
		}
	}
	return opened, resolved, failed
}

func (s *Service) closeIssue(ctx context.Context, issueID, comment, reason string) bool {
	if !s.commented[issueID] {
		exists, err := s.Desk.Comment(ctx, issueID, comment)
		if err != nil {
			s.Log.Warn("failed commenting on metric rule issue", "issue", issueID, "error", err)
			return false
		}
		if !exists {
			return true
		}
		s.commented[issueID] = true
	}
	if _, err := s.Desk.Resolve(ctx, issueID, strings.Join(strings.Fields(reason), " ")); err != nil {
		s.Log.Warn("failed resolving metric rule issue", "issue", issueID, "error", err)
		return false
	}
	return true
}

// formatIssueDescription ends with the relative Markdown link to the rule's page in the web app,
// the repository by its name (qits-4895). A rename does not reach an issue that is open already:
// its link keeps the old name, which no rule has any more.
func formatIssueDescription(r MetricRule) string {
	link := fmt.Sprintf("[Open rule](/projects/%s/observability/rules/%s/%s)", url.PathEscape(r.ProjectID), url.PathEscape(r.RepoName), url.PathEscape(r.RuleID))
	side := "above"
	if r.Definition.EffectiveDirection() == DirectionBelow {
		side = "below"
	}
	thresholds := "crit " + formatNum(r.Definition.Crit)
	if r.Definition.Warn != nil {
		thresholds += ", warn " + formatNum(r.Definition.Warn)
	}
	val := "no value"
	if r.LastValue != nil {
		val = formatNum(r.LastValue)
	}
	agg := deref(r.Definition.Aggregation)
	metric := deref(r.Definition.Metric)
	win := deref(r.Definition.Window)
	ver := ""
	if r.Version != "" {
		ver = " Released " + r.Version + "."
	}
	what := ""
	if r.Definition.Description != nil && strings.TrimSpace(*r.Definition.Description) != "" {
		what = strings.Join(strings.Fields(*r.Definition.Description), " ") + ": "
	}
	plain := fmt.Sprintf("%s over %s is %s (%s).", agg, win, val, thresholds)
	candidates := []string{
		fmt.Sprintf("%s%s of %s over %s is %s, %s %s.%s %s", what, agg, metric, win, val, side, thresholds, ver, link),
		fmt.Sprintf("%s%s over %s is %s (%s).%s %s", what, agg, win, val, thresholds, ver, link),
		fmt.Sprintf("%s%s %s", plain, ver, link),
		fmt.Sprintf("%s %s", plain, link),
	}
	for _, c := range candidates {
		if len([]rune(c)) <= issueDescriptionLimit {
			return c
		}
	}
	if len([]rune(link)) <= issueDescriptionLimit {
		room := issueDescriptionLimit - len([]rune(link)) - 2
		if room > 0 {
			head := []rune(plain)
			if len(head) > room {
				head = head[:room]
			}
			return strings.TrimSpace(string(head)) + "… " + link
		}
		return link
	}
	runes := []rune(plain)
	if len(runes) > issueDescriptionLimit {
		return string(runes[:issueDescriptionLimit-1]) + "…"
	}
	return plain
}

func formatValText(v *float64) string {
	if v == nil {
		return "no value"
	}
	return "value " + formatNum(v)
}

func formatNum(v *float64) string {
	if v == nil {
		return "-"
	}
	if math.IsNaN(*v) || math.IsInf(*v, 0) {
		return strconv.FormatFloat(*v, 'g', -1, 64)
	}
	// Six significant digits, written plainly between 1e-6 and 1e12 as the Java
	// RuleIssues.number did (1234567 is "1234570", never "1.23457e+06").
	rounded, _ := strconv.ParseFloat(strconv.FormatFloat(*v, 'g', 6, 64), 64)
	if abs := math.Abs(rounded); abs >= 1e-6 && abs < 1e12 {
		return strconv.FormatFloat(rounded, 'f', -1, 64)
	}
	return strconv.FormatFloat(rounded, 'g', -1, 64)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func toRulePoint(sourceKey string, pt telemetry.MetricPoint) RulePoint {
	var at time.Time
	if pt.EpochNanos != 0 {
		at = time.Unix(0, pt.EpochNanos).UTC()
	} else {
		at = time.UnixMilli(pt.ReceivedAtMillis).UTC()
	}
	at = at.Truncate(time.Microsecond)
	var dist *Distribution
	if h := pt.Histogram; h != nil {
		if h.Scale == nil {
			dist = &Distribution{
				Count:  h.Count,
				Sum:    h.Sum,
				Min:    h.Min,
				Max:    h.Max,
				Bounds: h.Bounds,
				Counts: h.Counts,
			}
		} else {
			d := &Distribution{
				Count:     h.Count,
				Sum:       h.Sum,
				Min:       h.Min,
				Max:       h.Max,
				Scale:     h.Scale,
				ZeroCount: h.ZeroCount,
			}
			if h.Positive != nil {
				d.PositiveOffset = h.Positive.Offset
				d.PositiveCounts = h.Positive.Counts
			}
			if h.Negative != nil {
				d.NegativeOffset = h.Negative.Offset
				d.NegativeCounts = h.Negative.Counts
			}
			dist = d
		}
	}
	return RulePoint{
		SourceKey:   sourceKey,
		SeriesKey:   pt.SeriesKey(),
		ObservedAt:  at,
		Metric:      pt.Name,
		Attributes:  pt.Attributes,
		Type:        pt.Type,
		Temporality: pt.Temporality,
		Value:       pt.Value,
		Histogram:   dist,
	}
}
