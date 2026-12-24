package rules

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
)

// RuleSource tracks the last release loaded for a repository.
type RuleSource struct {
	RepositoryID        string
	ProjectID           string
	RepoName            string
	Version             string
	CommitSHA           *string
	Application         *string
	ApplicationDeclared bool
	Deploys             bool
	LoadedAt            time.Time
}

// Store persists metric_rule_* tables in PostgreSQL via sqlc.
type Store struct {
	pool *db.Pool
	q    *store.Queries
}

// NewStore builds a Store backed by pool.
func NewStore(pool *db.Pool) *Store {
	return &Store{pool: pool, q: store.New(pool)}
}

// Source returns the last loaded release for repositoryID, or (nil, nil) if none.
func (s *Store) Source(ctx context.Context, repositoryID string) (*RuleSource, error) {
	row, err := s.q.GetMetricRuleSource(ctx, repositoryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &RuleSource{
		RepositoryID:        row.RepositoryID,
		ProjectID:           row.ProjectID,
		RepoName:            row.RepoName,
		Version:             row.Version,
		CommitSHA:           row.CommitSha,
		Application:         row.Application,
		ApplicationDeclared: row.ApplicationDeclared,
		Deploys:             row.Deploys,
		LoadedAt:            row.LoadedAt.UTC(),
	}, nil
}

// RenameApplication updates a repository's application name when a docker release arrives.
func (s *Store) RenameApplication(ctx context.Context, repositoryID, application string, now time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)
	at := now.UTC().Truncate(time.Microsecond)
	app := application
	if err := qtx.UpdateMetricRuleSourceApplication(ctx, store.UpdateMetricRuleSourceApplicationParams{
		RepositoryID: repositoryID,
		Application:  &app,
	}); err != nil {
		return err
	}
	if err := qtx.UpdateMetricRulesApplication(ctx, store.UpdateMetricRulesApplicationParams{
		RepositoryID: repositoryID,
		Application:  &app,
		UpdatedAt:    at,
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Replace replaces repository's rule set atomically, returning appeared, changed, and removed transitions.
func (s *Store) Replace(ctx context.Context, src RuleSource, declared []MetricRule, now time.Time) ([]Transition, error) {
	at := now.UTC().Truncate(time.Microsecond)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)

	if err := qtx.UpsertMetricRuleSource(ctx, store.UpsertMetricRuleSourceParams{
		RepositoryID:        src.RepositoryID,
		ProjectID:           src.ProjectID,
		RepoName:            src.RepoName,
		Version:             src.Version,
		CommitSha:           src.CommitSHA,
		Application:         src.Application,
		ApplicationDeclared: src.ApplicationDeclared,
		Deploys:             src.Deploys,
		LoadedAt:            src.LoadedAt.UTC().Truncate(time.Microsecond),
	}); err != nil {
		return nil, err
	}

	existingRows, err := qtx.ListMetricRulesByRepositoryForUpdate(ctx, src.RepositoryID)
	if err != nil {
		return nil, err
	}
	held := make(map[string]store.MetricRule, len(existingRows))
	for _, r := range existingRows {
		held[r.RuleID] = r
	}

	ordered := append([]MetricRule(nil), declared...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].RuleID < ordered[j].RuleID })

	var transitions []Transition
	for _, rule := range ordered {
		defJSON, err := rule.Definition.MarshalJSONBytes()
		if err != nil {
			return nil, err
		}
		firstState := initialState(rule)
		firstNote := initialNote(rule)

		existing, found := held[rule.RuleID]
		if !found {
			if err := qtx.InsertMetricRule(ctx, store.InsertMetricRuleParams{
				RepositoryID: src.RepositoryID,
				RuleID:       rule.RuleID,
				ProjectID:    src.ProjectID,
				RepoName:     src.RepoName,
				Application:  rule.Application,
				Version:      src.Version,
				CommitSha:    src.CommitSHA,
				Definition:   defJSON,
				Error:        rule.Error,
				Note:         &firstNote,
				State:        firstState.String(),
				StateSince:   at,
				WarmingUp:    false,
				UpdatedAt:    at,
			}); err != nil {
				return nil, err
			}
			when, err := writeTransition(ctx, qtx, src.RepositoryID, rule.RuleID, nil, firstState, nil, at)
			if err != nil {
				return nil, err
			}
			toCopy := firstState
			transitions = append(transitions, Transition{
				RepositoryID: src.RepositoryID,
				ProjectID:    src.ProjectID,
				RepoName:     src.RepoName,
				RuleID:       rule.RuleID,
				From:         nil,
				To:           &toCopy,
				At:           when,
				Cause:        CauseAppeared,
				Version:      src.Version,
				Description:  rule.Definition.Description,
			})
			continue
		}
		delete(held, rule.RuleID)

		before, err := apigen.ParseMetricRuleState(existing.State)
		if err != nil {
			return nil, err
		}
		nextState := before
		nextNote := existing.Note
		nextSince := existing.StateSince
		nextVal := existing.LastValue
		nextWarm := existing.WarmingUp
		nextCovered := existing.CoveredFrom

		if rule.Error != nil || rule.Application == nil {
			nextState = firstState
			nextNote = &firstNote
		} else if before == apigen.MetricRuleStateInvalid || existing.Application == nil {
			nextState = apigen.MetricRuleStateNoData
			nextNote = &firstNote
		}
		changed := nextState != before
		if changed {
			nextSince = at
			nextVal = nil
			nextWarm = false
			nextCovered = nil
		}
		if err := qtx.UpdateMetricRuleDeclaration(ctx, store.UpdateMetricRuleDeclarationParams{
			RepositoryID: src.RepositoryID,
			RuleID:       rule.RuleID,
			ProjectID:    src.ProjectID,
			RepoName:     src.RepoName,
			Application:  rule.Application,
			Version:      src.Version,
			CommitSha:    src.CommitSHA,
			Definition:   defJSON,
			Error:        rule.Error,
			Note:         nextNote,
			State:        nextState.String(),
			StateSince:   nextSince,
			LastValue:    nextVal,
			WarmingUp:    nextWarm,
			CoveredFrom:  nextCovered,
			UpdatedAt:    at,
		}); err != nil {
			return nil, err
		}
		if changed {
			fromCopy := before
			toCopy := nextState
			when, err := writeTransition(ctx, qtx, src.RepositoryID, rule.RuleID, &fromCopy, nextState, nil, at)
			if err != nil {
				return nil, err
			}
			transitions = append(transitions, Transition{
				RepositoryID: src.RepositoryID,
				ProjectID:    src.ProjectID,
				RepoName:     src.RepoName,
				RuleID:       rule.RuleID,
				From:         &fromCopy,
				To:           &toCopy,
				At:           when,
				Cause:        CauseEvaluated,
				Version:      src.Version,
				OpenIssue:    existing.OpenIssue,
				Description:  rule.Definition.Description,
			})
		}
	}

	// Delete rules no longer declared.
	var goneIDs []string
	for id := range held {
		goneIDs = append(goneIDs, id)
	}
	sort.Strings(goneIDs)
	for _, id := range goneIDs {
		gone := held[id]
		var desc *string
		if d, err := ParseDefinitionJSON(gone.Definition); err == nil {
			desc = d.Description
		}
		fromCopy, err := apigen.ParseMetricRuleState(gone.State)
		if err != nil {
			return nil, err
		}
		transitions = append(transitions, Transition{
			RepositoryID: gone.RepositoryID,
			ProjectID:    gone.ProjectID,
			RepoName:     gone.RepoName,
			RuleID:       gone.RuleID,
			From:         &fromCopy,
			To:           nil,
			Value:        gone.LastValue,
			At:           at,
			Cause:        CauseRemoved,
			Version:      src.Version,
			OpenIssue:    gone.OpenIssue,
			Description:  desc,
		})
		if err := qtx.DeleteMetricRule(ctx, store.DeleteMetricRuleParams{
			RepositoryID: gone.RepositoryID,
			RuleID:       gone.RuleID,
		}); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return transitions, nil
}

// RepositoriesNamed are the repositories with metric rules that have the name.
func (s *Store) RepositoriesNamed(ctx context.Context, name string) ([]Repository, error) {
	rows, err := s.q.ListMetricRuleRepositoriesNamed(ctx, name)
	if err != nil {
		return nil, err
	}
	out := make([]Repository, len(rows))
	for i, row := range rows {
		out[i] = Repository{ID: row.RepositoryID, ProjectID: row.ProjectID}
	}
	return out, nil
}

// RepositoryNames are the names of the repositories with the ids, by id, each as
// of the newest release loaded. A repository without a loaded release is missing.
func (s *Store) RepositoryNames(ctx context.Context, ids []string) (map[string]string, error) {
	rows, err := s.q.ListRepositoryNames(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(rows))
	for _, row := range rows {
		out[row.RepositoryID] = row.RepoName
	}
	return out, nil
}

// List returns matching MetricRules; the zero state is every one. projects are
// what a rule's ProjectID may be, nil for every project.
func (s *Store) List(ctx context.Context, projects []string, repoID *string, state apigen.MetricRuleState) ([]MetricRule, error) {
	var held *string
	if !state.IsZero() {
		held = new(state.String())
	}
	rows, err := s.q.ListMetricRules(ctx, store.ListMetricRulesParams{
		ProjectIds:   projects,
		RepositoryID: repoID,
		State:        held,
	})
	if err != nil {
		return nil, err
	}
	out := make([]MetricRule, 0, len(rows))
	for _, r := range rows {
		mr, err := toMetricRule(r)
		if err != nil {
			return nil, err
		}
		out = append(out, mr)
	}
	sort.Slice(out, func(i, j int) bool {
		ri, rj := StateRank(out[i].State), StateRank(out[j].State)
		if ri != rj {
			return ri < rj
		}
		if !out[i].StateSince.Equal(out[j].StateSince) {
			return out[i].StateSince.After(out[j].StateSince)
		}
		if out[i].RepositoryID != out[j].RepositoryID {
			return out[i].RepositoryID < out[j].RepositoryID
		}
		return out[i].RuleID < out[j].RuleID
	})
	return out, nil
}

// Find returns one MetricRule or ErrNotFound.
func (s *Store) Find(ctx context.Context, repositoryID, ruleID string) (MetricRule, error) {
	row, err := s.q.GetMetricRule(ctx, store.GetMetricRuleParams{
		RepositoryID: repositoryID,
		RuleID:       ruleID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return MetricRule{}, ErrNotFound
	}
	if err != nil {
		return MetricRule{}, err
	}
	return toMetricRule(row)
}

// Transitions returns the latest limit state changes for a rule, newest first.
func (s *Store) Transitions(ctx context.Context, repositoryID, ruleID string, limit int) ([]MetricRuleTransitionDto, error) {
	rows, err := s.q.ListMetricRuleTransitions(ctx, store.ListMetricRuleTransitionsParams{
		RepositoryID: repositoryID,
		RuleID:       ruleID,
		Limit:        int32(limit),
	})
	if err != nil {
		return nil, err
	}
	out := make([]MetricRuleTransitionDto, len(rows))
	for i, r := range rows {
		to, err := apigen.ParseMetricRuleState(r.ToState)
		if err != nil {
			return nil, err
		}
		var from *apigen.MetricRuleState
		if r.FromState != nil {
			state, err := apigen.ParseMetricRuleState(*r.FromState)
			if err != nil {
				return nil, err
			}
			from = &state
		}
		out[i] = MetricRuleTransitionDto{
			At:    r.At.UTC(),
			From:  from,
			To:    &to,
			Value: r.Value,
		}
	}
	return out, nil
}

// Record persists one Evaluation onto a rule, returning a Transition if its state moved.
func (s *Store) Record(ctx context.Context, evaluated MetricRule, ev Evaluation, now time.Time) (*Transition, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)

	row, err := qtx.GetMetricRuleForUpdate(ctx, store.GetMetricRuleForUpdateParams{
		RepositoryID: evaluated.RepositoryID,
		RuleID:       evaluated.RuleID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	storedDef, err := ParseDefinitionJSON(row.Definition)
	if err != nil || !DefinitionsEqual(storedDef, evaluated.Definition) ||
		!strPtrEq(row.Application, evaluated.Application) ||
		!strPtrEq(row.Error, evaluated.Error) {
		return nil, nil
	}

	at := now.UTC().Truncate(time.Microsecond)
	var covered *time.Time
	if ev.CoveredFrom != nil {
		c := ev.CoveredFrom.UTC().Truncate(time.Microsecond)
		covered = &c
	}
	before, err := apigen.ParseMetricRuleState(row.State)
	if err != nil {
		return nil, err
	}
	nextSince := row.StateSince
	changed := ev.State != before
	if changed {
		nextSince = at
	}
	if err := qtx.UpdateMetricRuleEvaluation(ctx, store.UpdateMetricRuleEvaluationParams{
		RepositoryID: row.RepositoryID,
		RuleID:       row.RuleID,
		LastValue:    ev.Value,
		WarmingUp:    ev.WarmingUp,
		CoveredFrom:  covered,
		Note:         ev.Note,
		State:        ev.State.String(),
		StateSince:   nextSince,
		UpdatedAt:    at,
	}); err != nil {
		return nil, err
	}

	var tr *Transition
	if changed {
		fromCopy := before
		toCopy := ev.State
		when, err := writeTransition(ctx, qtx, row.RepositoryID, row.RuleID, &fromCopy, ev.State, ev.Value, at)
		if err != nil {
			return nil, err
		}
		tr = &Transition{
			RepositoryID: row.RepositoryID,
			ProjectID:    row.ProjectID,
			RepoName:     row.RepoName,
			RuleID:       row.RuleID,
			From:         &fromCopy,
			To:           &toCopy,
			Value:        ev.Value,
			At:           when,
			Cause:        CauseEvaluated,
			Version:      row.Version,
			OpenIssue:    row.OpenIssue,
			Description:  storedDef.Description,
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return tr, nil
}

// SetOpenIssue sets or clears open_issue on a rule; returns false when the rule is gone.
func (s *Store) SetOpenIssue(ctx context.Context, repositoryID, ruleID string, qualifiedID *string) (bool, error) {
	n, err := s.q.SetMetricRuleOpenIssue(ctx, store.SetMetricRuleOpenIssueParams{
		RepositoryID: repositoryID,
		RuleID:       ruleID,
		OpenIssue:    qualifiedID,
	})
	return n > 0, err
}

// InsertPoints inserts rule points ignoring duplicates; returns count of newly inserted rows.
func (s *Store) InsertPoints(ctx context.Context, points []RulePoint) (int64, error) {
	if len(points) == 0 {
		return 0, nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)

	var inserted int64
	for _, pt := range points {
		attrs, err := json.Marshal(pt.Attributes)
		if err != nil {
			return 0, err
		}
		if len(pt.Attributes) == 0 {
			attrs = []byte("{}")
		}
		var hist []byte
		if pt.Histogram != nil {
			hist, err = json.Marshal(pt.Histogram)
			if err != nil {
				return 0, err
			}
		}
		val := pt.Value
		n, err := qtx.InsertMetricRulePoint(ctx, store.InsertMetricRulePointParams{
			SourceKey:   pt.SourceKey,
			SeriesKey:   pt.SeriesKey,
			ObservedAt:  pt.ObservedAt.UTC().Truncate(time.Microsecond),
			Metric:      pt.Metric,
			Attributes:  attrs,
			MetricType:  pt.Type,
			Temporality: pt.Temporality,
			Value:       &val,
			Histogram:   hist,
		})
		if err != nil {
			return 0, err
		}
		inserted += n
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return inserted, nil
}

// Points loads stored points of (sourceKey, metric) observed at or after since.
func (s *Store) Points(ctx context.Context, sourceKey, metric string, since time.Time) ([]RulePoint, error) {
	rows, err := s.q.ListMetricRulePoints(ctx, store.ListMetricRulePointsParams{
		SourceKey:  sourceKey,
		Metric:     metric,
		ObservedAt: since.UTC().Truncate(time.Microsecond),
	})
	if err != nil {
		return nil, err
	}
	out := make([]RulePoint, 0, len(rows))
	for _, r := range rows {
		attrs := map[string]string{}
		if len(r.Attributes) > 0 {
			_ = json.Unmarshal(r.Attributes, &attrs)
		}
		var hist *Distribution
		if len(r.Histogram) > 0 && string(r.Histogram) != "null" {
			var d Distribution
			if err := json.Unmarshal(r.Histogram, &d); err == nil {
				hist = &d
			}
		}
		val := 0.0
		if r.Value != nil {
			val = *r.Value
		}
		out = append(out, RulePoint{
			SourceKey:   r.SourceKey,
			SeriesKey:   r.SeriesKey,
			ObservedAt:  r.ObservedAt.UTC(),
			Metric:      r.Metric,
			Attributes:  attrs,
			Type:        r.MetricType,
			Temporality: r.Temporality,
			Value:       val,
			Histogram:   hist,
		})
	}
	return out, nil
}

// OldestPoint returns the earliest stored point timestamp for (sourceKey, metric).
func (s *Store) OldestPoint(ctx context.Context, sourceKey, metric string) (*time.Time, error) {
	row, err := s.q.OldestMetricRulePoint(ctx, store.OldestMetricRulePointParams{
		SourceKey: sourceKey,
		Metric:    metric,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	u := row.UTC()
	return &u, nil
}

// PurgePointsBefore deletes metric_rule_point rows older than cutoff.
func (s *Store) PurgePointsBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	return s.q.PurgeMetricRulePointsBefore(ctx, cutoff.UTC().Truncate(time.Microsecond))
}

// PurgeUnread removes points for (sourceKey, metric) pairs no live rule reads.
func (s *Store) PurgeUnread(ctx context.Context, liveRead map[string]map[string]bool) (int64, error) {
	pairs, err := s.q.DistinctMetricRulePointPairs(ctx)
	if err != nil {
		return 0, err
	}
	var purged int64
	for _, pair := range pairs {
		if liveRead[pair.SourceKey][pair.Metric] {
			continue
		}
		n, err := s.q.DeleteMetricRulePointsByPair(ctx, store.DeleteMetricRulePointsByPairParams{
			SourceKey: pair.SourceKey,
			Metric:    pair.Metric,
		})
		if err != nil {
			return purged, err
		}
		purged += n
	}
	return purged, nil
}

// PurgeTransitionsBefore deletes metric_rule_transition rows older than cutoff.
func (s *Store) PurgeTransitionsBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	return s.q.PurgeMetricRuleTransitionsBefore(ctx, cutoff.UTC().Truncate(time.Microsecond))
}

// Clear truncates all metric_rule_* tables (test seam).
func (s *Store) Clear(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "TRUNCATE TABLE metric_rule_point, metric_rule_transition, metric_rule, metric_rule_source, metric_rule_pending_release")
	return err
}

func writeTransition(ctx context.Context, qtx *store.Queries, repoID, ruleID string, from *apigen.MetricRuleState, to apigen.MetricRuleState, val *float64, at time.Time) (time.Time, error) {
	latest, err := qtx.MaxMetricRuleTransitionAt(ctx, store.MaxMetricRuleTransitionAtParams{
		RepositoryID: repoID,
		RuleID:       ruleID,
	})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, err
	}
	when := at
	if err == nil && !when.After(latest) {
		when = latest.Add(time.Microsecond)
	}
	var before *string
	if from != nil {
		before = new(from.String())
	}
	if err := qtx.InsertMetricRuleTransition(ctx, store.InsertMetricRuleTransitionParams{
		RepositoryID: repoID,
		RuleID:       ruleID,
		At:           when,
		FromState:    before,
		ToState:      to.String(),
		Value:        val,
	}); err != nil {
		return time.Time{}, err
	}
	return when.UTC(), nil
}

func toMetricRule(r store.MetricRule) (MetricRule, error) {
	def, err := ParseDefinitionJSON(r.Definition)
	if err != nil {
		return MetricRule{}, err
	}
	state, err := apigen.ParseMetricRuleState(r.State)
	if err != nil {
		return MetricRule{}, err
	}
	var cov *time.Time
	if r.CoveredFrom != nil {
		u := r.CoveredFrom.UTC()
		cov = &u
	}
	return MetricRule{
		RepositoryID: r.RepositoryID,
		RuleID:       r.RuleID,
		ProjectID:    r.ProjectID,
		RepoName:     r.RepoName,
		Application:  r.Application,
		Version:      r.Version,
		CommitSHA:    r.CommitSha,
		Definition:   def,
		Error:        r.Error,
		Note:         r.Note,
		State:        state,
		StateSince:   r.StateSince.UTC(),
		LastValue:    r.LastValue,
		WarmingUp:    r.WarmingUp,
		CoveredFrom:  cov,
		OpenIssue:    r.OpenIssue,
		UpdatedAt:    r.UpdatedAt.UTC(),
	}, nil
}

func initialState(r MetricRule) apigen.MetricRuleState {
	if r.Error != nil {
		return apigen.MetricRuleStateInvalid
	}
	return apigen.MetricRuleStateNoData
}

func initialNote(r MetricRule) string {
	if r.Error != nil {
		return *r.Error
	}
	if r.Application == nil {
		return NoteDeploysNothing
	}
	return NoteNotEvaluated
}

// QueueRelease holds rel as its repository's pending release unless a release
// of the same or a newer version is already pending, so the queue keeps only
// the newest release per repository. It reports whether rel was kept.
func (s *Store) QueueRelease(ctx context.Context, rel Release, now time.Time) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)
	held, err := qtx.GetMetricRulePendingReleaseForUpdate(ctx, rel.RepositoryID)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return false, err
	case CompareCalver(rel.Version, held.Version) <= 0:
		return false, nil
	}
	if err := qtx.UpsertMetricRulePendingRelease(ctx, store.UpsertMetricRulePendingReleaseParams{
		RepositoryID: rel.RepositoryID,
		ProjectID:    rel.ProjectID,
		RepoName:     rel.RepoName,
		Version:      rel.Version,
		PackageType:  rel.PackageType,
		PackageName:  rel.PackageName,
		QueuedAt:     now.UTC().Truncate(time.Microsecond),
	}); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// PendingReleases lists the queued releases, one per repository.
func (s *Store) PendingReleases(ctx context.Context) ([]Release, error) {
	rows, err := s.q.ListMetricRulePendingReleases(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Release, 0, len(rows))
	for _, r := range rows {
		out = append(out, Release{
			RepositoryID: r.RepositoryID,
			ProjectID:    r.ProjectID,
			RepoName:     r.RepoName,
			Version:      r.Version,
			PackageType:  r.PackageType,
			PackageName:  r.PackageName,
		})
	}
	return out, nil
}

// DropPendingRelease removes rel from the queue, unless a newer release of its
// repository has replaced it meanwhile.
func (s *Store) DropPendingRelease(ctx context.Context, rel Release) error {
	return s.q.DeleteMetricRulePendingRelease(ctx, store.DeleteMetricRulePendingReleaseParams{
		RepositoryID: rel.RepositoryID,
		Version:      rel.Version,
	})
}
