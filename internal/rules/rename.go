package rules

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-observability-goservice/internal/store"
)

// A stored repository name follows the git host's (qits-5162): on the metric
// rules, their source and the queued releases. The name comes from the rename
// event, the latest by its time, and wins over the one in a release: a release
// may be older than the rename. Rows are found by the repository's id alone,
// never by a name, which another repository may have by now. What was sent
// (RuleStateChanged, an issue's text) keeps the name of its time.

// Rename is what is read of a RepositoryRenamed. An archive and an unarchive
// rename the repository and send it too.
type Rename struct {
	RepositoryID string    `json:"repositoryId"`
	NewName      string    `json:"newName"`
	At           time.Time `json:"-"` // when the event occurred
}

// HandleRename keeps the new name and gives it to the repository's rows. It is
// kept for a repository without rules too: a release of it may come later.
func (s *Service) HandleRename(ctx context.Context, r Rename) error {
	id, name := strings.TrimSpace(r.RepositoryID), strings.TrimSpace(r.NewName)
	if id == "" || name == "" {
		return nil
	}
	s.releaseMu.Lock() // a release that is being loaded has the old name
	defer s.releaseMu.Unlock()
	if err := s.Store.RecordRename(ctx, id, name, r.At); err != nil {
		return err
	}
	return s.FollowNames(ctx)
}

// FollowNames gives every row its repository's present name. Run regularly, it
// corrects an old name that an older replica wrote.
func (s *Service) FollowNames(ctx context.Context) error {
	rows, err := s.Store.FollowNames(ctx)
	if err == nil && rows > 0 {
		s.Log.Info("renamed repositories' metric rules have the new name", "rows", rows)
	}
	return err
}

// RecordRename keeps the name of a repository, unless a later rename is known.
func (s *Store) RecordRename(ctx context.Context, repositoryID, name string, at time.Time) error {
	return s.q.RecordRepositoryName(ctx, store.RecordRepositoryNameParams{RepositoryID: repositoryID, Name: name, RenamedAt: at.UTC()})
}

// FollowNames gives every row of a renamed repository its present name, and
// counts them.
func (s *Store) FollowNames(ctx context.Context) (int64, error) {
	return s.q.FollowRepositoryNames(ctx)
}

// PresentName is the name of a repository since its last rename, else released,
// the one its release gave.
func (s *Store) PresentName(ctx context.Context, repositoryID, released string) (string, error) {
	name, err := s.q.GetRepositoryName(ctx, repositoryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return released, nil
	}
	return name, err
}
