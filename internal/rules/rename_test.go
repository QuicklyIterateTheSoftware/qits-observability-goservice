package rules_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// A release that names the repository as it was called before its rename is read
// and stored under the present name, also when it was queued; the repository is
// found by that name, and its old one is free for another repository.
func TestAReleaseFromBeforeARenameIsReadUnderTheNewName(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	st := rules.NewStore(pool)
	src := newRuleSource().rules("2026.1220.1", diskRules).rules("2026.1220.2", diskRules)
	svc := rules.NewService(st, nil, src, nil, nil, "", 0, nil, nil)
	release := func(id, name, version string) rules.Release {
		return rules.Release{RepositoryID: id, ProjectID: "qits", RepoName: name, Version: version}
	}
	if err := svc.QueueRelease(ctx, release("r1", "old", "2026.1220.1")); err != nil {
		t.Fatal(err)
	}
	if err := svc.HandleRename(ctx, rules.Rename{RepositoryID: "r1", NewName: "new", At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if pending, err := st.PendingReleases(ctx); err != nil || len(pending) != 1 || pending[0].RepoName != "new" {
		t.Fatalf("pending = %+v, %v", pending, err)
	}
	if n, err := svc.ApplyPendingReleases(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	for _, rel := range []rules.Release{release("r1", "old", "2026.1220.2"), release("r2", "old", "2026.1220.1")} {
		if _, err := svc.HandleRelease(ctx, rel, nil); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"new@2026.1220.1", "new@2026.1220.2", "old@2026.1220.1"}
	for i, w := range want {
		if got := src.reads[2*i : 2*i+2]; !slices.Equal(got, []string{w + " " + deploymentsPath, w + " " + rulesPath}) {
			t.Fatalf("reads %v, want of %s", got, w)
		}
	}
	for name, id := range map[string]string{"new": "r1", "old": "r2"} {
		if found, err := svc.RepositoriesNamed(ctx, name); err != nil || len(found) != 1 || found[0].ID != id {
			t.Fatalf("%s: %+v, %v", name, found, err)
		}
		if held, err := st.Source(ctx, id); err != nil || held.RepoName != name {
			t.Fatalf("source of %s: %+v, %v", id, held, err)
		}
	}
}
