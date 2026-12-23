package rules_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// A SoftwareRelease exactly as qits-release-service publishes it (qits-4266):
// the repository id is `repoId` (and `repository`), never `repositoryId`.
const releasePayload = `{"packageName":"qits/qits-system-go","packageType":"docker","priority":"LOWEST",` +
	`"projectId":"qits","releaseRequestQualifiedId":"qsygs-rr-40",` +
	`"repoId":"01a29454-6312-7201-862d-8a1eeb8c45c2","repoName":"qits-system-goservice",` +
	`"repository":"01a29454-6312-7201-862d-8a1eeb8c45c2","section":"artifacts","version":"2026.1220.160000"}`

const diskRules = `rules:
  - id: target-disk-free-share
    description: free disk share
    metric: qits.targets.storage.free.ratio.min
    aggregation: max
    window: 2m
    warn: 0.2
    crit: 0.1
    direction: below
`

// recordingDecl serves declarations per version and records every version read.
type recordingDecl struct {
	mu    sync.Mutex
	files map[string]*peers.Blob
	reads []string
}

func (d *recordingDecl) Read(_ context.Context, _, _, ver, path string) (*peers.Blob, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reads = append(d.reads, ver)
	return d.files[ver+"|"+path], nil
}

func (d *recordingDecl) versionsRead() map[string]bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := map[string]bool{}
	for _, v := range d.reads {
		out[v] = true
	}
	return out
}

func ruleFile(ruleID string) *peers.Blob {
	return &peers.Blob{Text: strings.Replace(diskRules, "target-disk-free-share", ruleID, 1), CommitSHA: "sha-" + ruleID}
}

func TestReleaseReadsRepoIDFromSoftwareRelease(t *testing.T) {
	var rel rules.Release
	if err := json.Unmarshal([]byte(releasePayload), &rel); err != nil {
		t.Fatal(err)
	}
	if rel.RepositoryID != "01a29454-6312-7201-862d-8a1eeb8c45c2" {
		t.Fatalf("RepositoryID = %q, want the event's repoId", rel.RepositoryID)
	}
	var fallback rules.Release
	if err := json.Unmarshal([]byte(`{"repository":"r-1","projectId":"qits","repoName":"x","version":"1"}`), &fallback); err != nil {
		t.Fatal(err)
	}
	if fallback.RepositoryID != "r-1" {
		t.Fatalf("RepositoryID = %q, want the `repository` fallback", fallback.RepositoryID)
	}
}

func TestSoftwareReleaseWithRepoIDLoadsTheRepositorysRules(t *testing.T) {
	ctx := context.Background()
	st := rules.NewStore(testkit.OpenDB(t))
	now := time.Date(2026, 12, 20, 16, 0, 0, 0, time.UTC)
	decl := fakeDecl{
		"2026.1220.160000|.config/qits/deployments.yml":   {Text: "application: qits-system-go\n", CommitSHA: "c62e71c"},
		"2026.1220.160000|.config/qits/observability.yml": {Text: diskRules, CommitSHA: "c62e71c"},
	}
	svc := rules.NewService(st, nil, decl, nil, nil, "", 0, func() time.Time { return now }, nil)

	var rel rules.Release
	if err := json.Unmarshal([]byte(releasePayload), &rel); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.HandleRelease(ctx, rel, nil); err != nil {
		t.Fatalf("HandleRelease: %v", err)
	}
	r, _, _, err := svc.Get(ctx, "01a29454-6312-7201-862d-8a1eeb8c45c2", "target-disk-free-share")
	if err != nil {
		t.Fatalf("rule not loaded from the release's repoId: %v", err)
	}
	if r.Version != "2026.1220.160000" {
		t.Fatalf("rule version = %q", r.Version)
	}
}

func TestSoftwareReleaseWithoutRepositoryIDWarnsAndSkips(t *testing.T) {
	ctx := context.Background()
	st := rules.NewStore(testkit.OpenDB(t))
	decl := &recordingDecl{files: map[string]*peers.Blob{}}
	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	svc := rules.NewService(st, nil, decl, nil, nil, "", 0, nil, log)

	var rel rules.Release
	if err := json.Unmarshal([]byte(`{"repositoryId":"ignored","projectId":"qits","repoName":"qits-demo","version":"2026.1220.160000"}`), &rel); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.HandleRelease(ctx, rel, nil); err != nil {
		t.Fatalf("HandleRelease: %v", err)
	}
	if err := svc.QueueRelease(ctx, rel); err != nil {
		t.Fatalf("QueueRelease: %v", err)
	}
	if len(decl.reads) != 0 {
		t.Fatalf("an id-less release read declarations: %v", decl.reads)
	}
	if pending, _ := st.PendingReleases(ctx); len(pending) != 0 {
		t.Fatalf("an id-less release was queued: %+v", pending)
	}
	out := logs.String()
	if strings.Count(out, "level=WARN") != 2 || !strings.Contains(out, "missing=repoId") || !strings.Contains(out, "repoName=qits-demo") {
		t.Fatalf("expected a WARN naming the missing repoId per skip, got:\n%s", out)
	}
}

func TestReplayAppliesOnlyTheNewestReleasePerRepository(t *testing.T) {
	ctx := context.Background()
	st := rules.NewStore(testkit.OpenDB(t))
	decl := &recordingDecl{files: map[string]*peers.Blob{
		"2026.1201.100000|.config/qits/observability.yml": ruleFile("old-rule"),
		"2026.1210.100000|.config/qits/observability.yml": ruleFile("newest-rule"),
		"2026.1205.100000|.config/qits/observability.yml": ruleFile("middle-rule"),
		"2026.1202.100000|.config/qits/observability.yml": ruleFile("other-rule"),
	}}
	svc := rules.NewService(st, nil, decl, nil, nil, "", 0, nil, nil)

	release := func(repo, version string) rules.Release {
		return rules.Release{RepositoryID: repo, ProjectID: "qits", RepoName: repo, Version: version, PackageType: "docker", PackageName: "qits/" + repo}
	}
	// The log replays oldest first, with a repeated version (one event per
	// package) and a late event for an older version.
	for _, rel := range []rules.Release{
		release("repo-a", "2026.1201.100000"),
		release("repo-b", "2026.1202.100000"),
		release("repo-a", "2026.1210.100000"),
		release("repo-a", "2026.1210.100000"),
		release("repo-a", "2026.1205.100000"),
	} {
		if err := svc.QueueRelease(ctx, rel); err != nil {
			t.Fatalf("QueueRelease: %v", err)
		}
	}
	if len(decl.reads) != 0 {
		t.Fatalf("queueing read declarations: %v", decl.reads)
	}
	n, err := svc.ApplyPendingReleases(ctx)
	if err != nil || n != 2 {
		t.Fatalf("ApplyPendingReleases = %d, %v; want 2 releases settled", n, err)
	}
	read := decl.versionsRead()
	if !read["2026.1210.100000"] || !read["2026.1202.100000"] || read["2026.1201.100000"] || read["2026.1205.100000"] {
		t.Fatalf("replay read superseded versions: %v", decl.reads)
	}
	list, err := svc.List(ctx, nil, strPtr("repo-a"), apigen.MetricRuleState{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].RuleID != "newest-rule" || list[0].Version != "2026.1210.100000" {
		t.Fatalf("repo-a rules = %+v, want only newest-rule at 2026.1210.100000", list)
	}
	if pending, _ := st.PendingReleases(ctx); len(pending) != 0 {
		t.Fatalf("queue not drained: %+v", pending)
	}

	// An older release arriving after the newest loaded never overwrites it.
	if _, err := svc.HandleRelease(ctx, release("repo-a", "2026.1205.100000"), nil); err != nil {
		t.Fatal(err)
	}
	if list, _ := svc.List(ctx, nil, strPtr("repo-a"), apigen.MetricRuleState{}); len(list) != 1 || list[0].RuleID != "newest-rule" {
		t.Fatalf("an older release overwrote the newest: %+v", list)
	}
}
