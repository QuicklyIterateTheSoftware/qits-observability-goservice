package bus_test

import (
	"context"
	"errors"
	"testing"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/bus"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

type decl map[string]*peers.Blob

func (d decl) Read(_ context.Context, _, _, ver, path string) (*peers.Blob, error) {
	return d[ver+"|"+path], nil
}

const rulesYAML = `rules:
  - id: target-disk-free-bytes
    description: free disk bytes
    metric: qits.targets.storage.free.min
    aggregation: max
    window: 2m
    warn: 26843545600
    crit: 12884901888
    direction: below
`

func frame(version string) eventstream.Frame {
	return eventstream.Frame{ID: "e-" + version, Name: "SoftwareRelease", Payload: `{"packageName":"qits/qits-system-go",` +
		`"packageType":"docker","projectId":"qits","repoId":"repo-1","repoName":"qits-system-goservice",` +
		`"repository":"repo-1","version":"` + version + `"}`}
}

func TestReleaseListenerQueuesWhileCatchingUpAndLoadsOnceCaughtUp(t *testing.T) {
	ctx := context.Background()
	svc := rules.NewService(rules.NewStore(testkit.OpenDB(t)), nil, decl{
		"2026.1220.150000|.config/qits/observability.yml": {Text: rulesYAML},
		"2026.1220.160000|.config/qits/observability.yml": {Text: rulesYAML},
	}, nil, nil, "", 0, nil, nil)
	caughtUp := errors.New("catching up")
	var l eventstream.Listener
	for _, x := range bus.Listeners(bus.Deps{Rules: svc, CaughtUp: func(context.Context) error { return caughtUp }}) {
		if x.ConsumerID == bus.ConsumerRuleReleases {
			l = x
		}
	}
	if !l.ReplayFromEpoch {
		t.Fatal("the release consumer must replay from the epoch")
	}

	// During the catch-up a release is queued, not loaded.
	if err := l.Handle(ctx, nil, frame("2026.1220.150000")); err != nil {
		t.Fatal(err)
	}
	if list, _ := svc.List(ctx, nil, nil, apigen.MetricRuleState{}); len(list) != 0 {
		t.Fatalf("a replayed release loaded at once: %+v", list)
	}
	pending, err := svc.Store.PendingReleases(ctx)
	if err != nil || len(pending) != 1 || pending[0].RepositoryID != "repo-1" {
		t.Fatalf("pending = %+v, %v; want repo-1 queued from its repoId", pending, err)
	}

	// Caught up, a live release loads at once.
	caughtUp = nil
	if err := l.Handle(ctx, nil, frame("2026.1220.160000")); err != nil {
		t.Fatal(err)
	}
	list, _ := svc.List(ctx, nil, nil, apigen.MetricRuleState{})
	if len(list) != 1 || list[0].RepositoryID != "repo-1" || list[0].Version != "2026.1220.160000" {
		t.Fatalf("live release did not load: %+v", list)
	}
	// The older queued release drains without overwriting it.
	if _, err := svc.ApplyPendingReleases(ctx); err != nil {
		t.Fatal(err)
	}
	if list, _ := svc.List(ctx, nil, nil, apigen.MetricRuleState{}); len(list) != 1 || list[0].Version != "2026.1220.160000" {
		t.Fatalf("the queued older release overwrote the live one: %+v", list)
	}
}
