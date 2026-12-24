package telemetry_test

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// Clear, DropSource and the ring's failure paths, which the rotation tests do not reach.

func TestRingClearDropsEverySourceAndResetsTheCaches(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	ctx := context.Background()
	// A quote in the source name must survive the partition DDL's literal.
	quoted := map[string]string{"service.name": "it's"}
	f.spans(t, qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 5, quoted, 1))
	m := qPoint("m", nil, map[string]string{"service.name": "svc"}, 2)
	m.Metadata = map[string]string{telemetry.SeriesLimitKey: "3"}
	f.metrics(t, m)
	if got, _ := f.query.Sources(ctx, telemetry.AllWorkspaces()); len(got) != 2 || got[0].Key != "_service/it's" {
		t.Fatalf("sources before Clear = %+v", got)
	}

	f.clk.advance(time.Hour)
	if err := f.ring.Clear(ctx); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if got, _ := f.query.Sources(ctx, telemetry.AllWorkspaces()); len(got) != 0 {
		t.Errorf("sources after Clear = %+v", got)
	}
	if !f.ring.StartedAt().Equal(f.clk.now) {
		t.Errorf("startedAt = %v, want the clear time %v", f.ring.StartedAt(), f.clk.now)
	}
	// The caches were reset with the tables: the same source is created again from scratch.
	f.spans(t, qSpan(traceIDA, "s1", "", "root", "svc", 1e9, 5, quoted, 3))
	if got, _ := f.query.Sources(ctx, telemetry.AllWorkspaces()); len(got) != 1 || got[0].Spans != 1 {
		t.Errorf("sources after re-adding = %+v", got)
	}

	// DropSource derives the partition key when none is given.
	if err := f.ring.DropSource(ctx, "_service/it's", ""); err != nil {
		t.Fatalf("DropSource: %v", err)
	}
	if got, _ := f.query.Sources(ctx, telemetry.AllWorkspaces()); len(got) != 0 {
		t.Errorf("sources after DropSource = %+v", got)
	}
}

func TestRingClearWithoutTheStateTableIsANoOp(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	f.exec(t, `DROP TABLE telemetry_ring_state`)
	if err := f.ring.Clear(context.Background()); err != nil {
		t.Errorf("Clear on a schema without the ring: %v", err)
	}
}

func TestRingSurfacesDatabaseFailures(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	res := map[string]string{"service.name": "svc"}
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	calls := map[string]func() error{
		"AddSpans": func() error {
			return f.ring.AddSpans(dead, []telemetry.StoredSpan{qSpan("t", "s", "", "n", "svc", 1, 1, res, 1)})
		},
		"AddLogs":    func() error { return f.ring.AddLogs(dead, []telemetry.StoredLog{qLog("", "svc", "b", 9, 1, res, 1)}) },
		"AddMetrics": func() error { return f.ring.AddMetrics(dead, []telemetry.MetricPoint{qPoint("m", nil, res, 1)}) },
		"RecordShed": func() error {
			return f.ring.RecordShed(dead, telemetry.KindLogs, map[telemetry.Source]int64{{Key: "_service/svc"}: 1})
		},
		"Clear":      func() error { return f.ring.Clear(dead) },
		"DropSource": func() error { return f.ring.DropSource(dead, "_service/svc", "") },
		"CleanupIdleWorkspaces": func() error {
			_, err := f.ring.CleanupIdleWorkspaces(dead)
			return err
		},
		"EnforceMaxSources": func() error { return f.ring.EnforceMaxSources(dead, "") },
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s with a cancelled context succeeded", name)
		}
	}
	// Nothing to record is not a failure, and a non-positive count is skipped.
	if err := f.ring.RecordShed(dead, telemetry.KindLogs, nil); err != nil {
		t.Errorf("RecordShed(nil): %v", err)
	}
	if err := f.ring.RecordShed(dead, telemetry.KindLogs, map[telemetry.Source]int64{{Key: "_service/svc"}: 0}); err != nil {
		t.Errorf("RecordShed(0): %v", err)
	}
}
