package memory_test

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// A nil tracker (memory tracking not wired) takes points and flushes nothing.
func TestNilTrackerIsNoOp(t *testing.T) {
	var tr *memory.Tracker
	tr.Offer([]telemetry.MetricPoint{point(memory.PeakMetric, "s", "v", "c", day0, 1, nil)})
	if tr.Flush(context.Background()) != 0 {
		t.Fatal("nil tracker flushed")
	}
}

// Points that are not memory series, lack a service or container, are a workspace's, or are NaN
// or negative are ignored; a point without an epoch takes its receive time.
func TestOfferFiltersAndFallsBackToReceiveTime(t *testing.T) {
	ctx := context.Background()
	now := day0.Add(12 * time.Hour)
	tr := memory.NewTracker(testkit.OpenDB(t), func() time.Time { return now }, nil)
	tr.Offer(nil)

	received := point(memory.EventsMetric, "qits-a", "v1", "c1", day0, 4, ev("oom"))
	received.EpochNanos = 0
	received.ReceivedAtMillis = day0.Add(time.Hour).UnixMilli()
	noService := point(memory.PeakMetric, "", "v1", "c1", day0, 1, nil)
	nan := point(memory.PeakMetric, "qits-a", "v1", "c1", day0, 0, nil)
	nan.Value = nan.Value / nan.Value // NaN without a constant
	workspace := point(memory.PeakMetric, "qits-a", "v1", "c1", day0, 1<<40, nil)
	workspace.ResourceAttributes[telemetry.WorkspaceAttribute] = "ws-1"
	program := point(memory.PeakMetric, "qits-a", "v1", "c1", day0, 1<<40, nil)
	program.ResourceAttributes[telemetry.ProgramAttribute] = "true"
	tr.Offer([]telemetry.MetricPoint{
		workspace, program,
		point("container.cpu.usage", "qits-a", "v1", "c1", day0, 99, nil),
		noService, nan,
		point(memory.PeakMetric, "qits-a", "v1", "c1", day0, -1, nil),
		received,
		point(memory.EventsMetric, "qits-a", "v1", "c1", day0.Add(2*time.Hour), 2, ev("oom")),
		point(memory.EventsMetric, "qits-a", "v1", "c1", day0.Add(2*time.Hour), 7, ev("something-else")),
		// An older limit reading does not replace a newer one.
		point(memory.LimitMetric, "qits-a", "v1", "c1", day0.Add(3*time.Hour), 512, nil),
		point(memory.LimitMetric, "qits-a", "v1", "c1", day0.Add(2*time.Hour), 256, nil),
	})
	if got := tr.Flush(ctx); got != 1 {
		t.Fatalf("Flush wrote %d rows, want 1", got)
	}
	rep, err := tr.Report(ctx, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	if rep.Days != memory.DefaultDays || len(rep.Services) != 1 {
		t.Fatalf("report = %+v", rep)
	}
	s := rep.Services[0]
	if s.OOMEvents != 4 || s.PeakBytes != nil || s.LimitBytes == nil || *s.LimitBytes != 512 {
		t.Fatalf("service = %+v", s)
	}
	if v := s.Versions[0]; v.FirstSeenAt == nil || v.FirstSeenAt.Format(time.RFC3339) != "2026-01-01T01:00:00Z" {
		t.Fatalf("first sighting from the receive time: %+v", v)
	}
}

// A failed write stays pending and lands on the next flush; rows of days
// before yesterday are forgotten after a flush.
func TestFlushRequeuesAFailedWriteAndForgetsOldDays(t *testing.T) {
	ctx := context.Background()
	now := day0.AddDate(0, 0, 5).Add(time.Hour)
	tr := memory.NewTracker(testkit.OpenDB(t), func() time.Time { return now }, nil)
	old := point(memory.PeakMetric, "qits-a", "v1", "c1", day0, 100, nil)
	tr.Offer([]telemetry.MetricPoint{old})

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got := tr.Flush(cancelled); got != 0 {
		t.Fatalf("a cancelled flush wrote %d", got)
	}
	if got := tr.Flush(ctx); got != 1 {
		t.Fatalf("the requeued row must land: wrote %d", got)
	}
	// day0 is before yesterday, so it was forgotten: the same reading writes again.
	tr.Offer([]telemetry.MetricPoint{old})
	if got := tr.Flush(ctx); got != 1 {
		t.Fatalf("a forgotten day writes again: wrote %d", got)
	}

	cancelled2, cancel2 := context.WithCancel(ctx)
	cancel2()
	if _, err := tr.Report(cancelled2, 5, "qits-a"); err == nil {
		t.Fatal("a failing read must fail the report")
	}
}

func TestPruneDefaultsRetentionAndClear(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := day0.AddDate(0, 0, 40)
	tr := memory.NewTracker(pool, func() time.Time { return now }, nil)
	for _, back := range []int{0, 34, 36} {
		k := memory.Key{Service: "qits-a", Version: "v1", Container: "c1", Day: now.AddDate(0, 0, -back)}
		if err := tr.Put(ctx, k, memory.Day{Peak: ptr(1)}); err != nil {
			t.Fatal(err)
		}
	}
	gone, err := tr.Prune(ctx, 0)
	if err != nil || gone != 1 {
		t.Fatalf("default retention pruned %d, %v; want the 36-day-old row", gone, err)
	}
	tr.Offer([]telemetry.MetricPoint{point(memory.PeakMetric, "qits-a", "v1", "c1", now, 5, nil)})
	if err := tr.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if got := tr.Flush(ctx); got != 0 {
		t.Fatalf("Clear must drop pending rows; flushed %d", got)
	}
	rep, _ := tr.Report(ctx, memory.MaxDays+5, "")
	if rep.Days != memory.MaxDays || len(rep.Services) != 0 {
		t.Fatalf("after Clear: %+v", rep)
	}
}

// Versions sort by last day, then by name, newest first; a version's first
// day is its earliest row whichever container comes first.
func TestBuildSortsVersionsByLastDayThenName(t *testing.T) {
	d1 := day0.AddDate(0, 0, 1)
	rows := []store.MemoryDaily{
		{ServiceName: "qits-a", Version: "v1", ContainerID: "c1", Day: d1},
		{ServiceName: "qits-a", Version: "v1", ContainerID: "c4", Day: day0},
		{ServiceName: "qits-a", Version: "v2", ContainerID: "c2", Day: d1},
		{ServiceName: "qits-a", Version: "v0", ContainerID: "c3", Day: day0},
	}
	rep := memory.Build(rows, 2, day0, d1)
	vs := rep.Services[0].Versions
	if len(vs) != 3 || vs[0].Version != "v2" || vs[1].Version != "v1" || vs[2].Version != "v0" {
		t.Fatalf("versions = %+v", vs)
	}
	if vs[1].FirstDay != "2026-01-01" || vs[1].LastDay != "2026-01-02" {
		t.Fatalf("v1 days = %s..%s", vs[1].FirstDay, vs[1].LastDay)
	}
}
