package memory_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

var day0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func point(name, service, version, container string, at time.Time, v float64, attrs map[string]string) telemetry.MetricPoint {
	res := map[string]string{"service.name": service, "service.version": version}
	if container != "" {
		res["container.id"] = container
	}
	return telemetry.MetricPoint{
		Name: name, Value: v, EpochNanos: at.UnixNano(), Attributes: attrs,
		ServiceName: service, ResourceAttributes: res,
	}
}

func ev(event string) map[string]string { return map[string]string{"event": event} }

func ptr(v int64) *int64 { return &v }

// TestTrackerKeepsDailyPeaksAcrossARestart: points fold into one row per
// container and day, a second tracker on the same database (an
// observability restart) reports them, and only rows that moved are written.
func TestTrackerKeepsDailyPeaksAcrossARestart(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := day0.Add(36 * time.Hour) // 2026-01-02 12:00
	clock := func() time.Time { return now }
	tr := memory.NewTracker(pool, clock, nil)

	d1 := day0.Add(10 * time.Hour)
	d2 := day0.Add(30 * time.Hour)
	tr.Offer([]telemetry.MetricPoint{
		point(memory.PeakMetric, "qits-a", "v1", "c1", d1, 100, nil),
		point(memory.PeakMetric, "qits-a", "v1", "c1", d1.Add(time.Minute), 150, nil),
		point(memory.LimitMetric, "qits-a", "v1", "c1", d1, 256, nil),
		point(memory.EventsMetric, "qits-a", "v1", "c1", d1, 3, ev("max")),
		point(memory.EventsMetric, "qits-a", "v1", "c1", d1, 0, ev("oom_kill")),
		// Next day, same container: counters cumulative.
		point(memory.PeakMetric, "qits-a", "v1", "c1", d2, 160, nil),
		point(memory.EventsMetric, "qits-a", "v1", "c1", d2, 5, ev("max")),
		point(memory.EventsMetric, "qits-a", "v1", "c1", d2, 1, ev("oom_kill")),
		point(memory.LimitMetric, "qits-a", "v1", "c1", d2, 256, nil),
		// A new version in a new container, with a raised limit.
		point(memory.PeakMetric, "qits-a", "v2", "c2", d2, 90, nil),
		point(memory.LimitMetric, "qits-a", "v2", "c2", d2.Add(time.Hour), 512, nil),
		// No container.id: a self-report, left to the ring.
		point(memory.PeakMetric, "qits-a", "v1", "", d2, 9999, nil),
		// Not a memory series.
		point("jvm.memory.used", "qits-b", "v1", "c3", d2, 1, nil),
	})
	if got := tr.Flush(ctx); got != 3 {
		t.Fatalf("Flush wrote %d rows, want 3", got)
	}
	// The same readings again move nothing.
	tr.Offer([]telemetry.MetricPoint{point(memory.PeakMetric, "qits-a", "v1", "c1", d2, 120, nil)})
	if got := tr.Flush(ctx); got != 0 {
		t.Fatalf("a lower peak wrote %d rows, want 0", got)
	}

	restarted := memory.NewTracker(pool, clock, nil)
	rep, err := restarted.Report(ctx, 10, "")
	if err != nil {
		t.Fatal(err)
	}
	if rep.Days != 10 || rep.From != "2025-12-24" || rep.Until != "2026-01-02" {
		t.Fatalf("window = %d %s..%s", rep.Days, rep.From, rep.Until)
	}
	if len(rep.Services) != 1 {
		t.Fatalf("services = %+v, want qits-a alone", rep.Services)
	}
	s := rep.Services[0]
	if s.Service != "qits-a" || *s.PeakBytes != 160 || *s.LimitBytes != 512 || *s.PeakDay != "2026-01-02" {
		t.Errorf("service = %s peak %v limit %v on %v", s.Service, *s.PeakBytes, *s.LimitBytes, *s.PeakDay)
	}
	// 3 hits on day one, 2 more on day two; one kill on day two.
	if s.LimitHits != 5 || s.OOMKills != 1 {
		t.Errorf("limit hits %d, oom kills %d; want 5 and 1", s.LimitHits, s.OOMKills)
	}
	if len(s.Versions) != 2 || s.Versions[0].Version != "v2" || *s.Versions[0].PeakBytes != 90 ||
		*s.Versions[0].LimitBytes != 512 || s.Versions[1].Version != "v1" || *s.Versions[1].PeakBytes != 160 ||
		s.Versions[1].FirstDay != "2026-01-01" || s.Versions[1].LastDay != "2026-01-02" {
		t.Errorf("versions = %+v", s.Versions)
	}
	if len(s.Daily) != 2 || s.Daily[0].LimitHits != 3 || s.Daily[1].LimitHits != 2 || s.Daily[1].OOMKills != 1 ||
		*s.Daily[0].PeakBytes != 150 || *s.Daily[1].PeakBytes != 160 {
		t.Errorf("daily = %+v", s.Daily)
	}

	// The window: one day sees only today, counting from yesterday's reading.
	one, err := restarted.Report(ctx, 1, "qits-a")
	if err != nil {
		t.Fatal(err)
	}
	if got := one.Services[0]; got.LimitHits != 2 || len(got.Daily) != 1 {
		t.Errorf("one day = %+v", got)
	}
	none, err := restarted.Report(ctx, 10, "qits-unknown")
	if err != nil {
		t.Fatal(err)
	}
	if len(none.Services) != 0 {
		t.Errorf("unknown service = %+v", none.Services)
	}
}

func TestPruneKeepsTheRetention(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := day0.AddDate(0, 0, 40)
	tr := memory.NewTracker(pool, func() time.Time { return now }, nil)
	for _, back := range []int{0, 10, 34, 36, 40} {
		k := memory.Key{Service: "qits-a", Version: "v1", Container: "c1", Day: now.AddDate(0, 0, -back)}
		if err := tr.Put(ctx, k, memory.Day{Peak: ptr(int64(back))}); err != nil {
			t.Fatal(err)
		}
	}
	gone, err := tr.Prune(ctx, 35*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if gone != 2 {
		t.Errorf("pruned %d rows, want the 36 and 40 days old", gone)
	}
}

func TestBuildCountsAResetAsANewStart(t *testing.T) {
	from := day0
	rows := []store.MemoryDaily{
		{ServiceName: "qits-a", Version: "v1", ContainerID: "c1", Day: day0, OomKills: 2},
		{ServiceName: "qits-a", Version: "v1", ContainerID: "c1", Day: day0.AddDate(0, 0, 1), OomKills: 1},
	}
	rep := memory.Build(rows, 2, from, day0.AddDate(0, 0, 1))
	if got := rep.Services[0].OOMKills; got != 3 {
		t.Errorf("oom kills = %d, want 3", got)
	}
	if rep.Services[0].LimitBytes != nil || rep.Services[0].PeakBytes != nil {
		t.Errorf("no readings should leave peak and limit null: %+v", rep.Services[0])
	}
}

// TestTrackerKeepsTheWorkingSetAndFirstSighting (qits-3831): the day's
// highest container.memory.anon is kept apart from memory.peak, and each
// version's earliest reading is reported to the sample, the earlier sighting
// winning over a later flush and a restart.
func TestTrackerKeepsTheWorkingSetAndFirstSighting(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := day0.Add(36 * time.Hour) // 2026-01-02 12:00
	clock := func() time.Time { return now }
	tr := memory.NewTracker(pool, clock, nil)

	first := day0.Add(9*time.Hour + 30*time.Minute + 15*time.Second)
	d2 := day0.Add(30 * time.Hour)
	tr.Offer([]telemetry.MetricPoint{
		point(memory.PeakMetric, "qits-a", "v1", "c1", first.Add(time.Minute), 250, nil),
		point(memory.AnonMetric, "qits-a", "v1", "c1", first, 40, nil),
		point(memory.AnonMetric, "qits-a", "v1", "c1", first.Add(2*time.Minute), 70, nil),
		point(memory.AnonMetric, "qits-a", "v1", "c1", d2, 90, nil),
		// A second container of v1 started later: v1's first sighting stays.
		point(memory.AnonMetric, "qits-a", "v1", "c9", d2.Add(time.Hour), 10, nil),
		// No container.id: a self-report, left to the ring.
		point(memory.AnonMetric, "qits-a", "v1", "", first.Add(-time.Hour), 9999, nil),
	})
	if got := tr.Flush(ctx); got != 3 {
		t.Fatalf("Flush wrote %d rows, want 3", got)
	}
	// A lower working set and a later reading move nothing.
	tr.Offer([]telemetry.MetricPoint{point(memory.AnonMetric, "qits-a", "v1", "c1", first.Add(time.Hour), 50, nil)})
	if got := tr.Flush(ctx); got != 0 {
		t.Fatalf("a lower working set wrote %d rows, want 0", got)
	}
	restarted := memory.NewTracker(pool, clock, nil)
	restarted.Offer([]telemetry.MetricPoint{point(memory.AnonMetric, "qits-a", "v1", "c1", first.Add(time.Hour), 60, nil)})
	restarted.Flush(ctx) // a restart forgets what was written: the database keeps the higher and the earlier

	rep, err := restarted.Report(ctx, 10, "qits-a")
	if err != nil {
		t.Fatal(err)
	}
	s := rep.Services[0]
	if s.WorkingSetPeakBytes == nil || *s.WorkingSetPeakBytes != 90 || *s.PeakBytes != 250 {
		t.Errorf("service working set %v, peak %v; want 90 and 250", s.WorkingSetPeakBytes, s.PeakBytes)
	}
	if len(s.Daily) != 2 || *s.Daily[0].WorkingSetPeakBytes != 70 || *s.Daily[1].WorkingSetPeakBytes != 90 {
		t.Errorf("daily = %+v", s.Daily)
	}
	v := s.Versions[0]
	if v.FirstSeenAt == nil || *v.FirstSeenAt != "2026-01-01T09:30:15Z" || *v.WorkingSetPeakBytes != 90 {
		t.Errorf("version first seen %v, working set %v", v.FirstSeenAt, v.WorkingSetPeakBytes)
	}
}

// TestBuildKnowsNoSightingAfterAnOlderRow: a version whose first day was
// written before qits-3831 has no known first reading, even when a later
// day's row has one.
func TestBuildKnowsNoSightingAfterAnOlderRow(t *testing.T) {
	later := day0.Add(36 * time.Hour)
	rows := []store.MemoryDaily{
		{ServiceName: "qits-a", Version: "v1", ContainerID: "c1", Day: day0},
		{ServiceName: "qits-a", Version: "v1", ContainerID: "c1", Day: day0.AddDate(0, 0, 1), FirstSeen: &later},
	}
	rep := memory.Build(rows, 2, day0, day0.AddDate(0, 0, 1))
	if got := rep.Services[0].Versions[0].FirstSeenAt; got != nil {
		t.Errorf("first seen = %s, want null: the first day's row holds none", *got)
	}
}

func TestBuildLeavesTheNewFieldsNullOnOlderRows(t *testing.T) {
	rows := []store.MemoryDaily{{ServiceName: "qits-a", Version: "v1", ContainerID: "c1", Day: day0, PeakBytes: ptr(5)}}
	rep := memory.Build(rows, 1, day0, day0)
	s := rep.Services[0]
	if s.WorkingSetPeakBytes != nil || s.Versions[0].WorkingSetPeakBytes != nil || s.Versions[0].FirstSeenAt != nil {
		t.Errorf("rows before qits-3831 should report null: %+v", s)
	}
	raw, err := json.Marshal(s.Versions[0])
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	for _, k := range []string{"workingSetPeakBytes", "firstSeenAt"} {
		if v, ok := m[k]; !ok || v != nil {
			t.Errorf("%s = %v (present %v), want an explicit null", k, v, ok)
		}
	}
}

// TestMemoryReportAdmitsAServiceClient (qits-3831): qits-maintenance reads
// the report with its service client's token, which carries qits:system
// alone.
func TestMemoryReportAdmitsAServiceClient(t *testing.T) {
	env := testkit.Start(t)
	now := day0.Add(12 * time.Hour)
	env.Clock.FixAt(now)
	k := memory.Key{Service: "qits-a", Version: "v1", Container: "c1", Day: day0}
	if err := env.Memory.Put(context.Background(), k, memory.Day{Peak: ptr(300), WorkingSetPeak: ptr(120)}.FirstSeen(day0.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	get := func(token string) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, env.URL+"/observability/api/memory?days=10", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := get(env.Idp.Mint(t, "dev-qits-maintenance-goservice", "qits:system"))
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("qits:system: status %d, want 200", resp.StatusCode)
	}
	var rep memory.Report
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		t.Fatal(err)
	}
	if len(rep.Services) != 1 || *rep.Services[0].WorkingSetPeakBytes != 120 ||
		*rep.Services[0].Versions[0].FirstSeenAt != "2026-01-01T01:00:00Z" {
		t.Errorf("report = %+v", rep.Services)
	}
	other := get(env.Idp.Mint(t, "someone", "qits:user"))
	other.Body.Close()
	if other.StatusCode != http.StatusForbidden {
		t.Errorf("a token without a read role: status %d, want 403", other.StatusCode)
	}
}
