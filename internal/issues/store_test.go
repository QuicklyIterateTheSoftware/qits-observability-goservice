package issues_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

var t0 = time.Date(2026, 3, 1, 10, 15, 0, 0, time.UTC)

func sp(s string) *string { return &s }

func delta(fp string, first, last time.Time, version *string, n int64) issues.Delta {
	return issues.Delta{
		Fingerprint: fp, ServiceName: "qits-a", ExceptionType: sp("X"), Location: sp("a.B.run"),
		Message: "x", SampleMessage: sp("x " + last.Format(time.RFC3339)),
		FirstSeen: first, LastSeen: last, FirstVersion: version, LastVersion: version,
		Occurrences: n, Hourly: map[time.Time]int64{issues.HourOf(first): n},
	}
}

func cancelled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func exec(t *testing.T, pool *db.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// failingPublisher refuses every event; the flush still commits.
type failingPublisher struct{ calls int }

func (f *failingPublisher) Publish(context.Context, string, any) error {
	f.calls++
	return errors.New("bus down")
}

// The merge rules of the store side of ErrorIssueAnnouncerTest /
// ErrorIssueAggregatorTest: an earlier occurrence moves first_seen and
// first_version, an older batch leaves the newest sample alone, a missing
// first_version is filled, and a dismissed issue that recurs keeps its
// dismiss history while it reopens.
func TestApplyMergeRules(t *testing.T) {
	ctx := context.Background()
	st := issues.NewStore(testkit.OpenDB(t), nil, nil)
	fp := "b0000000000000000000000000000001"

	if out, err := st.Apply(ctx, nil, t0); err != nil || len(out.Opened) != 0 {
		t.Fatalf("an empty window writes nothing: %+v %v", out, err)
	}

	first := delta(fp, t0, t0.Add(time.Minute), nil, 1)
	first.SampleStacktrace, first.SampleTraceID = sp("st-1"), sp("tr-1")
	out, err := st.Apply(ctx, []issues.Delta{first}, t0)
	if err != nil || len(out.Opened) != 1 {
		t.Fatalf("open: %+v %v", out, err)
	}

	// Newer, without stack or trace: they stay; the missing first_version fills.
	newer := delta(fp, t0.Add(2*time.Minute), t0.Add(3*time.Minute), sp("v2"), 2)
	if _, err := st.Apply(ctx, []issues.Delta{newer}, t0); err != nil {
		t.Fatal(err)
	}
	got, err := st.Get(ctx, fp, t0.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if *got.SampleStacktrace != "st-1" || *got.SampleTraceID != "tr-1" || *got.FirstVersion != "v2" ||
		*got.LastVersion != "v2" || got.Occurrences != 3 || !got.LastSeen.Equal(t0.Add(3*time.Minute)) {
		t.Fatalf("after newer: %+v", got)
	}

	// Older and earlier: first_seen and first_version move; the newest sample stays.
	older := delta(fp, t0.Add(-time.Hour), t0.Add(-time.Hour), sp("v0"), 1)
	older.SampleStacktrace, older.SampleTraceID = sp("st-0"), sp("tr-0")
	if _, err := st.Apply(ctx, []issues.Delta{older}, t0); err != nil {
		t.Fatal(err)
	}
	got, _ = st.Get(ctx, fp, t0.Add(-2*time.Hour))
	if !got.FirstSeen.Equal(t0.Add(-time.Hour)) || *got.FirstVersion != "v0" || *got.LastVersion != "v2" ||
		*got.SampleStacktrace != "st-1" || *got.SampleTraceID != "tr-1" || len(got.Hourly) != 2 {
		t.Fatalf("after older: %+v", got)
	}

	// Dismiss, then recur: OPEN again, one regression at the flush time,
	// dismiss history kept.
	dismissed, err := st.Dismiss(ctx, fp, sp("alice"), t0.Add(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := st.Dismiss(ctx, fp, sp("bob"), t0.Add(11*time.Minute)); *again.DismissedBy != "alice" ||
		!again.DismissedAt.Equal(*dismissed.DismissedAt) {
		t.Fatalf("dismissing twice keeps the first dismissal: %+v", again)
	}
	flushAt := t0.Add(2 * time.Hour)
	out, err = st.Apply(ctx, []issues.Delta{delta(fp, t0.Add(time.Hour), t0.Add(time.Hour), sp("v3"), 1)}, flushAt)
	if err != nil || len(out.Regressed) != 1 || !out.Regressed[0].OccurredAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("regression: %+v %v", out, err)
	}
	got, _ = st.Get(ctx, fp, t0)
	if got.State != apigen.ErrorIssueStateOpen || got.Regressions != 1 || !got.RegressedAt.Equal(flushAt) ||
		*got.DismissedBy != "alice" || got.Occurrences != 5 || *got.LastVersion != "v3" {
		t.Fatalf("reopened: %+v", got)
	}
}

func TestStoreReadsAndErrors(t *testing.T) {
	ctx := context.Background()
	st := issues.NewStore(testkit.OpenDB(t), nil, nil)

	if _, err := st.Get(ctx, "c0000000000000000000000000000000", t0); !errors.Is(err, issues.ErrNotFound) {
		t.Fatalf("Get unknown: %v", err)
	}
	if _, err := st.Dismiss(ctx, "c0000000000000000000000000000000", nil, t0); !errors.Is(err, issues.ErrNotFound) {
		t.Fatalf("Dismiss unknown: %v", err)
	}
	for i, fp := range []string{"c0000000000000000000000000000001", "c0000000000000000000000000000002"} {
		if _, err := st.Apply(ctx, []issues.Delta{delta(fp, t0.Add(time.Duration(i)*time.Hour), t0.Add(time.Duration(i)*time.Hour), nil, 1)}, t0); err != nil {
			t.Fatal(err)
		}
	}
	page, err := st.List(ctx, apigen.ErrorIssueState{}, sp("qits-a"), 1)
	if err != nil || len(page.Issues) != 1 || page.Total != 2 || !page.Truncated ||
		page.Issues[0].Fingerprint != "c0000000000000000000000000000002" {
		t.Fatalf("List: %+v %v", page, err)
	}
	if _, err := st.List(ctx, apigen.ErrorIssueState{}, nil, -1); err == nil {
		t.Fatal("a negative limit must fail the query")
	}

	// The hours older than the cutoff go; the issue stays.
	n, err := st.PurgeHoursBefore(ctx, t0.Add(30*time.Minute))
	if err != nil || n != 1 {
		t.Fatalf("purge: %d %v", n, err)
	}

	for name, fn := range map[string]func(context.Context) error{
		"apply": func(c context.Context) error {
			_, e := st.Apply(c, []issues.Delta{delta("d0", t0, t0, nil, 1)}, t0)
			return e
		},
		"list": func(c context.Context) error { _, e := st.List(c, apigen.ErrorIssueState{}, nil, 10); return e },
		"get":  func(c context.Context) error { _, e := st.Get(c, "c0000000000000000000000000000001", t0); return e },
		"dismiss": func(c context.Context) error {
			_, e := st.Dismiss(c, "c0000000000000000000000000000001", nil, t0)
			return e
		},
	} {
		if err := fn(cancelled()); err == nil {
			t.Errorf("%s on a cancelled context must fail", name)
		}
	}

	if err := st.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if page, _ := st.List(ctx, apigen.ErrorIssueState{}, nil, 10); page.Total != 0 {
		t.Fatalf("after Clear: %+v", page)
	}
}

// A database that refuses mid-transaction rolls the whole window back.
func TestApplyAndDismissRollBackOnDatabaseRefusals(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	st := issues.NewStore(pool, nil, nil)
	exec(t, pool, `CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
	fp := "e0000000000000000000000000000001"
	if _, err := st.Apply(ctx, []issues.Delta{delta(fp, t0, t0, nil, 1)}, t0); err != nil {
		t.Fatal(err)
	}

	steps := []struct {
		name, arm, disarm string
	}{
		{"insert", `CREATE TRIGGER r BEFORE INSERT ON error_issue FOR EACH ROW EXECUTE FUNCTION refuse()`, `DROP TRIGGER r ON error_issue`},
		{"update", `CREATE TRIGGER r BEFORE UPDATE ON error_issue FOR EACH ROW EXECUTE FUNCTION refuse()`, `DROP TRIGGER r ON error_issue`},
		{"hour", `CREATE TRIGGER r BEFORE INSERT ON error_issue_hour FOR EACH ROW EXECUTE FUNCTION refuse()`, `DROP TRIGGER r ON error_issue_hour`},
		{"commit", `CREATE CONSTRAINT TRIGGER r AFTER UPDATE ON error_issue DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse()`, `DROP TRIGGER r ON error_issue`},
		{"select", `ALTER TABLE error_issue RENAME TO error_issue_gone`, `ALTER TABLE error_issue_gone RENAME TO error_issue`},
	}
	for _, s := range steps {
		t.Run(s.name, func(t *testing.T) {
			exec(t, pool, s.arm)
			defer exec(t, pool, s.disarm)
			fresh := delta("e00000000000000000000000000000ff", t0, t0, nil, 1)
			again := delta(fp, t0.Add(time.Minute), t0.Add(time.Minute), nil, 1)
			window := []issues.Delta{again}
			if s.name == "insert" {
				window = []issues.Delta{fresh}
			}
			if _, err := st.Apply(ctx, window, t0); err == nil {
				t.Fatal("Apply must fail")
			}
			if s.name == "update" || s.name == "commit" || s.name == "select" {
				if _, err := st.Dismiss(ctx, fp, nil, t0); err == nil {
					t.Fatal("Dismiss must fail")
				}
			}
		})
	}
	got, err := st.Get(ctx, fp, t0.Add(-time.Hour))
	if err != nil || got.Occurrences != 1 || got.State != apigen.ErrorIssueStateOpen {
		t.Fatalf("every refused window rolled back: %+v %v", got, err)
	}
	if _, err := st.Get(ctx, "e00000000000000000000000000000ff", t0); !errors.Is(err, issues.ErrNotFound) {
		t.Fatalf("the refused insert left a row: %v", err)
	}

	exec(t, pool, `ALTER TABLE error_issue_hour RENAME TO error_issue_hour_gone`)
	if _, err := st.Get(ctx, fp, t0); err == nil {
		t.Fatal("Get must fail when the hours cannot be read")
	}
	exec(t, pool, `ALTER TABLE error_issue_hour_gone RENAME TO error_issue_hour`)
}

// A refused publish is logged, never the flush's failure: the rows committed.
func TestPublishFailureDoesNotFailTheFlush(t *testing.T) {
	ctx := context.Background()
	pub := &failingPublisher{}
	st := issues.NewStore(testkit.OpenDB(t), pub, nil)
	fp := "f0000000000000000000000000000001"
	if _, err := st.Apply(ctx, []issues.Delta{delta(fp, t0, t0, nil, 1)}, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Dismiss(ctx, fp, nil, t0); err != nil {
		t.Fatal(err)
	}
	if out, err := st.Apply(ctx, []issues.Delta{delta(fp, t0.Add(time.Hour), t0.Add(time.Hour), nil, 1)}, t0); err != nil || len(out.Regressed) != 1 {
		t.Fatalf("regressed: %+v %v", out, err)
	}
	if pub.calls != 2 {
		t.Fatalf("publish attempts = %d, want opened + regressed", pub.calls)
	}
}

// Port of ErrorIssueAggregatorTest.aFailedFlushDropsItsWindowAndCountsIt: a
// flush that fails never panics or retries; its window is gone.
func TestAFailedFlushDropsItsWindow(t *testing.T) {
	ctx := context.Background()
	st := issues.NewStore(testkit.OpenDB(t), nil, nil)
	fp := issues.NewFingerprinter(nil)
	agg := issues.NewAggregator(fp, st, 10, func() time.Time { return t0 }, nil)
	lg := fp.Stamp([]telemetry.StoredLog{{
		EpochNanos: t0.UnixNano(), SeverityNumber: 17, Body: "x", ServiceName: "qits-a",
		Attributes: map[string]string{"exception.type": "X"}, ResourceAttributes: map[string]string{},
	}})
	agg.Offer(append(lg, lg...))
	if n := agg.Flush(cancelled()); n != 1 {
		t.Fatalf("a failed flush still reports its window: %d", n)
	}
	if n := agg.Flush(ctx); n != 0 {
		t.Fatalf("the failed window must not be retried: %d", n)
	}
	if page, _ := st.List(ctx, apigen.ErrorIssueState{}, nil, 10); page.Total != 0 {
		t.Fatalf("nothing was written: %+v", page)
	}
	var nilAgg *issues.Aggregator
	if nilAgg.Flush(ctx) != 0 {
		t.Fatal("a nil aggregator flushes nothing")
	}
}
