package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-observability-goservice/internal/store"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func p[T any](v T) *T { return &v }

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func newQ(t *testing.T) (*store.Queries, context.Context, *pgxpool.Pool) {
	t.Helper()
	pool := testkit.OpenDB(t).Pool
	return store.New(pool), context.Background(), pool
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eq[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

func TestWithTx(t *testing.T) {
	pool := testkit.OpenDB(t).Pool
	ctx := context.Background()
	q := store.New(pool)

	tx, err := pool.Begin(ctx)
	must(t, err)
	must(t, q.WithTx(tx).UpsertMetricRuleSource(ctx, store.UpsertMetricRuleSourceParams{
		RepositoryID: "r", ProjectID: "p", RepoName: "n", Version: "1", LoadedAt: t0}))
	must(t, tx.Rollback(ctx))
	if _, err := q.GetMetricRuleSource(ctx, "r"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("rolled back row visible: %v", err)
	}

	tx, err = pool.Begin(ctx)
	must(t, err)
	must(t, q.WithTx(tx).UpsertMetricRuleSource(ctx, store.UpsertMetricRuleSourceParams{
		RepositoryID: "r", ProjectID: "p", RepoName: "n", Version: "1", LoadedAt: t0}))
	must(t, tx.Commit(ctx))
	if _, err := q.GetMetricRuleSource(ctx, "r"); err != nil {
		t.Fatalf("committed row missing: %v", err)
	}
}

func TestErrorIssues(t *testing.T) {
	q, ctx, pool := newQ(t)
	_ = pool
	mk := func(fp, state, svc string, seen time.Time) store.InsertErrorIssueParams {
		return store.InsertErrorIssueParams{
			Fingerprint: fp, State: state, ServiceName: svc, ExceptionType: p("java.lang.IllegalStateException"),
			Location: p("Foo.bar:12"), Message: "boom", SampleMessage: p("boom 1"), SampleStacktrace: p("at Foo.bar"),
			SampleTraceID: p("abc"), FirstSeen: seen, LastSeen: seen, FirstVersion: p("1.0"), LastVersion: p("1.0"),
			Occurrences: 1,
		}
	}
	must(t, q.InsertErrorIssue(ctx, mk("fp1", "OPEN", "svc-a", t0)))
	must(t, q.InsertErrorIssue(ctx, mk("fp2", "DISMISSED", "svc-a", t0.Add(time.Hour))))
	must(t, q.InsertErrorIssue(ctx, mk("fp3", "OPEN", "svc-b", t0.Add(2*time.Hour))))

	t.Run("get", func(t *testing.T) {
		got, err := q.GetErrorIssue(ctx, "fp1")
		must(t, err)
		eq(t, "service", got.ServiceName, "svc-a")
		eq(t, "msg", got.SampleMessage != nil && *got.SampleMessage == "boom 1", true)
		eq(t, "row_version", got.RowVersion, int64(0))
		if _, err := q.GetErrorIssue(ctx, "nope"); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("get for update", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		must(t, err)
		got, err := q.WithTx(tx).GetErrorIssueForUpdate(ctx, "fp2")
		must(t, err)
		eq(t, "state", got.State, "DISMISSED")
		if _, err := q.WithTx(tx).GetErrorIssueForUpdate(ctx, "nope"); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		_ = tx.Rollback(ctx)
	})

	t.Run("list and count", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			state *string
			svc   *string
			want  []string
		}{
			{"all", nil, nil, []string{"fp3", "fp2", "fp1"}},
			{"state", p("OPEN"), nil, []string{"fp3", "fp1"}},
			{"service", nil, p("svc-a"), []string{"fp2", "fp1"}},
			{"both", p("OPEN"), p("svc-a"), []string{"fp1"}},
			{"none", p("OPEN"), p("zzz"), nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rows, err := q.ListErrorIssues(ctx, store.ListErrorIssuesParams{Limit: 10, State: tc.state, ServiceName: tc.svc})
				must(t, err)
				var got []string
				for _, r := range rows {
					got = append(got, r.Fingerprint)
				}
				eq(t, "rows", len(got), len(tc.want))
				for i := range got {
					eq(t, "fp", got[i], tc.want[i])
				}
				n, err := q.CountErrorIssues(ctx, store.CountErrorIssuesParams{State: tc.state, ServiceName: tc.svc})
				must(t, err)
				eq(t, "count", n, int64(len(tc.want)))
			})
		}
		rows, err := q.ListErrorIssues(ctx, store.ListErrorIssuesParams{Limit: 1})
		must(t, err)
		eq(t, "limit", len(rows), 1)
	})

	t.Run("update", func(t *testing.T) {
		must(t, q.UpdateErrorIssue(ctx, store.UpdateErrorIssueParams{
			Fingerprint: "fp1", State: "DISMISSED", SampleMessage: p("boom 2"), SampleStacktrace: p("st2"),
			SampleTraceID: p("def"), FirstSeen: t0, LastSeen: t0.Add(time.Minute), FirstVersion: p("1.0"),
			LastVersion: p("1.1"), Occurrences: 5, Regressions: 2, RegressedAt: p(t0.Add(time.Second)),
			DismissedAt: p(t0.Add(2 * time.Second)), DismissedBy: p("alice"),
		}))
		got, err := q.GetErrorIssue(ctx, "fp1")
		must(t, err)
		eq(t, "state", got.State, "DISMISSED")
		eq(t, "occ", got.Occurrences, int64(5))
		eq(t, "regr", got.Regressions, int32(2))
		eq(t, "by", *got.DismissedBy, "alice")
		eq(t, "last version", *got.LastVersion, "1.1")
		eq(t, "row_version", got.RowVersion, int64(1))
	})

	t.Run("hours", func(t *testing.T) {
		h := t0.Truncate(time.Hour)
		for _, c := range []struct {
			h time.Time
			n int64
		}{{h, 2}, {h, 3}, {h.Add(time.Hour), 4}, {h.Add(2 * time.Hour), 0}, {h.Add(-48 * time.Hour), 9}} {
			must(t, q.UpsertErrorIssueHour(ctx, store.UpsertErrorIssueHourParams{Fingerprint: "fp1", Hour: c.h, Count: c.n}))
		}
		rows, err := q.ListErrorIssueHours(ctx, store.ListErrorIssueHoursParams{Fingerprint: "fp1", Hour: h.Add(-24 * time.Hour)})
		must(t, err)
		eq(t, "rows", len(rows), 2) // zero count and out-of-window rows are skipped
		eq(t, "merged count", rows[0].Count, int64(5))
		eq(t, "second", rows[1].Count, int64(4))

		n, err := q.PurgeErrorIssueHoursBefore(ctx, h.Add(-24*time.Hour))
		must(t, err)
		eq(t, "purged", n, int64(1))
		n, err = q.PurgeErrorIssueHoursBefore(ctx, h.Add(24*time.Hour))
		must(t, err)
		eq(t, "purged 2", n, int64(3))
		rows, err = q.ListErrorIssueHours(ctx, store.ListErrorIssueHoursParams{Fingerprint: "fp1", Hour: h.Add(-100 * time.Hour)})
		must(t, err)
		eq(t, "left", len(rows), 0)
	})
}

func TestMemoryDaily(t *testing.T) {
	q, ctx, pool := newQ(t)
	_ = pool
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	up := func(svc string, d time.Time, peak, limit *int64, limitAt *time.Time, oom, hits, ev int64, ws *int64, first *time.Time) {
		t.Helper()
		must(t, q.UpsertMemoryDay(ctx, store.UpsertMemoryDayParams{
			ServiceName: svc, Version: "1.0", ContainerID: "c1", Day: d, PeakBytes: peak, LimitBytes: limit,
			LimitAt: limitAt, OomKills: oom, LimitHits: hits, OomEvents: ev, UpdatedAt: t0, WsPeakBytes: ws, FirstSeen: first,
		}))
	}
	up("a", day, p(int64(100)), p(int64(1000)), p(t0), 1, 2, 3, p(int64(50)), p(t0))
	up("a", day, p(int64(80)), p(int64(2000)), p(t0.Add(-time.Hour)), 0, 5, 1, p(int64(70)), p(t0.Add(time.Hour)))
	up("a", day.AddDate(0, 0, 1), nil, nil, nil, 0, 0, 0, nil, nil)
	up("b", day.AddDate(0, 0, -10), p(int64(1)), nil, nil, 0, 0, 0, nil, nil)

	t.Run("upsert folds", func(t *testing.T) {
		rows, err := q.ListMemoryDaysSince(ctx, store.ListMemoryDaysSinceParams{Since: day, Service: p("a")})
		must(t, err)
		eq(t, "rows", len(rows), 2)
		r := rows[0]
		eq(t, "peak", *r.PeakBytes, int64(100))
		eq(t, "older limit ignored", *r.LimitBytes, int64(1000))
		eq(t, "oom", r.OomKills, int64(1))
		eq(t, "hits", r.LimitHits, int64(5))
		eq(t, "events", r.OomEvents, int64(3))
		eq(t, "ws", *r.WsPeakBytes, int64(70))
		eq(t, "first seen earlier", r.FirstSeen.Equal(t0), true)
		if rows[1].PeakBytes != nil || rows[1].LimitBytes != nil {
			t.Error("nulls not preserved")
		}
		up("a", day, nil, p(int64(3000)), p(t0.Add(time.Hour)), 0, 0, 0, nil, nil)
		rows, err = q.ListMemoryDaysSince(ctx, store.ListMemoryDaysSinceParams{Since: day, Service: p("a")})
		must(t, err)
		eq(t, "newer limit wins", *rows[0].LimitBytes, int64(3000))
	})

	t.Run("list filters", func(t *testing.T) {
		rows, err := q.ListMemoryDaysSince(ctx, store.ListMemoryDaysSinceParams{Since: day.AddDate(0, 0, -30)})
		must(t, err)
		eq(t, "all", len(rows), 3)
		eq(t, "ordered by service", rows[2].ServiceName, "b")
	})

	t.Run("delete before then clear", func(t *testing.T) {
		n, err := q.DeleteMemoryDaysBefore(ctx, day.AddDate(0, 0, -5))
		must(t, err)
		eq(t, "deleted", n, int64(1))
		must(t, q.ClearMemoryDays(ctx))
		rows, err := q.ListMemoryDaysSince(ctx, store.ListMemoryDaysSinceParams{Since: day.AddDate(0, 0, -30)})
		must(t, err)
		eq(t, "left", len(rows), 0)
	})
}

func TestMetricRules(t *testing.T) {
	q, ctx, pool := newQ(t)
	src := func(repo, app string, deploys bool) store.UpsertMetricRuleSourceParams {
		return store.UpsertMetricRuleSourceParams{RepositoryID: repo, ProjectID: "p1", RepoName: repo + "-name",
			Version: "1", CommitSha: p("sha"), Application: p(app), ApplicationDeclared: true, Deploys: deploys, LoadedAt: t0}
	}
	must(t, q.UpsertMetricRuleSource(ctx, src("repo1", "app1", true)))
	must(t, q.UpsertMetricRuleSource(ctx, src("repo2", "app2", false)))

	t.Run("source", func(t *testing.T) {
		s := src("repo1", "app9", true)
		s.Version = "2"
		must(t, q.UpsertMetricRuleSource(ctx, s))
		got, err := q.GetMetricRuleSource(ctx, "repo1")
		must(t, err)
		eq(t, "version", got.Version, "2")
		eq(t, "app", *got.Application, "app9")
		tx, err := pool.Begin(ctx)
		must(t, err)
		got, err = q.WithTx(tx).GetMetricRuleSourceForUpdate(ctx, "repo1")
		must(t, err)
		eq(t, "locked", got.RepositoryID, "repo1")
		if _, err := q.WithTx(tx).GetMetricRuleSourceForUpdate(ctx, "x"); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		must(t, tx.Rollback(ctx)) // release the row lock before writing
		if _, err := q.GetMetricRuleSource(ctx, "x"); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		// application only changes on a deploying source
		must(t, q.UpdateMetricRuleSourceApplication(ctx, store.UpdateMetricRuleSourceApplicationParams{RepositoryID: "repo1", Application: p("app1")}))
		must(t, q.UpdateMetricRuleSourceApplication(ctx, store.UpdateMetricRuleSourceApplicationParams{RepositoryID: "repo2", Application: p("zzz")}))
		got, _ = q.GetMetricRuleSource(ctx, "repo1")
		eq(t, "deploys updated", *got.Application, "app1")
		got, _ = q.GetMetricRuleSource(ctx, "repo2")
		eq(t, "non-deploys untouched", *got.Application, "app2")
	})

	rule := func(repo, id, state string) store.InsertMetricRuleParams {
		return store.InsertMetricRuleParams{RepositoryID: repo, RuleID: id, ProjectID: "p1", RepoName: repo + "-name",
			Application: p("app1"), Version: "1", CommitSha: p("sha"), Definition: []byte(`{"expr":"x > 1"}`),
			State: state, StateSince: t0, LastValue: p(1.5), CoveredFrom: p(t0), UpdatedAt: t0}
	}
	must(t, q.InsertMetricRule(ctx, rule("repo1", "b", "OK")))
	must(t, q.InsertMetricRule(ctx, rule("repo1", "a", "CRIT")))
	must(t, q.InsertMetricRule(ctx, rule("repo2", "c", "OK")))

	t.Run("rules", func(t *testing.T) {
		got, err := q.GetMetricRule(ctx, store.GetMetricRuleParams{RepositoryID: "repo1", RuleID: "a"})
		must(t, err)
		eq(t, "state", got.State, "CRIT")
		eq(t, "def", string(got.Definition), `{"expr": "x > 1"}`)
		if _, err := q.GetMetricRule(ctx, store.GetMetricRuleParams{RepositoryID: "repo1", RuleID: "zz"}); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		tx, err := pool.Begin(ctx)
		must(t, err)
		defer tx.Rollback(ctx)
		tq := q.WithTx(tx)
		got, err = tq.GetMetricRuleForUpdate(ctx, store.GetMetricRuleForUpdateParams{RepositoryID: "repo1", RuleID: "b"})
		must(t, err)
		eq(t, "rule", got.RuleID, "b")
		if _, err := tq.GetMetricRuleForUpdate(ctx, store.GetMetricRuleForUpdateParams{RepositoryID: "repo1", RuleID: "zz"}); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		rows, err := tq.ListMetricRulesByRepositoryForUpdate(ctx, "repo1")
		must(t, err)
		eq(t, "rows", len(rows), 2)
		eq(t, "ordered", rows[0].RuleID, "a")
	})

	t.Run("list filters", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			arg  store.ListMetricRulesParams
			want int
		}{
			{"all", store.ListMetricRulesParams{}, 3},
			{"project", store.ListMetricRulesParams{ProjectIds: []string{"p1", "other"}}, 3},
			{"other project", store.ListMetricRulesParams{ProjectIds: []string{"p2"}}, 0},
			{"repo", store.ListMetricRulesParams{RepositoryID: p("repo1")}, 2},
			{"state", store.ListMetricRulesParams{State: p("OK")}, 2},
			{"combined", store.ListMetricRulesParams{RepositoryID: p("repo1"), State: p("OK")}, 1},
		} {
			rows, err := q.ListMetricRules(ctx, tc.arg)
			must(t, err)
			eq(t, tc.name, len(rows), tc.want)
		}
	})

	t.Run("updates", func(t *testing.T) {
		t1 := t0.Add(time.Hour)
		must(t, q.UpdateMetricRuleDeclaration(ctx, store.UpdateMetricRuleDeclarationParams{
			RepositoryID: "repo1", RuleID: "a", ProjectID: "p9", RepoName: "renamed", Application: p("app2"), Version: "3",
			CommitSha: p("sha2"), Definition: []byte(`{"expr":"y"}`), Error: p("bad"), Note: p("n"), State: "INVALID",
			StateSince: t1, LastValue: nil, WarmingUp: true, CoveredFrom: nil, UpdatedAt: t1,
		}))
		got, _ := q.GetMetricRule(ctx, store.GetMetricRuleParams{RepositoryID: "repo1", RuleID: "a"})
		eq(t, "project", got.ProjectID, "p9")
		eq(t, "state", got.State, "INVALID")
		eq(t, "error", *got.Error, "bad")
		eq(t, "warming", got.WarmingUp, true)
		if got.LastValue != nil || got.CoveredFrom != nil {
			t.Error("nulls not written")
		}

		must(t, q.UpdateMetricRuleEvaluation(ctx, store.UpdateMetricRuleEvaluationParams{
			RepositoryID: "repo1", RuleID: "a", LastValue: p(9.0), WarmingUp: false, CoveredFrom: p(t1), Note: p("ok"),
			State: "WARN", StateSince: t1, UpdatedAt: t1,
		}))
		got, _ = q.GetMetricRule(ctx, store.GetMetricRuleParams{RepositoryID: "repo1", RuleID: "a"})
		eq(t, "state", got.State, "WARN")
		eq(t, "value", *got.LastValue, 9.0)
		eq(t, "version untouched", got.Version, "3")

		must(t, q.UpdateMetricRulesApplication(ctx, store.UpdateMetricRulesApplicationParams{RepositoryID: "repo1", Application: p("app7"), UpdatedAt: t1}))
		got, _ = q.GetMetricRule(ctx, store.GetMetricRuleParams{RepositoryID: "repo1", RuleID: "b"})
		eq(t, "application", *got.Application, "app7")

		n, err := q.SetMetricRuleOpenIssue(ctx, store.SetMetricRuleOpenIssueParams{RepositoryID: "repo1", RuleID: "a", OpenIssue: p("qits-1")})
		must(t, err)
		eq(t, "affected", n, int64(1))
		n, err = q.SetMetricRuleOpenIssue(ctx, store.SetMetricRuleOpenIssueParams{RepositoryID: "repo1", RuleID: "zz"})
		must(t, err)
		eq(t, "affected missing", n, int64(0))
		got, _ = q.GetMetricRule(ctx, store.GetMetricRuleParams{RepositoryID: "repo1", RuleID: "a"})
		eq(t, "issue", *got.OpenIssue, "qits-1")
	})

	t.Run("transitions", func(t *testing.T) {
		if _, err := q.MaxMetricRuleTransitionAt(ctx, store.MaxMetricRuleTransitionAtParams{RepositoryID: "repo1", RuleID: "a"}); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		for i, to := range []string{"OK", "WARN", "CRIT"} {
			var from *string
			if i > 0 {
				from = p([]string{"OK", "WARN", "CRIT"}[i-1])
			}
			must(t, q.InsertMetricRuleTransition(ctx, store.InsertMetricRuleTransitionParams{
				RepositoryID: "repo1", RuleID: "a", At: t0.Add(time.Duration(i) * time.Hour), FromState: from, ToState: to, Value: p(float64(i)),
			}))
		}
		max, err := q.MaxMetricRuleTransitionAt(ctx, store.MaxMetricRuleTransitionAtParams{RepositoryID: "repo1", RuleID: "a"})
		must(t, err)
		eq(t, "max", max.Equal(t0.Add(2*time.Hour)), true)
		rows, err := q.ListMetricRuleTransitions(ctx, store.ListMetricRuleTransitionsParams{RepositoryID: "repo1", RuleID: "a", Limit: 2})
		must(t, err)
		eq(t, "limit", len(rows), 2)
		eq(t, "newest first", rows[0].ToState, "CRIT")
		eq(t, "from", *rows[0].FromState, "WARN")
		rows, _ = q.ListMetricRuleTransitions(ctx, store.ListMetricRuleTransitionsParams{RepositoryID: "repo1", RuleID: "a", Limit: 10})
		eq(t, "all", len(rows), 3)
		if rows[2].FromState != nil {
			t.Error("first transition has no from-state")
		}
		n, err := q.PurgeMetricRuleTransitionsBefore(ctx, t0.Add(30*time.Minute))
		must(t, err)
		eq(t, "purged", n, int64(1))
	})

	t.Run("points", func(t *testing.T) {
		ins := func(src, series, metric string, at time.Time, v *float64) int64 {
			n, err := q.InsertMetricRulePoint(ctx, store.InsertMetricRulePointParams{
				SourceKey: src, SeriesKey: series, ObservedAt: at, Metric: metric, Attributes: []byte(`{"k":"v"}`),
				MetricType: "gauge", Temporality: p("cumulative"), Value: v, Histogram: []byte(`{"count":1}`),
			})
			must(t, err)
			return n
		}
		eq(t, "insert", ins("s1", "ser1", "m1", t0, p(1.0)), int64(1))
		eq(t, "dup ignored", ins("s1", "ser1", "m1", t0, p(2.0)), int64(0))
		ins("s1", "ser1", "m1", t0.Add(time.Hour), p(3.0))
		ins("s1", "ser2", "m1", t0.Add(2*time.Hour), nil)
		ins("s2", "ser1", "m2", t0, p(4.0))

		rows, err := q.ListMetricRulePoints(ctx, store.ListMetricRulePointsParams{SourceKey: "s1", Metric: "m1", ObservedAt: t0})
		must(t, err)
		eq(t, "rows", len(rows), 3)
		eq(t, "first value", *rows[0].Value, 1.0)
		if rows[2].Value != nil {
			t.Error("null value lost")
		}
		rows, _ = q.ListMetricRulePoints(ctx, store.ListMetricRulePointsParams{SourceKey: "s1", Metric: "m1", ObservedAt: t0.Add(time.Hour)})
		eq(t, "since", len(rows), 2)

		old, err := q.OldestMetricRulePoint(ctx, store.OldestMetricRulePointParams{SourceKey: "s1", Metric: "m1"})
		must(t, err)
		eq(t, "oldest", old.Equal(t0), true)
		if _, err := q.OldestMetricRulePoint(ctx, store.OldestMetricRulePointParams{SourceKey: "s1", Metric: "none"}); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}

		pairs, err := q.DistinctMetricRulePointPairs(ctx)
		must(t, err)
		eq(t, "pairs", len(pairs), 2)

		n, err := q.DeleteMetricRulePointsByPair(ctx, store.DeleteMetricRulePointsByPairParams{SourceKey: "s2", Metric: "m2"})
		must(t, err)
		eq(t, "pair deleted", n, int64(1))
		n, err = q.PurgeMetricRulePointsBefore(ctx, t0.Add(30*time.Minute))
		must(t, err)
		eq(t, "purged", n, int64(1))
		rows, _ = q.ListMetricRulePoints(ctx, store.ListMetricRulePointsParams{SourceKey: "s1", Metric: "m1", ObservedAt: t0.Add(-time.Hour)})
		eq(t, "left", len(rows), 2)
	})

	t.Run("pending releases", func(t *testing.T) {
		up := func(repo, ver string, at time.Time) {
			must(t, q.UpsertMetricRulePendingRelease(ctx, store.UpsertMetricRulePendingReleaseParams{
				RepositoryID: repo, ProjectID: "p1", RepoName: repo, Version: ver, PackageType: "maven", PackageName: "pkg", QueuedAt: at}))
		}
		up("r-late", "1", t0.Add(time.Hour))
		up("r-early", "1", t0)
		up("r-late", "2", t0.Add(time.Hour)) // upsert replaces version
		rows, err := q.ListMetricRulePendingReleases(ctx)
		must(t, err)
		eq(t, "rows", len(rows), 2)
		eq(t, "queue order", rows[0].RepositoryID, "r-early")
		eq(t, "replaced", rows[1].Version, "2")

		tx, err := pool.Begin(ctx)
		must(t, err)
		got, err := q.WithTx(tx).GetMetricRulePendingReleaseForUpdate(ctx, "r-late")
		must(t, err)
		eq(t, "package", got.PackageName, "pkg")
		if _, err := q.WithTx(tx).GetMetricRulePendingReleaseForUpdate(ctx, "none"); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		must(t, tx.Rollback(ctx))

		// a delete for a stale version leaves the newer queue entry alone
		must(t, q.DeleteMetricRulePendingRelease(ctx, store.DeleteMetricRulePendingReleaseParams{RepositoryID: "r-late", Version: "1"}))
		rows, _ = q.ListMetricRulePendingReleases(ctx)
		eq(t, "kept", len(rows), 2)
		must(t, q.DeleteMetricRulePendingRelease(ctx, store.DeleteMetricRulePendingReleaseParams{RepositoryID: "r-late", Version: "2"}))
		rows, _ = q.ListMetricRulePendingReleases(ctx)
		eq(t, "deleted", len(rows), 1)
	})

	t.Run("delete rule cascades", func(t *testing.T) {
		must(t, q.DeleteMetricRule(ctx, store.DeleteMetricRuleParams{RepositoryID: "repo1", RuleID: "a"}))
		if _, err := q.GetMetricRule(ctx, store.GetMetricRuleParams{RepositoryID: "repo1", RuleID: "a"}); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		rows, _ := q.ListMetricRuleTransitions(ctx, store.ListMetricRuleTransitionsParams{RepositoryID: "repo1", RuleID: "a", Limit: 10})
		eq(t, "transitions cascaded", len(rows), 0)
	})
}

func TestTelemetry(t *testing.T) {
	pool := testkit.OpenDB(t).Pool
	q := store.New(pool)
	ctx := context.Background()

	t.Run("ring state", func(t *testing.T) {
		up := func(src, kind, key string, ws bool, seen time.Time, shed int64) {
			must(t, q.UpsertRingState(ctx, store.UpsertRingStateParams{
				Source: src, Kind: kind, PartitionKey: key, CurrentSegment: 1, CurrentSegmentBytes: 10,
				SegmentBytes: []int64{1, 2, 3}, SegmentCounts: []int64{4, 5, 6}, TotalBytes: 6, EvictedCount: 1,
				DroppedSeriesCount: 2, ShedCount: shed, IsWorkspace: ws, LastSeenAt: seen, CreatedAt: t0}))
		}
		up("ws-old", "spans", "s_a", true, t0, 0)
		up("ws-old", "logs", "s_a", true, t0.Add(time.Hour), 0)
		up("ws-new", "spans", "s_b", true, t0.Add(5*time.Hour), 0)
		up("svc", "spans", "s_c", false, t0.Add(10*time.Hour), 0)
		up("svc", "spans", "s_c", false, t0.Add(11*time.Hour), 7) // conflict update

		rows, err := q.ListRingStates(ctx)
		must(t, err)
		eq(t, "rows", len(rows), 4)
		eq(t, "ordered", rows[0].Source, "svc")
		eq(t, "shed updated", rows[0].ShedCount, int64(7))
		eq(t, "arrays", len(rows[0].SegmentBytes), 3)

		tx, err := pool.Begin(ctx)
		must(t, err)
		got, err := q.WithTx(tx).GetRingStateForUpdate(ctx, store.GetRingStateForUpdateParams{Source: "ws-old", Kind: "logs"})
		must(t, err)
		eq(t, "partition", got.PartitionKey, "s_a")
		eq(t, "segments", got.SegmentCounts[2], int64(6))
		if _, err := q.WithTx(tx).GetRingStateForUpdate(ctx, store.GetRingStateForUpdateParams{Source: "x", Kind: "logs"}); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("err = %v", err)
		}
		_ = tx.Rollback(ctx)

		must(t, q.AddRingShedCount(ctx, store.AddRingShedCountParams{Source: "svc", Kind: "spans", ShedCount: 3, LastSeenAt: t0}))
		must(t, q.AddRingDroppedSeriesCount(ctx, store.AddRingDroppedSeriesCountParams{Source: "svc", Kind: "spans", DroppedSeriesCount: 5, LastSeenAt: t0.Add(20 * time.Hour)}))
		got, err = q.GetRingStateForUpdate(ctx, store.GetRingStateForUpdateParams{Source: "svc", Kind: "spans"})
		must(t, err)
		eq(t, "shed", got.ShedCount, int64(10))
		eq(t, "dropped", got.DroppedSeriesCount, int64(7))
		eq(t, "last seen max", got.LastSeenAt.Equal(t0.Add(20*time.Hour)), true)

		idle, err := q.ListIdleWorkspaceSources(ctx, t0.Add(2*time.Hour))
		must(t, err)
		eq(t, "idle", len(idle), 1)
		eq(t, "idle source", idle[0].Source, "ws-old")
		eq(t, "idle last seen", idle[0].LastSeenAt.Equal(t0.Add(time.Hour)), true)
		idle, _ = q.ListIdleWorkspaceSources(ctx, t0.Add(24*time.Hour))
		eq(t, "idle both", len(idle), 2)
		eq(t, "oldest first", idle[0].Source, "ws-old")

		prio, err := q.ListSourcesByEvictionPriority(ctx)
		must(t, err)
		eq(t, "prio", len(prio), 3)
		eq(t, "workspaces first", prio[0].IsWorkspace && prio[1].IsWorkspace && !prio[2].IsWorkspace, true)
		eq(t, "oldest ws first", prio[0].Source, "ws-old")

		must(t, q.DeleteRingStateBySource(ctx, "ws-old"))
		rows, _ = q.ListRingStates(ctx)
		eq(t, "after delete", len(rows), 2)
	})

	t.Run("declarations", func(t *testing.T) {
		up := func(src, name, md string) {
			must(t, q.UpsertMetricDeclaration(ctx, store.UpsertMetricDeclarationParams{Source: src, Name: name, Metadata: []byte(md), UpdatedAt: t0}))
		}
		up("d1", "b.metric", `{"qits.chart":"line"}`)
		up("d1", "a.metric", `{"qits.series-limit":5}`)
		up("d1", "a.metric", `{"qits.series-limit":9}`)
		up("d2", "c.metric", `{"qits.chart":"bar"}`)
		rows, err := q.ListMetricDeclarationsBySource(ctx, "d1")
		must(t, err)
		eq(t, "rows", len(rows), 2)
		eq(t, "sorted", rows[0].Name, "a.metric")
		eq(t, "replaced", string(rows[0].Metadata), `{"qits.series-limit": 9}`)

		must(t, q.DeleteMetricDeclaration(ctx, store.DeleteMetricDeclarationParams{Source: "d1", Name: "b.metric"}))
		rows, _ = q.ListMetricDeclarationsBySource(ctx, "d1")
		eq(t, "after delete", len(rows), 1)
		must(t, q.DeleteMetricDeclarationsBySource(ctx, "d2"))
		rows, _ = q.ListMetricDeclarationsBySource(ctx, "d2")
		eq(t, "by source", len(rows), 0)
	})

	// Telemetry tables are partitioned by source; a default partition lets
	// the generated reads run without the ring's per-source partitions.
	for _, tbl := range []string{"spans", "logs", "metrics"} {
		if _, err := pool.Exec(ctx, "CREATE TABLE telemetry_"+tbl+"_default PARTITION OF telemetry_"+tbl+" DEFAULT"); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("spans", func(t *testing.T) {
		ins := func(src, trace, span string, start int64) {
			_, err := pool.Exec(ctx, `INSERT INTO telemetry_spans (source, segment, trace_id, span_id, parent_span_id,
				service_name, scope_name, name, kind, start_epoch_nanos, end_epoch_nanos, duration_ms, status, status_message,
				has_exception, attributes, events, resource_attributes, received_at_millis, size_bytes)
				VALUES ($1, 0, $2, $3, '', 'svc', 'scope', 'GET /', 'SERVER', $4::bigint, $4::bigint + 5000000, 5, 'OK', '', true,
				'{"a":1}', '[]', '{}', $4::bigint / 1000000, 100)`, src, trace, span, start)
			must(t, err)
		}
		ins("sp", "t1", "s2", 2_000_000_000)
		ins("sp", "t1", "s1", 1_000_000_000)
		ins("sp", "t2", "s3", 3_000_000_000)
		ins("other", "t1", "s4", 4_000_000_000)

		rows, err := q.ListSpansBySource(ctx, "sp")
		must(t, err)
		eq(t, "rows", len(rows), 3)
		eq(t, "seq order", rows[0].SpanID, "s2")
		eq(t, "exception", rows[0].HasException, true)
		eq(t, "attrs", string(rows[0].Attributes), `{"a": 1}`)
		eq(t, "seq set", rows[0].Seq != nil, true)
		rows, err = q.ListSpansByTrace(ctx, store.ListSpansByTraceParams{Source: "sp", TraceID: "t1"})
		must(t, err)
		eq(t, "trace rows", len(rows), 2)
		eq(t, "start order", rows[0].SpanID, "s1")
		rows, _ = q.ListSpansByTrace(ctx, store.ListSpansByTraceParams{Source: "sp", TraceID: "zz"})
		eq(t, "no trace", len(rows), 0)

		stats, err := q.ListSourceSpanStats(ctx)
		must(t, err)
		eq(t, "stats", len(stats), 2)
		for _, s := range stats {
			if s.Source == "sp" {
				eq(t, "cnt", s.Cnt, int32(3))
				eq(t, "oldest", s.OldestMs, int64(1000))
				eq(t, "newest", s.NewestMs, int64(3000))
			}
		}
	})

	t.Run("logs", func(t *testing.T) {
		ins := func(src, body string, nanos int64, fp *string) {
			_, err := pool.Exec(ctx, `INSERT INTO telemetry_logs (source, segment, epoch_nanos, severity_number, severity_text,
				body, trace_id, span_id, service_name, fingerprint, attributes, resource_attributes, received_at_millis, size_bytes)
				VALUES ($1, 0, $2::bigint, 17, 'ERROR', $3, '', '', 'svc', $4, '{}', '{}', $2::bigint / 1000000, 50)`, src, nanos, body, fp)
			must(t, err)
		}
		ins("lg", "second", 2_000_000_000, p("fp"))
		ins("lg", "first", 1_000_000_000, nil)
		ins("lg2", "third", 3_000_000_000, nil)

		rows, err := q.ListLogsBySource(ctx, "lg")
		must(t, err)
		eq(t, "rows", len(rows), 2)
		eq(t, "seq order", rows[0].Body, "second")
		eq(t, "fingerprint", *rows[0].Fingerprint, "fp")
		if rows[1].Fingerprint != nil {
			t.Error("null fingerprint lost")
		}
		all, err := q.ListLogsBySources(ctx, []string{"lg", "lg2", "none"})
		must(t, err)
		eq(t, "all", len(all), 3)
		eq(t, "epoch order", all[0].Body, "first")
		stats, err := q.ListSourceLogStats(ctx)
		must(t, err)
		eq(t, "stats", len(stats), 2)
	})

	t.Run("metrics", func(t *testing.T) {
		ins := func(src, series, name string, v float64, ms int64) {
			_, err := pool.Exec(ctx, `INSERT INTO telemetry_metrics (source, segment, series_key, name, description, unit,
				metric_type, temporality, value, epoch_nanos, service_name, attributes, resource_attributes, histogram,
				received_at_millis, size_bytes)
				VALUES ($1, 0, $2, $3, 'desc', 'By', 'gauge', NULL, $4, $5::bigint * 1000000, 'svc', '{}', '{}', NULL, $5::bigint, 40)`,
				src, series, name, v, ms)
			must(t, err)
		}
		ins("mt", "m1|a", "m1", 1, 1000)
		ins("mt", "m1|a", "m1", 2, 2000)
		ins("mt", "m1|b", "m1", 5, 1500)
		ins("mt", "m2|a", "m2", 9, 3000)
		ins("mt2", "x|a", "x", 1, 500)

		latest, err := q.ListLatestMetricsBySource(ctx, "mt")
		must(t, err)
		eq(t, "series", len(latest), 3)
		eq(t, "first series", latest[0].SeriesKey, "m1|a")
		eq(t, "newest wins", latest[0].Value, 2.0)
		if latest[0].Temporality != nil {
			t.Error("null temporality lost")
		}

		hist, err := q.ListMetricHistoryBySourceAndName(ctx, store.ListMetricHistoryBySourceAndNameParams{Source: "mt", Name: "m1"})
		must(t, err)
		eq(t, "history", len(hist), 3)
		eq(t, "seq order", hist[0].Value, 1.0)

		series, err := q.ListMetricSeriesBySource(ctx, "mt")
		must(t, err)
		eq(t, "series rows", len(series), 3)
		for _, s := range series {
			if s.SeriesKey == "m1|a" {
				eq(t, "last received", s.LastReceivedMillis, int64(2000))
			}
		}

		stats, err := q.ListSourceMetricStats(ctx)
		must(t, err)
		eq(t, "stats", len(stats), 2)
		for _, s := range stats {
			if s.Source == "mt" {
				eq(t, "distinct series", s.Cnt, int32(3))
			}
		}

		// declared series: m1 has points, m2 has points, ghost has none
		for _, d := range []struct{ name string }{{"m1"}, {"m2"}, {"ghost"}} {
			must(t, q.UpsertMetricDeclaration(ctx, store.UpsertMetricDeclarationParams{
				Source: "mt", Name: d.name, Metadata: []byte(`{"qits.chart":"line"}`), UpdatedAt: t0}))
		}
		all, err := q.ListDeclaredMetricSeries(ctx)
		must(t, err)
		var decl []store.ListDeclaredMetricSeriesRow
		for _, d := range all {
			if d.Source == "mt" {
				decl = append(decl, d)
			}
		}
		eq(t, "declared rows", len(decl), 4) // ghost, m1 x2 series, m2
		eq(t, "name order", decl[0].Name, "ghost")
		eq(t, "ghost no series", decl[0].SeriesKey, "")
		eq(t, "ghost millis", decl[0].LastReceivedMillis, int64(0))
		eq(t, "series joined", decl[3].SeriesKey, "m2|a")
		eq(t, "series millis", decl[3].LastReceivedMillis, int64(3000))

		must(t, q.DeleteMetricDeclarationsWithoutPoints(ctx, "mt"))
		rows, _ := q.ListMetricDeclarationsBySource(ctx, "mt")
		eq(t, "kept with points", len(rows), 2)
	})
}

type call struct {
	name string
	run  func() error
}

func allCalls(q *store.Queries, ctx context.Context) []call {
	return []call{
		{"CountErrorIssues", func() error { _, err := q.CountErrorIssues(ctx, store.CountErrorIssuesParams{}); return err }},
		{"GetErrorIssue", func() error { _, err := q.GetErrorIssue(ctx, ""); return err }},
		{"GetErrorIssueForUpdate", func() error { _, err := q.GetErrorIssueForUpdate(ctx, ""); return err }},
		{"InsertErrorIssue", func() error { return q.InsertErrorIssue(ctx, store.InsertErrorIssueParams{}) }},
		{"ListErrorIssueHours", func() error { _, err := q.ListErrorIssueHours(ctx, store.ListErrorIssueHoursParams{}); return err }},
		{"ListErrorIssues", func() error { _, err := q.ListErrorIssues(ctx, store.ListErrorIssuesParams{}); return err }},
		{"PurgeErrorIssueHoursBefore", func() error { _, err := q.PurgeErrorIssueHoursBefore(ctx, time.Time{}); return err }},
		{"UpdateErrorIssue", func() error { return q.UpdateErrorIssue(ctx, store.UpdateErrorIssueParams{}) }},
		{"UpsertErrorIssueHour", func() error { return q.UpsertErrorIssueHour(ctx, store.UpsertErrorIssueHourParams{}) }},
		{"ClearMemoryDays", func() error { return q.ClearMemoryDays(ctx) }},
		{"DeleteMemoryDaysBefore", func() error { _, err := q.DeleteMemoryDaysBefore(ctx, time.Time{}); return err }},
		{"ListMemoryDaysSince", func() error { _, err := q.ListMemoryDaysSince(ctx, store.ListMemoryDaysSinceParams{}); return err }},
		{"UpsertMemoryDay", func() error { return q.UpsertMemoryDay(ctx, store.UpsertMemoryDayParams{}) }},
		{"DeleteMetricRule", func() error { return q.DeleteMetricRule(ctx, store.DeleteMetricRuleParams{}) }},
		{"DeleteMetricRulePendingRelease", func() error {
			return q.DeleteMetricRulePendingRelease(ctx, store.DeleteMetricRulePendingReleaseParams{})
		}},
		{"DeleteMetricRulePointsByPair", func() error {
			_, err := q.DeleteMetricRulePointsByPair(ctx, store.DeleteMetricRulePointsByPairParams{})
			return err
		}},
		{"DistinctMetricRulePointPairs", func() error { _, err := q.DistinctMetricRulePointPairs(ctx); return err }},
		{"GetMetricRule", func() error { _, err := q.GetMetricRule(ctx, store.GetMetricRuleParams{}); return err }},
		{"GetMetricRuleForUpdate", func() error {
			_, err := q.GetMetricRuleForUpdate(ctx, store.GetMetricRuleForUpdateParams{})
			return err
		}},
		{"GetMetricRulePendingReleaseForUpdate", func() error { _, err := q.GetMetricRulePendingReleaseForUpdate(ctx, ""); return err }},
		{"GetMetricRuleSource", func() error { _, err := q.GetMetricRuleSource(ctx, ""); return err }},
		{"GetMetricRuleSourceForUpdate", func() error { _, err := q.GetMetricRuleSourceForUpdate(ctx, ""); return err }},
		{"InsertMetricRule", func() error { return q.InsertMetricRule(ctx, store.InsertMetricRuleParams{}) }},
		{"InsertMetricRulePoint", func() error { _, err := q.InsertMetricRulePoint(ctx, store.InsertMetricRulePointParams{}); return err }},
		{"InsertMetricRuleTransition", func() error { return q.InsertMetricRuleTransition(ctx, store.InsertMetricRuleTransitionParams{}) }},
		{"ListMetricRulePendingReleases", func() error { _, err := q.ListMetricRulePendingReleases(ctx); return err }},
		{"ListMetricRulePoints", func() error { _, err := q.ListMetricRulePoints(ctx, store.ListMetricRulePointsParams{}); return err }},
		{"ListMetricRuleTransitions", func() error {
			_, err := q.ListMetricRuleTransitions(ctx, store.ListMetricRuleTransitionsParams{})
			return err
		}},
		{"ListMetricRules", func() error { _, err := q.ListMetricRules(ctx, store.ListMetricRulesParams{}); return err }},
		{"ListMetricRulesByRepositoryForUpdate", func() error { _, err := q.ListMetricRulesByRepositoryForUpdate(ctx, ""); return err }},
		{"MaxMetricRuleTransitionAt", func() error {
			_, err := q.MaxMetricRuleTransitionAt(ctx, store.MaxMetricRuleTransitionAtParams{})
			return err
		}},
		{"OldestMetricRulePoint", func() error { _, err := q.OldestMetricRulePoint(ctx, store.OldestMetricRulePointParams{}); return err }},
		{"PurgeMetricRulePointsBefore", func() error { _, err := q.PurgeMetricRulePointsBefore(ctx, time.Time{}); return err }},
		{"PurgeMetricRuleTransitionsBefore", func() error { _, err := q.PurgeMetricRuleTransitionsBefore(ctx, time.Time{}); return err }},
		{"SetMetricRuleOpenIssue", func() error {
			_, err := q.SetMetricRuleOpenIssue(ctx, store.SetMetricRuleOpenIssueParams{})
			return err
		}},
		{"UpdateMetricRuleDeclaration", func() error { return q.UpdateMetricRuleDeclaration(ctx, store.UpdateMetricRuleDeclarationParams{}) }},
		{"UpdateMetricRuleEvaluation", func() error { return q.UpdateMetricRuleEvaluation(ctx, store.UpdateMetricRuleEvaluationParams{}) }},
		{"UpdateMetricRuleSourceApplication", func() error {
			return q.UpdateMetricRuleSourceApplication(ctx, store.UpdateMetricRuleSourceApplicationParams{})
		}},
		{"UpdateMetricRulesApplication", func() error { return q.UpdateMetricRulesApplication(ctx, store.UpdateMetricRulesApplicationParams{}) }},
		{"UpsertMetricRulePendingRelease", func() error {
			return q.UpsertMetricRulePendingRelease(ctx, store.UpsertMetricRulePendingReleaseParams{})
		}},
		{"UpsertMetricRuleSource", func() error { return q.UpsertMetricRuleSource(ctx, store.UpsertMetricRuleSourceParams{}) }},
		{"AddRingDroppedSeriesCount", func() error { return q.AddRingDroppedSeriesCount(ctx, store.AddRingDroppedSeriesCountParams{}) }},
		{"AddRingShedCount", func() error { return q.AddRingShedCount(ctx, store.AddRingShedCountParams{}) }},
		{"DeleteMetricDeclaration", func() error { return q.DeleteMetricDeclaration(ctx, store.DeleteMetricDeclarationParams{}) }},
		{"DeleteMetricDeclarationsBySource", func() error { return q.DeleteMetricDeclarationsBySource(ctx, "") }},
		{"DeleteMetricDeclarationsWithoutPoints", func() error { return q.DeleteMetricDeclarationsWithoutPoints(ctx, "") }},
		{"DeleteRingStateBySource", func() error { return q.DeleteRingStateBySource(ctx, "") }},
		{"GetRingStateForUpdate", func() error { _, err := q.GetRingStateForUpdate(ctx, store.GetRingStateForUpdateParams{}); return err }},
		{"ListAllLogs", func() error { _, err := q.ListLogsBySources(ctx, []string{"lg", "lg2", "none"}); return err }},
		{"ListDeclaredMetricSeries", func() error { _, err := q.ListDeclaredMetricSeries(ctx); return err }},
		{"ListIdleWorkspaceSources", func() error { _, err := q.ListIdleWorkspaceSources(ctx, time.Time{}); return err }},
		{"ListLatestMetricsBySource", func() error { _, err := q.ListLatestMetricsBySource(ctx, ""); return err }},
		{"ListLogsBySource", func() error { _, err := q.ListLogsBySource(ctx, ""); return err }},
		{"ListMetricDeclarationsBySource", func() error { _, err := q.ListMetricDeclarationsBySource(ctx, ""); return err }},
		{"ListMetricHistoryBySourceAndName", func() error {
			_, err := q.ListMetricHistoryBySourceAndName(ctx, store.ListMetricHistoryBySourceAndNameParams{})
			return err
		}},
		{"ListMetricSeriesBySource", func() error { _, err := q.ListMetricSeriesBySource(ctx, ""); return err }},
		{"ListRingStates", func() error { _, err := q.ListRingStates(ctx); return err }},
		{"ListSourceLogStats", func() error { _, err := q.ListSourceLogStats(ctx); return err }},
		{"ListSourceMetricStats", func() error { _, err := q.ListSourceMetricStats(ctx); return err }},
		{"ListSourceSpanStats", func() error { _, err := q.ListSourceSpanStats(ctx); return err }},
		{"ListSourcesByEvictionPriority", func() error { _, err := q.ListSourcesByEvictionPriority(ctx); return err }},
		{"ListSpansBySource", func() error { _, err := q.ListSpansBySource(ctx, ""); return err }},
		{"ListSpansByTrace", func() error { _, err := q.ListSpansByTrace(ctx, store.ListSpansByTraceParams{}); return err }},
		{"UpsertMetricDeclaration", func() error { return q.UpsertMetricDeclaration(ctx, store.UpsertMetricDeclarationParams{}) }},
		{"UpsertRingState", func() error { return q.UpsertRingState(ctx, store.UpsertRingStateParams{}) }},
	}
}

func TestQueriesFailOnCancelledContext(t *testing.T) {
	q, _, _ := newQ(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range allCalls(q, ctx) {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.run(); err == nil {
				t.Error("want error from cancelled context")
			}
		})
	}
}

var errBoom = errors.New("boom")

// fakeDB answers every query with rows or a row that fail while scanning
// (scanFails) or after iterating (iterFails).
type fakeDB struct{ scanFails bool }

func (fakeDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errBoom
}
func (f fakeDB) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	return &fakeRows{scanFails: f.scanFails}, nil
}
func (fakeDB) QueryRow(context.Context, string, ...interface{}) pgx.Row { return fakeRow{} }
func (fakeDB) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults   { panic("no batch is sent here") }

type fakeRow struct{}

func (fakeRow) Scan(...any) error { return errBoom }

type fakeRows struct {
	scanFails bool
	n         int
}

func (r *fakeRows) Next() bool {
	r.n++
	return r.scanFails && r.n == 1
}
func (r *fakeRows) Scan(...any) error {
	return errBoom
}
func (r *fakeRows) Err() error {
	if r.scanFails {
		return nil
	}
	return errBoom
}
func (*fakeRows) Close()                                       {}
func (*fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (*fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (*fakeRows) Values() ([]any, error)                       { return nil, nil }
func (*fakeRows) RawValues() [][]byte                          { return nil }
func (*fakeRows) TypeMap() *pgtype.Map                         { return nil }
func (*fakeRows) Conn() *pgx.Conn                              { return nil }

func TestQueriesSurfaceScanAndIterationErrors(t *testing.T) {
	for _, scanFails := range []bool{true, false} {
		q := store.New(fakeDB{scanFails: scanFails})
		for _, tc := range allCalls(q, context.Background()) {
			t.Run(tc.name, func(t *testing.T) {
				if err := tc.run(); !errors.Is(err, errBoom) {
					t.Errorf("err = %v, want errBoom", err)
				}
			})
		}
	}
}
