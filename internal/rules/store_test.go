package rules_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// Store round trips through testkit.OpenDB, and every failure the store
// reports: a cancelled context, a statement refused by an injected trigger, a
// table that is not there, and a stored definition that no longer decodes.

const stRepo = "00000000-0000-4000-8000-0000000000f1"

var stT0 = time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)

func exec(t *testing.T, pool *db.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// refuse makes every row-level event on table fail with an injected error.
func refuse(t *testing.T, pool *db.Pool, table, event string) {
	t.Helper()
	exec(t, pool, `CREATE OR REPLACE FUNCTION inject_failure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'injected failure'; END $$`)
	exec(t, pool, "CREATE TRIGGER inject_"+table+"_"+event+" BEFORE "+event+" ON "+table+" FOR EACH ROW EXECUTE FUNCTION inject_failure()")
}

func allow(t *testing.T, pool *db.Pool, table, event string) {
	t.Helper()
	exec(t, pool, "DROP TRIGGER inject_"+table+"_"+event+" ON "+table)
}

func stSource(version string) rules.RuleSource {
	return rules.RuleSource{
		RepositoryID: stRepo, ProjectID: issProject, RepoName: "qits-ruled-service", Version: version,
		Application: strPtr("qits-ruled"), Deploys: true, LoadedAt: stT0,
	}
}

func stRule(def rules.Definition, errMsg *string) rules.MetricRule {
	return rules.MetricRule{
		RepositoryID: stRepo, RuleID: def.ID, ProjectID: issProject, RepoName: "qits-ruled-service",
		Application: strPtr("qits-ruled"), Version: "v1", Definition: def, Error: errMsg,
	}
}

func cancelled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestStoreRoundTrips(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	st := rules.NewStore(pool)

	if src, err := st.Source(ctx, stRepo); err != nil || src != nil {
		t.Fatalf("no source yet: %+v %v", src, err)
	}
	if _, err := st.Find(ctx, stRepo, "nope"); !errors.Is(err, rules.ErrNotFound) {
		t.Fatalf("Find of a missing rule: %v", err)
	}
	if at, err := st.OldestPoint(ctx, "_service/qits-ruled", "m"); err != nil || at != nil {
		t.Fatalf("no oldest point: %v %v", at, err)
	}
	if n, err := st.InsertPoints(ctx, nil); err != nil || n != 0 {
		t.Fatalf("empty insert: %d %v", n, err)
	}

	tr, err := st.Replace(ctx, stSource("v1"), []rules.MetricRule{stRule(issDef("b"), nil), stRule(issDef("a"), strPtr("bad"))}, stT0)
	if err != nil || len(tr) != 2 || tr[0].RuleID != "a" || deref(tr[0].To) != apigen.MetricRuleStateInvalid.String() || deref(tr[1].To) != apigen.MetricRuleStateNoData.String() {
		t.Fatalf("Replace: %+v %v", tr, err)
	}
	a, _ := st.Find(ctx, stRepo, "a")
	if deref(a.Note) != "bad" || a.State != apigen.MetricRuleStateInvalid {
		t.Fatalf("a: %+v", a)
	}

	// Record: a change writes a transition, the same state none; a rule whose
	// definition moved on, or that is gone, is not recorded.
	b, _ := st.Find(ctx, stRepo, "b")
	covered := stT0.Add(-time.Minute)
	got, err := st.Record(ctx, b, rules.Evaluation{State: apigen.MetricRuleStateWarn, Value: f64Ptr(0.7), WarmingUp: true, CoveredFrom: &covered}, stT0)
	if err != nil || got == nil || deref(got.From) != apigen.MetricRuleStateNoData.String() || deref(got.To) != apigen.MetricRuleStateWarn.String() {
		t.Fatalf("Record change: %+v %v", got, err)
	}
	// The same instant again is moved a microsecond past the last transition.
	got, err = st.Record(ctx, b, rules.Evaluation{State: apigen.MetricRuleStateCrit, Value: f64Ptr(2)}, stT0)
	if err != nil || got == nil || !got.At.After(stT0) {
		t.Fatalf("Record at the same instant: %+v %v", got, err)
	}
	if got, err := st.Record(ctx, b, rules.Evaluation{State: apigen.MetricRuleStateCrit, Value: f64Ptr(3)}, stT0.Add(time.Second)); err != nil || got != nil {
		t.Fatalf("Record without a change: %+v %v", got, err)
	}
	moved := b
	moved.Definition.Crit = f64Ptr(99)
	if got, err := st.Record(ctx, moved, rules.Evaluation{State: apigen.MetricRuleStateOk}, stT0); err != nil || got != nil {
		t.Fatalf("Record of a stale definition: %+v %v", got, err)
	}
	gone := b
	gone.RuleID = "gone"
	if got, err := st.Record(ctx, gone, rules.Evaluation{State: apigen.MetricRuleStateOk}, stT0); err != nil || got != nil {
		t.Fatalf("Record of a gone rule: %+v %v", got, err)
	}
	trs, err := st.Transitions(ctx, stRepo, "b", 1)
	if err != nil || len(trs) != 1 || deref(trs[0].To) != apigen.MetricRuleStateCrit.String() {
		t.Fatalf("Transitions: %+v %v", trs, err)
	}

	// SetOpenIssue reports whether the rule is still there.
	if ok, err := st.SetOpenIssue(ctx, stRepo, "b", strPtr("q-1")); !ok || err != nil {
		t.Fatalf("SetOpenIssue: %v %v", ok, err)
	}
	if ok, _ := st.SetOpenIssue(ctx, stRepo, "gone", strPtr("q-1")); ok {
		t.Fatal("SetOpenIssue on a gone rule")
	}

	// Points: attributes, temporality and histograms survive; duplicates are ignored.
	pts := []rules.RulePoint{
		{SourceKey: "_service/qits-ruled", SeriesKey: "s", ObservedAt: stT0, Metric: "m", Type: "GAUGE", Value: 1},
		{SourceKey: "_service/qits-ruled", SeriesKey: "h", ObservedAt: stT0.Add(time.Second), Metric: "m",
			Attributes: map[string]string{"k": "v"}, Type: "EXPONENTIAL_HISTOGRAM", Temporality: strPtr("DELTA"),
			Histogram: &rules.Distribution{Count: 3, Sum: f64Ptr(6), Scale: int32Ptr(1), ZeroCount: int64Ptr(1),
				PositiveOffset: 2, PositiveCounts: []int64{1}, NegativeOffset: -1, NegativeCounts: []int64{1}}},
	}
	if n, err := st.InsertPoints(ctx, append(pts, pts[0])); err != nil || n != 2 {
		t.Fatalf("InsertPoints: %d %v", n, err)
	}
	back, err := st.Points(ctx, "_service/qits-ruled", "m", stT0)
	if err != nil || len(back) != 2 {
		t.Fatalf("Points: %+v %v", back, err)
	}
	h := back[1]
	if h.Attributes["k"] != "v" || deref(h.Temporality) != "DELTA" || h.Histogram == nil || *h.Histogram.Scale != 1 ||
		h.Histogram.NegativeOffset != -1 || h.Histogram.PositiveCounts[0] != 1 || len(back[0].Attributes) != 0 || back[0].Histogram != nil {
		t.Fatalf("round trip: %+v / %+v", back[0], h)
	}
	if at, err := st.OldestPoint(ctx, "_service/qits-ruled", "m"); err != nil || !at.Equal(stT0) {
		t.Fatalf("OldestPoint: %v %v", at, err)
	}

	// Purges.
	if n, err := st.PurgeUnread(ctx, map[string]map[string]bool{"_service/qits-ruled": {"m": true}}); err != nil || n != 0 {
		t.Fatalf("PurgeUnread of a read pair: %d %v", n, err)
	}
	if n, err := st.PurgePointsBefore(ctx, stT0.Add(time.Millisecond)); err != nil || n != 1 {
		t.Fatalf("PurgePointsBefore: %d %v", n, err)
	}
	if n, err := st.PurgeUnread(ctx, nil); err != nil || n != 1 {
		t.Fatalf("PurgeUnread: %d %v", n, err)
	}
	if n, err := st.PurgeTransitionsBefore(ctx, stT0.Add(time.Hour)); err != nil || n != 4 {
		t.Fatalf("PurgeTransitionsBefore: %d %v", n, err)
	}

	// The pending-release queue keeps only the newest per repository.
	rel := rules.Release{RepositoryID: stRepo, ProjectID: issProject, RepoName: "r", Version: "2026.1210.2", PackageType: "docker", PackageName: "qits/r"}
	if kept, err := st.QueueRelease(ctx, rel, stT0); !kept || err != nil {
		t.Fatalf("queue: %v %v", kept, err)
	}
	older := rel
	older.Version = "2026.1210.1"
	if kept, err := st.QueueRelease(ctx, older, stT0); kept || err != nil {
		t.Fatalf("an older release was queued: %v %v", kept, err)
	}
	if err := st.DropPendingRelease(ctx, older); err != nil {
		t.Fatal(err)
	}
	if pending, _ := st.PendingReleases(ctx); len(pending) != 1 || pending[0] != rel {
		t.Fatalf("a drop of an older version removed the newer: %+v", pending)
	}

	// RenameApplication renames the source and its rules.
	if err := st.RenameApplication(ctx, stRepo, "qits-renamed", stT0); err != nil {
		t.Fatal(err)
	}
	if src, _ := st.Source(ctx, stRepo); deref(src.Application) != "qits-renamed" {
		t.Fatalf("source: %+v", src)
	}
	if b, _ := st.Find(ctx, stRepo, "b"); deref(b.Application) != "qits-renamed" {
		t.Fatalf("rule: %+v", b)
	}

	if err := st.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"metric_rule", "metric_rule_source", "metric_rule_point", "metric_rule_transition", "metric_rule_pending_release"} {
		if n := countRows(t, pool, table); n != 0 {
			t.Fatalf("%s holds %d rows after Clear", table, n)
		}
	}
}

func TestStoreReportsACancelledContext(t *testing.T) {
	st := rules.NewStore(testkit.OpenDB(t))
	ctx := cancelled()
	rel := rules.Release{RepositoryID: stRepo, Version: "1"}
	calls := map[string]func() error{
		"Source":            func() error { _, err := st.Source(ctx, stRepo); return err },
		"RenameApplication": func() error { return st.RenameApplication(ctx, stRepo, "x", stT0) },
		"Replace":           func() error { _, err := st.Replace(ctx, stSource("v1"), nil, stT0); return err },
		"List":              func() error { _, err := st.List(ctx, nil, nil, apigen.MetricRuleState{}); return err },
		"Find":              func() error { _, err := st.Find(ctx, stRepo, "r"); return err },
		"Transitions":       func() error { _, err := st.Transitions(ctx, stRepo, "r", 5); return err },
		"Record":            func() error { _, err := st.Record(ctx, stRule(issDef("r"), nil), rules.Evaluation{}, stT0); return err },
		"SetOpenIssue":      func() error { _, err := st.SetOpenIssue(ctx, stRepo, "r", nil); return err },
		"InsertPoints":      func() error { _, err := st.InsertPoints(ctx, []rules.RulePoint{{}}); return err },
		"Points":            func() error { _, err := st.Points(ctx, "s", "m", stT0); return err },
		"OldestPoint":       func() error { _, err := st.OldestPoint(ctx, "s", "m"); return err },
		"PurgePointsBefore": func() error { _, err := st.PurgePointsBefore(ctx, stT0); return err },
		"PurgeUnread":       func() error { _, err := st.PurgeUnread(ctx, nil); return err },
		"PurgeTransitions":  func() error { _, err := st.PurgeTransitionsBefore(ctx, stT0); return err },
		"Clear":             func() error { return st.Clear(ctx) },
		"QueueRelease":      func() error { _, err := st.QueueRelease(ctx, rel, stT0); return err },
		"PendingReleases":   func() error { _, err := st.PendingReleases(ctx); return err },
		"DropPending":       func() error { return st.DropPendingRelease(ctx, rel) },
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s: no error on a cancelled context", name)
		}
	}
}

func TestStoreReportsRefusedStatements(t *testing.T) {
	ctx := context.Background()
	valid := issDef("r")
	invalidMsg := strPtr("bad")
	cases := []struct {
		name  string
		setup func(t *testing.T, pool *db.Pool, st *rules.Store)
		call  func(st *rules.Store) error
	}{
		{
			name:  "Replace: the source upsert",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) { refuse(t, pool, "metric_rule_source", "INSERT") },
			call:  func(st *rules.Store) error { _, err := st.Replace(ctx, stSource("v1"), nil, stT0); return err },
		},
		{
			name: "Replace: reading the held rules",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) {
				exec(t, pool, "ALTER TABLE metric_rule RENAME TO metric_rule_moved")
			},
			call: func(st *rules.Store) error { _, err := st.Replace(ctx, stSource("v1"), nil, stT0); return err },
		},
		{
			name:  "Replace: a definition that does not encode",
			setup: func(*testing.T, *db.Pool, *rules.Store) {},
			call: func(st *rules.Store) error {
				d := valid
				d.Warn = f64Ptr(math.NaN())
				_, err := st.Replace(ctx, stSource("v1"), []rules.MetricRule{stRule(d, nil)}, stT0)
				return err
			},
		},
		{
			name:  "Replace: inserting a rule",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) { refuse(t, pool, "metric_rule", "INSERT") },
			call: func(st *rules.Store) error {
				_, err := st.Replace(ctx, stSource("v1"), []rules.MetricRule{stRule(valid, nil)}, stT0)
				return err
			},
		},
		{
			name:  "Replace: the appearance's transition",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) { refuse(t, pool, "metric_rule_transition", "INSERT") },
			call: func(st *rules.Store) error {
				_, err := st.Replace(ctx, stSource("v1"), []rules.MetricRule{stRule(valid, nil)}, stT0)
				return err
			},
		},
		{
			name: "Replace: reading the latest transition",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) {
				exec(t, pool, "ALTER TABLE metric_rule_transition RENAME TO metric_rule_transition_moved")
			},
			call: func(st *rules.Store) error {
				_, err := st.Replace(ctx, stSource("v1"), []rules.MetricRule{stRule(valid, nil)}, stT0)
				return err
			},
		},
		{
			name: "Replace: updating a held rule",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				refuse(t, pool, "metric_rule", "UPDATE")
			},
			call: func(st *rules.Store) error {
				_, err := st.Replace(ctx, stSource("v2"), []rules.MetricRule{stRule(valid, nil)}, stT0)
				return err
			},
		},
		{
			name: "Replace: a held rule's change of state",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				refuse(t, pool, "metric_rule_transition", "INSERT")
			},
			call: func(st *rules.Store) error {
				_, err := st.Replace(ctx, stSource("v2"), []rules.MetricRule{stRule(valid, invalidMsg)}, stT0)
				return err
			},
		},
		{
			name: "Replace: deleting a removed rule",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				refuse(t, pool, "metric_rule", "DELETE")
			},
			call: func(st *rules.Store) error { _, err := st.Replace(ctx, stSource("v2"), nil, stT0); return err },
		},
		{
			name: "RenameApplication: the source",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				refuse(t, pool, "metric_rule_source", "UPDATE")
			},
			call: func(st *rules.Store) error { return st.RenameApplication(ctx, stRepo, "x", stT0) },
		},
		{
			name: "RenameApplication: the rules",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				refuse(t, pool, "metric_rule", "UPDATE")
			},
			call: func(st *rules.Store) error { return st.RenameApplication(ctx, stRepo, "x", stT0) },
		},
		{
			name: "Record: reading the rule",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) {
				exec(t, pool, "ALTER TABLE metric_rule RENAME TO metric_rule_moved")
			},
			call: func(st *rules.Store) error {
				_, err := st.Record(ctx, stRule(valid, nil), rules.Evaluation{State: apigen.MetricRuleStateOk}, stT0)
				return err
			},
		},
		{
			name: "Record: updating the rule",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				refuse(t, pool, "metric_rule", "UPDATE")
			},
			call: func(st *rules.Store) error {
				_, err := st.Record(ctx, stRule(valid, nil), rules.Evaluation{State: apigen.MetricRuleStateOk}, stT0)
				return err
			},
		},
		{
			name: "Record: the transition",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				refuse(t, pool, "metric_rule_transition", "INSERT")
			},
			call: func(st *rules.Store) error {
				_, err := st.Record(ctx, stRule(valid, nil), rules.Evaluation{State: apigen.MetricRuleStateOk}, stT0)
				return err
			},
		},
		{
			name: "List and Find: a stored definition that does not decode",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				mustReplace(t, st, stRule(valid, nil))
				exec(t, pool, `UPDATE metric_rule SET definition = '{"warn":"high"}'`)
			},
			call: func(st *rules.Store) error {
				if _, err := st.Find(ctx, stRepo, "r"); err == nil {
					return nil
				}
				// Record skips a rule it cannot compare.
				if tr, err := st.Record(ctx, stRule(valid, nil), rules.Evaluation{State: apigen.MetricRuleStateOk}, stT0); tr != nil || err != nil {
					return nil
				}
				_, err := st.List(ctx, nil, nil, apigen.MetricRuleState{})
				return err
			},
		},
		{
			name:  "InsertPoints: the insert",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) { refuse(t, pool, "metric_rule_point", "INSERT") },
			call: func(st *rules.Store) error {
				_, err := st.InsertPoints(ctx, []rules.RulePoint{{SourceKey: "s", SeriesKey: "s", ObservedAt: stT0, Metric: "m", Type: "GAUGE"}})
				return err
			},
		},
		{
			name:  "InsertPoints: a histogram that does not encode",
			setup: func(*testing.T, *db.Pool, *rules.Store) {},
			call: func(st *rules.Store) error {
				_, err := st.InsertPoints(ctx, []rules.RulePoint{{SourceKey: "s", SeriesKey: "s", ObservedAt: stT0, Metric: "m", Type: "HISTOGRAM",
					Histogram: &rules.Distribution{Sum: f64Ptr(math.Inf(1))}}})
				return err
			},
		},
		{
			name: "PurgeUnread: the delete",
			setup: func(t *testing.T, pool *db.Pool, st *rules.Store) {
				if _, err := st.InsertPoints(ctx, []rules.RulePoint{{SourceKey: "s", SeriesKey: "s", ObservedAt: stT0, Metric: "m", Type: "GAUGE"}}); err != nil {
					t.Fatal(err)
				}
				refuse(t, pool, "metric_rule_point", "DELETE")
			},
			call: func(st *rules.Store) error { _, err := st.PurgeUnread(ctx, nil); return err },
		},
		{
			name: "QueueRelease: reading the queue",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) {
				exec(t, pool, "ALTER TABLE metric_rule_pending_release RENAME TO metric_rule_pending_moved")
			},
			call: func(st *rules.Store) error {
				_, err := st.QueueRelease(ctx, rules.Release{RepositoryID: stRepo, Version: "1"}, stT0)
				return err
			},
		},
		{
			name: "QueueRelease: the upsert",
			setup: func(t *testing.T, pool *db.Pool, _ *rules.Store) {
				refuse(t, pool, "metric_rule_pending_release", "INSERT")
			},
			call: func(st *rules.Store) error {
				_, err := st.QueueRelease(ctx, rules.Release{RepositoryID: stRepo, Version: "1"}, stT0)
				return err
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			pool := testkit.OpenDB(t)
			st := rules.NewStore(pool)
			c.setup(t, pool, st)
			if err := c.call(st); err == nil {
				t.Fatal("no error reported")
			}
		})
	}
}

func mustReplace(t *testing.T, st *rules.Store, declared ...rules.MetricRule) {
	t.Helper()
	if _, err := st.Replace(context.Background(), stSource("v1"), declared, stT0); err != nil {
		t.Fatalf("Replace: %v", err)
	}
}
