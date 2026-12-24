package rules_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// Ported from Java control/RuleIssuesTest: the issue policy over a fake desk.
// Where Java used an in-memory book, the Go service reads the store, so the
// rules are put into their states on a real database.

const (
	issBoard   = "https://qits.example.test"
	issRepo    = "00000000-0000-4000-8000-000000000002"
	issProject = "qits" // the slug, as a live SoftwareRelease names it
	issVersion = "2026.1210.1"
)

var issT0 = time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)

func issDef(id string) rules.Definition {
	return rules.Definition{
		ID: id, Description: strPtr("invoice API p95 latency"), Metric: strPtr("http.server.request.duration"),
		Where: map[string]string{}, Aggregation: strPtr("p95"), Window: strPtr("5m"), Warn: f64Ptr(0.5), Crit: f64Ptr(1.0),
	}
}

// ruleBook puts a repository's rules into given states and issues on the store.
type ruleBook struct {
	t       *testing.T
	st      *rules.Store
	repo    string
	version string
	defs    []rules.Definition
}

func newBook(t *testing.T, st *rules.Store, repo, version string) *ruleBook {
	return &ruleBook{t: t, st: st, repo: repo, version: version}
}

func (b *ruleBook) source(at time.Time) rules.RuleSource {
	return rules.RuleSource{
		RepositoryID: b.repo, ProjectID: issProject, RepoName: "qits-ruled-service", Version: b.version,
		CommitSHA: strPtr("sha"), Application: strPtr("qits-ruled"), Deploys: true, LoadedAt: at,
	}
}

func (b *ruleBook) put(id string, state apigen.MetricRuleState, value *float64, issue *string, since time.Time) {
	b.putDef(issDef(id), state, value, issue, since)
}

func (b *ruleBook) putDef(def rules.Definition, state apigen.MetricRuleState, value *float64, issue *string, since time.Time) {
	b.t.Helper()
	ctx := context.Background()
	replaced := false
	for i := range b.defs {
		if b.defs[i].ID == def.ID {
			b.defs[i] = def
			replaced = true
		}
	}
	if !replaced {
		b.defs = append(b.defs, def)
	}
	declared := make([]rules.MetricRule, 0, len(b.defs))
	for _, d := range b.defs {
		declared = append(declared, rules.MetricRule{
			RepositoryID: b.repo, RuleID: d.ID, ProjectID: issProject, RepoName: "qits-ruled-service",
			Application: strPtr("qits-ruled"), Version: b.version, CommitSHA: strPtr("sha"), Definition: d,
		})
	}
	if _, err := b.st.Replace(ctx, b.source(since), declared, since); err != nil {
		b.t.Fatalf("Replace: %v", err)
	}
	r := b.get(def.ID)
	if _, err := b.st.Record(ctx, r, rules.Evaluation{State: state, Value: value}, since); err != nil {
		b.t.Fatalf("Record: %v", err)
	}
	if _, err := b.st.SetOpenIssue(ctx, b.repo, def.ID, issue); err != nil {
		b.t.Fatalf("SetOpenIssue: %v", err)
	}
}

func (b *ruleBook) get(id string) rules.MetricRule {
	b.t.Helper()
	r, err := b.st.Find(context.Background(), b.repo, id)
	if err != nil {
		b.t.Fatalf("Find %s: %v", id, err)
	}
	return r
}

func (b *ruleBook) issue(id string) string { return deref(b.get(id).OpenIssue) }

type issueFixture struct {
	st   *rules.Store
	desk *issueDesk
	svc  *rules.Service
	book *ruleBook
	now  time.Time
}

func newIssueFixture(t *testing.T) *issueFixture {
	f := &issueFixture{st: rules.NewStore(testkit.OpenDB(t)), desk: newIssueDesk(), now: issT0}
	f.svc = rules.NewService(f.st, nil, nil, f.desk, nil, issBoard+"/", 0, func() time.Time { return f.now }, nil)
	f.book = newBook(t, f.st, issRepo, issVersion)
	return f
}

type pass struct{ opened, resolved, failed int }

func (f *issueFixture) reconcile() pass {
	o, r, x := f.svc.ReconcileIssues(context.Background())
	return pass{o, r, x}
}

func TestIssuesCritRuleGetsOneIssueAndNeverASecond(t *testing.T) {
	f := newIssueFixture(t)
	f.book.put("api-latency-p95", apigen.MetricRuleStateCrit, f64Ptr(1.25), nil, issT0)

	if p := f.reconcile(); p.opened != 1 || len(f.desk.opened) != 1 {
		t.Fatalf("first pass %+v, opened %v", p, f.desk.opened)
	}
	o := f.desk.opened[0]
	if o.projectID != issProject || o.title != "qits-ruled-service: api-latency-p95 is CRIT" {
		t.Fatalf("opened: %+v", o)
	}
	link := issBoard + "/projects/" + issProject + "/observability/rules/qits-ruled-service/api-latency-p95"
	for _, want := range []string{"is 1.25", "crit 1", issVersion} {
		if !strings.Contains(o.description, want) {
			t.Errorf("description lacks %q: %s", want, o.description)
		}
	}
	if !strings.HasSuffix(o.description, link) {
		t.Fatalf("description does not end with the link: %s", o.description)
	}
	if f.book.issue("api-latency-p95") != "proj-1" {
		t.Fatalf("issue not stored: %s", f.book.issue("api-latency-p95"))
	}
	if p := f.reconcile(); p.opened != 0 || len(f.desk.opened) != 1 {
		t.Fatalf("still CRIT with its issue open: no second one (%+v)", p)
	}
}

func TestIssuesLeavingCritCommentsResolvesAndClears(t *testing.T) {
	f := newIssueFixture(t)
	f.book.put("api-latency-p95", apigen.MetricRuleStateCrit, f64Ptr(1.25), nil, issT0)
	f.reconcile()
	left := issT0.Add(90 * time.Second)
	f.book.put("api-latency-p95", apigen.MetricRuleStateOk, f64Ptr(0.1), strPtr("proj-1"), left)

	if p := f.reconcile(); p.resolved != 1 {
		t.Fatalf("pass %+v", p)
	}
	if len(f.desk.comments) != 1 || f.desk.comments[0] != "proj-1: Left CRIT at 2026-12-10T10:01:30Z with value 0.1; now OK." {
		t.Fatalf("comments: %v", f.desk.comments)
	}
	if len(f.desk.resolved) != 1 || !strings.HasPrefix(f.desk.resolved[0], "proj-1: api-latency-p95 of qits-ruled-service is OK") ||
		strings.Contains(f.desk.resolved[0], "\n") {
		t.Fatalf("resolved: %v", f.desk.resolved)
	}
	if f.book.issue("api-latency-p95") != "<nil>" {
		t.Fatalf("issue not cleared: %s", f.book.issue("api-latency-p95"))
	}

	// CRIT again later: a new issue, since the first is resolved.
	f.book.put("api-latency-p95", apigen.MetricRuleStateCrit, f64Ptr(2.0), nil, left.Add(time.Minute))
	f.reconcile()
	if len(f.desk.opened) != 2 || f.book.issue("api-latency-p95") != "proj-2" {
		t.Fatalf("opened %v, issue %s", f.desk.opened, f.book.issue("api-latency-p95"))
	}
}

func TestIssuesFailedFilingIsRetriedOnTheNextPass(t *testing.T) {
	f := newIssueFixture(t)
	f.book.put("api-latency-p95", apigen.MetricRuleStateCrit, f64Ptr(1.25), nil, issT0)
	f.desk.failNext = errors.New("qits-projects answered 503")
	if p := f.reconcile(); p.failed != 1 || f.book.issue("api-latency-p95") != "<nil>" {
		t.Fatalf("failed pass %+v", p)
	}
	if p := f.reconcile(); p.opened != 1 || f.book.issue("api-latency-p95") != "proj-1" {
		t.Fatalf("retried pass %+v", p)
	}
}

func TestIssuesFailedResolveKeepsTheIssueAndDoesNotCommentTwice(t *testing.T) {
	f := newIssueFixture(t)
	f.book.put("api-latency-p95", apigen.MetricRuleStateWarn, f64Ptr(0.7), strPtr("proj-7"), issT0)
	f.desk.failResolves = errors.New("timeout")
	if p := f.reconcile(); p.failed != 1 || f.book.issue("api-latency-p95") != "proj-7" {
		t.Fatalf("kept for the retry: %+v", p)
	}
	f.desk.failResolves = nil
	if p := f.reconcile(); p.resolved != 1 {
		t.Fatalf("retry %+v", p)
	}
	if len(f.desk.comments) != 1 || len(f.desk.resolved) != 1 || f.book.issue("api-latency-p95") != "<nil>" {
		t.Fatalf("the comment was written once: %v %v", f.desk.comments, f.desk.resolved)
	}
}

func TestIssuesFailedCommentIsRetried(t *testing.T) {
	f := newIssueFixture(t)
	f.book.put("api-latency-p95", apigen.MetricRuleStateOk, f64Ptr(0.1), strPtr("proj-8"), issT0)
	f.desk.failNext = errors.New("qits-projects down")
	if p := f.reconcile(); p.failed != 1 || len(f.desk.comments) != 0 {
		t.Fatalf("failed comment: %+v", p)
	}
	if p := f.reconcile(); p.resolved != 1 || len(f.desk.comments) != 1 {
		t.Fatalf("retry: %+v %v", p, f.desk.comments)
	}
}

func TestIssuesRemovedRuleResolvesItsIssue(t *testing.T) {
	f := newIssueFixture(t)
	src := newRuleSource().
		deployments(issVersion, "application: qits-ruled\n").
		rules(issVersion, "rules:\n  - id: api-latency-p95\n    metric: m\n    aggregation: avg\n    window: 5m\n    crit: 1\n").
		deployments("2026.1210.2", "application: qits-ruled\n")
	rel := func(v string) rules.Release {
		return rules.Release{RepositoryID: issRepo, ProjectID: issProject, RepoName: "qits-ruled-service", Version: v, PackageType: "maven", PackageName: "x"}
	}
	ctx := context.Background()
	if _, err := f.svc.HandleRelease(ctx, rel(issVersion), src); err != nil {
		t.Fatal(err)
	}
	if _, err := f.st.SetOpenIssue(ctx, issRepo, "api-latency-p95", strPtr("proj-3")); err != nil {
		t.Fatal(err)
	}
	tr, err := f.svc.HandleRelease(ctx, rel("2026.1210.2"), src)
	if err != nil || len(tr) != 1 || tr[0].Cause != rules.CauseRemoved || deref(tr[0].OpenIssue) != "proj-3" {
		t.Fatalf("removal: %+v %v", tr, err)
	}

	// The first attempt fails and is retried on the next pass.
	f.desk.failNext = errors.New("qits-projects down")
	if p := f.reconcile(); p.failed != 1 {
		t.Fatalf("failing pass: %+v", p)
	}
	if p := f.reconcile(); p.resolved != 1 {
		t.Fatalf("pass %+v", p)
	}
	if len(f.desk.comments) != 1 || f.desk.comments[0] != "proj-3: Rule removed in 2026.1210.2." {
		t.Fatalf("comments: %v", f.desk.comments)
	}
	if len(f.desk.resolved) != 1 || f.desk.resolved[0] != "proj-3: api-latency-p95 of qits-ruled-service was removed in 2026.1210.2." {
		t.Fatalf("resolved: %v", f.desk.resolved)
	}
	f.reconcile()
	if len(f.desk.resolved) != 1 {
		t.Fatalf("resolved once: %v", f.desk.resolved)
	}
}

func TestIssuesGoneOrAlreadyResolvedIssueIsClearedWithoutError(t *testing.T) {
	f := newIssueFixture(t)
	f.book.put("gone", apigen.MetricRuleStateOk, f64Ptr(0.1), strPtr("proj-4"), issT0)
	f.book.put("resolved", apigen.MetricRuleStateNoData, nil, strPtr("proj-5"), issT0)
	f.desk.gone["proj-4"] = true
	f.desk.alreadyResolved["proj-5"] = true
	if p := f.reconcile(); p.resolved != 2 || p.failed != 0 {
		t.Fatalf("pass %+v", p)
	}
	if f.book.issue("gone") != "<nil>" || f.book.issue("resolved") != "<nil>" {
		t.Fatal("issues not cleared")
	}
	if len(f.desk.comments) != 1 || f.desk.comments[0] != "proj-5: Left CRIT at 2026-12-10T10:00:00Z with no value; now NO_DATA." {
		t.Fatalf("comments: %v", f.desk.comments)
	}
}

func TestIssuesRuleRemovedWhileItsIssueWasFiledHasItResolved(t *testing.T) {
	f := newIssueFixture(t)
	f.book.put("api-latency-p95", apigen.MetricRuleStateCrit, f64Ptr(1.25), nil, issT0)
	// The release deletes the row between the read and the store.
	f.desk.onOpen = func(string) {
		if _, err := f.st.Replace(context.Background(), f.book.source(issT0), nil, issT0); err != nil {
			t.Errorf("Replace: %v", err)
		}
	}
	if p := f.reconcile(); p.opened != 1 || p.resolved != 1 || len(f.desk.resolved) != 1 {
		t.Fatalf("pass %+v resolved %v", p, f.desk.resolved)
	}
	if !strings.Contains(f.desk.resolved[0], "was removed in "+issVersion) {
		t.Fatalf("resolved: %v", f.desk.resolved)
	}
}

func TestIssuesWithoutADeskDoNothing(t *testing.T) {
	st := rules.NewStore(testkit.OpenDB(t))
	svc := rules.NewService(st, nil, nil, nil, nil, "", 0, nil, nil)
	if o, r, x := svc.ReconcileIssues(context.Background()); o+r+x != 0 {
		t.Fatalf("%d %d %d", o, r, x)
	}
}

func TestIssuesDescriptionStaysWithinTheLimitAndKeepsTheLink(t *testing.T) {
	f := newIssueFixture(t)
	n := 0
	describe := func(board, version string, def rules.Definition, value *float64) (string, string) {
		t.Helper()
		n++
		repo := "00000000-0000-4000-8000-0000000001" + string(rune('0'+n/10)) + string(rune('0'+n%10))
		b := newBook(t, f.st, repo, version)
		f.svc.BoardURL = board
		b.putDef(def, apigen.MetricRuleStateCrit, value, nil, issT0)
		before := len(f.desk.opened)
		f.reconcile()
		if len(f.desk.opened) != before+1 {
			t.Fatalf("no issue opened for %s", repo)
		}
		link := board + "/projects/" + issProject + "/observability/rules/qits-ruled-service/" + def.ID
		return f.desk.opened[len(f.desk.opened)-1].description, link
	}
	within := func(name, desc, link string) {
		t.Helper()
		if utf8.RuneCountInString(desc) > 280 {
			t.Errorf("%s: %d runes: %s", name, utf8.RuneCountInString(desc), desc)
		}
		if !strings.HasSuffix(desc, link) {
			t.Errorf("%s: does not end with the link: %s", name, desc)
		}
	}

	plain, link := describe(issBoard, issVersion, issDef("api-latency-p95"), f64Ptr(1.25))
	within("plain", plain, link)
	if !strings.HasPrefix(plain, "invoice API p95 latency: p95 of http.server.request.duration over 5m is 1.25, above crit 1, warn 0.5") {
		t.Errorf("plain: %s", plain)
	}

	long := issDef("r")
	long.Description = strPtr(strings.Repeat("x", 400))
	desc, link := describe(issBoard, issVersion, long, f64Ptr(1))
	within("long description", desc, link)
	if !strings.HasPrefix(desc, "p95 over 5m is 1 (crit 1, warn 0.5). Released "+issVersion+".") {
		t.Errorf("long description: %s", desc)
	}

	longMetric := issDef("r")
	longMetric.Metric = strPtr(strings.Repeat("m", 200))
	desc, link = describe(issBoard, issVersion, longMetric, nil)
	within("long metric", desc, link)
	if !strings.HasPrefix(desc, "invoice API p95 latency: p95 over 5m is no value (crit 1, warn 0.5).") {
		t.Errorf("long metric: %s", desc)
	}

	longVersion := "2026.1210." + strings.Repeat("1", 200)
	desc, link = describe(issBoard, longVersion, long, f64Ptr(1))
	within("long version", desc, link)
	if strings.Contains(desc, "Released") || !strings.HasPrefix(desc, "p95 over 5m is 1 (crit 1, warn 0.5). ") {
		t.Errorf("long version: %s", desc)
	}

	// A board URL so long that only a cut head fits before the link.
	below := issDef("r")
	below.Direction = strPtr("below")
	below.Warn, below.Crit = f64Ptr(2), f64Ptr(1)
	longBoard := "https://" + strings.Repeat("b", 182)
	desc, link = describe(longBoard, issVersion, below, f64Ptr(0.5))
	within("long board", desc, link)
	if !strings.Contains(desc, "… ") {
		t.Errorf("long board: %s", desc)
	}

	// A link that leaves no room for a head is the description on its own.
	noRoom := "https://" + strings.Repeat("c", 280-len(link)+len(longBoard)-8-1)
	desc, link = describe(noRoom, issVersion, long, f64Ptr(1))
	if desc != link || utf8.RuneCountInString(desc) > 280 {
		t.Errorf("no room (%d): %s", utf8.RuneCountInString(link), desc)
	}

	// A link longer than the limit is cut to it.
	huge := "https://" + strings.Repeat("h", 400)
	desc, link = describe(huge, issVersion, long, f64Ptr(1))
	if utf8.RuneCountInString(desc) != 280 || !strings.HasPrefix(link, desc) {
		t.Errorf("huge: %s", desc)
	}
}

func TestIssuesNumbersAreShort(t *testing.T) {
	f := newIssueFixture(t)
	def := issDef("numbers")
	def.Warn, def.Crit = f64Ptr(0.1), f64Ptr(1234567)
	f.book.putDef(def, apigen.MetricRuleStateCrit, f64Ptr(1.0/3), nil, issT0)
	f.reconcile()
	desc := f.desk.opened[0].description
	if !strings.Contains(desc, "is 0.333333, above crit 1234570, warn 0.1.") {
		t.Fatalf("numbers: %s", desc)
	}
	def.Crit = f64Ptr(5e13)
	f.book.putDef(def, apigen.MetricRuleStateCrit, f64Ptr(1e-9), nil, issT0)
	if _, err := f.st.SetOpenIssue(context.Background(), issRepo, "numbers", nil); err != nil {
		t.Fatal(err)
	}
	f.reconcile()
	desc = f.desk.opened[1].description
	if !strings.Contains(desc, "is 1e-09, above crit 5e+13") {
		t.Fatalf("tiny and huge numbers: %s", desc)
	}
}
