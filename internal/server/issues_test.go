package server_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// Ported from TelemetryRecordSearchControllerTest: POST …/telemetry/records/search,
// the body, the answer's shape and the 400s.
func TestRecordSearch(t *testing.T) {
	const (
		repo   = "repo-search"
		ws     = "ws-43"
		search = queryBase + "/records/search"
		errors = `[{"conditions":[{"field":"severity","op":"min","value":"ERROR"}]}]`
	)
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	exporter := inContract(t, env, env.URL, repo, ws)
	exporter.ingest("logs", pb(logsRequest("svc", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "search error log", traceIDA)))
	exporter.ingest("logs", pb(logsRequest("svc", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "search info log", traceIDA)))
	hold(t, env, metricsRequest("svc", repo, ws, 1.5, 3))
	svc(t, env, env.URL, "svc").ingest("metrics", pb(metricsRequest("svc", "", "", 1.5, 3)))
	body := func(subscribe, rest string) []byte {
		if rest != "" {
			rest = "," + rest
		}
		return []byte(`{"subscribe":` + subscribe + rest + `}`)
	}
	post := func(b []byte) reply { return admin.post(search, "application/json", b) }

	t.Run("answers the live frames the filter matches", func(t *testing.T) {
		r := post(body(errors, `"since":"1970-01-01T00:00:00Z","until":"2100-01-01T00:00:00Z","limit":10,"source":"`+"_workspace/"+testkit.ProjectSlug+"/"+repo+"/"+ws+`"`))
		eq(t, "status", r.status, http.StatusOK)
		v := r.json()
		eq(t, "records", size(v, "records"), 1)
		eq(t, "kind", at(v, "records", 0, "kind"), "log")
		eq(t, "source", at(v, "records", 0, "source"), "_workspace/"+testkit.ProjectSlug+"/"+repo+"/"+ws)
		if at(v, "records", 0, "receivedAtMillis") == nil || at(v, "bufferedSince") == nil {
			t.Fatalf("receivedAtMillis and bufferedSince must be set: %s", r.raw)
		}
		eq(t, "body", at(v, "records", 0, "record", "body"), "search error log")
		eq(t, "truncated", at(v, "truncated"), false)
	})

	t.Run("only subscribe is required and the limit truncates", func(t *testing.T) {
		r := post(body(`[{"conditions":[]}]`, `"limit":1`))
		eq(t, "status", r.status, http.StatusOK)
		eq(t, "records", size(r.json(), "records"), 1)
		eq(t, "truncated", at(r.json(), "truncated"), true)
		// Blank instants are the same as absent ones.
		eq(t, "blank instants", post(body(errors, `"since":" ","until":""`)).status, http.StatusOK)
	})

	for _, tc := range []struct {
		name, body, want string
	}{
		{"a limit of 0", string(body(errors, `"limit":0`)), "limit must be between 1 and 1000"},
		{"a limit of 1001", string(body(errors, `"limit":1001`)), "limit must be between 1 and 1000"},
		{"an unknown field", string(body(`[{"conditions":[{"field":"colour","op":"exact","value":"x"}]}]`, "")), "unknown field 'colour'"},
		{"a missing subscribe", `{"limit":10}`, "'subscribe' must be an array of groups"},
		{"an unreadable since", string(body(errors, `"since":"1h"`)), "since must be an ISO-8601 instant"},
		{"an unreadable until", string(body(errors, `"until":"tomorrow"`)), "until must be an ISO-8601 instant"},
		{"since after until", string(body(errors, `"since":"2026-10-01T19:00:00Z","until":"2026-10-01T18:00:00Z"`)), "since must not be after until"},
		{"not JSON", `subscribe everything`, `a body is required: {"subscribe": [...]}`},
		{"no body", ``, `a body is required: {"subscribe": [...]}`},
	} {
		t.Run(tc.name+" is refused", func(t *testing.T) {
			r := post([]byte(tc.body))
			eq(t, "status", r.status, http.StatusBadRequest)
			mustContain(t, "message", r.message(), tc.want)
		})
	}
}

// Ported from ErrorIssueControllerTest: an ERROR log posted to the OTLP
// receiver, the aggregator's flush, and the three doors with the roles that
// may use them, the regression rule, durability and the hourly purge.
func TestErrorIssues(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	exporter := svc(t, env, env.URL, canaryService)
	agent := as(t, env.URL, env.Idp.Mint(t, "agent", "qits:agent"))
	alice := as(t, env.URL, env.Idp.Mint(t, "alice", "qits:admin"))
	desk := as(t, env.URL, env.Idp.Mint(t, "desk", "qits:desk-admin"))
	const unknown = "0123456789abcdef0123456789abcdef"

	ingestCanaryError := func() {
		exporter.ingest("logs", pb(canaryLogsRequest("canary started", "canary failed: widget 42")))
	}
	ingestAndFlush := func(t *testing.T) string {
		t.Helper()
		env.Reset(t)
		ingestCanaryError()
		eq(t, "flushed", env.IssueAgg.Flush(ctx), 1)
		v := agent.ok(issuesBase)
		eq(t, "issues", size(v, "issues"), 1)
		return at(v, "issues", 0, "fingerprint").(string)
	}

	t.Run("ingest then flush stores an issue the doors serve", func(t *testing.T) {
		env.Reset(t)
		ingestCanaryError()
		v := agent.ok(issuesBase)
		eq(t, "before the flush", size(v, "issues"), 0)
		eq(t, "total", at(v, "total"), 0)
		eq(t, "flushed", env.IssueAgg.Flush(ctx), 1)

		v = agent.ok(issuesBase)
		eq(t, "total", at(v, "total"), 1)
		eq(t, "truncated", at(v, "truncated"), false)
		is := at(v, "issues", 0)
		for k, want := range map[string]any{
			"state": "OPEN", "serviceName": canaryService, "exceptionType": canaryExceptionType,
			"message": "canary failed: widget <n>", "sampleMessage": "canary failed: widget 42",
			"sampleTraceId": canaryTraceID, "firstVersion": canaryVersion, "lastVersion": canaryVersion,
			"occurrences": 1, "regressions": 0,
		} {
			eq(t, k, at(is, k), want)
		}
		if at(is, "location") == nil || at(is, "firstSeen") == nil {
			t.Fatalf("location and firstSeen must be set: %v", is)
		}
		fp := at(is, "fingerprint").(string)

		d := agent.ok(issuesBase + "/" + fp)
		eq(t, "fingerprint", at(d, "fingerprint"), fp)
		eq(t, "stacktrace", at(d, "sampleStacktrace"), canaryStacktrace)
		eq(t, "hourly", size(d, "hourly"), 1)
		eq(t, "hourly count", at(d, "hourly", 0, "count"), 1)

		// The stored log carries the same id, so the issue reaches its buffered lines.
		eq(t, "logs", size(agent.ok(queryBase+"/logs?fingerprint="+fp), "logs"), 1)

		// The service filter narrows the list.
		eq(t, "by service", size(agent.ok(issuesBase+"?service="+canaryService), "issues"), 1)
		eq(t, "other service", size(agent.ok(issuesBase+"?service=qits-other"), "issues"), 0)

		ingestCanaryError()
		env.IssueAgg.Flush(ctx)
		d = agent.ok(issuesBase + "/" + fp + "?hours=24")
		eq(t, "occurrences", at(d, "occurrences"), 2)
		eq(t, "hourly count", at(d, "hourly", 0, "count"), 2)
	})

	t.Run("reads refuse what they cannot answer", func(t *testing.T) {
		env.Reset(t)
		for path, want := range map[string]int{
			"/" + unknown:                       http.StatusNotFound,
			"/not-a-fingerprint":                http.StatusBadRequest,
			"/0123456789ABCDEF0123456789ABCDEF": http.StatusBadRequest,
			"/" + unknown + "?hours=0":          http.StatusBadRequest,
			"/" + unknown + "?hours=721":        http.StatusBadRequest,
			"/" + unknown + "?hours=a-day":      http.StatusBadRequest,
			"?limit=0":                          http.StatusBadRequest,
			"?limit=1001":                       http.StatusBadRequest,
			"?state=CLOSED":                     http.StatusBadRequest,
			"?state=ALL":                        http.StatusOK,
			"?state=dismissed":                  http.StatusOK,
			"?state=open&limit=5":               http.StatusOK,
			"/" + unknown + "/dismiss-me":       http.StatusNotFound,
		} {
			agent.status(issuesBase+path, want)
		}
		r := agent.get(issuesBase + "?state=CLOSED")
		eq(t, "state message", r.message(), "state must be OPEN, DISMISSED or ALL")
		r = agent.get(issuesBase + "/" + unknown + "?hours=0")
		eq(t, "hours message", r.message(), "hours must be between 1 and 720")
	})

	t.Run("a commissioned agent cannot dismiss", func(t *testing.T) {
		fp := ingestAndFlush(t)
		eq(t, "dismiss", agent.post(issuesBase+"/"+fp+"/dismiss", "", nil).status, http.StatusForbidden)
		eq(t, "state", at(agent.ok(issuesBase+"/"+fp), "state"), "OPEN")
	})

	t.Run("a person dismisses and a recurrence reopens as a regression", func(t *testing.T) {
		fp := ingestAndFlush(t)
		r := alice.post(issuesBase+"/"+fp+"/dismiss", "", nil)
		eq(t, "dismiss", r.status, http.StatusOK)
		eq(t, "state", at(r.json(), "state"), "DISMISSED")
		eq(t, "dismissedBy", at(r.json(), "dismissedBy"), "alice")
		dismissedAt := at(r.json(), "dismissedAt")
		if dismissedAt == nil {
			t.Fatal("dismissedAt is null")
		}
		r = alice.post(issuesBase+"/"+fp+"/dismiss", "", nil)
		eq(t, "idempotent", r.status, http.StatusOK)
		eq(t, "dismissedAt kept", at(r.json(), "dismissedAt"), dismissedAt)
		eq(t, "open list", size(alice.ok(issuesBase), "issues"), 0)
		eq(t, "dismissed list", size(alice.ok(issuesBase+"?state=DISMISSED"), "issues"), 1)
		eq(t, "unknown", alice.post(issuesBase+"/"+unknown+"/dismiss", "", nil).status, http.StatusNotFound)
		eq(t, "malformed", alice.post(issuesBase+"/NOPE/dismiss", "", nil).status, http.StatusBadRequest)

		ingestCanaryError()
		env.IssueAgg.Flush(ctx)
		d := alice.ok(issuesBase + "/" + fp)
		for k, want := range map[string]any{"state": "OPEN", "regressions": 1, "dismissedAt": dismissedAt, "dismissedBy": "alice", "occurrences": 2} {
			eq(t, k, at(d, k), want)
		}
		if at(d, "regressedAt") == nil {
			t.Fatal("regressedAt is null")
		}
	})

	t.Run("the desk may dismiss", func(t *testing.T) {
		fp := ingestAndFlush(t)
		eq(t, "dismiss", desk.post(issuesBase+"/"+fp+"/dismiss", "", nil).status, http.StatusOK)
	})

	t.Run("an issue lives in postgres, not in the buffer", func(t *testing.T) {
		fp := ingestAndFlush(t)
		if err := env.Ring.Clear(ctx); err != nil {
			t.Fatal(err)
		}
		eq(t, "nothing pending", env.IssueAgg.Flush(ctx), 0)
		eq(t, "occurrences", at(agent.ok(issuesBase+"/"+fp), "occurrences"), 1)
	})

	t.Run("the purge drops old hours and keeps the issue", func(t *testing.T) {
		env.Reset(t)
		now := time.Now().UTC()
		old := issues.HourOf(now.Add(-31 * 24 * time.Hour))
		recent := issues.HourOf(now)
		const fp = "abcdefabcdefabcdefabcdefabcdef00"
		if _, err := env.IssueStore.Apply(ctx, []issues.Delta{{
			Fingerprint: fp, ServiceName: "qits-purged", Message: "old and new",
			FirstSeen: old, LastSeen: recent, Occurrences: 5,
			Hourly: map[time.Time]int64{old: 4, recent: 1},
		}}, now); err != nil {
			t.Fatal(err)
		}
		hourRows := func() int {
			var n int
			if err := env.Pool.QueryRow(ctx, "SELECT count(*) FROM error_issue_hour WHERE fingerprint = $1", fp).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		eq(t, "hour rows before", hourRows(), 2)
		n, err := env.IssueStore.PurgeHoursBefore(ctx, now.Add(-30*24*time.Hour))
		if err != nil || n < 1 {
			t.Fatalf("purge: %d, %v", n, err)
		}
		eq(t, "the hour inside the retention stays", hourRows(), 1)
		d := agent.ok(issuesBase + "/" + fp)
		eq(t, "occurrences", at(d, "occurrences"), 5)
		eq(t, "hourly", size(d, "hourly"), 1)
		eq(t, "regressedAt", at(d, "regressedAt"), nil)
	})
}

// Ported from ErrorIssuesWithoutDatabaseTest: a process wired without the
// error-issue store, the metric rules or the memory table still ingests and
// reads its buffer, and those doors answer 503 after validating their input.
func TestDoorsWithoutTheirStores(t *testing.T) {
	env := testkit.Start(t)
	d := depsOf(env)
	d.IssueStore, d.IssueAgg, d.Rules, d.Memory = nil, nil, nil, nil
	base := serve(t, d)
	admin := as(t, base, env.Idp.Mint(t, "operator", "qits:admin"))

	svc(t, env, base, canaryService).ingest("logs", pb(canaryLogsRequest("up", "down")))
	svc(t, env, base, "qits-ruled").ingest("metrics", pb(metricsRequest("qits-ruled", "", "", 1, 1)))
	eq(t, "logs", size(admin.ok(queryBase+"/logs?service="+canaryService), "logs"), 2)

	const fp = "0123456789abcdef0123456789abcdef"
	for path, want := range map[string]int{
		issuesBase:                         http.StatusServiceUnavailable,
		issuesBase + "?state=nope":         http.StatusBadRequest,
		issuesBase + "/" + fp:              http.StatusServiceUnavailable,
		issuesBase + "/" + fp + "?hours=0": http.StatusBadRequest,
		rulesBase:                          http.StatusServiceUnavailable,
		rulesBase + "?state=BROKEN":        http.StatusBadRequest,
		rulesBase + "/a/b":                 http.StatusServiceUnavailable,
		"/observability/api/memory":        http.StatusServiceUnavailable,
	} {
		admin.status(path, want)
	}
	r := admin.post(issuesBase+"/"+fp+"/dismiss", "", nil)
	eq(t, "dismiss", r.status, http.StatusServiceUnavailable)
	eq(t, "message", r.message(), "this process has no error-issue store")
	eq(t, "dismiss malformed", admin.post(issuesBase+"/x/dismiss", "", nil).status, http.StatusBadRequest)
	eq(t, "rules message", admin.get(rulesBase).message(), "this process has no metric-rule store")
	eq(t, "memory message", admin.get("/observability/api/memory").message(), "this process has no memory table")
}
