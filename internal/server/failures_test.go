package server_test

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// A database that has gone away is a 500 on every door that needs it — never a
// partial answer, never a 200 with nothing — and it is logged at WARN, never ERROR.
func TestDatabaseGone(t *testing.T) {
	idp := testkit.NewIdp(t)
	pool := testkit.OpenDB(t)
	pool.Patience, pool.Pause = 20*time.Millisecond, 5*time.Millisecond
	now := func() time.Time { return time.Now().UTC() }
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ring := telemetry.NewRingStore(pool, telemetry.RingConfig{Now: now, Log: log})
	query := &telemetry.QueryService{Ring: ring, Now: now}
	fp := issues.NewFingerprinter(nil)
	issueStore := issues.NewStore(pool, nil, log)
	base := serve(t, server.Deps{
		Auth:          idp.Validator(),
		Ring:          ring,
		Query:         query,
		Shedder:       telemetry.NewLoadShedder(1, nil, now),
		Fingerprinter: fp,
		IssueStore:    issueStore,
		IssueAgg:      issues.NewAggregator(fp, issueStore, 10, now, log),
		Rules:         rules.NewService(rules.NewStore(pool), query, nil, nil, nil, "", 0, now, log),
		Memory:        memory.NewTracker(pool, now, log),
		Environment:   "dev",
		Now:           now,
		Log:           log,
	})
	pool.Close()

	admin := as(t, base, idp.Mint(t, "operator", "qits:admin"))
	for path, msg := range map[string]string{
		queryBase + "/store":                                     "failed reading store state",
		queryBase + "/sources":                                   "failed listing sources",
		queryBase + "/errors?source=_service/x":                  "failed listing errors",
		queryBase + "/traces?source=_service/x":                  "failed listing traces",
		queryBase + "/traces/" + traceIDA + "?source=_service/x": "failed reading trace",
		queryBase + "/slow-spans?source=_service/x":              "failed listing slow spans",
		queryBase + "/logs":                                      "failed searching logs",
		queryBase + "/metrics?source=_service/x":                 "failed listing metrics",
		queryBase + "/metrics/series?source=_service/x&name=m":   "internal server error",
		issuesBase: "failed listing error issues",
		issuesBase + "/0123456789abcdef0123456789abcdef": "failed reading error issue",
		rulesBase: "failed listing metric rules",
		rulesBase + "/00000000-0000-4000-8000-0000000000a1/rule": "failed reading metric rule",
		"/observability/api/memory":                              "failed reading the memory table",
	} {
		r := admin.status(path, http.StatusInternalServerError)
		eq(t, path, r.message(), msg)
	}
	r := admin.post(queryBase+"/records/search", "application/json", []byte(`{"subscribe":[{"conditions":[]}]}`))
	eq(t, "search", r.status, http.StatusInternalServerError)
	eq(t, "search message", r.message(), "failed searching records")
	r = admin.post(issuesBase+"/0123456789abcdef0123456789abcdef/dismiss", "", nil)
	eq(t, "dismiss", r.status, http.StatusInternalServerError)
	eq(t, "dismiss message", r.message(), "failed dismissing error issue")

	exporter := as(t, base, idp.Mint(t, "dev-gone", "qits:system"))
	// Two plain records over a shedder allowing one a second, and one the
	// shedder never drops: whatever the order, something is shed and something
	// is left to store.
	twoSpans := traceRequest(resource("gone", "", ""), defaultSpan(traceIDA, spanIDA, "one"), defaultSpan(traceIDA, spanIDB, "two"),
		errorTraceRequest("gone", "", "", traceIDB, "d9ad6b7169203339").ResourceSpans[0].ScopeSpans[0].Spans[0])
	twoLogs := logsRequest("gone", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "one", "")
	twoLogs.ResourceLogs[0].ScopeLogs[0].LogRecords = append(twoLogs.ResourceLogs[0].ScopeLogs[0].LogRecords,
		logsRequest("gone", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "two", "").ResourceLogs[0].ScopeLogs[0].LogRecords[0],
		logsRequest("gone", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "three", "").ResourceLogs[0].ScopeLogs[0].LogRecords[0])
	for signal, body := range map[string][]byte{
		"traces":  pb(twoSpans),
		"logs":    pb(twoLogs),
		"metrics": pb(metricsRequest("gone", "", "", 1, 1)),
	} {
		r := exporter.post(ingestBase+signal, protobufCT, body)
		eq(t, signal, r.status, http.StatusInternalServerError)
		eq(t, signal+" message", r.message(), map[string]string{"traces": "failed storing spans", "logs": "failed storing logs", "metrics": "failed storing metrics"}[signal])
	}
}

// The smallest wiring: no credential check, no shedder, no live feed, no
// fingerprinter, source mapper, clock, probes or body ceiling of its own —
// Register falls back to its defaults and every door still answers.
func TestMinimalWiring(t *testing.T) {
	env := testkit.Start(t)
	checked := &auth.Claims{RegisteredClaims: jwt.RegisteredClaims{Subject: "dev-" + canaryService}, Groups: []string{"qits:system"}}
	doors := server.New(server.Deps{Ring: env.Ring, Query: env.Query, IssueStore: env.IssueStore, Environment: "dev"})
	// Nothing here can check a token, so ingest takes only a sender checked in front.
	eq(t, "ingest without a sender", func() int {
		rec := httptest.NewRecorder()
		doors.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, ingestBase+"logs", nil))
		return rec.Code
	}(), http.StatusUnauthorized)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, ingestBase) {
			r = r.WithContext(auth.WithClaims(r.Context(), checked))
		}
		doors.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c := anon(t, srv.URL)

	c.ingest("logs", pb(canaryLogsRequest("in", "out")))
	c.ingest("traces", pb(okTraceRequest(canaryService, "", "", traceIDA, spanIDA)))
	c.ingest("metrics", pb(metricsRequest(canaryService, "", "", 1, 1)))
	v := c.ok(queryBase + "/logs?source=_service/" + canaryService)
	eq(t, "logs", size(v, "logs"), 2)
	if at(v, "logs", 1, "attributes", telemetry.FingerprintAttribute) == nil {
		t.Fatal("the default fingerprinter stamps the platform ERROR")
	}
	eq(t, "spans", size(c.ok(queryBase+"/traces/"+traceIDA+"?source=_service/"+canaryService), "trace", "spans"), 1)
	c.status("/observability/q/openapi", http.StatusOK)
	r := c.status("/observability/q/health/started", http.StatusOK)
	mustContain(t, "started", string(r.raw), "UP")
	c.status("/observability/q/health/live", http.StatusNotFound)
	r = c.status("/observability/stream", http.StatusServiceUnavailable)
	eq(t, "stream", r.message(), "live stream unavailable")

	// Without a credential check there is no subject: a dismiss names nobody.
	ctx := t.Context()
	const fp = "abcdefabcdefabcdefabcdefabcdef01"
	if _, err := env.IssueStore.Apply(ctx, []issues.Delta{{
		Fingerprint: fp, ServiceName: "minimal", Message: "m", FirstSeen: time.Now(), LastSeen: time.Now(),
		Occurrences: 1, Hourly: map[time.Time]int64{issues.HourOf(time.Now()): 1},
	}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	r = c.post(issuesBase+"/"+fp+"/dismiss", "", nil)
	eq(t, "dismiss", r.status, http.StatusOK)
	eq(t, "dismissedBy", at(r.json(), "dismissedBy"), nil)

	// A request with no body at all (an in-process caller) is an empty export,
	// and a records search without one is refused.
	for _, signal := range []string{"traces", "logs", "metrics"} {
		req := httptest.NewRequest(http.MethodPost, ingestBase+signal, nil)
		req.Body = nil
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		eq(t, signal+" without a body", rec.Code, http.StatusOK)
	}
	req := httptest.NewRequest(http.MethodPost, queryBase+"/records/search", nil)
	req.Body = nil
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	eq(t, "search without a body", rec.Code, http.StatusBadRequest)

	// A body that breaks off while it is read is a 400.
	for _, signal := range []string{"traces", "logs", "metrics"} {
		req := httptest.NewRequest(http.MethodPost, ingestBase+signal, io.MultiReader(bytes.NewReader([]byte{0x0a}), failingReader{}))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		eq(t, signal+" broken body", rec.Code, http.StatusBadRequest)
		mustContain(t, signal+" broken body", rec.Body.String(), "failed reading request body")
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

// Register takes any Mux, the seam the contract tests mount the routes on.
func TestRegisterOnAPlainMux(t *testing.T) {
	env := testkit.Start(t)
	mux := http.NewServeMux()
	server.Register(mux, depsOf(env))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	svc(t, env, srv.URL, "plain").ingest("logs", pb(logsRequest("plain", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "on a plain mux", "")))
	v := as(t, srv.URL, env.Idp.Mint(t, "operator", "qits:admin")).ok(queryBase + "/logs?source=_service/plain")
	eq(t, "body", at(v, "logs", 0, "body"), "on a plain mux")
}
