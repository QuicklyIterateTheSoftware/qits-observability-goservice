// Package server wires all HTTP, OTLP ingest, WebSocket live stream, health,
// and OpenAPI routes for qits-observability-goservice.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-integrations-golib/apidocs"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-observability-goservice/docs"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	defaultLimit = 200
	maxLimit     = 1000
	defaultHours = 168
	maxHours     = 720
	protobufCT   = "application/x-protobuf"
)

// Roles matching legacy qits-observability-service @RolesAllowed sets.
var (
	ReadRoles = []string{
		"qits:admin",
		"qits:admin-agent",
		"qits:desk-admin",
		"qits:agent",
	}
	DismissRoles = []string{
		"qits:admin",
		"qits:admin-agent",
		"qits:desk-admin",
	}
	// MemoryReadRoles also names qits:system, the role of a service client's
	// token: qits-maintenance reads the daily memory table to keep each
	// service's memory limit (qits-3831). The middleware admits qits:system to
	// every route anyway (owner ruling 2026-12-04, qits-3092); naming it here
	// puts the caller on the contract.
	MemoryReadRoles = append(append([]string{}, ReadRoles...), "qits:system")
)

// Deps are the dependencies injected into the HTTP server.
type Deps struct {
	Auth          *auth.Validator
	Ring          *telemetry.RingStore
	Query         *telemetry.QueryService
	Shedder       *telemetry.LoadShedder
	LiveFeed      *telemetry.LiveFeed
	Forwarder     *telemetry.OtelForwarder
	SourceMapper  *sourcemap.Mapper
	Fingerprinter *issues.Fingerprinter
	IssueStore    *issues.Store
	IssueAgg      *issues.Aggregator
	Rules         *rules.Service
	Memory        *memory.Tracker
	// Projects lists the projects, for their slugs and names; nil without qits-projects.
	Projects     func(context.Context) ([]peers.Project, error)
	Probes       *health.Registry
	MaxBodyBytes int64
	Now          func() time.Time
	Log          *slog.Logger
}

// Mux is the subset of *http.ServeMux needed to register routes (compatible with contracts.Mux).
type Mux interface {
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}

// New builds the HTTP handler with httpx middleware and all /observability routes.
func New(d Deps) http.Handler {
	mux := http.NewServeMux()
	Register(mux, d)
	return httpx.Middleware(mux)
}

// Register registers every route of qits-observability-goservice on mux.
func Register(mux Mux, d Deps) {
	nowFn := d.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxBody := d.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = 64 * 1024 * 1024
	}
	fp := d.Fingerprinter
	if fp == nil {
		fp = issues.NewFingerprinter(nil)
	}
	sm := d.SourceMapper
	if sm == nil {
		sm = sourcemap.NewMapper(nil, d.Log)
	}

	named := &names{projects: d.Projects, rules: d.Rules, now: nowFn}

	// Non-application subtree: health probes + OpenAPI document.
	q := http.NewServeMux()
	if d.Probes != nil {
		d.Probes.Register(q)
	}
	q.Handle("GET /q/openapi", apidocs.Handler(docs.OpenAPI))
	q.HandleFunc("GET /q/health/started", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, health.Response{Status: health.Up, Checks: []health.CheckResult{}})
	})
	mux.Handle("/observability/q/", http.StripPrefix("/observability", q))

	gate := func(roles []string, goHandler http.HandlerFunc) http.Handler {
		var h http.Handler = goHandler
		if d.Auth != nil {
			h = d.Auth.Middleware(roles...)(h)
		}
		return h
	}

	// OTLP ingest subtree (hidden from OpenAPI, unauthenticated @PermitAll).
	otelMux := http.NewServeMux()
	otelMux.HandleFunc("POST /traces", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBoundedBody(w, r, maxBody)
		if !ok {
			return
		}
		ct := r.Header.Get("Content-Type")
		ce := r.Header.Get("Content-Encoding")
		if d.Forwarder != nil {
			d.Forwarder.Forward("traces", ct, ce, body)
		}
		req, err := telemetry.ParseTraceRequest(body, ct, maxBody)
		if err != nil {
			writeTelemetryErr(w, err)
			return
		}
		decoded := telemetry.DecodeSpans(req, nowFn().UnixMilli())
		kept := decoded
		if d.Shedder != nil {
			var shed map[string]int64
			kept, shed = d.Shedder.FilterSpans(r.Context(), decoded)
			if len(shed) > 0 && d.Ring != nil {
				if err := d.Ring.RecordShed(r.Context(), telemetry.KindSpans, shed); err != nil {
					logWarn(d.Log, "failed recording span shed count", err)
				}
			}
		}
		if d.Ring != nil && len(kept) > 0 {
			if err := d.Ring.AddSpans(r.Context(), kept); err != nil {
				logWarn(d.Log, "failed storing spans", err)
				writeError(w, http.StatusInternalServerError, "failed storing spans")
				return
			}
		}
		if d.LiveFeed != nil {
			d.LiveFeed.PublishSpans(kept)
		}
		writeOTLPResponse(w, ct, &coltracepb.ExportTraceServiceResponse{})
	})

	otelMux.HandleFunc("POST /logs", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBoundedBody(w, r, maxBody)
		if !ok {
			return
		}
		ct := r.Header.Get("Content-Type")
		ce := r.Header.Get("Content-Encoding")
		if d.Forwarder != nil {
			d.Forwarder.Forward("logs", ct, ce, body)
		}
		req, err := telemetry.ParseLogsRequest(body, ct, maxBody)
		if err != nil {
			writeTelemetryErr(w, err)
			return
		}
		decoded := telemetry.DecodeLogs(req, nowFn().UnixMilli())
		mapped := sm.Map(r.Context(), decoded)
		stamped := fp.Stamp(mapped)
		kept := stamped
		if d.Shedder != nil {
			var shed map[string]int64
			kept, shed = d.Shedder.FilterLogs(r.Context(), stamped)
			if len(shed) > 0 && d.Ring != nil {
				if err := d.Ring.RecordShed(r.Context(), telemetry.KindLogs, shed); err != nil {
					logWarn(d.Log, "failed recording log shed count", err)
				}
			}
		}
		if d.Ring != nil && len(kept) > 0 {
			if err := d.Ring.AddLogs(r.Context(), kept); err != nil {
				logWarn(d.Log, "failed storing logs", err)
				writeError(w, http.StatusInternalServerError, "failed storing logs")
				return
			}
		}
		if d.LiveFeed != nil {
			d.LiveFeed.PublishLogs(kept)
		}
		// WARN and ERROR logs are never shed, so every ERROR log reaches error issues.
		if d.IssueAgg != nil {
			d.IssueAgg.Offer(kept)
		}
		writeOTLPResponse(w, ct, &collogspb.ExportLogsServiceResponse{})
	})

	otelMux.HandleFunc("POST /metrics", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBoundedBody(w, r, maxBody)
		if !ok {
			return
		}
		ct := r.Header.Get("Content-Type")
		ce := r.Header.Get("Content-Encoding")
		if d.Forwarder != nil {
			d.Forwarder.Forward("metrics", ct, ce, body)
		}
		req, err := telemetry.ParseMetricsRequest(body, ct, maxBody)
		if err != nil {
			writeTelemetryErr(w, err)
			return
		}
		decoded := telemetry.DecodeMetrics(req, nowFn().UnixMilli())
		if d.Ring != nil && len(decoded) > 0 {
			if err := d.Ring.AddMetrics(r.Context(), decoded); err != nil {
				logWarn(d.Log, "failed storing metrics", err)
				writeError(w, http.StatusInternalServerError, "failed storing metrics")
				return
			}
		}
		if d.LiveFeed != nil {
			d.LiveFeed.PublishMetrics(decoded)
		}
		if d.Rules != nil {
			d.Rules.Offer(decoded)
		}
		if d.Memory != nil {
			d.Memory.Offer(decoded)
		}
		writeOTLPResponse(w, ct, &colmetricspb.ExportMetricsServiceResponse{})
	})
	mux.Handle("/observability/api/otel/v1/", http.StripPrefix("/observability/api/otel/v1", otelMux))

	// Live stream WebSocket (subtree/non-method pattern so CheckOpenAPI treats it as a stream endpoint).
	mux.Handle("/observability/stream", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		if d.LiveFeed == nil {
			writeError(w, http.StatusServiceUnavailable, "live stream unavailable")
			return
		}
		d.LiveFeed.ServeWS(w, r)
	}))

	// --- Telemetry Query REST surface (10 operations) ---

	mux.Handle("GET /observability/api/telemetry/store", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		state, err := d.Query.StoreState(r.Context())
		if err != nil {
			logWarn(d.Log, "getTelemetryStore failed", err)
			writeError(w, http.StatusInternalServerError, "failed reading store state")
			return
		}
		writeJSON(w, http.StatusOK, state)
	}))

	mux.Handle("GET /observability/api/telemetry/sources", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		sources, err := d.Query.Sources(r.Context())
		if err != nil {
			logWarn(d.Log, "listTelemetrySources failed", err)
			writeError(w, http.StatusInternalServerError, "failed listing sources")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sources": sources})
	}))

	mux.Handle("GET /observability/api/telemetry/errors", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		bucket, ok := bucketOf(w, q)
		if !ok {
			return
		}
		limit, ok := parseCheckedLimit(w, q.Get("limit"))
		if !ok {
			return
		}
		sinceMin, ok := parseOptionalInt(w, "sinceMinutes", q.Get("sinceMinutes"))
		if !ok {
			return
		}
		page, err := d.Query.ErrorsIn(
			r.Context(),
			bucket,
			q.Get("service"),
			sinceMin,
			limit,
		)
		if err != nil {
			logWarn(d.Log, "listTelemetryErrors failed", err)
			writeError(w, http.StatusInternalServerError, "failed listing errors")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"groups":    page.Items,
			"total":     page.Total,
			"truncated": page.Truncated,
		})
	}))

	mux.Handle("GET /observability/api/telemetry/traces", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit, ok := parseCheckedLimit(w, q.Get("limit"))
		if !ok {
			return
		}
		sinceMin, ok := parseOptionalInt(w, "sinceMinutes", q.Get("sinceMinutes"))
		if !ok {
			return
		}
		thresholdMs := parseInt64Or(q.Get("thresholdMs"), 0)
		sortBy := telemetry.SortRecent
		if strings.EqualFold(q.Get("sort"), "duration") {
			sortBy = telemetry.SortDuration
		}
		page, err := d.Query.TracesIn(
			r.Context(),
			telemetry.SourceKey(q.Get("source"), q.Get("repositoryId"), q.Get("workspaceId")),
			q.Get("service"),
			thresholdMs,
			sinceMin,
			sortBy,
			limit,
		)
		if err != nil {
			logWarn(d.Log, "listTelemetryTraces failed", err)
			writeError(w, http.StatusInternalServerError, "failed listing traces")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"traces":    page.Items,
			"total":     page.Total,
			"truncated": page.Truncated,
		})
	}))

	mux.Handle("GET /observability/api/telemetry/traces/{traceId}", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		trace, err := d.Query.TraceIn(
			r.Context(),
			telemetry.SourceKey(q.Get("source"), q.Get("repositoryId"), q.Get("workspaceId")),
			r.PathValue("traceId"),
		)
		if err != nil {
			logWarn(d.Log, "getTelemetryTrace failed", err)
			writeError(w, http.StatusInternalServerError, "failed reading trace")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"trace": trace})
	}))

	mux.Handle("GET /observability/api/telemetry/slow-spans", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		bucket, ok := bucketOf(w, q)
		if !ok {
			return
		}
		limit, ok := parseCheckedLimit(w, q.Get("limit"))
		if !ok {
			return
		}
		sinceMin, ok := parseOptionalInt(w, "sinceMinutes", q.Get("sinceMinutes"))
		if !ok {
			return
		}
		thresholdMs := parseInt64Or(q.Get("thresholdMs"), 500)
		sortBy := telemetry.SortDuration
		if strings.EqualFold(q.Get("sort"), "recent") {
			sortBy = telemetry.SortRecent
		}
		page, err := d.Query.SlowSpansIn(
			r.Context(),
			bucket,
			q.Get("service"),
			thresholdMs,
			sinceMin,
			sortBy,
			limit,
		)
		if err != nil {
			logWarn(d.Log, "listSlowSpans failed", err)
			writeError(w, http.StatusInternalServerError, "failed listing slow spans")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"spans":     page.Items,
			"total":     page.Total,
			"truncated": page.Truncated,
		})
	}))

	mux.Handle("GET /observability/api/telemetry/logs", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit, ok := parseCheckedLimit(w, q.Get("limit"))
		if !ok {
			return
		}
		sinceMin, ok := parseOptionalInt(w, "sinceMinutes", q.Get("sinceMinutes"))
		if !ok {
			return
		}
		minSev, err := telemetry.SeverityFloor(q.Get("minSeverity"))
		if err != nil {
			writeTelemetryErr(w, err)
			return
		}
		fpFilter, err := telemetry.FingerprintFilter(q.Get("fingerprint"))
		if err != nil {
			writeTelemetryErr(w, err)
			return
		}
		page, err := d.Query.SearchLogsIn(
			r.Context(),
			telemetry.LogSourceKey(q.Get("source"), q.Get("repositoryId"), q.Get("workspaceId")),
			q.Get("query"),
			sinceMin,
			q.Get("service"),
			minSev,
			q.Get("traceId"),
			fpFilter,
			limit,
		)
		if err != nil {
			logWarn(d.Log, "searchTelemetryLogs failed", err)
			writeError(w, http.StatusInternalServerError, "failed searching logs")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"logs":      page.Items,
			"total":     page.Total,
			"truncated": page.Truncated,
		})
	}))

	mux.Handle("GET /observability/api/telemetry/metrics", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		bucket, ok := bucketOf(w, q)
		if !ok {
			return
		}
		items, err := d.Query.MetricsIn(
			r.Context(),
			bucket,
			q.Get("name"),
			q.Get("service"),
		)
		if err != nil {
			logWarn(d.Log, "listTelemetryMetrics failed", err)
			writeError(w, http.StatusInternalServerError, "failed listing metrics")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"metrics": items})
	}))

	mux.Handle("GET /observability/api/telemetry/metrics/series", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		bucket, ok := bucketOf(w, q)
		if !ok {
			return
		}
		items, err := d.Query.MetricSeriesIn(
			r.Context(),
			bucket,
			q.Get("name"),
			q.Get("service"),
			q["attr"],
		)
		if err != nil {
			writeTelemetryErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"series": items})
	}))

	mux.Handle("POST /observability/api/telemetry/records/search", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		if r.Body == nil {
			writeError(w, http.StatusBadRequest, "a body is required: {\"subscribe\": [...]}")
			return
		}
		var req struct {
			Subscribe json.RawMessage `json:"subscribe"`
			Since     *string         `json:"since"`
			Until     *string         `json:"until"`
			Limit     *int            `json:"limit"`
			Source    *string         `json:"source"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "a body is required: {\"subscribe\": [...]}")
			return
		}
		filter, err := telemetry.ParseFilterGroups(req.Subscribe)
		if err != nil {
			writeError(w, http.StatusBadRequest, "unreadable filter: "+err.Error())
			return
		}
		var since *time.Time
		if req.Since != nil && strings.TrimSpace(*req.Since) != "" {
			t, err := time.Parse(time.RFC3339Nano, *req.Since)
			if err != nil {
				writeError(w, http.StatusBadRequest, "since must be an ISO-8601 instant, got '"+*req.Since+"'")
				return
			}
			u := t.UTC()
			since = &u
		}
		until := nowFn().UTC()
		if req.Until != nil && strings.TrimSpace(*req.Until) != "" {
			t, err := time.Parse(time.RFC3339Nano, *req.Until)
			if err != nil {
				writeError(w, http.StatusBadRequest, "until must be an ISO-8601 instant, got '"+*req.Until+"'")
				return
			}
			until = t.UTC()
		}
		if since != nil && since.After(until) {
			writeError(w, http.StatusBadRequest, "since must not be after until")
			return
		}
		limit := defaultLimit
		if req.Limit != nil {
			limit = *req.Limit
		}
		if limit < 1 || limit > maxLimit {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 1000")
			return
		}
		src := ""
		if req.Source != nil {
			src = *req.Source
		}
		res, err := d.Query.SearchRecords(r.Context(), filter, src, since, until, limit)
		if err != nil {
			logWarn(d.Log, "searchTelemetryRecords failed", err)
			writeError(w, http.StatusInternalServerError, "failed searching records")
			return
		}
		writeJSON(w, http.StatusOK, res)
	}))

	// --- Error Issues REST surface (3 operations) ---

	mux.Handle("GET /observability/api/error-issues", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit, ok := parseCheckedLimit(w, q.Get("limit"))
		if !ok {
			return
		}
		stateRaw := q.Get("state")
		if stateRaw == "" {
			stateRaw = issues.StateOpen
		}
		var stateFilter *string
		switch strings.ToUpper(stateRaw) {
		case issues.StateOpen:
			s := issues.StateOpen
			stateFilter = &s
		case issues.StateDismissed:
			s := issues.StateDismissed
			stateFilter = &s
		case "ALL":
			stateFilter = nil
		default:
			writeError(w, http.StatusBadRequest, "state must be OPEN, DISMISSED or ALL")
			return
		}
		if d.IssueStore == nil {
			writeError(w, http.StatusServiceUnavailable, "this process has no error-issue store")
			return
		}
		var svcFilter *string
		if s := q.Get("service"); s != "" {
			svcFilter = &s
		}
		page, err := d.IssueStore.List(r.Context(), stateFilter, svcFilter, limit)
		if err != nil {
			logWarn(d.Log, "listErrorIssues failed", err)
			writeError(w, http.StatusInternalServerError, "failed listing error issues")
			return
		}
		writeJSON(w, http.StatusOK, page)
	}))

	mux.Handle("GET /observability/api/error-issues/{fingerprint}", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		fpParam := r.PathValue("fingerprint")
		if !issues.IsFingerprint(fpParam) {
			writeError(w, http.StatusBadRequest, "an error issue id is 32 lower-case hex characters")
			return
		}
		hours := defaultHours
		if raw := strings.TrimSpace(r.URL.Query().Get("hours")); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				writeError(w, http.StatusBadRequest, "hours must be between 1 and 720")
				return
			}
			hours = n
		}
		if hours < 1 || hours > maxHours {
			writeError(w, http.StatusBadRequest, "hours must be between 1 and 720")
			return
		}
		if d.IssueStore == nil {
			writeError(w, http.StatusServiceUnavailable, "this process has no error-issue store")
			return
		}
		since := issues.HourOf(nowFn()).Add(-time.Duration(hours-1) * time.Hour)
		detail, err := d.IssueStore.Get(r.Context(), fpParam, since)
		if errors.Is(err, issues.ErrNotFound) {
			writeError(w, http.StatusNotFound, "no error issue "+fpParam)
			return
		}
		if err != nil {
			logWarn(d.Log, "getErrorIssue failed", err)
			writeError(w, http.StatusInternalServerError, "failed reading error issue")
			return
		}
		writeJSON(w, http.StatusOK, detail)
	}))

	mux.Handle("POST /observability/api/error-issues/{fingerprint}/dismiss", gate(DismissRoles, func(w http.ResponseWriter, r *http.Request) {
		fpParam := r.PathValue("fingerprint")
		if !issues.IsFingerprint(fpParam) {
			writeError(w, http.StatusBadRequest, "an error issue id is 32 lower-case hex characters")
			return
		}
		if d.IssueStore == nil {
			writeError(w, http.StatusServiceUnavailable, "this process has no error-issue store")
			return
		}
		var by *string
		if claims := auth.ClaimsFrom(r.Context()); claims != nil && strings.TrimSpace(claims.Subject) != "" {
			sub := claims.Subject
			by = &sub
		}
		dto, err := d.IssueStore.Dismiss(r.Context(), fpParam, by, nowFn())
		if errors.Is(err, issues.ErrNotFound) {
			writeError(w, http.StatusNotFound, "no error issue "+fpParam)
			return
		}
		if err != nil {
			logWarn(d.Log, "dismissErrorIssue failed", err)
			writeError(w, http.StatusInternalServerError, "failed dismissing error issue")
			return
		}
		writeJSON(w, http.StatusOK, dto)
	}))

	// --- Metric Rules REST surface (2 operations) ---

	// The daily memory table (qits-3830): per service, the limit in force,
	// the peak, the working-set peak (qits-3831), each version's first
	// sighting and the OOM kills and limit hits of the last `days` days.
	mux.Handle("GET /observability/api/memory", gate(MemoryReadRoles, func(w http.ResponseWriter, r *http.Request) {
		if d.Memory == nil {
			writeError(w, http.StatusServiceUnavailable, "this process has no memory table")
			return
		}
		q := r.URL.Query()
		days := 0
		if raw := strings.TrimSpace(q.Get("days")); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > memory.MaxDays {
				writeError(w, http.StatusBadRequest, "days must be a whole number from 1 to "+strconv.Itoa(memory.MaxDays))
				return
			}
			days = n
		}
		rep, err := d.Memory.Report(r.Context(), days, strings.TrimSpace(q.Get("service")))
		if err != nil {
			logWarn(d.Log, "getMemoryReport failed", err)
			writeError(w, http.StatusInternalServerError, "failed reading the memory table")
			return
		}
		writeJSON(w, http.StatusOK, rep)
	}))

	mux.Handle("GET /observability/api/rules", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var stateFilter *string
		if raw := strings.TrimSpace(q.Get("state")); raw != "" {
			st, ok := rules.ParseState(raw)
			if !ok {
				writeError(w, http.StatusBadRequest, "state must be OK, WARN, CRIT, NO_DATA or INVALID")
				return
			}
			stateFilter = &st
		}
		if d.Rules == nil {
			writeError(w, http.StatusServiceUnavailable, "this process has no metric-rule store")
			return
		}
		project, err := named.project(r.Context(), q.Get("project"))
		if err != nil {
			writeRefusal(w, d, err)
			return
		}
		repository, err := named.repository(r.Context(), project, q.Get("repositoryId"))
		if err != nil {
			writeRefusal(w, d, err)
			return
		}
		list, err := d.Rules.List(r.Context(), optQuery(project), optQuery(repository), stateFilter)
		if err != nil {
			logWarn(d.Log, "listMetricRules failed", err)
			writeError(w, http.StatusInternalServerError, "failed listing metric rules")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"rules": named.shown(r.Context(), list)})
	}))

	mux.Handle("GET /observability/api/rules/{repositoryId}/{ruleId}", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		if d.Rules == nil {
			writeError(w, http.StatusServiceUnavailable, "this process has no metric-rule store")
			return
		}
		ruleID := r.PathValue("ruleId")
		project, err := named.project(r.Context(), r.URL.Query().Get("project"))
		if err != nil {
			writeRefusal(w, d, err)
			return
		}
		repoID, err := named.repository(r.Context(), project, r.PathValue("repositoryId"))
		if err != nil {
			writeRefusal(w, d, err)
			return
		}
		rule, transitions, points, err := d.Rules.Get(r.Context(), repoID, ruleID)
		if errors.Is(err, rules.ErrNotFound) {
			writeError(w, http.StatusNotFound, "no metric rule "+repoID+"/"+ruleID)
			return
		}
		if err != nil {
			logWarn(d.Log, "getMetricRule failed", err)
			writeError(w, http.StatusInternalServerError, "failed reading metric rule")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"rule":        named.shown(r.Context(), []rules.MetricRuleDto{rule})[0],
			"transitions": transitions,
			"points":      points,
		})
	}))
}

func readBoundedBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, bool) {
	if r.Body == nil {
		return nil, true
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed reading request body")
		return nil, false
	}
	if int64(len(raw)) > maxBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds limit")
		return nil, false
	}
	return raw, true
}

func writeOTLPResponse(w http.ResponseWriter, reqContentType string, msg proto.Message) {
	if telemetry.IsJSONContentType(reqContentType) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{}"))
		return
	}
	b, _ := proto.Marshal(msg)
	w.Header().Set("Content-Type", protobufCT)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

func writeTelemetryErr(w http.ResponseWriter, err error) {
	msg := err.Error()
	switch {
	case errors.Is(err, telemetry.ErrPayloadTooLarge):
		msg = strings.TrimPrefix(msg, telemetry.ErrPayloadTooLarge.Error()+": ")
		writeError(w, http.StatusRequestEntityTooLarge, msg)
	case errors.Is(err, telemetry.ErrBadRequest):
		msg = strings.TrimPrefix(msg, telemetry.ErrBadRequest.Error()+": ")
		writeError(w, http.StatusBadRequest, msg)
	default:
		writeError(w, http.StatusInternalServerError, "internal server error")
	}
}

// bucketOf is the key of the bucket a request names. Naming none is a mistake
// and no empty bucket.
func bucketOf(w http.ResponseWriter, q url.Values) (string, bool) {
	named := func(name string) bool { return strings.TrimSpace(q.Get(name)) != "" }
	switch repository, workspace := named("repositoryId"), named("workspaceId"); {
	case named("source"), repository && workspace:
		return telemetry.SourceKey(q.Get("source"), q.Get("repositoryId"), q.Get("workspaceId")), true
	case repository || workspace:
		writeError(w, http.StatusBadRequest, "repositoryId and workspaceId go together: give both, or source")
	default:
		writeError(w, http.StatusBadRequest, "name the bucket: source (a key as the list of sources has it), or repositoryId with workspaceId")
	}
	return "", false
}

func parseCheckedLimit(w http.ResponseWriter, raw string) (int, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultLimit, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxLimit {
		writeError(w, http.StatusBadRequest, "limit must be between 1 and 1000")
		return 0, false
	}
	return n, true
}

func parseOptionalInt(w http.ResponseWriter, name, raw string) (*int, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, name+" must be an integer")
		return nil, false
	}
	return &n, true
}

func parseInt64Or(raw string, def int64) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return def
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func optQuery(raw string) *string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	s := raw
	return &s
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"message": message})
}

func logWarn(log *slog.Logger, msg string, err error) {
	// WARN (never ERROR) so qits-observability never feeds its own error issues.
	if log != nil {
		log.Warn(msg, "error", err)
	}
}
