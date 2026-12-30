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
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-integrations-golib/apicall"
	"qits.wohlben.eu/qits-integrations-golib/apidocs"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-observability-goservice/docs"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/usage"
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

	// wire is how callers know this service: an empty number, instant or state
	// counts as not given, and text after a search's body is left unread.
	wire = apicall.Options{LooseParameters: true, TextAfterBody: true}

	roles = map[apicall.Operation][]string{
		apigen.OpListErrorIssues:           ReadRoles,
		apigen.OpGetErrorIssue:             ReadRoles,
		apigen.OpDismissErrorIssue:         DismissRoles,
		apigen.OpGetMemoryReport:           MemoryReadRoles,
		apigen.OpGetContainerUsage:         MemoryReadRoles,
		apigen.OpListMetricRules:           ReadRoles,
		apigen.OpGetMetricRule:             ReadRoles,
		apigen.OpGetTelemetryStore:         ReadRoles,
		apigen.OpListTelemetrySources:      ReadRoles,
		apigen.OpListTelemetryErrors:       ReadRoles,
		apigen.OpListTelemetryTraces:       ReadRoles,
		apigen.OpGetTelemetryTrace:         ReadRoles,
		apigen.OpListSlowSpans:             ReadRoles,
		apigen.OpSearchTelemetryLogs:       ReadRoles,
		apigen.OpListTelemetryMetrics:      ReadRoles,
		apigen.OpListTelemetryMetricSeries: ReadRoles,
		apigen.OpSearchTelemetryRecords:    ReadRoles,
	}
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
	// Usage is what containers use now; nil keeps nothing of it.
	Usage *usage.Store
	// Projects lists the projects by their slugs and names; nil without qits-projects.
	Projects func(context.Context) ([]peers.Project, error)
	// ProjectSlug is the slug of the project with an id, "" when there is none; nil when Projects is.
	ProjectSlug func(ctx context.Context, id string) (string, error)
	// Targets lists the targets by their ids and names; nil without qits-system.
	Targets      func(context.Context) ([]peers.Target, error)
	Probes       *health.Registry
	MaxBodyBytes int64
	// WorkspaceIngest lets workspaces send.
	WorkspaceIngest bool
	// Environment is the prefix of a service client's subject (permit.go).
	Environment string
	Now         func() time.Time
	Log         *slog.Logger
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

	named := &names{projects: d.Projects, slug: d.ProjectSlug, targets: d.Targets, rules: d.Rules, now: nowFn}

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

	// The OTLP ingest subtree judges its senders itself (ingest.go).
	otelMux := http.NewServeMux()
	(&ingest{d: d, now: nowFn, maxBody: maxBody, mapper: sm, stamper: fp, senders: newSenderRefusals(), named: named}).register(otelMux)
	mux.Handle("/observability/api/otel/v1/", http.StripPrefix("/observability/api/otel/v1", otelMux))

	// Live stream WebSocket (subtree/non-method pattern so CheckOpenAPI treats it as a stream endpoint).
	mux.Handle("/observability/stream", gate(ReadRoles, func(w http.ResponseWriter, r *http.Request) {
		if d.LiveFeed == nil {
			writeError(w, http.StatusServiceUnavailable, "live stream unavailable")
			return
		}
		d.LiveFeed.ServeWS(w, r, scopeOf(r.Context(), named))
	}))

	// The operations of docs/openapi.yml.
	require := func(...string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler { return next }
	}
	if d.Auth != nil {
		require = d.Auth.Middleware
	}
	a := &api{d: d, named: named, now: nowFn}
	operations := apicall.Roles(require, roles)
	apigen.RegisterWorkspaceTelemetryController(mux, a, operations, a.failed, wire)
	apigen.RegisterErrorIssueController(mux, a, operations, a.failed, wire)
	apigen.RegisterMemoryController(mux, a, operations, a.failed, wire)
	apigen.RegisterMetricRuleController(mux, a, operations, a.failed, wire)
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
		b, _ := protojson.Marshal(msg)
		_, _ = w.Write(b)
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

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, apigen.ErrorMessage{Message: message})
}

func logWarn(log *slog.Logger, msg string, err error) {
	// WARN (never ERROR) so qits-observability never feeds its own error issues.
	if log != nil {
		log.Warn(msg, "error", err)
	}
}
