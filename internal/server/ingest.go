package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	roleAgent = "qits:agent"
	// maxWorkspaceBody is the largest request of a workspace, packed and unpacked.
	maxWorkspaceBody = 1 << 20
	// reportCheckTimeout bounds asking the idp about a token that is only reported.
	reportCheckTimeout = 2 * time.Second

	refusedResources = "resources with " + telemetry.WorkspaceAttribute + " or " + telemetry.ProgramAttribute + " are taken only with that workspace's token"
	refusedMetrics   = "metrics of a workspace are not taken"
)

// ingest answers the three OTLP routes.
type ingest struct {
	d        Deps
	now      func() time.Time
	maxBody  int64
	mapper   *sourcemap.Mapper
	stamper  *issues.Fingerprinter
	refusals refusalLog
	senders  *senderReport
}

// sender is who sends a request.
type sender struct {
	// workspace is the one the token names; its Key is empty for everyone else.
	workspace telemetry.Source
	maxBody   int64
	// permit is what the rule lets everyone else write. It is only reported yet;
	// nil for a workspace, and when nobody could check the token.
	permit *permit
	// claims are the checked token's, nil without a valid one.
	claims *auth.Claims
}

func (s sender) isWorkspace() bool { return s.workspace.Key != "" }

func (in *ingest) register(mux *http.ServeMux) {
	mux.HandleFunc("POST /traces", in.traces)
	mux.HandleFunc("POST /logs", in.logs)
	mux.HandleFunc("POST /metrics", in.metrics)
}

// sender tells who sends r, or answers the refusal. Whoever holds qits:agent
// sends as the workspace its token names, or not at all.
func (in *ingest) sender(w http.ResponseWriter, r *http.Request) (sender, bool) {
	other := func(claims *auth.Claims) sender {
		p := permitOf(in.d.Environment, claims, r.Header.Get(sourceHeader))
		return sender{maxBody: in.maxBody, permit: &p, claims: claims}
	}
	unknown := sender{maxBody: in.maxBody}
	claims := auth.ClaimsFrom(r.Context())
	if claims == nil {
		// Without a certificate there is no credential gate in front (main.go),
		// and nobody has checked the token yet.
		raw, agent := uncheckedToken(r)
		if raw == "" {
			return other(nil), true
		}
		if in.d.Auth == nil {
			return unknown, true
		}
		ctx := r.Context()
		if !agent {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, reportCheckTimeout)
			defer cancel()
		}
		checked, err := in.d.Auth.Validate(ctx, raw)
		switch {
		case err == nil:
		case !agent && errors.Is(err, auth.ErrUnauthenticated):
			return other(nil), true
		case !agent:
			return unknown, true
		case errors.Is(err, auth.ErrUnauthenticated):
			writeError(w, http.StatusUnauthorized, "invalid bearer token")
			return sender{}, false
		default:
			writeError(w, http.StatusServiceUnavailable, "cannot check the bearer now")
			return sender{}, false
		}
		claims = checked
	}
	if !claims.HasRole(roleAgent) {
		return other(claims), true
	}
	workspace := workspaceOf(claims.Raw)
	refusal := ""
	switch {
	case workspace.ProjectID == "":
		refusal = "a token with " + roleAgent + " sends telemetry only for the workspace it names"
	case !in.d.WorkspaceIngest:
		refusal = "telemetry of workspaces is not taken"
	default:
		return sender{workspace: workspace, maxBody: min(maxWorkspaceBody, in.maxBody)}, true
	}
	in.refused(refusal)
	writeError(w, http.StatusForbidden, refusal)
	return sender{}, false
}

// uncheckedToken is the bearer of r, and whether it says it has qits:agent.
func uncheckedToken(r *http.Request) (raw string, agent bool) {
	scheme, raw, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	raw = strings.TrimSpace(raw)
	claims := &auth.Claims{}
	_, _, err := jwt.NewParser().ParseUnverified(raw, claims)
	return raw, err == nil && claims.HasRole(roleAgent)
}

// claimsIn are the claims of a checked token, also those auth.Claims does not have.
func claimsIn(raw string) jwt.MapClaims {
	claims := jwt.MapClaims{}
	if _, _, err := jwt.NewParser().ParseUnverified(raw, claims); err != nil {
		return nil
	}
	return claims
}

// workspaceOf is the workspace a checked token names; without one its
// ProjectID is empty.
func workspaceOf(raw string) telemetry.Source {
	claims := claimsIn(raw)
	ref, _ := claims["workspace"].(string)
	project, _ := claims["project"].(string)
	return telemetry.WorkspaceSource(ref, project)
}

func (in *ingest) traces(w http.ResponseWriter, r *http.Request) {
	from, ok := in.sender(w, r)
	if !ok {
		return
	}
	body, ok := readBoundedBody(w, r, from.maxBody)
	if !ok {
		return
	}
	ct := r.Header.Get("Content-Type")
	req, err := telemetry.ParseTraceRequest(body, ct, from.maxBody)
	answer := &coltracepb.ExportTraceServiceResponse{}
	var refused telemetry.Refused
	switch {
	case err != nil:
	case from.isWorkspace():
		telemetry.StampSpans(req, from.workspace)
	default:
		if refused = telemetry.RefuseWorkspaceSpans(req); refused.Resources > 0 {
			answer.PartialSuccess = &coltracepb.ExportTracePartialSuccess{RejectedSpans: refused.Records, ErrorMessage: refusedResources}
		}
	}
	in.report(r.Context(), from, "traces", telemetry.SpanResources(req), refused)
	in.forward(from, "traces", r, body, req, refused)
	if err != nil {
		writeTelemetryErr(w, err)
		return
	}
	kept := telemetry.DecodeSpans(req, in.now().UnixMilli())
	if in.d.Shedder != nil {
		var shed map[telemetry.Source]int64
		kept, shed = in.d.Shedder.FilterSpans(r.Context(), kept)
		if len(shed) > 0 && in.d.Ring != nil {
			if err := in.d.Ring.RecordShed(r.Context(), telemetry.KindSpans, shed); err != nil {
				logWarn(in.d.Log, "failed recording span shed count", err)
			}
		}
	}
	if in.d.Ring != nil && len(kept) > 0 {
		if err := in.d.Ring.AddSpans(r.Context(), kept); err != nil {
			logWarn(in.d.Log, "failed storing spans", err)
			writeError(w, http.StatusInternalServerError, "failed storing spans")
			return
		}
	}
	if in.d.LiveFeed != nil {
		in.d.LiveFeed.PublishSpans(kept)
	}
	writeOTLPResponse(w, ct, answer)
}

func (in *ingest) logs(w http.ResponseWriter, r *http.Request) {
	from, ok := in.sender(w, r)
	if !ok {
		return
	}
	body, ok := readBoundedBody(w, r, from.maxBody)
	if !ok {
		return
	}
	ct := r.Header.Get("Content-Type")
	req, err := telemetry.ParseLogsRequest(body, ct, from.maxBody)
	answer := &collogspb.ExportLogsServiceResponse{}
	var refused telemetry.Refused
	switch {
	case err != nil:
	case from.isWorkspace():
		telemetry.StampLogs(req, from.workspace)
	default:
		if refused = telemetry.RefuseWorkspaceLogs(req); refused.Resources > 0 {
			answer.PartialSuccess = &collogspb.ExportLogsPartialSuccess{RejectedLogRecords: refused.Records, ErrorMessage: refusedResources}
		}
	}
	in.report(r.Context(), from, "logs", telemetry.LogResources(req), refused)
	in.forward(from, "logs", r, body, req, refused)
	if err != nil {
		writeTelemetryErr(w, err)
		return
	}
	decoded := telemetry.DecodeLogs(req, in.now().UnixMilli())
	kept := in.stamper.Stamp(in.mapper.Map(r.Context(), decoded))
	if in.d.Shedder != nil {
		var shed map[telemetry.Source]int64
		kept, shed = in.d.Shedder.FilterLogs(r.Context(), kept)
		if len(shed) > 0 && in.d.Ring != nil {
			if err := in.d.Ring.RecordShed(r.Context(), telemetry.KindLogs, shed); err != nil {
				logWarn(in.d.Log, "failed recording log shed count", err)
			}
		}
	}
	if in.d.Ring != nil && len(kept) > 0 {
		if err := in.d.Ring.AddLogs(r.Context(), kept); err != nil {
			logWarn(in.d.Log, "failed storing logs", err)
			writeError(w, http.StatusInternalServerError, "failed storing logs")
			return
		}
	}
	if in.d.LiveFeed != nil {
		in.d.LiveFeed.PublishLogs(kept)
	}
	// A service's WARN and ERROR logs are never shed, so each of its ERROR logs
	// reaches error issues.
	if in.d.IssueAgg != nil {
		in.d.IssueAgg.Offer(kept)
	}
	writeOTLPResponse(w, ct, answer)
}

func (in *ingest) metrics(w http.ResponseWriter, r *http.Request) {
	from, ok := in.sender(w, r)
	if !ok {
		return
	}
	body, ok := readBoundedBody(w, r, from.maxBody)
	if !ok {
		return
	}
	ct := r.Header.Get("Content-Type")
	req, err := telemetry.ParseMetricsRequest(body, ct, from.maxBody)
	answer := &colmetricspb.ExportMetricsServiceResponse{}
	if err == nil && from.isWorkspace() {
		// A 403 would make the sender pause its logs and spans too.
		in.refused(refusedMetrics)
		answer.PartialSuccess = &colmetricspb.ExportMetricsPartialSuccess{RejectedDataPoints: telemetry.DataPoints(req), ErrorMessage: refusedMetrics}
		writeOTLPResponse(w, ct, answer)
		return
	}
	var refused telemetry.Refused
	if err == nil {
		if refused = telemetry.RefuseWorkspaceMetrics(req); refused.Resources > 0 {
			answer.PartialSuccess = &colmetricspb.ExportMetricsPartialSuccess{RejectedDataPoints: refused.Records, ErrorMessage: refusedResources}
		}
	}
	in.report(r.Context(), from, "metrics", telemetry.MetricResources(req), refused)
	in.forward(from, "metrics", r, body, req, refused)
	if err != nil {
		writeTelemetryErr(w, err)
		return
	}
	decoded := telemetry.DecodeMetrics(req, in.now().UnixMilli())
	if in.d.Ring != nil && len(decoded) > 0 {
		if err := in.d.Ring.AddMetrics(r.Context(), decoded); err != nil {
			logWarn(in.d.Log, "failed storing metrics", err)
			writeError(w, http.StatusInternalServerError, "failed storing metrics")
			return
		}
	}
	if in.d.LiveFeed != nil {
		in.d.LiveFeed.PublishMetrics(decoded)
	}
	if in.d.Rules != nil {
		in.d.Rules.Offer(decoded)
	}
	if in.d.Memory != nil {
		in.d.Memory.Offer(decoded)
	}
	writeOTLPResponse(w, ct, answer)
}

// forward hands the body upstream as it came, also one that cannot be read
// here. A workspace's stays here; of a body with refused resources goes what
// is left in req.
func (in *ingest) forward(from sender, signal string, r *http.Request, body []byte, req proto.Message, refused telemetry.Refused) {
	if refused.Resources > 0 {
		in.refused(refusedResources)
	}
	if in.d.Forwarder == nil || from.isWorkspace() || refused.Resources > 0 && refused.Left == 0 {
		return
	}
	ct, ce := r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding")
	if refused.Resources > 0 {
		left, err := telemetry.EncodeOTLP(req, ct)
		if err != nil {
			logWarn(in.d.Log, "failed encoding what is left of an export for the upstream", err)
			return
		}
		body, ce = left, ""
	}
	in.d.Forwarder.Forward(signal, ct, ce, body)
}

func (in *ingest) refused(reason string) {
	in.refusals.say(in.d.Log, in.now(), "refused telemetry", "reason", reason)
}

// refusalLog says a refusal at most once a minute, with the number of those
// since the last line. Every project reads this log, so it never says which
// workspace's or person's they are.
type refusalLog struct {
	mu    sync.Mutex
	last  time.Time
	count int
}

func (l *refusalLog) say(log *slog.Logger, now time.Time, message string, attrs ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.count++
	if log == nil || !l.last.IsZero() && now.Sub(l.last) < time.Minute {
		return
	}
	log.Warn(message, append(attrs, "refusals", l.count)...)
	l.last, l.count = now, 0
}
