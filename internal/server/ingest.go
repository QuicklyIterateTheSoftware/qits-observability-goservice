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

	refusedResources = "resources with " + telemetry.WorkspaceAttribute + " or " + telemetry.ProgramAttribute + " are taken only with that workspace's token"
	refusedMetrics   = "metrics of a workspace are not taken"
	refusedNoToken   = "a bearer token is required"
	refusedToken     = "invalid bearer token"
	refusedUnread    = "qits-projects could not be asked for the project of the workspace; try again shortly"
	refusedRole      = "only a service with a client of its own (idp:client) or a workspace sends telemetry"
)

// ingest answers the three OTLP routes.
type ingest struct {
	d        Deps
	now      func() time.Time
	maxBody  int64
	mapper   *sourcemap.Mapper
	stamper  *issues.Fingerprinter
	refusals refusalLog
	senders  *senderRefusals
	named    *names
}

// sender is who sends a request.
type sender struct {
	// workspace is the one the token names; its Key is empty for everyone else.
	workspace telemetry.Source
	maxBody   int64
	// permit is what everyone else may write.
	permit permit
	claims *auth.Claims
}

func (s sender) isWorkspace() bool { return s.workspace.Key != "" }

func (in *ingest) register(mux *http.ServeMux) {
	mux.HandleFunc("POST /traces", in.traces)
	mux.HandleFunc("POST /logs", in.logs)
	mux.HandleFunc("POST /metrics", in.metrics)
}

// sender tells who sends r, or answers the refusal. Whoever holds qits:agent
// sends as the workspace its token names, everyone else what permitOf says.
func (in *ingest) sender(w http.ResponseWriter, r *http.Request, signal string) (sender, bool) {
	claims := auth.ClaimsFrom(r.Context())
	if claims == nil {
		// Without a certificate there is no credential gate in front (main.go),
		// and nobody has checked the token yet.
		scheme, raw, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		raw = strings.TrimSpace(raw)
		if raw == "" || !strings.EqualFold(scheme, "Bearer") {
			in.unsigned(w, r, signal, refusedNoToken)
			return sender{}, false
		}
		err := auth.ErrNotConfigured
		if in.d.Auth != nil {
			claims, err = in.d.Auth.Validate(r.Context(), raw)
		}
		switch {
		case errors.Is(err, auth.ErrUnauthenticated):
			in.unsigned(w, r, signal, refusedToken)
			return sender{}, false
		case err != nil:
			writeError(w, http.StatusServiceUnavailable, "cannot check the bearer now")
			return sender{}, false
		}
	}
	if !claims.HasRole(roleAgent) {
		may, ok := permitOf(in.d.Environment, claims, r.Header.Get(sourceHeader))
		if !ok {
			in.refusedSender(r.Context(), claims, reasonNoRole, signal, noSource, refusedRole)
			writeError(w, http.StatusForbidden, refusedRole)
			return sender{}, false
		}
		return sender{maxBody: in.maxBody, permit: may, claims: claims}, true
	}
	workspace, err := in.workspaceOf(r.Context(), claims.Raw)
	if err != nil {
		// Not a 403, on which a sender drops everything for minutes: it tries again.
		in.refused(refusedUnread)
		writeError(w, http.StatusServiceUnavailable, refusedUnread)
		return sender{}, false
	}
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

func (in *ingest) unsigned(w http.ResponseWriter, r *http.Request, signal, answer string) {
	in.refusedSender(r.Context(), nil, reasonUnsigned, signal, noSource, answer)
	w.Header().Set("WWW-Authenticate", `Bearer realm="qits"`)
	writeError(w, http.StatusUnauthorized, answer)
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
// ProjectID is empty. A token without a claim project (qits-5404) has the
// project whose slug its workspace begins with: qits-idp gives that claim to
// workspaces only. An error says that this project's id is not known now.
func (in *ingest) workspaceOf(ctx context.Context, raw string) (telemetry.Source, error) {
	claims := claimsIn(raw)
	ref, _ := claims["workspace"].(string)
	project, text := claims["project"].(string)
	if claims["project"] == nil || text && strings.TrimSpace(project) == "" {
		if slug := telemetry.ProjectSlugIn(ref); slug != "" && in.d.WorkspaceIngest {
			var err error
			if project, err = in.named.idSoon(ctx, slug); err != nil {
				return telemetry.Source{}, err
			}
		}
	}
	return telemetry.WorkspaceSource(ref, project), nil
}

func (in *ingest) traces(w http.ResponseWriter, r *http.Request) {
	from, ok := in.sender(w, r, "traces")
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
		refuse, why := in.refusing(r.Context(), from, "traces")
		if refused = telemetry.RefuseSpans(req, from.permit.name, refuse); refused.Resources > 0 {
			answer.PartialSuccess = &coltracepb.ExportTracePartialSuccess{RejectedSpans: refused.Records, ErrorMessage: why()}
		}
	}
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
	from, ok := in.sender(w, r, "logs")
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
		refuse, why := in.refusing(r.Context(), from, "logs")
		if refused = telemetry.RefuseLogs(req, from.permit.name, refuse); refused.Resources > 0 {
			answer.PartialSuccess = &collogspb.ExportLogsPartialSuccess{RejectedLogRecords: refused.Records, ErrorMessage: why()}
		}
	}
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
	from, ok := in.sender(w, r, "metrics")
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
		refuse, why := in.refusing(r.Context(), from, "metrics")
		if refused = telemetry.RefuseMetrics(req, from.permit.name, refuse); refused.Resources > 0 {
			answer.PartialSuccess = &colmetricspb.ExportMetricsPartialSuccess{RejectedDataPoints: refused.Records, ErrorMessage: why()}
		}
	}
	in.forward(from, "metrics", r, body, req, refused)
	if err != nil {
		writeTelemetryErr(w, err)
		return
	}
	decoded := telemetry.DecodeMetrics(req, in.now().UnixMilli())
	if in.d.Usage != nil {
		// The ring, the rules and the memory table get only deployment containers' memory from nodes-control.
		if decoded, err = in.d.Usage.Offer(r.Context(), from.permit.name, decoded); err != nil {
			logWarn(in.d.Log, "failed storing what containers use", err)
			writeError(w, http.StatusInternalServerError, "failed storing what containers use")
			return
		}
	}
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
// here. A workspace's stays here; of a body that was changed goes what is left
// in req.
func (in *ingest) forward(from sender, signal string, r *http.Request, body []byte, req proto.Message, refused telemetry.Refused) {
	if in.d.Forwarder == nil || from.isWorkspace() || refused.Resources > 0 && refused.Left == 0 {
		return
	}
	ct, ce := r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding")
	if refused.Changed {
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
