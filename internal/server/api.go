package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/apicall"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/desk"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/usage"
)

// api answers the operations of docs/openapi.yml.
type api struct {
	d     Deps
	named *names
	now   func() time.Time
}

const (
	badLimit       = "limit must be between 1 and 1000"
	badHours       = "hours must be between 1 and 720"
	badFingerprint = "an error issue id is 32 lower-case hex characters"
	badRecords     = "a body is required: {\"subscribe\": [...]}"
	noIssueStore   = "this process has no error-issue store"
	noRuleStore    = "this process has no metric-rule store"
	noMemoryTable  = "this process has no memory table"
)

// failure is an error whose 500 says message.
type failure struct {
	operation, message string
	err                error
}

func (f *failure) Error() string { return f.operation + ": " + f.err.Error() }

func (f *failure) Unwrap() error { return f.err }

// failed is the body of a 500.
func (a *api) failed(_ *http.Request, err error) any {
	var f *failure
	if !errors.As(err, &f) {
		logWarn(a.d.Log, "an answer could not be written", err)
		return apigen.ErrorMessage{Message: "internal server error"}
	}
	logWarn(a.d.Log, f.operation+" failed", f.err)
	return apigen.ErrorMessage{Message: f.message}
}

func why(message string) apigen.ErrorMessage { return apigen.ErrorMessage{Message: message} }

// badRequest is what a telemetry.ErrBadRequest says.
func badRequest(err error) apigen.ErrorMessage {
	return why(strings.TrimPrefix(err.Error(), telemetry.ErrBadRequest.Error()+": "))
}

// limitOf is the limit parameter; false when it is not 1 to 1000.
func limitOf(limit *int32, err error) (int, bool) {
	switch {
	case err != nil:
		return 0, false
	case limit == nil:
		return defaultLimit, true
	}
	return int(*limit), *limit >= 1 && *limit <= maxLimit
}

// sinceMinutesOf is the sinceMinutes parameter; the message is not empty when
// it is no number.
func sinceMinutesOf(minutes *int32, err error) (*int, string) {
	switch {
	case err != nil:
		return nil, "sinceMinutes must be an integer"
	case minutes == nil:
		return nil, ""
	}
	return new(int(*minutes)), ""
}

// thresholdOf is the thresholdMs parameter, otherwise when it is no number.
func thresholdOf(ms *int64, err error, otherwise int64) int64 {
	if err != nil || ms == nil {
		return otherwise
	}
	return *ms
}

// bucketOf is the bucket a request names; the message is not empty when it
// names none, which is a mistake and no empty bucket.
func bucketOf(source, repositoryID, workspaceID string) (bucket telemetry.Bucket, refused string) {
	named := func(s string) bool { return strings.TrimSpace(s) != "" }
	switch repository, workspace := named(repositoryID), named(workspaceID); {
	case named(source), repository && workspace:
		return telemetry.Bucket{Source: source, Repository: repositoryID, Workspace: workspaceID}, ""
	case repository || workspace:
		return bucket, "repositoryId and workspaceId go together: give both, or source"
	}
	return bucket, "name the bucket: source (a key as the list of sources has it), or repositoryId with workspaceId"
}

// scope is whose workspaces the caller sees (package desk). Every read of
// telemetry takes it.
func (a *api) scope(ctx context.Context) telemetry.Scope { return scopeOf(ctx, a.named) }

func scopeOf(ctx context.Context, named *names) telemetry.Scope {
	if desk.Unbound(ctx) {
		return telemetry.AllWorkspaces()
	}
	if desk.Bound(ctx) && desk.HasAnyRole(ctx, desk.RoleDesk) {
		ctx = desk.WithPlatform(ctx, named.platformProject(ctx))
	}
	return telemetry.WorkspacesIn(func(projectID string) bool { return desk.InProject(ctx, projectID) })
}

func filled(s string) *string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return &s
}

func (a *api) GetTelemetryStore(ctx context.Context, _ apigen.GetTelemetryStoreCall) (none apigen.GetTelemetryStoreAnswer, _ error) {
	state, err := a.d.Query.StoreState(ctx, a.scope(ctx))
	if err != nil {
		return none, &failure{"getTelemetryStore", "failed reading store state", err}
	}
	return apigen.GetTelemetryStore200(state), nil
}

func (a *api) ListTelemetrySources(ctx context.Context, _ apigen.ListTelemetrySourcesCall) (none apigen.ListTelemetrySourcesAnswer, _ error) {
	sources, err := a.d.Query.Sources(ctx, a.scope(ctx))
	if err != nil {
		return none, &failure{"listTelemetrySources", "failed listing sources", err}
	}
	a.named.labelTargets(ctx, sources)
	return apigen.ListTelemetrySources200(apigen.ListTelemetrySourcesResponse{Sources: sources}), nil
}

func (a *api) ListTelemetryErrors(ctx context.Context, call apigen.ListTelemetryErrorsCall) (none apigen.ListTelemetryErrorsAnswer, _ error) {
	bucket, refused := bucketOf(call.Source(), call.RepositoryID(), call.WorkspaceID())
	if refused != "" {
		return apigen.ListTelemetryErrors400(why(refused)), nil
	}
	limit, ok := limitOf(call.Limit())
	if !ok {
		return apigen.ListTelemetryErrors400(why(badLimit)), nil
	}
	since, refused := sinceMinutesOf(call.SinceMinutes())
	if refused != "" {
		return apigen.ListTelemetryErrors400(why(refused)), nil
	}
	page, err := a.d.Query.ErrorsIn(ctx, a.scope(ctx), bucket, call.Service(), since, limit)
	if err != nil {
		return none, &failure{"listTelemetryErrors", "failed listing errors", err}
	}
	return apigen.ListTelemetryErrors200(apigen.ListTelemetryErrorsResponse{
		Groups: page.Items, Total: int32(page.Total), Truncated: page.Truncated}), nil
}

func (a *api) ListTelemetryTraces(ctx context.Context, call apigen.ListTelemetryTracesCall) (none apigen.ListTelemetryTracesAnswer, _ error) {
	limit, ok := limitOf(call.Limit())
	if !ok {
		return apigen.ListTelemetryTraces400(why(badLimit)), nil
	}
	since, refused := sinceMinutesOf(call.SinceMinutes())
	if refused != "" {
		return apigen.ListTelemetryTraces400(why(refused)), nil
	}
	ms, err := call.ThresholdMs()
	sortBy := telemetry.SortRecent
	if strings.EqualFold(call.Sort(), "duration") {
		sortBy = telemetry.SortDuration
	}
	page, err := a.d.Query.TracesIn(ctx, a.scope(ctx), telemetry.Bucket{Source: call.Source(), Repository: call.RepositoryID(), Workspace: call.WorkspaceID()},
		call.Service(), thresholdOf(ms, err, 0), since, sortBy, limit)
	if err != nil {
		return none, &failure{"listTelemetryTraces", "failed listing traces", err}
	}
	return apigen.ListTelemetryTraces200(apigen.ListTelemetryTracesResponse{
		Traces: page.Items, Total: int32(page.Total), Truncated: page.Truncated}), nil
}

func (a *api) GetTelemetryTrace(ctx context.Context, call apigen.GetTelemetryTraceCall) (none apigen.GetTelemetryTraceAnswer, _ error) {
	trace, err := a.d.Query.TraceIn(ctx, a.scope(ctx), telemetry.Bucket{Source: call.Source(), Repository: call.RepositoryID(), Workspace: call.WorkspaceID()}, call.TraceID())
	if err != nil {
		return none, &failure{"getTelemetryTrace", "failed reading trace", err}
	}
	return apigen.GetTelemetryTrace200(apigen.GetTelemetryTraceResponse{Trace: trace}), nil
}

func (a *api) ListSlowSpans(ctx context.Context, call apigen.ListSlowSpansCall) (none apigen.ListSlowSpansAnswer, _ error) {
	bucket, refused := bucketOf(call.Source(), call.RepositoryID(), call.WorkspaceID())
	if refused != "" {
		return apigen.ListSlowSpans400(why(refused)), nil
	}
	limit, ok := limitOf(call.Limit())
	if !ok {
		return apigen.ListSlowSpans400(why(badLimit)), nil
	}
	since, refused := sinceMinutesOf(call.SinceMinutes())
	if refused != "" {
		return apigen.ListSlowSpans400(why(refused)), nil
	}
	ms, err := call.ThresholdMs()
	sortBy := telemetry.SortDuration
	if strings.EqualFold(call.Sort(), "recent") {
		sortBy = telemetry.SortRecent
	}
	page, err := a.d.Query.SlowSpansIn(ctx, a.scope(ctx), bucket, call.Service(), thresholdOf(ms, err, 500), since, sortBy, limit)
	if err != nil {
		return none, &failure{"listSlowSpans", "failed listing slow spans", err}
	}
	return apigen.ListSlowSpans200(apigen.ListSlowSpansResponse{
		Spans: page.Items, Total: int32(page.Total), Truncated: page.Truncated}), nil
}

func (a *api) SearchTelemetryLogs(ctx context.Context, call apigen.SearchTelemetryLogsCall) (none apigen.SearchTelemetryLogsAnswer, _ error) {
	limit, ok := limitOf(call.Limit())
	if !ok {
		return apigen.SearchTelemetryLogs400(why(badLimit)), nil
	}
	since, refused := sinceMinutesOf(call.SinceMinutes())
	if refused != "" {
		return apigen.SearchTelemetryLogs400(why(refused)), nil
	}
	severity, err := telemetry.SeverityFloor(call.MinSeverity())
	if err != nil {
		return apigen.SearchTelemetryLogs400(badRequest(err)), nil
	}
	fingerprint, err := telemetry.FingerprintFilter(call.Fingerprint())
	if err != nil {
		return apigen.SearchTelemetryLogs400(badRequest(err)), nil
	}
	page, err := a.d.Query.SearchLogsIn(ctx, a.scope(ctx), telemetry.Bucket{Source: call.Source(), Repository: call.RepositoryID(), Workspace: call.WorkspaceID()},
		call.Query(), since, call.Service(), severity, call.TraceID(), fingerprint, limit)
	if err != nil {
		return none, &failure{"searchTelemetryLogs", "failed searching logs", err}
	}
	return apigen.SearchTelemetryLogs200(apigen.SearchTelemetryLogsResponse{
		Logs: page.Items, Total: int32(page.Total), Truncated: page.Truncated}), nil
}

func (a *api) ListTelemetryMetrics(ctx context.Context, call apigen.ListTelemetryMetricsCall) (none apigen.ListTelemetryMetricsAnswer, _ error) {
	bucket, refused := bucketOf(call.Source(), call.RepositoryID(), call.WorkspaceID())
	if refused != "" {
		return apigen.ListTelemetryMetrics400(why(refused)), nil
	}
	items, err := a.d.Query.MetricsIn(ctx, a.scope(ctx), bucket, call.Name(), call.Service())
	if err != nil {
		return none, &failure{"listTelemetryMetrics", "failed listing metrics", err}
	}
	return apigen.ListTelemetryMetrics200(apigen.ListTelemetryMetricsResponse{Metrics: items}), nil
}

func (a *api) ListTelemetryMetricSeries(ctx context.Context, call apigen.ListTelemetryMetricSeriesCall) (none apigen.ListTelemetryMetricSeriesAnswer, _ error) {
	bucket, refused := bucketOf(call.Source(), call.RepositoryID(), call.WorkspaceID())
	if refused != "" {
		return apigen.ListTelemetryMetricSeries400(why(refused)), nil
	}
	items, err := a.d.Query.MetricSeriesIn(ctx, a.scope(ctx), bucket, call.Name(), call.Service(), call.Attr())
	if errors.Is(err, telemetry.ErrBadRequest) {
		return apigen.ListTelemetryMetricSeries400(badRequest(err)), nil
	}
	if err != nil {
		return none, &failure{"listTelemetryMetricSeries", "internal server error", err}
	}
	return apigen.ListTelemetryMetricSeries200(apigen.ListTelemetryMetricSeriesResponse{Series: items}), nil
}

func (a *api) SearchTelemetryRecords(ctx context.Context, call apigen.SearchTelemetryRecordsCall) (none apigen.SearchTelemetryRecordsAnswer, _ error) {
	refuse := func(message string) (apigen.SearchTelemetryRecordsAnswer, error) {
		return apigen.SearchTelemetryRecords400(why(message)), nil
	}
	req, err := call.Body(4 * 1024 * 1024)
	if err != nil {
		return refuse(badRecords)
	}
	filter, err := telemetry.ParseFilterGroups(req.Subscribe)
	if err != nil {
		return refuse("unreadable filter: " + err.Error())
	}
	var since *time.Time
	if strings.TrimSpace(req.Since) != "" {
		at, err := time.Parse(time.RFC3339Nano, req.Since)
		if err != nil {
			return refuse("since must be an ISO-8601 instant, got '" + req.Since + "'")
		}
		since = new(at.UTC())
	}
	until := a.now().UTC()
	if strings.TrimSpace(req.Until) != "" {
		at, err := time.Parse(time.RFC3339Nano, req.Until)
		if err != nil {
			return refuse("until must be an ISO-8601 instant, got '" + req.Until + "'")
		}
		until = at.UTC()
	}
	if since != nil && since.After(until) {
		return refuse("since must not be after until")
	}
	limit, ok := limitOf(req.Limit, nil)
	if !ok {
		return refuse(badLimit)
	}
	res, err := a.d.Query.SearchRecords(ctx, a.scope(ctx), filter, req.Source, since, until, limit)
	if err != nil {
		return none, &failure{"searchTelemetryRecords", "failed searching records", err}
	}
	return apigen.SearchTelemetryRecords200(res), nil
}

func (a *api) ListErrorIssues(ctx context.Context, call apigen.ListErrorIssuesCall) (none apigen.ListErrorIssuesAnswer, _ error) {
	limit, ok := limitOf(call.Limit())
	if !ok {
		return apigen.ListErrorIssues400(why(badLimit)), nil
	}
	asked, err := call.State()
	if asked, err = apicall.AnyCase(apigen.ParseListErrorIssuesState, asked, err); err != nil {
		return apigen.ListErrorIssues400(why("state must be OPEN, DISMISSED or ALL")), nil
	}
	state := apigen.ErrorIssueStateOpen
	switch asked {
	case apigen.ListErrorIssuesStateDismissed:
		state = apigen.ErrorIssueStateDismissed
	case apigen.ListErrorIssuesStateAll:
		state = apigen.ErrorIssueState{}
	}
	if a.d.IssueStore == nil {
		return apigen.ListErrorIssues503(why(noIssueStore)), nil
	}
	var service *string
	if s := call.Service(); s != "" {
		service = &s
	}
	page, err := a.d.IssueStore.List(ctx, state, service, limit)
	if err != nil {
		return none, &failure{"listErrorIssues", "failed listing error issues", err}
	}
	return apigen.ListErrorIssues200(page), nil
}

func (a *api) GetErrorIssue(ctx context.Context, call apigen.GetErrorIssueCall) (none apigen.GetErrorIssueAnswer, _ error) {
	fingerprint := call.Fingerprint()
	if !issues.IsFingerprint(fingerprint) {
		return apigen.GetErrorIssue400(why(badFingerprint)), nil
	}
	hours := defaultHours
	asked, err := call.Hours()
	if asked != nil {
		hours = int(*asked)
	}
	if err != nil || hours < 1 || hours > maxHours {
		return apigen.GetErrorIssue400(why(badHours)), nil
	}
	if a.d.IssueStore == nil {
		return apigen.GetErrorIssue503(why(noIssueStore)), nil
	}
	since := issues.HourOf(a.now()).Add(-time.Duration(hours-1) * time.Hour)
	detail, err := a.d.IssueStore.Get(ctx, fingerprint, since)
	if errors.Is(err, issues.ErrNotFound) {
		return apigen.GetErrorIssue404(why("no error issue " + fingerprint)), nil
	}
	if err != nil {
		return none, &failure{"getErrorIssue", "failed reading error issue", err}
	}
	return apigen.GetErrorIssue200(detail), nil
}

func (a *api) DismissErrorIssue(ctx context.Context, call apigen.DismissErrorIssueCall) (none apigen.DismissErrorIssueAnswer, _ error) {
	fingerprint := call.Fingerprint()
	if !issues.IsFingerprint(fingerprint) {
		return apigen.DismissErrorIssue400(why(badFingerprint)), nil
	}
	if a.d.IssueStore == nil {
		return apigen.DismissErrorIssue503(why(noIssueStore)), nil
	}
	var by *string
	if claims := auth.ClaimsFrom(ctx); claims != nil {
		by = filled(claims.Subject)
	}
	issue, err := a.d.IssueStore.Dismiss(ctx, fingerprint, by, a.now())
	if errors.Is(err, issues.ErrNotFound) {
		return apigen.DismissErrorIssue404(why("no error issue " + fingerprint)), nil
	}
	if err != nil {
		return none, &failure{"dismissErrorIssue", "failed dismissing error issue", err}
	}
	return apigen.DismissErrorIssue200(issue), nil
}

// GetMemoryReport is the daily memory table (qits-3830): per service, the
// limit in force, the peak, the working-set peak (qits-3831), each version's
// first sighting and the OOM kills and limit hits of the last days.
func (a *api) GetMemoryReport(ctx context.Context, call apigen.GetMemoryReportCall) (none apigen.GetMemoryReportAnswer, _ error) {
	if a.d.Memory == nil {
		return apigen.GetMemoryReport503(why(noMemoryTable)), nil
	}
	days := 0
	asked, err := call.Days()
	if err != nil || asked != nil && (*asked < 1 || *asked > memory.MaxDays) {
		return apigen.GetMemoryReport400(why("days must be a whole number from 1 to " + strconv.Itoa(memory.MaxDays))), nil
	}
	if asked != nil {
		days = int(*asked)
	}
	report, err := a.d.Memory.Report(ctx, days, strings.TrimSpace(call.Service()))
	if err != nil {
		return none, &failure{"getMemoryReport", "failed reading the memory table", err}
	}
	return apigen.GetMemoryReport200(memoryOf(report)), nil
}

func memoryOf(r memory.Report) apigen.MemoryReportResponse {
	out := apigen.MemoryReportResponse{Days: int32(r.Days), From: r.From, Until: r.Until, Services: make([]apigen.MemoryServiceDto, len(r.Services))}
	for i, s := range r.Services {
		dto := apigen.MemoryServiceDto{Service: s.Service, PeakBytes: s.PeakBytes, WorkingSetPeakBytes: s.WorkingSetPeakBytes,
			LimitBytes: s.LimitBytes, OomKills: s.OOMKills, LimitHits: s.LimitHits, OomEvents: s.OOMEvents, PeakDay: s.PeakDay,
			Versions: make([]apigen.MemoryVersionDto, len(s.Versions)), Daily: make([]apigen.MemoryDayDto, len(s.Daily))}
		for j, v := range s.Versions {
			dto.Versions[j] = apigen.MemoryVersionDto{Version: v.Version, PeakBytes: v.PeakBytes, WorkingSetPeakBytes: v.WorkingSetPeakBytes,
				LimitBytes: v.LimitBytes, OomKills: v.OOMKills, LimitHits: v.LimitHits, OomEvents: v.OOMEvents,
				FirstDay: v.FirstDay, LastDay: v.LastDay, FirstSeenAt: v.FirstSeenAt}
		}
		for j, d := range s.Daily {
			dto.Daily[j] = apigen.MemoryDayDto{Day: d.Day, PeakBytes: d.PeakBytes, WorkingSetPeakBytes: d.WorkingSetPeakBytes,
				LimitBytes: d.LimitBytes, OomKills: d.OOMKills, LimitHits: d.LimitHits, OomEvents: d.OOMEvents}
		}
		out.Services[i] = dto
	}
	return out
}

// GetContainerUsage is what containers use now (nodes-146), by what they
// belong to, with the sums. A caller bound to a project sees deployments only,
// as in the memory table: the others would tell of other projects' workspaces.
func (a *api) GetContainerUsage(ctx context.Context, call apigen.GetContainerUsageCall) (none apigen.GetContainerUsageAnswer, _ error) {
	if a.d.Usage == nil {
		return apigen.GetContainerUsage503(why(noMemoryTable)), nil
	}
	kind, id := strings.TrimSpace(call.Kind()), strings.TrimSpace(call.ID())
	if kind != "" && !slices.Contains(usage.Kinds, kind) || kind == "" && id != "" {
		return apigen.GetContainerUsage400(why("kind must be one of " + strings.Join(usage.Kinds, ", ") + "; an id needs one")), nil
	}
	report, err := a.d.Usage.Read(ctx, usage.Query{Kind: kind, ID: id, All: a.scope(ctx).All()})
	if err != nil {
		return none, &failure{"getContainerUsage", "failed reading what containers use", err}
	}
	all := a.scope(ctx).All()
	out := apigen.ContainerUsageResponse{At: report.At, MeasuredAt: report.Measured, DeploymentsOnly: !all, Owners: make([]apigen.UsageOwnerDto, len(report.Owners)), Nodes: make([]apigen.UsageNodeDto, len(report.Nodes)), Total: figuresOf(report.Total)}
	for i, o := range report.Owners {
		out.Owners[i] = apigen.UsageOwnerDto{Kind: o.Kind, ID: o.ID, Use: figuresOf(o.Figures), Versions: make([]apigen.UsageVersionDto, len(o.Versions)),
			Containers: make([]apigen.UsageContainerDto, len(o.Containers))}
		for j, v := range o.Versions {
			out.Owners[i].Versions[j] = apigen.UsageVersionDto{Version: filled(v.Version), Use: figuresOf(v.Figures)}
		}
		for j, c := range o.Containers {
			out.Owners[i].Containers[j] = apigen.UsageContainerDto{ID: c.ID, Name: c.Name, Node: c.Node, Version: filled(c.Version), Running: c.Running > 0, State: usageStates[c.State],
				FirstSeenAt: c.FirstSeen, SeenAt: c.SeenAt, Use: figuresOf(c.Figures)}
		}
	}
	for i, n := range report.Nodes {
		out.Nodes[i] = apigen.UsageNodeDto{Name: n.Name, SeenAt: n.SeenAt, Cores: n.Cores, CpuCores: n.CPUCores, CpuSeconds: n.CPUSeconds, MemoryBytes: n.MemoryTotal, UsedBytes: n.MemoryUsed,
			DiskReadBytes: n.DiskReadBytes, DiskWriteBytes: n.DiskWriteBytes, Containers: figuresOf(n.Containers)}
	}
	return apigen.GetContainerUsage200(out), nil
}

var usageStates = map[usage.State]apigen.UsageContainerState{
	usage.Running: apigen.UsageContainerStateRunning, usage.Silent: apigen.UsageContainerStateSilent, usage.Ended: apigen.UsageContainerStateEnded,
}

func figuresOf(f usage.Figures) apigen.UsageDto {
	return apigen.UsageDto{Running: int32(f.Running), Silent: int32(f.Silent), UsageBytes: f.UsageBytes, WorkingSetBytes: f.AnonBytes, InUseBytes: f.InUseBytes, LimitBytes: f.LimitBytes, PeakBytes: f.PeakBytes,
		WorkingSetPeakBytes: f.AnonPeakBytes, InUsePeakBytes: f.InUsePeakBytes, OomKills: f.OOMKills, LimitHits: f.LimitHits, OomEvents: f.OOMEvents,
		CpuCores: f.CPUCores, CpuSeconds: f.CPUSeconds, DiskReadBytes: f.DiskReadBytes, DiskWriteBytes: f.DiskWriteBytes}
}

func (a *api) ListMetricRules(ctx context.Context, call apigen.ListMetricRulesCall) (none apigen.ListMetricRulesAnswer, _ error) {
	state, err := call.State()
	if state, err = apicall.AnyCase(apigen.ParseMetricRuleState, state, err); err != nil {
		return apigen.ListMetricRules400(why("state must be OK, WARN, CRIT, NO_DATA or INVALID")), nil
	}
	if a.d.Rules == nil {
		return apigen.ListMetricRules503(why(noRuleStore)), nil
	}
	refused := func(err error) (apigen.ListMetricRulesAnswer, error) {
		var r *refusal
		if errors.As(err, &r) {
			switch r.status {
			case http.StatusNotFound:
				return apigen.ListMetricRules404(why(r.message)), nil
			case http.StatusConflict:
				return apigen.ListMetricRules409(why(r.message)), nil
			case http.StatusServiceUnavailable:
				return apigen.ListMetricRules503(why(r.message)), nil
			}
		}
		return none, &failure{"listMetricRules", "failed looking up an id", err}
	}
	project, err := a.named.project(ctx, call.Project())
	if err != nil {
		return refused(err)
	}
	repository, err := a.named.repository(ctx, project, call.RepositoryID())
	if err != nil {
		return refused(err)
	}
	list, err := a.d.Rules.List(ctx, project, filled(repository), state)
	if err != nil {
		return none, &failure{"listMetricRules", "failed listing metric rules", err}
	}
	return apigen.ListMetricRules200(apigen.ListMetricRulesResponse{Rules: a.named.shown(ctx, list...)}), nil
}

func (a *api) GetMetricRule(ctx context.Context, call apigen.GetMetricRuleCall) (none apigen.GetMetricRuleAnswer, _ error) {
	if a.d.Rules == nil {
		return apigen.GetMetricRule503(why(noRuleStore)), nil
	}
	refused := func(err error) (apigen.GetMetricRuleAnswer, error) {
		var r *refusal
		if errors.As(err, &r) {
			switch r.status {
			case http.StatusNotFound:
				return apigen.GetMetricRule404(why(r.message)), nil
			case http.StatusConflict:
				return apigen.GetMetricRule409(why(r.message)), nil
			case http.StatusServiceUnavailable:
				return apigen.GetMetricRule503(why(r.message)), nil
			}
		}
		return none, &failure{"getMetricRule", "failed looking up an id", err}
	}
	project, err := a.named.project(ctx, call.Project())
	if err != nil {
		return refused(err)
	}
	repository, err := a.named.repository(ctx, project, call.RepositoryID())
	if err != nil {
		return refused(err)
	}
	rule, transitions, points, err := a.d.Rules.Get(ctx, repository, call.RuleID())
	if errors.Is(err, rules.ErrNotFound) {
		return apigen.GetMetricRule404(why("no metric rule " + call.RepositoryID() + "/" + call.RuleID())), nil
	}
	if err != nil {
		return none, &failure{"getMetricRule", "failed reading metric rule", err}
	}
	return apigen.GetMetricRule200(apigen.GetMetricRuleResponse{
		Rule: a.named.shown(ctx, rule)[0], Transitions: transitions, Points: points}), nil
}

var (
	_ apigen.WorkspaceTelemetryControllerEndpoints = (*api)(nil)
	_ apigen.ErrorIssueControllerEndpoints         = (*api)(nil)
	_ apigen.MemoryControllerEndpoints             = (*api)(nil)
	_ apigen.MetricRuleControllerEndpoints         = (*api)(nil)
)
