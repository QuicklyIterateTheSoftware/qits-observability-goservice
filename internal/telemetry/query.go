package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
)

// SpanSort controls how listSlowSpans and listTelemetryTraces sort results.
type SpanSort int

const (
	SortDuration SpanSort = iota
	SortRecent
)

// Page wraps a bounded query result with total count before truncation.
type Page[T any] struct {
	Items     []T
	Total     int
	Truncated bool
}

var (
	reFingerprint  = regexp.MustCompile(`^[0-9a-f]{32}$`)
	severityFloors = map[string]int32{
		"TRACE": 1,
		"DEBUG": 5,
		"INFO":  9,
		"WARN":  13,
		"ERROR": SeverityError,
		"FATAL": 21,
	}
)

// QueryService answers all telemetry REST queries from PostgreSQL.
type QueryService struct {
	Ring *RingStore
	Now  func() time.Time
}

func (q *QueryService) now() time.Time {
	if q.Now != nil {
		return q.Now()
	}
	return time.Now()
}

// nowhere is a key no source has. A read of it goes the way of any other, so
// that a workspace the caller may not see answers as one that does not exist.
const nowhere = ""

// find is the key of the source b names, or nowhere when there is none that
// scope sees.
func (q *QueryService) find(ctx context.Context, scope Scope, b Bucket) (string, error) {
	if strings.TrimSpace(b.Source) != "" && !IsWorkspaceSource(b.Source) {
		return b.Source, nil
	}
	sources, err := q.Ring.q.ListSources(ctx)
	if err != nil {
		return "", err
	}
	for _, s := range sources {
		if IsWorkspaceSource(s.Source) && b.matches(s.Source) && scope.Sees(Source{Key: s.Source, ProjectID: s.ProjectID}) {
			return s.Source, nil
		}
	}
	return nowhere, nil
}

// ringStates are the states of the sources scope sees, and whether a source
// read elsewhere is one of them.
func (q *QueryService) ringStates(ctx context.Context, scope Scope) ([]store.TelemetryRingState, func(source string) bool, error) {
	all, err := q.Ring.q.ListRingStates(ctx)
	if err != nil {
		return nil, nil, err
	}
	seen := map[string]bool{}
	states := slices.DeleteFunc(all, func(st store.TelemetryRingState) bool {
		return !scope.Sees(Source{Key: st.Source, ProjectID: st.ProjectID})
	})
	for _, st := range states {
		seen[st.Source] = true
	}
	return states, func(source string) bool { return seen[source] || !IsWorkspaceSource(source) }, nil
}

// SeverityFloor parses a severity band name or 1..24 integer; returns nil when blank.
func SeverityFloor(raw string) (*int32, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	name := strings.ToUpper(strings.TrimSpace(raw))
	if name == "WARNING" {
		name = "WARN"
	}
	if v, ok := severityFloors[name]; ok {
		return &v, nil
	}
	if n, err := strconv.Atoi(name); err == nil && n >= 1 && n <= 24 {
		v := int32(n)
		return &v, nil
	}
	return nil, fmt.Errorf("%w: minSeverity must be one of TRACE, DEBUG, INFO, WARN, ERROR, FATAL or a number 1-24", ErrBadRequest)
}

// FingerprintFilter validates an optional 32-hex fingerprint query param.
func FingerprintFilter(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if !reFingerprint.MatchString(raw) {
		return "", fmt.Errorf("%w: fingerprint must be 32 lower-case hex characters", ErrBadRequest)
	}
	return raw, nil
}

// StoreState implements getTelemetryStore from telemetry_ring_state in PostgreSQL.
func (q *QueryService) StoreState(ctx context.Context, scope Scope) (TelemetryStoreStateDto, error) {
	states, seen, err := q.ringStates(ctx, scope)
	if err != nil {
		return TelemetryStoreStateDto{}, err
	}
	sources := map[string]struct{}{}
	var totalBytes, evictedSpans, evictedLogs, droppedSeries, evictedMetricPts int64
	for _, st := range states {
		sources[st.Source] = struct{}{}
		totalBytes += st.TotalBytes
		switch st.Kind {
		case KindSpans:
			evictedSpans += st.EvictedCount
		case KindLogs:
			evictedLogs += st.EvictedCount
		case KindMetrics:
			droppedSeries += st.DroppedSeriesCount
			evictedMetricPts += st.EvictedCount
		}
	}
	declared, err := q.declaredMetrics(ctx, seen)
	if err != nil {
		return TelemetryStoreStateDto{}, err
	}
	cfg := q.Ring.Config()
	return TelemetryStoreStateDto{
		StartedAt:         q.Ring.StartedAt().UTC(),
		TotalBytes:        totalBytes,
		TotalBytesBound:   int64(cfg.MaxSourcePartitions) * cfg.KindQuotaBytes * 3,
		MaxBytesPerSource: cfg.KindQuotaBytes * 3,
		Caps: TelemetryStoreCapsDto{
			MetricSeriesPerSource: int32(cfg.MaxMetricSeries),
			PointsPerSeries:       int32(cfg.MaxPointsPerSeries),
		},
		SourceCount:         int32(len(sources)),
		MaxSources:          int32(cfg.MaxSourcePartitions),
		EvictedSpans:        evictedSpans,
		EvictedLogs:         evictedLogs,
		DroppedMetricSeries: droppedSeries,
		EvictedMetricPoints: evictedMetricPts,
		DeclaredMetrics:     declared,
	}, nil
}

// declaredMetrics lists each metric that declares a usable series limit or TTL,
// per source seen tells, with its current series count (expired series not counted).
func (q *QueryService) declaredMetrics(ctx context.Context, seen func(source string) bool) ([]TelemetryDeclaredMetricDto, error) {
	rows, err := q.Ring.q.ListDeclaredMetricSeries(ctx)
	if err != nil {
		return nil, err
	}
	nowMillis := q.now().UnixMilli()
	out := []TelemetryDeclaredMetricDto{}
	var decl MetricDeclaration
	for _, row := range rows {
		if !seen(row.Source) {
			continue
		}
		last := len(out) - 1
		if last < 0 || out[last].Source != row.Source || out[last].Metric != row.Name {
			decl, err = declarationOf(row.Metadata)
			if err != nil {
				return nil, err
			}
			if !decl.Declares() {
				continue
			}
			dto := TelemetryDeclaredMetricDto{Source: row.Source, Metric: row.Name, SeriesLimit: nil, SeriesTTL: nil, Series: 0}
			if decl.Limit > 0 {
				limit := int32(decl.Limit)
				dto.SeriesLimit = &limit
			}
			if decl.TTL > 0 {
				ttl := decl.TTL.String()
				dto.SeriesTTL = &ttl
			}
			out = append(out, dto)
			last++
		}
		if row.SeriesKey != "" && !decl.Expired(row.LastReceivedMillis, nowMillis) {
			out[last].Series++
		}
	}
	return out, nil
}

// Sources implements listTelemetrySources from PostgreSQL ring tables.
func (q *QueryService) Sources(ctx context.Context, scope Scope) ([]TelemetrySourceDto, error) {
	states, seen, err := q.ringStates(ctx, scope)
	if err != nil {
		return nil, err
	}
	if len(states) == 0 {
		return []TelemetrySourceDto{}, nil
	}
	spanStats, err := q.Ring.q.ListSourceSpanStats(ctx)
	if err != nil {
		return nil, err
	}
	logStats, err := q.Ring.q.ListSourceLogStats(ctx)
	if err != nil {
		return nil, err
	}
	metricStats, err := q.Ring.q.ListSourceMetricStats(ctx)
	if err != nil {
		return nil, err
	}

	type svcCounts struct {
		spans, logs, metricSeries int
	}
	type agg struct {
		bytes    int64
		shed     int64
		spans    int
		logs     int
		metrics  int
		oldestMs int64
		newestMs int64
		hasTime  bool
		services map[string]*svcCounts
	}
	bySource := map[string]*agg{}
	getAgg := func(src string) *agg {
		a := bySource[src]
		if a == nil {
			a = &agg{
				oldestMs: math.MaxInt64,
				newestMs: math.MinInt64,
				services: map[string]*svcCounts{},
			}
			bySource[src] = a
		}
		return a
	}
	for _, st := range states {
		a := getAgg(st.Source)
		a.bytes += st.TotalBytes
		a.shed += st.ShedCount
	}
	updateTime := func(a *agg, oldest, newest int64) {
		a.hasTime = true
		if oldest < a.oldestMs {
			a.oldestMs = oldest
		}
		if newest > a.newestMs {
			a.newestMs = newest
		}
	}
	svcEntry := func(a *agg, name string) *svcCounts {
		e := a.services[name]
		if e == nil {
			e = &svcCounts{}
			a.services[name] = e
		}
		return e
	}
	for _, s := range spanStats {
		if !seen(s.Source) {
			continue
		}
		a := getAgg(s.Source)
		a.spans += int(s.Cnt)
		svcEntry(a, s.ServiceName).spans += int(s.Cnt)
		updateTime(a, s.OldestMs, s.NewestMs)
	}
	for _, l := range logStats {
		if !seen(l.Source) {
			continue
		}
		a := getAgg(l.Source)
		a.logs += int(l.Cnt)
		svcEntry(a, l.ServiceName).logs += int(l.Cnt)
		updateTime(a, l.OldestMs, l.NewestMs)
	}
	for _, m := range metricStats {
		if !seen(m.Source) {
			continue
		}
		a := getAgg(m.Source)
		a.metrics += int(m.Cnt)
		svcEntry(a, m.ServiceName).metricSeries += int(m.Cnt)
		updateTime(a, m.OldestMs, m.NewestMs)
	}

	keys := make([]string, 0, len(bySource))
	for k := range bySource {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]TelemetrySourceDto, 0, len(keys))
	for _, key := range keys {
		a := bySource[key]
		svcNames := make([]string, 0, len(a.services))
		for name := range a.services {
			svcNames = append(svcNames, name)
		}
		sort.Strings(svcNames)
		services := make([]TelemetrySourceServiceDto, 0, len(svcNames))
		for _, name := range svcNames {
			sc := a.services[name]
			services = append(services, TelemetrySourceServiceDto{
				Name:         name,
				Spans:        int32(sc.spans),
				Logs:         int32(sc.logs),
				MetricSeries: int32(sc.metricSeries),
			})
		}
		var kind apigen.TelemetrySourceKind
		var label string
		var repoID, repoName, wsID *string
		if key == UnscopedKey {
			kind = apigen.TelemetrySourceKindUnscoped
			label = "unscoped"
		} else if strings.HasPrefix(key, ServiceKeyPrefix) {
			kind = apigen.TelemetrySourceKindService
			label = strings.TrimPrefix(key, ServiceKeyPrefix)
		} else {
			kind = apigen.TelemetrySourceKindWorkspace
			label = strings.TrimPrefix(key, WorkspaceKeyPrefix)
			if project, repository, workspace, ok := workspaceNames(strings.TrimSuffix(key, programsKeySuffix)); ok {
				repoID, repoName, wsID = new(project+"/"+repository), &repository, &workspace
			}
		}
		var shed *int64
		if a.shed != 0 {
			shed = &a.shed
		}
		var oldestAt, newestAt *time.Time
		if a.hasTime {
			o := time.UnixMilli(a.oldestMs).UTC()
			n := time.UnixMilli(a.newestMs).UTC()
			oldestAt = &o
			newestAt = &n
		}
		out = append(out, TelemetrySourceDto{
			Key:              key,
			Kind:             kind,
			Label:            label,
			RepositoryID:     repoID,
			RepoName:         repoName,
			WorkspaceID:      wsID,
			Services:         services,
			Spans:            int32(a.spans),
			Logs:             int32(a.logs),
			MetricSeries:     int32(a.metrics),
			Bytes:            a.bytes,
			OldestReceivedAt: oldestAt,
			NewestReceivedAt: newestAt,
			ShedCount:        shed,
		})
	}
	return out, nil
}

// ErrorsIn implements listTelemetryErrors.
func (q *QueryService) ErrorsIn(ctx context.Context, scope Scope, bucket Bucket, service string, sinceMinutes *int, limit int) (Page[TelemetryErrorGroupDto], error) {
	sourceKey, err := q.find(ctx, scope, bucket)
	if err != nil {
		return Page[TelemetryErrorGroupDto]{}, err
	}
	cutoff := q.cutoff(sinceMinutes)
	spans, err := q.loadSpansBySource(ctx, sourceKey)
	if err != nil {
		return Page[TelemetryErrorGroupDto]{}, err
	}
	logs, err := q.loadLogsBySource(ctx, sourceKey)
	if err != nil {
		return Page[TelemetryErrorGroupDto]{}, err
	}

	spansByTrace := map[string][]StoredSpan{}
	logsByTrace := map[string][]StoredLog{}
	newestByTrace := map[string]int64{}
	var traceOrder []string
	seenTrace := map[string]bool{}
	touch := func(tid string, receivedMs int64) {
		if !seenTrace[tid] {
			seenTrace[tid] = true
			traceOrder = append(traceOrder, tid)
			newestByTrace[tid] = receivedMs
		} else if receivedMs > newestByTrace[tid] {
			newestByTrace[tid] = receivedMs
		}
	}

	for _, sp := range spans {
		if sp.ReceivedAtMillis < cutoff || !matchesService(service, sp.ServiceName) || !(sp.IsError() || sp.HasExceptionEvent()) {
			continue
		}
		spansByTrace[sp.TraceID] = append(spansByTrace[sp.TraceID], sp)
		touch(sp.TraceID, sp.ReceivedAtMillis)
	}
	for _, lg := range logs {
		if lg.ReceivedAtMillis < cutoff || !matchesService(service, lg.ServiceName) || !lg.IsError() {
			continue
		}
		logsByTrace[lg.TraceID] = append(logsByTrace[lg.TraceID], lg)
		touch(lg.TraceID, lg.ReceivedAtMillis)
	}

	sort.SliceStable(traceOrder, func(i, j int) bool {
		return newestByTrace[traceOrder[i]] > newestByTrace[traceOrder[j]]
	})

	groups := make([]TelemetryErrorGroupDto, 0, len(traceOrder))
	for _, tid := range traceOrder {
		spList := spansByTrace[tid]
		lgList := logsByTrace[tid]
		svc := ""
		if len(spList) > 0 {
			svc = spList[0].ServiceName
		} else if len(lgList) > 0 {
			svc = lgList[0].ServiceName
		}
		sort.SliceStable(spList, func(i, j int) bool { return spList[i].StartEpochNanos < spList[j].StartEpochNanos })
		sort.SliceStable(lgList, func(i, j int) bool { return lgList[i].EpochNanos < lgList[j].EpochNanos })
		spDtos := make([]TelemetrySpanDto, len(spList))
		for i, sp := range spList {
			spDtos[i] = SpanDtoOf(sp)
		}
		lgDtos := make([]TelemetryLogDto, len(lgList))
		for i, lg := range lgList {
			lgDtos[i] = LogDtoOf(lg)
		}
		groups = append(groups, TelemetryErrorGroupDto{
			TraceID:     tid,
			ServiceName: svc,
			Message:     firstMessage(spList, lgList),
			ErrorSpans:  spDtos,
			ErrorLogs:   lgDtos,
		})
	}
	return paginateHead(groups, limit), nil
}

// firstMessage is what the first span says, else the first log.
func firstMessage(spans []StoredSpan, logs []StoredLog) string {
	text := ""
	if len(spans) > 0 {
		text = spans[0].Name
		if spans[0].StatusMessage != "" {
			text += ": " + spans[0].StatusMessage
		}
	} else if len(logs) > 0 {
		text = logs[0].Body
	}
	text, _, _ = strings.Cut(strings.TrimSpace(text), "\n")
	if r := []rune(text); len(r) > 300 {
		text = string(r[:300]) + "…"
	}
	return strings.TrimSpace(text)
}

// TracesIn implements listTelemetryTraces.
func (q *QueryService) TracesIn(ctx context.Context, scope Scope, bucket Bucket, service string, thresholdMs int64, sinceMinutes *int, sortBy SpanSort, limit int) (Page[TelemetryTraceSummaryDto], error) {
	sourceKey, err := q.find(ctx, scope, bucket)
	if err != nil {
		return Page[TelemetryTraceSummaryDto]{}, err
	}
	cutoff := q.cutoff(sinceMinutes)
	spans, err := q.loadSpansBySource(ctx, sourceKey)
	if err != nil {
		return Page[TelemetryTraceSummaryDto]{}, err
	}
	byTrace := map[string][]StoredSpan{}
	var order []string
	for _, sp := range spans {
		if _, ok := byTrace[sp.TraceID]; !ok {
			order = append(order, sp.TraceID)
		}
		byTrace[sp.TraceID] = append(byTrace[sp.TraceID], sp)
	}

	var summaries []TelemetryTraceSummaryDto
	for _, tid := range order {
		group := byTrace[tid]
		hasRecent := false
		hasSvc := false
		for _, sp := range group {
			if sp.ReceivedAtMillis >= cutoff {
				hasRecent = true
			}
			if matchesService(service, sp.ServiceName) {
				hasSvc = true
			}
		}
		if !hasRecent || !hasSvc {
			continue
		}
		summary := summariseTrace(tid, group)
		if summary.DurationMs >= thresholdMs {
			summaries = append(summaries, summary)
		}
	}
	if sortBy == SortRecent {
		sort.SliceStable(summaries, func(i, j int) bool { return summaries[i].StartEpochNanos > summaries[j].StartEpochNanos })
	} else {
		sort.SliceStable(summaries, func(i, j int) bool { return summaries[i].DurationMs > summaries[j].DurationMs })
	}
	return paginateHead(summaries, limit), nil
}

func summariseTrace(traceID string, spans []StoredSpan) TelemetryTraceSummaryDto {
	earliest := spans[0]
	var start int64 = math.MaxInt64
	var end int64 = math.MinInt64
	errCount := 0
	hasExc := false
	seenSvc := map[string]bool{}
	var services []string
	var root *StoredSpan
	for i := range spans {
		sp := spans[i]
		if sp.StartEpochNanos < earliest.StartEpochNanos {
			earliest = sp
		}
		if sp.StartEpochNanos < start {
			start = sp.StartEpochNanos
		}
		if sp.EndEpochNanos > end {
			end = sp.EndEpochNanos
		}
		if sp.IsError() {
			errCount++
		}
		if sp.HasExceptionEvent() {
			hasExc = true
		}
		if !seenSvc[sp.ServiceName] {
			seenSvc[sp.ServiceName] = true
			services = append(services, sp.ServiceName)
		}
		if root == nil && sp.ParentSpanID == "" {
			cp := sp
			root = &cp
		}
	}
	rootMissing := root == nil
	shown := earliest
	if !rootMissing {
		shown = *root
	}
	var route *string
	if r := strings.TrimSpace(shown.Attributes["http.route"]); r != "" {
		v := shown.Attributes["http.route"]
		route = &v
	} else if p := strings.TrimSpace(shown.Attributes["url.path"]); p != "" {
		v := shown.Attributes["url.path"]
		route = &v
	}
	if services == nil {
		services = []string{}
	}
	return TelemetryTraceSummaryDto{
		TraceID:         traceID,
		RootName:        shown.Name,
		RootService:     shown.ServiceName,
		RootRoute:       route,
		Services:        services,
		StartEpochNanos: start,
		DurationMs:      (end - start) / 1_000_000,
		SpanCount:       int32(len(spans)),
		ErrorSpanCount:  int32(errCount),
		HasException:    hasExc,
		RootMissing:     rootMissing,
	}
}

// TraceIn implements getTelemetryTrace.
func (q *QueryService) TraceIn(ctx context.Context, scope Scope, bucket Bucket, traceID string) (TelemetryTraceDto, error) {
	sourceKey, err := q.find(ctx, scope, bucket)
	if err != nil {
		return TelemetryTraceDto{}, err
	}
	rows, err := q.Ring.q.ListSpansByTrace(ctx, store.ListSpansByTraceParams{
		Source:  sourceKey,
		TraceID: traceID,
	})
	if err != nil {
		return TelemetryTraceDto{}, err
	}
	spans := make([]TelemetrySpanDto, 0, len(rows))
	for _, r := range rows {
		sp, err := toStoredSpan(r)
		if err != nil {
			return TelemetryTraceDto{}, err
		}
		spans = append(spans, SpanDtoOf(sp))
	}

	allLogs, err := q.loadLogsBySource(ctx, sourceKey)
	if err != nil {
		return TelemetryTraceDto{}, err
	}
	var matching []StoredLog
	for _, lg := range allLogs {
		if lg.TraceID == traceID {
			matching = append(matching, lg)
		}
	}
	sort.SliceStable(matching, func(i, j int) bool { return matching[i].EpochNanos < matching[j].EpochNanos })
	logs := make([]TelemetryLogDto, len(matching))
	for i, lg := range matching {
		logs[i] = LogDtoOf(lg)
	}
	return TelemetryTraceDto{
		TraceID: traceID,
		Spans:   spans,
		Logs:    logs,
	}, nil
}

// SlowSpansIn implements listSlowSpans.
func (q *QueryService) SlowSpansIn(ctx context.Context, scope Scope, bucket Bucket, service string, thresholdMs int64, sinceMinutes *int, sortBy SpanSort, limit int) (Page[TelemetrySpanDto], error) {
	sourceKey, err := q.find(ctx, scope, bucket)
	if err != nil {
		return Page[TelemetrySpanDto]{}, err
	}
	cutoff := q.cutoff(sinceMinutes)
	spans, err := q.loadSpansBySource(ctx, sourceKey)
	if err != nil {
		return Page[TelemetrySpanDto]{}, err
	}
	var filtered []StoredSpan
	for _, sp := range spans {
		if sp.ReceivedAtMillis >= cutoff && sp.DurationMs() >= thresholdMs && matchesService(service, sp.ServiceName) {
			filtered = append(filtered, sp)
		}
	}
	if sortBy == SortRecent {
		sort.SliceStable(filtered, func(i, j int) bool { return filtered[i].StartEpochNanos > filtered[j].StartEpochNanos })
	} else {
		sort.SliceStable(filtered, func(i, j int) bool { return filtered[i].DurationMs() > filtered[j].DurationMs() })
	}
	dtos := make([]TelemetrySpanDto, len(filtered))
	for i, sp := range filtered {
		dtos[i] = SpanDtoOf(sp)
	}
	return paginateHead(dtos, limit), nil
}

// SearchLogsIn implements searchTelemetryLogs. A bucket that names nothing reads
// the logs of every service, and no workspace's.
func (q *QueryService) SearchLogsIn(
	ctx context.Context,
	scope Scope,
	bucket Bucket,
	query string,
	sinceMinutes *int,
	service string,
	minSeverity *int32,
	traceID, fingerprint string,
	limit int,
) (Page[TelemetryLogDto], error) {
	cutoff := q.cutoff(sinceMinutes)
	needle := strings.ToLower(query)

	var held []StoredLog
	var err error
	if bucket.Named() {
		var sourceKey string
		if sourceKey, err = q.find(ctx, scope, bucket); err == nil {
			held, err = q.loadLogsBySource(ctx, sourceKey)
		}
	} else {
		held, err = q.loadServiceLogs(ctx)
	}
	if err != nil {
		return Page[TelemetryLogDto]{}, err
	}

	var matched []StoredLog
	for _, lg := range held {
		if lg.ReceivedAtMillis < cutoff {
			continue
		}
		if !matchesService(service, lg.ServiceName) {
			continue
		}
		if strings.TrimSpace(traceID) != "" && lg.TraceID != traceID {
			continue
		}
		if fingerprint != "" && lg.Attributes[FingerprintAttribute] != fingerprint {
			continue
		}
		if minSeverity != nil && lg.SeverityNumber < *minSeverity {
			continue
		}
		if needle != "" && !strings.Contains(strings.ToLower(lg.Body), needle) && !strings.Contains(strings.ToLower(lg.SeverityText), needle) {
			continue
		}
		matched = append(matched, lg)
	}
	sort.SliceStable(matched, func(i, j int) bool { return matched[i].EpochNanos < matched[j].EpochNanos })

	dtos := make([]TelemetryLogDto, len(matched))
	for i, lg := range matched {
		dtos[i] = LogDtoOf(lg)
	}
	if len(dtos) <= limit {
		return Page[TelemetryLogDto]{Items: dtos, Total: len(dtos), Truncated: false}, nil
	}
	return Page[TelemetryLogDto]{
		Items:     dtos[len(dtos)-limit:],
		Total:     len(dtos),
		Truncated: true,
	}, nil
}

// MetricsIn implements listTelemetryMetrics (latest point per series).
func (q *QueryService) MetricsIn(ctx context.Context, scope Scope, bucket Bucket, name, service string) ([]TelemetryMetricDto, error) {
	sourceKey, err := q.find(ctx, scope, bucket)
	if err != nil {
		return nil, err
	}
	// Read latest point per series along with first-seen ordering so ties on metric name
	// match arrival order deterministically (matching Java's LinkedHashMap).
	rows, err := q.Ring.pool.Query(ctx, `
		WITH first_seen AS (
			SELECT series_key, MIN(seq) AS first_seq
			FROM telemetry_metrics
			WHERE source = $1
			GROUP BY series_key
		),
		latest AS (
			SELECT DISTINCT ON (series_key)
				source, segment, seq, series_key, name, description, unit,
				metric_type, temporality, value, epoch_nanos, service_name,
				attributes, resource_attributes, histogram, received_at_millis, size_bytes
			FROM telemetry_metrics
			WHERE source = $1
			ORDER BY series_key ASC, seq DESC
		)
		SELECT l.source, l.segment, l.seq, l.series_key, l.name, l.description, l.unit,
		       l.metric_type, l.temporality, l.value, l.epoch_nanos, l.service_name,
		       l.attributes, l.resource_attributes, l.histogram, l.received_at_millis, l.size_bytes
		FROM latest l
		JOIN first_seen f ON f.series_key = l.series_key
		ORDER BY l.name ASC, f.first_seq ASC`, sourceKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	decls, err := q.Ring.LoadDeclarations(ctx, sourceKey)
	if err != nil {
		return nil, err
	}
	nowMillis := q.now().UnixMilli()

	out := []TelemetryMetricDto{}
	for rows.Next() {
		var m store.TelemetryMetric
		if err := rows.Scan(
			&m.Source, &m.Segment, &m.Seq, &m.SeriesKey, &m.Name, &m.Description, &m.Unit,
			&m.MetricType, &m.Temporality, &m.Value, &m.EpochNanos, &m.ServiceName,
			&m.Attributes, &m.ResourceAttributes, &m.Histogram, &m.ReceivedAtMillis, &m.SizeBytes,
		); err != nil {
			return nil, err
		}
		pt, err := toMetricPoint(m)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(name) != "" && pt.Name != name {
			continue
		}
		if !matchesService(service, pt.ServiceName) {
			continue
		}
		if !declare(&pt, decls, nowMillis) {
			continue
		}
		out = append(out, MetricDtoOf(pt))
	}
	return out, rows.Err()
}

// MetricSeriesIn implements listTelemetryMetricSeries.
func (q *QueryService) MetricSeriesIn(ctx context.Context, scope Scope, bucket Bucket, name, service string, attrFilters []string) ([]TelemetryMetricSeriesDto, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("%w: name is required: the metric whose series to read", ErrBadRequest)
	}
	filter, err := ParseAttributeFilters(attrFilters)
	if err != nil {
		return nil, err
	}
	history, err := q.MetricHistoryIn(ctx, scope, bucket, name, filter)
	if err != nil {
		return nil, err
	}
	out := make([]TelemetryMetricSeriesDto, 0, len(history))
	for _, pts := range history {
		if len(pts) == 0 {
			continue
		}
		latest := pts[len(pts)-1]
		if !matchesService(service, latest.ServiceName) {
			continue
		}
		out = append(out, MetricSeriesDtoOf(pts))
	}
	sort.SliceStable(out, func(i, j int) bool {
		return sortedMapString(out[i].Attributes) < sortedMapString(out[j].Attributes)
	})
	return out, nil
}

// MetricHistoryIn returns matching series point lists (oldest first, capped at maxPointsPerSeries)
// for a source, metric name, and exact attribute filter. Also used to seed new metric rules.
func (q *QueryService) MetricHistoryIn(ctx context.Context, scope Scope, bucket Bucket, name string, attrFilter map[string]string) ([][]MetricPoint, error) {
	sourceKey, err := q.find(ctx, scope, bucket)
	if err != nil {
		return nil, err
	}
	rows, err := q.Ring.q.ListMetricHistoryBySourceAndName(ctx, store.ListMetricHistoryBySourceAndNameParams{
		Source: sourceKey,
		Name:   name,
	})
	if err != nil {
		return nil, err
	}
	decls, err := q.Ring.LoadDeclarations(ctx, sourceKey)
	if err != nil {
		return nil, err
	}
	nowMillis := q.now().UnixMilli()
	bySeries := map[string][]MetricPoint{}
	var order []string
	for _, r := range rows {
		pt, err := toMetricPoint(r)
		if err != nil {
			return nil, err
		}
		if !matchesAllAttributes(pt.Attributes, attrFilter) {
			continue
		}
		if _, exists := bySeries[r.SeriesKey]; !exists {
			order = append(order, r.SeriesKey)
		}
		bySeries[r.SeriesKey] = append(bySeries[r.SeriesKey], pt)
	}
	maxPts := q.Ring.Config().MaxPointsPerSeries
	if maxPts < 1 {
		maxPts = 1
	}
	out := make([][]MetricPoint, 0, len(order))
	for _, sk := range order {
		pts := bySeries[sk]
		if !declare(&pts[len(pts)-1], decls, nowMillis) {
			continue // the series outlived its metric's TTL
		}
		if len(pts) > maxPts {
			pts = pts[len(pts)-maxPts:]
		}
		out = append(out, pts)
	}
	return out, nil
}

// declare puts the metric's newest declaration on pt. It returns false when
// pt is the newest point of a series that outlived its metric's TTL: such a
// series is removed and no read returns it.
func declare(pt *MetricPoint, decls map[string]MetricDeclaration, nowMillis int64) bool {
	d, ok := decls[pt.Name]
	if !ok {
		return true
	}
	if d.Expired(pt.ReceivedAtMillis, nowMillis) {
		return false
	}
	pt.Metadata = d.Metadata
	return true
}

// ParseAttributeFilters parses repeated attr=key=value query params.
func ParseAttributeFilters(entries []string) (map[string]string, error) {
	out := map[string]string{}
	for _, entry := range entries {
		idx := strings.IndexByte(entry, '=')
		if idx < 1 {
			return nil, fmt.Errorf("%w: attr must be key=value, got '%s'", ErrBadRequest, entry)
		}
		k := entry[:idx]
		v := entry[idx+1:]
		if prev, exists := out[k]; exists && prev != v {
			return nil, fmt.Errorf("%w: attr names '%s' twice with different values", ErrBadRequest, k)
		}
		out[k] = v
	}
	return out, nil
}

// SearchRecords implements POST /observability/api/telemetry/records/search.
// Without a source, a workspace's records match only the groups of filter that
// ask for a workspace.
func (q *QueryService) SearchRecords(ctx context.Context, scope Scope, filter *Filter, source string, since *time.Time, until time.Time, limit int) (apigen.SearchTelemetryRecordsResponse, error) {
	var fromNanos int64 = math.MinInt64
	if since != nil {
		fromNanos = instantToNanos(*since)
	}
	toNanos := instantToNanos(until)

	sources, err := q.Sources(ctx, scope)
	if err != nil {
		return apigen.SearchTelemetryRecordsResponse{}, err
	}
	named := strings.TrimSpace(source) != ""
	forWorkspaces := filter.ForWorkspaces()
	var keys []string
	var oldest *time.Time
	for _, s := range sources {
		if named && s.Key != source || !named && IsWorkspaceSource(s.Key) && forWorkspaces.IsEmpty() {
			continue
		}
		keys = append(keys, s.Key)
		if s.OldestReceivedAt != nil && (oldest == nil || s.OldestReceivedAt.Before(*oldest)) {
			cp := *s.OldestReceivedAt
			oldest = &cp
		}
	}

	type match struct {
		atNanos int64
		frame   TelemetryStreamFrame
	}
	var matches []match

	if !filter.IsEmpty() {
		for _, key := range keys {
			filter := filter
			if !named && IsWorkspaceSource(key) {
				filter = forWorkspaces
			}
			logs, err := q.loadLogsBySource(ctx, key)
			if err != nil {
				return apigen.SearchTelemetryRecordsResponse{}, err
			}
			for _, lg := range logs {
				when := orReceived(lg.EpochNanos, lg.ReceivedAtMillis)
				if when >= fromNanos && when <= toNanos && filter.MatchesLog(lg) {
					frame, err := frameOf(FilterKindLog, lg.ReceivedAtMillis, KeyFor(lg.ResourceAttributes), LogDtoOf(lg))
					if err != nil {
						return apigen.SearchTelemetryRecordsResponse{}, err
					}
					matches = append(matches, match{atNanos: when, frame: frame})
				}
			}
			spans, err := q.loadSpansBySource(ctx, key)
			if err != nil {
				return apigen.SearchTelemetryRecordsResponse{}, err
			}
			for _, sp := range spans {
				when := orReceived(sp.StartEpochNanos, sp.ReceivedAtMillis)
				if when >= fromNanos && when <= toNanos && filter.MatchesSpan(sp) {
					frame, err := frameOf(FilterKindSpan, sp.ReceivedAtMillis, KeyFor(sp.ResourceAttributes), SpanDtoOf(sp))
					if err != nil {
						return apigen.SearchTelemetryRecordsResponse{}, err
					}
					matches = append(matches, match{atNanos: when, frame: frame})
				}
			}
			// Latest point per series, matching TelemetryRecordSearch.
			// Preserve insertion order (seq ASC) so tie-breaking at identical
			// epochNanos matches Java's LinkedHashMap.
			mrows, err := q.Ring.q.ListLatestMetricsBySource(ctx, key)
			if err != nil {
				return apigen.SearchTelemetryRecordsResponse{}, err
			}
			sort.Slice(mrows, func(i, j int) bool { return seqVal(mrows[i].Seq) < seqVal(mrows[j].Seq) })
			decls, err := q.Ring.LoadDeclarations(ctx, key)
			if err != nil {
				return apigen.SearchTelemetryRecordsResponse{}, err
			}
			nowMillis := q.now().UnixMilli()
			for _, mr := range mrows {
				pt, err := toMetricPoint(mr)
				if err != nil {
					return apigen.SearchTelemetryRecordsResponse{}, err
				}
				if !declare(&pt, decls, nowMillis) {
					continue
				}
				when := orReceived(pt.EpochNanos, pt.ReceivedAtMillis)
				if when >= fromNanos && when <= toNanos && filter.MatchesMetric(pt) {
					frame, err := frameOf(FilterKindMetric, pt.ReceivedAtMillis, KeyFor(pt.ResourceAttributes), MetricDtoOf(pt))
					if err != nil {
						return apigen.SearchTelemetryRecordsResponse{}, err
					}
					matches = append(matches, match{atNanos: when, frame: frame})
				}
			}
		}
	}

	sort.SliceStable(matches, func(i, j int) bool { return matches[i].atNanos < matches[j].atNanos })
	truncated := len(matches) > limit
	if truncated {
		matches = matches[len(matches)-limit:]
	}
	frames := make([]TelemetryStreamFrame, len(matches))
	for i, m := range matches {
		frames[i] = m.frame
	}
	return apigen.SearchTelemetryRecordsResponse{
		Records:       frames,
		Truncated:     truncated,
		BufferedSince: oldest,
	}, nil
}

func (q *QueryService) loadSpansBySource(ctx context.Context, sourceKey string) ([]StoredSpan, error) {
	rows, err := q.Ring.q.ListSpansBySource(ctx, sourceKey)
	if err != nil {
		return nil, err
	}
	out := make([]StoredSpan, 0, len(rows))
	for _, r := range rows {
		sp, err := toStoredSpan(r)
		if err != nil {
			return nil, err
		}
		out = append(out, sp)
	}
	return out, nil
}

func (q *QueryService) loadLogsBySource(ctx context.Context, sourceKey string) ([]StoredLog, error) {
	rows, err := q.Ring.q.ListLogsBySource(ctx, sourceKey)
	if err != nil {
		return nil, err
	}
	out := make([]StoredLog, 0, len(rows))
	for _, r := range rows {
		lg, err := toStoredLog(r)
		if err != nil {
			return nil, err
		}
		out = append(out, lg)
	}
	return out, nil
}

func (q *QueryService) loadServiceLogs(ctx context.Context) ([]StoredLog, error) {
	sources, err := q.Ring.q.ListSources(ctx)
	if err != nil {
		return nil, err
	}
	var services []string
	for _, s := range sources {
		if !IsWorkspaceSource(s.Source) {
			services = append(services, s.Source)
		}
	}
	rows, err := q.Ring.q.ListLogsBySources(ctx, services)
	if err != nil {
		return nil, err
	}
	out := make([]StoredLog, 0, len(rows))
	for _, r := range rows {
		lg, err := toStoredLog(r)
		if err != nil {
			return nil, err
		}
		out = append(out, lg)
	}
	return out, nil
}

func toStoredSpan(r store.TelemetrySpan) (StoredSpan, error) {
	attrs, err := unmarshalMap(r.Attributes)
	if err != nil {
		return StoredSpan{}, err
	}
	res, err := unmarshalMap(r.ResourceAttributes)
	if err != nil {
		return StoredSpan{}, err
	}
	var events []SpanEvent
	if len(r.Events) > 0 {
		if err := json.Unmarshal(r.Events, &events); err != nil {
			return StoredSpan{}, err
		}
	}
	if events == nil {
		events = []SpanEvent{}
	}
	return StoredSpan{
		TraceID:            r.TraceID,
		SpanID:             r.SpanID,
		ParentSpanID:       r.ParentSpanID,
		ServiceName:        r.ServiceName,
		ScopeName:          r.ScopeName,
		Name:               r.Name,
		Kind:               r.Kind,
		StartEpochNanos:    r.StartEpochNanos,
		EndEpochNanos:      r.EndEpochNanos,
		Status:             r.Status,
		StatusMessage:      r.StatusMessage,
		Attributes:         attrs,
		Events:             events,
		ResourceAttributes: res,
		ReceivedAtMillis:   r.ReceivedAtMillis,
	}, nil
}

func toStoredLog(r store.TelemetryLog) (StoredLog, error) {
	attrs, err := unmarshalMap(r.Attributes)
	if err != nil {
		return StoredLog{}, err
	}
	res, err := unmarshalMap(r.ResourceAttributes)
	if err != nil {
		return StoredLog{}, err
	}
	return StoredLog{
		EpochNanos:         r.EpochNanos,
		SeverityNumber:     r.SeverityNumber,
		SeverityText:       r.SeverityText,
		Body:               r.Body,
		TraceID:            r.TraceID,
		SpanID:             r.SpanID,
		ServiceName:        r.ServiceName,
		Attributes:         attrs,
		ResourceAttributes: res,
		ReceivedAtMillis:   r.ReceivedAtMillis,
	}, nil
}

func toMetricPoint(r store.TelemetryMetric) (MetricPoint, error) {
	attrs, err := unmarshalMap(r.Attributes)
	if err != nil {
		return MetricPoint{}, err
	}
	res, err := unmarshalMap(r.ResourceAttributes)
	if err != nil {
		return MetricPoint{}, err
	}
	var hist *HistogramData
	if len(r.Histogram) > 0 && string(r.Histogram) != "null" {
		var h HistogramData
		if err := json.Unmarshal(r.Histogram, &h); err != nil {
			return MetricPoint{}, err
		}
		hist = &h
	}
	return MetricPoint{
		Name:               r.Name,
		Description:        r.Description,
		Unit:               r.Unit,
		Type:               r.MetricType,
		Temporality:        r.Temporality,
		Value:              r.Value,
		EpochNanos:         r.EpochNanos,
		Attributes:         attrs,
		ServiceName:        r.ServiceName,
		ResourceAttributes: res,
		ReceivedAtMillis:   r.ReceivedAtMillis,
		Histogram:          hist,
	}, nil
}

func unmarshalMap(raw []byte) (map[string]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]string{}, nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]string{}
	}
	return m, nil
}

func (q *QueryService) cutoff(sinceMinutes *int) int64 {
	if sinceMinutes == nil {
		return math.MinInt64
	}
	return q.now().UnixMilli() - int64(*sinceMinutes)*60_000
}

func matchesService(filter, serviceName string) bool {
	return strings.TrimSpace(filter) == "" || filter == serviceName
}

func matchesAllAttributes(attrs, filter map[string]string) bool {
	for k, v := range filter {
		if attrs[k] != v {
			return false
		}
	}
	return true
}

func sortedMapString(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(m[k])
	}
	b.WriteByte('}')
	return b.String()
}

func paginateHead[T any](items []T, limit int) Page[T] {
	if items == nil {
		items = []T{}
	}
	if len(items) <= limit {
		return Page[T]{Items: items, Total: len(items), Truncated: false}
	}
	return Page[T]{Items: items[:limit], Total: len(items), Truncated: true}
}

func orReceived(epochNanos, receivedAtMillis int64) int64 {
	if epochNanos != 0 {
		return epochNanos
	}
	return receivedAtMillis * 1_000_000
}

func instantToNanos(t time.Time) int64 {
	sec := t.Unix()
	if sec < -9223372036 {
		return math.MinInt64
	}
	if sec > 9223372036 {
		return math.MaxInt64
	}
	return sec*1_000_000_000 + int64(t.Nanosecond())
}

func seqVal(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}
