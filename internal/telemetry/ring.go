package telemetry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
)

// RingConfig configures the quota-driven Postgres declarative partition ring buffer.
type RingConfig struct {
	SegmentCount        int           // default 10
	KindQuotaBytes      int64         // default 5 MiB per (source, kind) => 15 MiB per source
	MaxTotalBytes       int64         // default 256 MiB (reported in getTelemetryStore)
	MaxSpansPerSource   int           // default 2000 (reported in caps)
	MaxLogsPerSource    int           // default 10000 (reported in caps)
	MaxMetricSeries     int           // default 500 (enforced per source)
	MaxPointsPerSeries  int           // default 120
	WorkspaceTTL        time.Duration // default 24h
	MaxSourcePartitions int           // default 200
	Now                 func() time.Time
	Log                 *slog.Logger
}

func (c *RingConfig) withDefaults() RingConfig {
	out := *c
	if out.SegmentCount <= 0 {
		out.SegmentCount = 10
	}
	if out.KindQuotaBytes <= 0 {
		out.KindQuotaBytes = 5 * 1024 * 1024
	}
	if out.MaxTotalBytes <= 0 {
		out.MaxTotalBytes = 256 * 1024 * 1024
	}
	if out.MaxSpansPerSource <= 0 {
		out.MaxSpansPerSource = 2000
	}
	if out.MaxLogsPerSource <= 0 {
		out.MaxLogsPerSource = 10000
	}
	if out.MaxMetricSeries <= 0 {
		out.MaxMetricSeries = 500
	}
	if out.MaxPointsPerSeries <= 0 {
		out.MaxPointsPerSeries = 120
	}
	if out.WorkspaceTTL <= 0 {
		out.WorkspaceTTL = 24 * time.Hour
	}
	if out.MaxSourcePartitions <= 0 {
		out.MaxSourcePartitions = 200
	}
	if out.Now == nil {
		out.Now = time.Now
	}
	if out.Log == nil {
		out.Log = slog.Default()
	}
	return out
}

// RingStore manages the PostgreSQL declarative partition ring buffer for spans,
// logs, and metrics, keeping all state in PostgreSQL so restarts resume seamlessly.
type RingStore struct {
	pool *db.Pool
	q    *store.Queries
	cfg  RingConfig

	startedMu sync.RWMutex
	startedAt time.Time

	srcLockMu sync.Mutex
	srcLocks  map[string]*sync.Mutex

	// In-memory cache of initialized sources and per-source metric series keys
	// (rehydrated lazily from Postgres after restarts or rotations).
	cacheMu     sync.RWMutex
	knownSource map[string]knownSource                  // source -> what its state rows say
	knownSeries map[string]*sourceSeries                // source -> its metric series
	declared    map[string]map[string]MetricDeclaration // source -> metric name -> declaration
	warnedCap   map[string]bool                         // source, or source+metric for a declared limit
	warnedDecl  map[string]bool                         // source+metric+key of an invalid declaration
}

type knownSource struct {
	partKey   string
	projectID string
}

// holds reports whether k is up to date for records of src. A workspace whose
// records named different projects has lost its project for good.
func (k knownSource) holds(src Source) bool {
	return k.projectID == src.ProjectID || k.projectID == ""
}

// seriesEntry is one metric series the ring counts for a source.
type seriesEntry struct {
	name       string // the metric name
	lastMillis int64  // received_at_millis of its newest point
}

// sourceSeries is the set of metric series of one source, with a count per metric.
type sourceSeries struct {
	keys      map[string]*seriesEntry // series_key -> entry
	perMetric map[string]int          // metric name -> series count
}

func newSourceSeries() *sourceSeries {
	return &sourceSeries{keys: map[string]*seriesEntry{}, perMetric: map[string]int{}}
}

func (s *sourceSeries) add(key, name string, lastMillis int64) {
	if e, ok := s.keys[key]; ok {
		if lastMillis > e.lastMillis {
			e.lastMillis = lastMillis
		}
		return
	}
	s.keys[key] = &seriesEntry{name: name, lastMillis: lastMillis}
	s.perMetric[name]++
}

func (s *sourceSeries) remove(key string) {
	e, ok := s.keys[key]
	if !ok {
		return
	}
	delete(s.keys, key)
	if s.perMetric[e.name]--; s.perMetric[e.name] <= 0 {
		delete(s.perMetric, e.name)
	}
}

// shared counts the series that use the per-source cap: those of metrics with no own limit.
func (s *sourceSeries) shared(decls map[string]MetricDeclaration) int {
	n := len(s.keys)
	for name, d := range decls {
		if d.Limit > 0 {
			n -= s.perMetric[name]
		}
	}
	return n
}

// NewRingStore creates a RingStore backed by pool.
func NewRingStore(pool *db.Pool, cfg RingConfig) *RingStore {
	cfg = cfg.withDefaults()
	return &RingStore{
		pool:        pool,
		q:           store.New(pool),
		cfg:         cfg,
		startedAt:   cfg.Now().UTC(),
		srcLocks:    make(map[string]*sync.Mutex),
		knownSource: make(map[string]knownSource),
		knownSeries: make(map[string]*sourceSeries),
		declared:    make(map[string]map[string]MetricDeclaration),
		warnedCap:   make(map[string]bool),
		warnedDecl:  make(map[string]bool),
	}
}

// Config returns the effective RingConfig.
func (r *RingStore) Config() RingConfig { return r.cfg }

// StartedAt returns the timestamp reported by getTelemetryStore.
func (r *RingStore) StartedAt() time.Time {
	r.startedMu.RLock()
	defer r.startedMu.RUnlock()
	return r.startedAt
}

// SetStartedAt updates startedAt (used on startup or test resets).
func (r *RingStore) SetStartedAt(t time.Time) {
	r.startedMu.Lock()
	defer r.startedMu.Unlock()
	r.startedAt = t.UTC()
}

// PartitionKey returns the deterministic Postgres-safe suffix "s_<sha256[:20]>" for source.
func PartitionKey(source string) string {
	sum := sha256.Sum256([]byte(source))
	return "s_" + hex.EncodeToString(sum[:10])
}

// SourcePartitionName returns the mid-level partition table name for (kind, partitionKey).
func SourcePartitionName(kind, partKey string) string {
	return fmt.Sprintf("telemetry_%s_%s", kind, partKey)
}

// LeafPartitionName returns the leaf segment partition table name for (kind, partitionKey, seg).
func LeafPartitionName(kind, partKey string, seg int16) string {
	return fmt.Sprintf("telemetry_%s_%s_p%d", kind, partKey, seg)
}

func (r *RingStore) segmentLimitBytes() int64 {
	limit := r.cfg.KindQuotaBytes / int64(r.cfg.SegmentCount)
	if limit <= 0 {
		return 1
	}
	return limit
}

func (r *RingStore) sourceMutex(source string) *sync.Mutex {
	r.srcLockMu.Lock()
	defer r.srcLockMu.Unlock()
	mu := r.srcLocks[source]
	if mu == nil {
		mu = &sync.Mutex{}
		r.srcLocks[source] = mu
	}
	return mu
}

// ensureSource ensures the source's three mid-level partitions, 3*N leaf segment
// partitions, and telemetry_ring_state rows exist in PostgreSQL. A workspace
// belongs to one project: when its records name another than its rows hold, the
// rows hold none from then on, so that no project reads another's records.
func (r *RingStore) ensureSource(ctx context.Context, src Source) (string, error) {
	source := src.Key
	r.cacheMu.RLock()
	if known, ok := r.knownSource[source]; ok && known.holds(src) {
		r.cacheMu.RUnlock()
		return known.partKey, nil
	}
	r.cacheMu.RUnlock()

	mu := r.sourceMutex(source)
	mu.Lock()
	defer mu.Unlock()

	// Double-check after acquiring source mutex.
	r.cacheMu.RLock()
	if known, ok := r.knownSource[source]; ok && known.holds(src) {
		r.cacheMu.RUnlock()
		return known.partKey, nil
	}
	r.cacheMu.RUnlock()

	partKey := PartitionKey(source)
	isWorkspace := IsWorkspaceSource(source)
	now := r.cfg.Now().UTC().Truncate(time.Microsecond)

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin ensureSource(%s): %w", source, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('telemetry_ring:' || $1))`, source); err != nil {
		return "", fmt.Errorf("advisory lock(%s): %w", source, err)
	}

	quotedSource := pgQuoteLiteral(source)
	zeros := make([]int64, r.cfg.SegmentCount)

	var projectID string
	for _, kind := range []string{KindSpans, KindLogs, KindMetrics} {
		srcTbl := SourcePartitionName(kind, partKey)
		createSrc := fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS %s PARTITION OF telemetry_%s FOR VALUES IN (%s) PARTITION BY LIST (segment)`,
			srcTbl, kind, quotedSource,
		)
		if _, err := tx.Exec(ctx, createSrc); err != nil {
			return "", fmt.Errorf("create source partition %s: %w", srcTbl, err)
		}
		for seg := int16(0); seg < int16(r.cfg.SegmentCount); seg++ {
			leafTbl := LeafPartitionName(kind, partKey, seg)
			createLeaf := fmt.Sprintf(
				`CREATE TABLE IF NOT EXISTS %s PARTITION OF %s FOR VALUES IN (%d)`,
				leafTbl, srcTbl, seg,
			)
			if _, err := tx.Exec(ctx, createLeaf); err != nil {
				return "", fmt.Errorf("create leaf partition %s: %w", leafTbl, err)
			}
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO telemetry_ring_state (
				source, kind, partition_key, current_segment, current_segment_bytes,
				segment_bytes, segment_counts, total_bytes, evicted_count,
				dropped_series_count, shed_count, is_workspace, last_seen_at, created_at,
				project_id
			) VALUES ($1, $2, $3, 0, 0, $4, $5, 0, 0, 0, 0, $6, $7, $7, $8)
			ON CONFLICT (source, kind) DO UPDATE SET project_id =
				CASE WHEN telemetry_ring_state.project_id = EXCLUDED.project_id THEN EXCLUDED.project_id ELSE '' END
			RETURNING project_id`,
			source, kind, partKey, zeros, zeros, isWorkspace, now, src.ProjectID,
		).Scan(&projectID); err != nil {
			return "", fmt.Errorf("init ring state (%s, %s): %w", source, kind, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit ensureSource(%s): %w", source, err)
	}

	r.cacheMu.Lock()
	r.knownSource[source] = knownSource{partKey: partKey, projectID: projectID}
	r.cacheMu.Unlock()

	if err := r.EnforceMaxSources(ctx, source); err != nil {
		r.cfg.Log.Warn("failed enforcing global source partition cap", "error", err)
	}
	return partKey, nil
}

// RecordShed persists per-source load-shed counts into telemetry_ring_state.
func (r *RingStore) RecordShed(ctx context.Context, kind string, shedBySource map[Source]int64) error {
	if len(shedBySource) == 0 {
		return nil
	}
	now := r.cfg.Now().UTC().Truncate(time.Microsecond)
	for src, count := range shedBySource {
		if count <= 0 {
			continue
		}
		if _, err := r.ensureSource(ctx, src); err != nil {
			return quiet(src.Key, err)
		}
		if err := r.q.AddRingShedCount(ctx, store.AddRingShedCountParams{
			Source:     src.Key,
			Kind:       kind,
			ShedCount:  count,
			LastSeenAt: now,
		}); err != nil {
			return quiet(src.Key, fmt.Errorf("record shed count (%s, %s): %w", src.Key, kind, err))
		}
	}
	return nil
}

// AddSpans writes a batch of decoded spans into each source's active segment
// partition, rotating via TRUNCATE TABLE when the segment quota is exceeded.
func (r *RingStore) AddSpans(ctx context.Context, spans []StoredSpan) error {
	if len(spans) == 0 {
		return nil
	}
	bySource := make(map[Source][]StoredSpan)
	var order []Source
	for _, sp := range spans {
		src := SourceOf(sp.ResourceAttributes)
		if _, exists := bySource[src]; !exists {
			order = append(order, src)
		}
		bySource[src] = append(bySource[src], sp)
	}
	for _, src := range order {
		if err := r.addSpansForSource(ctx, src, bySource[src]); err != nil {
			return quiet(src.Key, err)
		}
	}
	return nil
}

func (r *RingStore) addSpansForSource(ctx context.Context, src Source, spans []StoredSpan) error {
	source := src.Key
	partKey, err := r.ensureSource(ctx, src)
	if err != nil {
		return err
	}
	mu := r.sourceMutex(source)
	mu.Lock()
	defer mu.Unlock()

	type spanRow struct {
		span   StoredSpan
		size   int32
		attrs  []byte
		events []byte
		res    []byte
	}
	prepared := make([]spanRow, 0, len(spans))
	for _, sp := range spans {
		attrs, err := marshalMap(sp.Attributes)
		if err != nil {
			return err
		}
		events, err := marshalEvents(sp.Events)
		if err != nil {
			return err
		}
		res, err := marshalMap(sp.ResourceAttributes)
		if err != nil {
			return err
		}
		prepared = append(prepared, spanRow{
			span:   sp,
			size:   SpanBytes(sp),
			attrs:  attrs,
			events: events,
			res:    res,
		})
	}

	cols := []string{
		"source", "segment", "trace_id", "span_id", "parent_span_id",
		"service_name", "scope_name", "name", "kind",
		"start_epoch_nanos", "end_epoch_nanos", "duration_ms",
		"status", "status_message", "has_exception",
		"attributes", "events", "resource_attributes", "received_at_millis", "size_bytes",
	}

	return r.writeBatched(ctx, source, KindSpans, partKey, len(prepared),
		func(i int) int64 { return int64(prepared[i].size) },
		func(seg int16, i int) []any {
			row := prepared[i]
			sp := row.span
			return []any{
				source, seg, sp.TraceID, sp.SpanID, sp.ParentSpanID,
				sp.ServiceName, sp.ScopeName, sp.Name, sp.Kind,
				sp.StartEpochNanos, sp.EndEpochNanos, sp.DurationMs(),
				sp.Status, sp.StatusMessage, sp.HasExceptionEvent(),
				row.attrs, row.events, row.res, sp.ReceivedAtMillis, row.size,
			}
		},
		cols,
		nil,
	)
}

// AddLogs writes a batch of decoded logs into each source's active segment
// partition, rotating via TRUNCATE TABLE when the segment quota is exceeded.
func (r *RingStore) AddLogs(ctx context.Context, logs []StoredLog) error {
	if len(logs) == 0 {
		return nil
	}
	bySource := make(map[Source][]StoredLog)
	var order []Source
	for _, lg := range logs {
		src := SourceOf(lg.ResourceAttributes)
		if _, exists := bySource[src]; !exists {
			order = append(order, src)
		}
		bySource[src] = append(bySource[src], lg)
	}
	for _, src := range order {
		if err := r.addLogsForSource(ctx, src, bySource[src]); err != nil {
			return quiet(src.Key, err)
		}
	}
	return nil
}

func (r *RingStore) addLogsForSource(ctx context.Context, src Source, logs []StoredLog) error {
	source := src.Key
	partKey, err := r.ensureSource(ctx, src)
	if err != nil {
		return err
	}
	mu := r.sourceMutex(source)
	mu.Lock()
	defer mu.Unlock()

	type logRow struct {
		log   StoredLog
		size  int32
		fp    *string
		attrs []byte
		res   []byte
	}
	prepared := make([]logRow, 0, len(logs))
	for _, lg := range logs {
		attrs, err := marshalMap(lg.Attributes)
		if err != nil {
			return err
		}
		res, err := marshalMap(lg.ResourceAttributes)
		if err != nil {
			return err
		}
		var fp *string
		if v := lg.Attributes[FingerprintAttribute]; v != "" {
			vv := v
			fp = &vv
		}
		prepared = append(prepared, logRow{
			log:   lg,
			size:  LogBytes(lg),
			fp:    fp,
			attrs: attrs,
			res:   res,
		})
	}

	cols := []string{
		"source", "segment", "epoch_nanos", "severity_number", "severity_text",
		"body", "trace_id", "span_id", "service_name", "fingerprint",
		"attributes", "resource_attributes", "received_at_millis", "size_bytes",
	}

	return r.writeBatched(ctx, source, KindLogs, partKey, len(prepared),
		func(i int) int64 { return int64(prepared[i].size) },
		func(seg int16, i int) []any {
			row := prepared[i]
			lg := row.log
			return []any{
				source, seg, lg.EpochNanos, lg.SeverityNumber, lg.SeverityText,
				lg.Body, lg.TraceID, lg.SpanID, lg.ServiceName, row.fp,
				row.attrs, row.res, lg.ReceivedAtMillis, row.size,
			}
		},
		cols,
		nil,
	)
}

// AddMetrics writes a batch of metric points into each source's active segment
// partition, enforcing the per-source metric series cap and rotating via TRUNCATE.
func (r *RingStore) AddMetrics(ctx context.Context, points []MetricPoint) error {
	if len(points) == 0 {
		return nil
	}
	bySource := make(map[Source][]MetricPoint)
	var order []Source
	for _, pt := range points {
		src := SourceOf(pt.ResourceAttributes)
		if _, exists := bySource[src]; !exists {
			order = append(order, src)
		}
		bySource[src] = append(bySource[src], pt)
	}
	for _, src := range order {
		if err := r.addMetricsForSource(ctx, src, bySource[src]); err != nil {
			return quiet(src.Key, err)
		}
	}
	return nil
}

func (r *RingStore) addMetricsForSource(ctx context.Context, src Source, points []MetricPoint) error {
	source := src.Key
	partKey, err := r.ensureSource(ctx, src)
	if err != nil {
		return err
	}
	mu := r.sourceMutex(source)
	mu.Lock()
	defer mu.Unlock()

	known, err := r.getOrLoadSeriesLocked(ctx, source)
	if err != nil {
		return err
	}
	decls, changes, err := r.planDeclarationsLocked(ctx, source, points)
	if err != nil {
		return err
	}
	nowMillis := r.cfg.Now().UnixMilli()
	r.expireSeriesLocked(known, decls, nowMillis)
	shared := known.shared(decls)

	type metricRow struct {
		point     MetricPoint
		seriesKey string
		size      int32
		attrs     []byte
		res       []byte
		hist      []byte
	}
	prepared := make([]metricRow, 0, len(points))
	var droppedSeries int64
	for _, pt := range points {
		sk := pt.SeriesKey()
		seen := pt.ReceivedAtMillis
		if seen <= 0 {
			seen = nowMillis
		}
		if _, exists := known.keys[sk]; !exists {
			// A metric with its own limit counts only against that limit; the
			// others share the per-source cap.
			if limit := decls[pt.Name].Limit; limit > 0 {
				if known.perMetric[pt.Name] >= limit {
					droppedSeries++
					r.warnCapOnce(source, source+"\x00"+pt.Name,
						"telemetry metric-series limit declared by the sender reached; dropping new series",
						"source", source, "metric", pt.Name, "limit", limit)
					continue
				}
			} else {
				if shared >= r.cfg.MaxMetricSeries {
					droppedSeries++
					r.warnCapOnce(source, source,
						"telemetry metric-series cap reached for source; dropping new series",
						"source", source, "cap", r.cfg.MaxMetricSeries)
					continue
				}
				shared++
			}
		}
		known.add(sk, pt.Name, seen)
		attrs, err := marshalMap(pt.Attributes)
		if err != nil {
			return err
		}
		res, err := marshalMap(pt.ResourceAttributes)
		if err != nil {
			return err
		}
		var hist []byte
		if pt.Histogram != nil {
			hist, err = json.Marshal(pt.Histogram)
			if err != nil {
				return err
			}
		}
		prepared = append(prepared, metricRow{
			point:     pt,
			seriesKey: sk,
			size:      MetricPointBytes(pt),
			attrs:     attrs,
			res:       res,
			hist:      hist,
		})
	}

	if err := r.commitDeclarationsLocked(ctx, source, changes, known); err != nil {
		return err
	}
	if droppedSeries > 0 {
		if err := r.q.AddRingDroppedSeriesCount(ctx, store.AddRingDroppedSeriesCountParams{
			Source:             source,
			Kind:               KindMetrics,
			DroppedSeriesCount: droppedSeries,
			LastSeenAt:         r.cfg.Now().UTC().Truncate(time.Microsecond),
		}); err != nil {
			return fmt.Errorf("record dropped series (%s): %w", source, err)
		}
	}
	if len(prepared) == 0 {
		return nil
	}

	cols := []string{
		"source", "segment", "series_key", "name", "description", "unit",
		"metric_type", "temporality", "value", "epoch_nanos", "service_name",
		"attributes", "resource_attributes", "histogram", "received_at_millis", "size_bytes",
	}

	rotated := false
	onRotate := func() {
		// After truncating a metric segment, refresh known series on next ingest
		// so evicted series free up their cap slots.
		r.cacheMu.Lock()
		delete(r.knownSeries, source)
		r.cacheMu.Unlock()
		rotated = true
	}

	err = r.writeBatched(ctx, source, KindMetrics, partKey, len(prepared),
		func(i int) int64 { return int64(prepared[i].size) },
		func(seg int16, i int) []any {
			row := prepared[i]
			pt := row.point
			var hist any
			if row.hist != nil {
				hist = row.hist
			}
			return []any{
				source, seg, row.seriesKey, pt.Name, pt.Description, pt.Unit,
				pt.Type, pt.Temporality, pt.Value, pt.EpochNanos, pt.ServiceName,
				row.attrs, row.res, hist, pt.ReceivedAtMillis, row.size,
			}
		},
		cols,
		onRotate,
	)
	if err != nil || !rotated {
		return err
	}
	return r.pruneDeclarationsLocked(ctx, source)
}

// pruneDeclarationsLocked removes the declarations of metrics with no stored
// points left, so declarations cannot outlive their data. It runs after a
// rotation truncated a segment. Caller must hold r.sourceMutex(source).
func (r *RingStore) pruneDeclarationsLocked(ctx context.Context, source string) error {
	if err := r.q.DeleteMetricDeclarationsWithoutPoints(ctx, source); err != nil {
		return fmt.Errorf("prune metric declarations(%s): %w", source, err)
	}
	r.cacheMu.Lock()
	delete(r.declared, source)
	r.cacheMu.Unlock()
	return nil
}

// getOrLoadSeriesLocked returns the source's series set. It is loaded from
// the stored points after a restart or a rotation, so a series whose points
// all rotated out stops counting. Caller must hold r.sourceMutex(source).
func (r *RingStore) getOrLoadSeriesLocked(ctx context.Context, source string) (*sourceSeries, error) {
	r.cacheMu.RLock()
	existing := r.knownSeries[source]
	r.cacheMu.RUnlock()
	if existing != nil {
		return existing, nil
	}
	rows, err := r.q.ListMetricSeriesBySource(ctx, source)
	if err != nil {
		return nil, fmt.Errorf("load metric series keys(%s): %w", source, err)
	}
	m := newSourceSeries()
	for _, row := range rows {
		m.add(row.SeriesKey, row.Name, row.LastReceivedMillis)
	}
	r.cacheMu.Lock()
	r.knownSeries[source] = m
	r.cacheMu.Unlock()
	return m, nil
}

// getOrLoadDeclarationsLocked returns the source's metric declarations.
// Caller must hold r.sourceMutex(source).
func (r *RingStore) getOrLoadDeclarationsLocked(ctx context.Context, source string) (map[string]MetricDeclaration, error) {
	r.cacheMu.RLock()
	existing := r.declared[source]
	r.cacheMu.RUnlock()
	if existing != nil {
		return existing, nil
	}
	m, err := r.LoadDeclarations(ctx, source)
	if err != nil {
		return nil, err
	}
	r.cacheMu.Lock()
	r.declared[source] = m
	r.cacheMu.Unlock()
	return m, nil
}

// LoadDeclarations reads the stored metric declarations of a source.
func (r *RingStore) LoadDeclarations(ctx context.Context, source string) (map[string]MetricDeclaration, error) {
	rows, err := r.q.ListMetricDeclarationsBySource(ctx, source)
	if err != nil {
		return nil, quiet(source, fmt.Errorf("load metric declarations(%s): %w", source, err))
	}
	m := make(map[string]MetricDeclaration, len(rows))
	for _, row := range rows {
		d, err := declarationOf(row.Metadata)
		if err != nil {
			return nil, quiet(source, fmt.Errorf("decode metric declaration(%s, %s): %w", source, row.Name, err))
		}
		m[row.Name] = d
	}
	return m, nil
}

// declarationChange is a declaration to store (md set) or to remove (md nil).
type declarationChange struct {
	name string
	md   map[string]string
	decl MetricDeclaration
}

// planDeclarationsLocked reads the newest declaration of each metric in the
// batch (the last point of a metric wins). It returns the declarations to use
// for this batch and the changes to store once the batch is counted.
// A metric that now declares nothing loses its declaration.
// Caller must hold r.sourceMutex(source).
func (r *RingStore) planDeclarationsLocked(ctx context.Context, source string, points []MetricPoint) (map[string]MetricDeclaration, []declarationChange, error) {
	decls, err := r.getOrLoadDeclarationsLocked(ctx, source)
	if err != nil {
		return nil, nil, err
	}
	newest := map[string]map[string]string{}
	var order []string
	for _, pt := range points {
		if _, ok := newest[pt.Name]; !ok {
			order = append(order, pt.Name)
		}
		newest[pt.Name] = pt.Metadata
	}
	effective := decls // cloned before the first change: the cache moves only on commit
	cloned := false
	var changes []declarationChange
	added := 0
	for _, name := range order {
		md, cut := BoundMetadata(newest[name])
		if cut {
			r.warnOnce(source, r.warnedDecl, source+"\x00"+name+"\x00bounds",
				"telemetry metric metadata over its bounds; dropping extra keys and long values",
				"source", source, "metric", name, "maxKeys", MaxMetadataKeys, "maxValueBytes", MaxMetadataValueBytes)
		}
		old, had := decls[name]
		if (had && sameMetadata(old.Metadata, md)) || (!had && len(md) == 0) {
			continue
		}
		if !cloned {
			effective, cloned = maps.Clone(decls), true
		}
		if len(md) == 0 {
			delete(effective, name)
			changes = append(changes, declarationChange{name: name})
			continue
		}
		// At most MaxMetricSeries declared metrics per source, so a sender
		// cannot grow the table without bound.
		if !had {
			if len(decls)+added >= r.cfg.MaxMetricSeries {
				r.warnOnce(source, r.warnedDecl, source+"\x00declarations",
					"telemetry metric declarations cap reached for source; ignoring new declarations",
					"source", source, "cap", r.cfg.MaxMetricSeries)
				continue
			}
			added++
		}
		d := ParseDeclaration(maps.Clone(md))
		r.warnInvalidOnce(source, name, d)
		effective[name] = d
		changes = append(changes, declarationChange{name: name, md: md, decl: d})
	}
	return effective, changes, nil
}

// commitDeclarationsLocked stores the planned changes. A declaration is stored
// only for a metric that has a series: one accepted in this batch, or one
// already stored. So a metric whose every series was dropped leaves nothing.
// Caller must hold r.sourceMutex(source).
func (r *RingStore) commitDeclarationsLocked(ctx context.Context, source string, changes []declarationChange, known *sourceSeries) error {
	if len(changes) == 0 {
		return nil
	}
	decls, err := r.getOrLoadDeclarationsLocked(ctx, source)
	if err != nil {
		return err
	}
	now := r.cfg.Now().UTC().Truncate(time.Microsecond)
	for _, c := range changes {
		if c.md == nil {
			if err := r.q.DeleteMetricDeclaration(ctx, store.DeleteMetricDeclarationParams{Source: source, Name: c.name}); err != nil {
				return fmt.Errorf("delete metric declaration(%s, %s): %w", source, c.name, err)
			}
			delete(decls, c.name)
			continue
		}
		if known.perMetric[c.name] == 0 {
			continue
		}
		raw, err := json.Marshal(c.md)
		if err != nil {
			return err
		}
		if err := r.q.UpsertMetricDeclaration(ctx, store.UpsertMetricDeclarationParams{
			Source: source, Name: c.name, Metadata: raw, UpdatedAt: now,
		}); err != nil {
			return fmt.Errorf("store metric declaration(%s, %s): %w", source, c.name, err)
		}
		decls[c.name] = c.decl
	}
	return nil
}

// expireSeriesLocked removes the series that outlived the TTL their metric declares,
// so they no longer count against any limit.
func (r *RingStore) expireSeriesLocked(known *sourceSeries, decls map[string]MetricDeclaration, nowMillis int64) {
	anyTTL := false
	for _, d := range decls {
		if d.TTL > 0 {
			anyTTL = true
			break
		}
	}
	if !anyTTL {
		return
	}
	for key, e := range known.keys {
		if decls[e.name].Expired(e.lastMillis, nowMillis) {
			known.remove(key)
		}
	}
}

func (r *RingStore) warnCapOnce(source, key, msg string, args ...any) {
	r.warnOnce(source, r.warnedCap, key, msg, args...)
}

// warnOnce logs msg the first time key is seen in warned. Nothing is logged
// about a workspace: every project reads this service's log.
func (r *RingStore) warnOnce(source string, warned map[string]bool, key, msg string, args ...any) {
	if IsWorkspaceSource(source) {
		return
	}
	r.cacheMu.Lock()
	defer r.cacheMu.Unlock()
	if warned[key] {
		return
	}
	warned[key] = true
	r.cfg.Log.Warn(msg, args...)
}

// warnInvalidOnce logs an unusable limit or TTL once per source, metric and key.
func (r *RingStore) warnInvalidOnce(source, name string, d MetricDeclaration) {
	for _, key := range d.Invalid {
		r.warnOnce(source, r.warnedDecl, source+"\x00"+name+"\x00"+key,
			"telemetry metric declares an unusable value; ignoring it",
			"source", source, "metric", name, "key", key, "value", d.Metadata[key])
	}
}

// writeBatched executes quota-driven segment rotation (via TRUNCATE TABLE) and
// bulk CopyFrom into leaf partitions inside one transaction per call.
// Caller must hold r.sourceMutex(source).
func (r *RingStore) writeBatched(
	ctx context.Context,
	source, kind, partKey string,
	count int,
	sizeAt func(i int) int64,
	rowAt func(seg int16, i int) []any,
	cols []string,
	onRotate func(),
) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin write (%s, %s): %w", source, kind, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	qtx := r.q.WithTx(tx)
	st, err := qtx.GetRingStateForUpdate(ctx, store.GetRingStateForUpdateParams{
		Source: source,
		Kind:   kind,
	})
	if err != nil {
		return fmt.Errorf("lock ring state (%s, %s): %w", source, kind, err)
	}

	segCount := int16(r.cfg.SegmentCount)
	segLimit := r.segmentLimitBytes()
	segBytes := ensureLen(st.SegmentBytes, int(segCount))
	segCounts := ensureLen(st.SegmentCounts, int(segCount))

	rotated := false
	rotate := func() error {
		nextSeg := (st.CurrentSegment + 1) % segCount
		leaf := LeafPartitionName(kind, partKey, nextSeg)
		if _, err := tx.Exec(ctx, "TRUNCATE TABLE "+leaf); err != nil {
			return fmt.Errorf("truncate leaf partition %s: %w", leaf, err)
		}
		oldBytes := segBytes[nextSeg]
		oldCount := segCounts[nextSeg]
		st.TotalBytes -= oldBytes
		if st.TotalBytes < 0 {
			st.TotalBytes = 0
		}
		st.EvictedCount += oldCount
		segBytes[nextSeg] = 0
		segCounts[nextSeg] = 0
		st.CurrentSegment = nextSeg
		st.CurrentSegmentBytes = 0
		rotated = true
		return nil
	}

	idx := 0
	for idx < count {
		if st.CurrentSegmentBytes >= segLimit {
			if err := rotate(); err != nil {
				return err
			}
		}
		// Build a contiguous chunk that fits in the current segment (always at least 1 row
		// into an empty segment so an oversized single record never spins).
		start := idx
		var chunkBytes int64
		for idx < count {
			sz := sizeAt(idx)
			if st.CurrentSegmentBytes+chunkBytes > 0 && st.CurrentSegmentBytes+chunkBytes+sz > segLimit {
				break
			}
			chunkBytes += sz
			idx++
		}
		if idx == start {
			// Current segment was non-empty and the next single record won't fit: rotate and retry.
			if err := rotate(); err != nil {
				return err
			}
			continue
		}

		seg := st.CurrentSegment
		rows := make([][]any, 0, idx-start)
		for i := start; i < idx; i++ {
			rows = append(rows, rowAt(seg, i))
		}
		leaf := LeafPartitionName(kind, partKey, seg)
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{leaf}, cols, pgx.CopyFromRows(rows)); err != nil {
			return fmt.Errorf("copy into %s: %w", leaf, err)
		}

		chunkCount := int64(len(rows))
		st.CurrentSegmentBytes += chunkBytes
		segBytes[seg] += chunkBytes
		segCounts[seg] += chunkCount
		st.TotalBytes += chunkBytes
	}

	now := r.cfg.Now().UTC().Truncate(time.Microsecond)
	if err := qtx.UpsertRingState(ctx, store.UpsertRingStateParams{
		Source:              source,
		Kind:                kind,
		PartitionKey:        partKey,
		CurrentSegment:      st.CurrentSegment,
		CurrentSegmentBytes: st.CurrentSegmentBytes,
		SegmentBytes:        segBytes,
		SegmentCounts:       segCounts,
		TotalBytes:          st.TotalBytes,
		EvictedCount:        st.EvictedCount,
		DroppedSeriesCount:  st.DroppedSeriesCount,
		ShedCount:           st.ShedCount,
		IsWorkspace:         st.IsWorkspace,
		LastSeenAt:          now,
		CreatedAt:           st.CreatedAt,
	}); err != nil {
		return fmt.Errorf("update ring state (%s, %s): %w", source, kind, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit write (%s, %s): %w", source, kind, err)
	}
	if rotated && onRotate != nil {
		onRotate()
	}
	return nil
}

// CleanupIdleWorkspaces drops partition sets of workspace buckets that have not
// received telemetry for longer than WorkspaceTTL. Returns the dropped sources.
func (r *RingStore) CleanupIdleWorkspaces(ctx context.Context) ([]string, error) {
	cutoff := r.cfg.Now().UTC().Add(-r.cfg.WorkspaceTTL)
	idle, err := r.q.ListIdleWorkspaceSources(ctx, cutoff)
	if err != nil {
		return nil, fmt.Errorf("list idle workspaces: %w", err)
	}
	var dropped []string
	for _, row := range idle {
		if err := r.DropSource(ctx, row.Source, row.PartitionKey); err != nil {
			return dropped, err
		}
		dropped = append(dropped, row.Source)
	}
	return dropped, nil
}

// EnforceMaxSources evicts the oldest idle workspace buckets first (then oldest
// sources if still over ceiling) until distinct source count <= MaxSourcePartitions.
// protectSource is never evicted during this call.
func (r *RingStore) EnforceMaxSources(ctx context.Context, protectSource string) error {
	if r.cfg.MaxSourcePartitions <= 0 {
		return nil
	}
	sources, err := r.q.ListSourcesByEvictionPriority(ctx)
	if err != nil {
		return fmt.Errorf("list sources for cap enforcement: %w", err)
	}
	excess := len(sources) - r.cfg.MaxSourcePartitions
	if excess <= 0 {
		return nil
	}
	for _, row := range sources {
		if excess <= 0 {
			break
		}
		if row.Source == protectSource {
			continue
		}
		if err := r.DropSource(ctx, row.Source, row.PartitionKey); err != nil {
			return err
		}
		excess--
	}
	return nil
}

// DropSource drops a source's mid-level partitions (which atomically drops all
// leaf segment partitions) and removes its telemetry_ring_state rows.
func (r *RingStore) DropSource(ctx context.Context, source, partKey string) error {
	return quiet(source, r.dropSource(ctx, source, partKey))
}

func (r *RingStore) dropSource(ctx context.Context, source, partKey string) error {
	mu := r.sourceMutex(source)
	mu.Lock()
	defer mu.Unlock()

	if partKey == "" {
		partKey = PartitionKey(source)
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin DropSource(%s): %w", source, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('telemetry_ring:' || $1))`, source); err != nil {
		return fmt.Errorf("advisory lock DropSource(%s): %w", source, err)
	}
	for _, kind := range []string{KindSpans, KindLogs, KindMetrics} {
		tbl := SourcePartitionName(kind, partKey)
		if _, err := tx.Exec(ctx, "DROP TABLE IF EXISTS "+tbl); err != nil {
			return fmt.Errorf("drop partition %s: %w", tbl, err)
		}
	}
	if err := r.q.WithTx(tx).DeleteRingStateBySource(ctx, source); err != nil {
		return fmt.Errorf("delete ring state (%s): %w", source, err)
	}
	if err := r.q.WithTx(tx).DeleteMetricDeclarationsBySource(ctx, source); err != nil {
		return fmt.Errorf("delete metric declarations (%s): %w", source, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit DropSource(%s): %w", source, err)
	}

	r.cacheMu.Lock()
	delete(r.knownSource, source)
	delete(r.knownSeries, source)
	delete(r.declared, source)
	for key := range r.warnedCap {
		if key == source || strings.HasPrefix(key, source+"\x00") {
			delete(r.warnedCap, key)
		}
	}
	for key := range r.warnedDecl {
		if strings.HasPrefix(key, source+"\x00") {
			delete(r.warnedDecl, key)
		}
	}
	r.cacheMu.Unlock()
	return nil
}

// Clear drops all source partitions and clears telemetry_ring_state (test seam).
func (r *RingStore) Clear(ctx context.Context) error {
	states, err := r.q.ListRingStates(ctx)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			return nil
		}
		return err
	}
	seen := make(map[string]string)
	for _, st := range states {
		seen[st.Source] = st.PartitionKey
	}
	for src, pk := range seen {
		if err := r.DropSource(ctx, src, pk); err != nil {
			return err
		}
	}
	r.cacheMu.Lock()
	r.knownSource = make(map[string]knownSource)
	r.knownSeries = make(map[string]*sourceSeries)
	r.declared = make(map[string]map[string]MetricDeclaration)
	r.warnedCap = make(map[string]bool)
	r.warnedDecl = make(map[string]bool)
	r.cacheMu.Unlock()
	r.SetStartedAt(r.cfg.Now().UTC())
	return nil
}

func ensureLen(in []int64, n int) []int64 {
	out := make([]int64, n)
	copy(out, in)
	return out
}

func pgQuoteLiteral(s string) string {
	// Standard SQL string literal escaping: double every single quote.
	out := make([]byte, 0, len(s)+2)
	out = append(out, '\'')
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			out = append(out, '\'', '\'')
		} else {
			out = append(out, s[i])
		}
	}
	out = append(out, '\'')
	return string(out)
}

func marshalMap(m map[string]string) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(m)
}

func marshalEvents(events []SpanEvent) ([]byte, error) {
	if len(events) == 0 {
		return []byte("[]"), nil
	}
	return json.Marshal(events)
}
