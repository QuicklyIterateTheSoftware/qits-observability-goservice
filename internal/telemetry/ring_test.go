package telemetry_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func makeSpan(service, spanID, name, status string, recvMs int64, payload string) telemetry.StoredSpan {
	return telemetry.StoredSpan{
		TraceID:            "0123456789abcdef0123456789abcdef",
		SpanID:             spanID,
		ServiceName:        service,
		ScopeName:          "test",
		Name:               name,
		Kind:               "SERVER",
		StartEpochNanos:    recvMs * 1_000_000,
		EndEpochNanos:      (recvMs + 10) * 1_000_000,
		Status:             status,
		StatusMessage:      payload,
		Attributes:         map[string]string{"payload": payload},
		Events:             []telemetry.SpanEvent{},
		ResourceAttributes: map[string]string{"service.name": service},
		ReceivedAtMillis:   recvMs,
	}
}

func makeWorkspaceLog(repo, wsID, service, body string, sev int32, sevText string, recvMs int64) telemetry.StoredLog {
	return telemetry.StoredLog{
		EpochNanos:       recvMs * 1_000_000,
		SeverityNumber:   sev,
		SeverityText:     sevText,
		Body:             body,
		ServiceName:      service,
		Attributes:       map[string]string{},
		ReceivedAtMillis: recvMs,
		ResourceAttributes: map[string]string{
			"service.name":         service,
			"qits.project.id":      projectA,
			"qits.project.slug":    "proj",
			"qits.repository.name": repo,
			"qits.workspace.id":    wsID,
		},
	}
}

func makeServiceLog(service, body string, sev int32, sevText string, recvMs int64) telemetry.StoredLog {
	return telemetry.StoredLog{
		EpochNanos:         recvMs * 1_000_000,
		SeverityNumber:     sev,
		SeverityText:       sevText,
		Body:               body,
		ServiceName:        service,
		Attributes:         map[string]string{},
		ResourceAttributes: map[string]string{"service.name": service},
		ReceivedAtMillis:   recvMs,
	}
}

func makeGaugeMetric(service, name, seriesAttr string, val float64, recvMs int64) telemetry.MetricPoint {
	return telemetry.MetricPoint{
		Name:               name,
		Type:               "GAUGE",
		Value:              val,
		EpochNanos:         recvMs * 1_000_000,
		Attributes:         map[string]string{"series": seriesAttr},
		ServiceName:        service,
		ResourceAttributes: map[string]string{"service.name": service},
		ReceivedAtMillis:   recvMs,
	}
}

func TestPartitionCreationOnFirstSeenSource(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	ring := telemetry.NewRingStore(pool, telemetry.RingConfig{
		KindQuotaBytes:      5 * 1024 * 1024,
		SegmentCount:        10,
		MaxMetricSeries:     500,
		MaxSourcePartitions: 200,
		WorkspaceTTL:        24 * time.Hour,
		Now:                 func() time.Time { return now },
	})

	if err := ring.AddSpans(ctx, []telemetry.StoredSpan{makeSpan("svc-a", "0000000000000001", "GET /a", "UNSET", now.UnixMilli(), "ok")}); err != nil {
		t.Fatalf("AddSpans: %v", err)
	}
	if err := ring.AddLogs(ctx, []telemetry.StoredLog{makeServiceLog("svc-a", "hello", 9, "INFO", now.UnixMilli())}); err != nil {
		t.Fatalf("AddLogs: %v", err)
	}
	if err := ring.AddMetrics(ctx, []telemetry.MetricPoint{makeGaugeMetric("svc-a", "cpu", "1", 0.5, now.UnixMilli())}); err != nil {
		t.Fatalf("AddMetrics: %v", err)
	}

	// Verify declarative PARTITION BY LIST (source) -> PARTITION BY LIST (segment) with N=10 leaf partitions for all 3 parent tables.
	for _, parent := range []string{"telemetry_spans", "telemetry_logs", "telemetry_metrics"} {
		var midPartitions int
		if err := pool.QueryRow(ctx, `
			SELECT COUNT(*)
			FROM pg_inherits i
			JOIN pg_class p ON p.oid = i.inhparent
			JOIN pg_class c ON c.oid = i.inhrelid
			WHERE p.relname = $1 AND c.relkind = 'p'
		`, parent).Scan(&midPartitions); err != nil {
			t.Fatalf("count mid partitions for %s: %v", parent, err)
		}
		if midPartitions != 1 {
			t.Fatalf("%s: expected 1 source sub-partitioned table, got %d", parent, midPartitions)
		}

		var leafPartitions int
		if err := pool.QueryRow(ctx, `
			SELECT COUNT(*)
			FROM pg_inherits i1
			JOIN pg_class p ON p.oid = i1.inhparent
			JOIN pg_inherits i2 ON i2.inhparent = i1.inhrelid
			JOIN pg_class leaf ON leaf.oid = i2.inhrelid
			WHERE p.relname = $1 AND leaf.relkind = 'r'
		`, parent).Scan(&leafPartitions); err != nil {
			t.Fatalf("count leaf partitions for %s: %v", parent, err)
		}
		if leafPartitions != 10 {
			t.Fatalf("%s: expected 10 leaf segment partitions, got %d", parent, leafPartitions)
		}
	}
}

func TestRingRotationTruncateAndIsolation(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	// Tiny quota: 10 segments * 600 bytes = 6000 bytes per (source, kind).
	ring := telemetry.NewRingStore(pool, telemetry.RingConfig{
		KindQuotaBytes:      6000,
		SegmentCount:        10,
		MaxMetricSeries:     500,
		MaxSourcePartitions: 200,
		WorkspaceTTL:        24 * time.Hour,
		Now:                 func() time.Time { return now },
	})
	query := &telemetry.QueryService{Ring: ring, Now: func() time.Time { return now }}

	// Seed another source and another kind to verify zero collateral deletion on rotation.
	if err := ring.AddSpans(ctx, []telemetry.StoredSpan{
		makeSpan("svc-other", "aaaaaaaaaaaaaaaa", "GET /keep", "UNSET", now.UnixMilli(), "untouched"),
	}); err != nil {
		t.Fatalf("AddSpans other: %v", err)
	}
	if err := ring.AddLogs(ctx, []telemetry.StoredLog{
		makeServiceLog("svc-rot", "keep-this-log", 9, "INFO", now.UnixMilli()),
	}); err != nil {
		t.Fatalf("AddLogs rot: %v", err)
	}

	// Write enough batches to svc-rot spans to rotate past all 10 segments and trigger TRUNCATE evictions.
	bigPayload := strings.Repeat("x", 350)
	for i := 0; i < 25; i++ {
		ts := now.Add(time.Duration(i) * time.Second).UnixMilli()
		sp := makeSpan("svc-rot", fmt.Sprintf("%016x", i+1), fmt.Sprintf("op-%02d", i), "UNSET", ts, bigPayload)
		if err := ring.AddSpans(ctx, []telemetry.StoredSpan{sp}); err != nil {
			t.Fatalf("AddSpans batch %d: %v", i, err)
		}
	}

	// Verify control table shows wrap-around rotation and evictions.
	var seg int
	var totalBytes, evicted int64
	if err := pool.QueryRow(ctx, `
		SELECT current_segment, total_bytes, evicted_count
		FROM telemetry_ring_state
		WHERE source = '_service/svc-rot' AND kind = 'spans'
	`).Scan(&seg, &totalBytes, &evicted); err != nil {
		t.Fatalf("query ring state: %v", err)
	}
	if evicted == 0 {
		t.Fatalf("expected evicted_count > 0 after wrap-around, got 0 (seg=%d, totalBytes=%d)", seg, totalBytes)
	}

	var rotSpanCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM telemetry_spans WHERE source = '_service/svc-rot'`).Scan(&rotSpanCount); err != nil {
		t.Fatalf("count svc-rot spans: %v", err)
	}
	if rotSpanCount >= 25 || rotSpanCount == 0 {
		t.Fatalf("expected ring to retain only recent subset of 25 spans, got %d", rotSpanCount)
	}

	// Verify newest span is still present and earliest span was truncated away.
	var hasOldest, hasNewest int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM telemetry_spans WHERE source = '_service/svc-rot' AND name = 'op-00'`).Scan(&hasOldest)
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM telemetry_spans WHERE source = '_service/svc-rot' AND name = 'op-24'`).Scan(&hasNewest)
	if hasOldest != 0 {
		t.Fatalf("expected oldest span op-00 to have been truncated, still present")
	}
	if hasNewest != 1 {
		t.Fatalf("expected newest span op-24 to remain present, got %d", hasNewest)
	}

	// Verify isolation: other source spans and same source logs are untouched.
	var otherSpans, rotLogs int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM telemetry_spans WHERE source = '_service/svc-other'`).Scan(&otherSpans)
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM telemetry_logs WHERE source = '_service/svc-rot'`).Scan(&rotLogs)
	if otherSpans != 1 || rotLogs != 1 {
		t.Fatalf("expected isolation (otherSpans=1, rotLogs=1), got otherSpans=%d rotLogs=%d", otherSpans, rotLogs)
	}

	// Verify StoreState reports evictions.
	st, err := query.StoreState(ctx, telemetry.AllWorkspaces())
	if err != nil {
		t.Fatalf("StoreState: %v", err)
	}
	if st.EvictedSpans != evicted {
		t.Fatalf("expected StoreState.EvictedSpans=%d, got %d", evicted, st.EvictedSpans)
	}
}

func TestRingStatePersistenceAcrossRestart(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	cfg := telemetry.RingConfig{
		KindQuotaBytes:      5000, // 500 bytes per segment
		SegmentCount:        10,
		MaxMetricSeries:     500,
		MaxSourcePartitions: 200,
		WorkspaceTTL:        24 * time.Hour,
		Now:                 func() time.Time { return now },
	}
	ring1 := telemetry.NewRingStore(pool, cfg)
	payload := strings.Repeat("y", 300)
	for i := 0; i < 4; i++ {
		if err := ring1.AddSpans(ctx, []telemetry.StoredSpan{
			makeSpan("svc-persist", fmt.Sprintf("%016x", i+1), fmt.Sprintf("before-%d", i), "UNSET", now.UnixMilli()+int64(i)*100, payload),
		}); err != nil {
			t.Fatalf("ring1 AddSpans %d: %v", i, err)
		}
	}
	if err := ring1.RecordShed(ctx, telemetry.KindSpans, map[telemetry.Source]int64{{Key: "_service/svc-persist"}: 7}); err != nil {
		t.Fatalf("RecordShed: %v", err)
	}

	var segBefore int
	var bytesBefore, shedBefore int64
	if err := pool.QueryRow(ctx, `
		SELECT current_segment, total_bytes, shed_count
		FROM telemetry_ring_state
		WHERE source = '_service/svc-persist' AND kind = 'spans'
	`).Scan(&segBefore, &bytesBefore, &shedBefore); err != nil {
		t.Fatalf("read state before restart: %v", err)
	}
	if segBefore == 0 {
		t.Fatalf("expected ring1 to advance past segment 0 before restart")
	}

	// Simulate service restart: construct a completely fresh RingStore on the same DB pool.
	ring2 := telemetry.NewRingStore(pool, cfg)
	if err := ring2.AddSpans(ctx, []telemetry.StoredSpan{
		makeSpan("svc-persist", "00000000000000ff", "after-restart", "UNSET", now.UnixMilli()+1000, payload),
	}); err != nil {
		t.Fatalf("ring2 AddSpans: %v", err)
	}

	var segAfter int
	var bytesAfter, shedAfter int64
	if err := pool.QueryRow(ctx, `
		SELECT current_segment, total_bytes, shed_count
		FROM telemetry_ring_state
		WHERE source = '_service/svc-persist' AND kind = 'spans'
	`).Scan(&segAfter, &bytesAfter, &shedAfter); err != nil {
		t.Fatalf("read state after restart: %v", err)
	}
	if segAfter <= segBefore {
		t.Fatalf("expected ring2 to resume from segment %d and advance, got %d", segBefore, segAfter)
	}
	if bytesAfter <= bytesBefore {
		t.Fatalf("expected total_bytes to grow from %d, got %d", bytesBefore, bytesAfter)
	}
	if shedAfter != shedBefore || shedAfter != 7 {
		t.Fatalf("expected shed_count=7 preserved across restart, got %d", shedAfter)
	}
}

func TestWorkspaceTTLCleanupAndMaxSourceCap(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	current := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	ring := telemetry.NewRingStore(pool, telemetry.RingConfig{
		KindQuotaBytes:      5 * 1024 * 1024,
		SegmentCount:        10,
		MaxMetricSeries:     500,
		MaxSourcePartitions: 3,
		WorkspaceTTL:        24 * time.Hour,
		Now:                 func() time.Time { return current },
	})

	// Seed 1 service source + 2 workspace sources at t=0.
	if err := ring.AddLogs(ctx, []telemetry.StoredLog{
		makeServiceLog("qits-ci", "svc log", 9, "INFO", current.UnixMilli()),
		makeWorkspaceLog("repo-1", "ws-10", "app", "old ws log", 9, "INFO", current.UnixMilli()),
		makeWorkspaceLog("repo-1", "ws-11", "app", "fresh ws log", 9, "INFO", current.UnixMilli()),
	}); err != nil {
		t.Fatalf("AddLogs initial: %v", err)
	}

	// Advance 25 hours and touch only ws-11.
	current = current.Add(25 * time.Hour)
	if err := ring.AddLogs(ctx, []telemetry.StoredLog{
		makeWorkspaceLog("repo-1", "ws-11", "app", "fresh ws log 2", 9, "INFO", current.UnixMilli()),
	}); err != nil {
		t.Fatalf("AddLogs touch ws-11: %v", err)
	}

	dropped, err := ring.CleanupIdleWorkspaces(ctx)
	if err != nil {
		t.Fatalf("CleanupIdleWorkspaces: %v", err)
	}
	if len(dropped) != 1 || dropped[0] != "_workspace/proj/repo-1/ws-10" {
		t.Fatalf("expected [_workspace/proj/repo-1/ws-10] dropped, got %v", dropped)
	}

	// Verify ws-10 rows & partitions are gone while ws-11 & _service/qits-ci remain.
	var remaining []string
	rows, err := pool.Query(ctx, `SELECT DISTINCT source COLLATE "C" FROM telemetry_ring_state ORDER BY 1`)
	if err != nil {
		t.Fatalf("list remaining sources: %v", err)
	}
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		remaining = append(remaining, s)
	}
	rows.Close()
	if len(remaining) != 2 || remaining[0] != "_service/qits-ci" || remaining[1] != "_workspace/proj/repo-1/ws-11" {
		t.Fatalf("unexpected remaining sources after TTL cleanup: %v", remaining)
	}

	// Now exceed MaxSourcePartitions (3): add ws-2 (at t+26h) and ws-3 (at t+27h) -> total 4 sources.
	current = current.Add(time.Hour)
	if err := ring.AddLogs(ctx, []telemetry.StoredLog{
		makeWorkspaceLog("repo-1", "ws-2", "app", "ws2", 9, "INFO", current.UnixMilli()),
	}); err != nil {
		t.Fatalf("AddLogs ws-2: %v", err)
	}
	current = current.Add(time.Hour)
	if err := ring.AddLogs(ctx, []telemetry.StoredLog{
		makeWorkspaceLog("repo-1", "ws-3", "app", "ws3", 9, "INFO", current.UnixMilli()),
	}); err != nil {
		t.Fatalf("AddLogs ws-3: %v", err)
	}

	if err := ring.EnforceMaxSources(ctx, "_workspace/proj/repo-1/ws-3"); err != nil {
		t.Fatalf("EnforceMaxSources: %v", err)
	}

	// Oldest workspace (ws-11) must be evicted; _service/qits-ci, ws-2, ws-3 must remain.
	remaining = nil
	rows, err = pool.Query(ctx, `SELECT DISTINCT source COLLATE "C" FROM telemetry_ring_state ORDER BY 1`)
	if err != nil {
		t.Fatalf("list remaining sources after cap: %v", err)
	}
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		remaining = append(remaining, s)
	}
	rows.Close()
	if len(remaining) != 3 || remaining[0] != "_service/qits-ci" || remaining[1] != "_workspace/proj/repo-1/ws-2" || remaining[2] != "_workspace/proj/repo-1/ws-3" {
		t.Fatalf("unexpected remaining sources after cap enforcement: %v", remaining)
	}
}

func TestMetricSeriesCapPerSource(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	ring := telemetry.NewRingStore(pool, telemetry.RingConfig{
		KindQuotaBytes:      5 * 1024 * 1024,
		SegmentCount:        10,
		MaxMetricSeries:     2,
		MaxSourcePartitions: 200,
		WorkspaceTTL:        24 * time.Hour,
		Now:                 func() time.Time { return now },
	})
	query := &telemetry.QueryService{Ring: ring, Now: func() time.Time { return now }}

	if err := ring.AddMetrics(ctx, []telemetry.MetricPoint{
		makeGaugeMetric("svc-m", "temp", "s1", 10, now.UnixMilli()),
		makeGaugeMetric("svc-m", "temp", "s2", 20, now.UnixMilli()+100),
		makeGaugeMetric("svc-m", "temp", "s3", 30, now.UnixMilli()+200), // exceeds cap=2
		makeGaugeMetric("svc-m", "temp", "s1", 11, now.UnixMilli()+300), // existing series allowed
	}); err != nil {
		t.Fatalf("AddMetrics: %v", err)
	}

	metrics, err := query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: "_service/svc-m"}, "", "")
	if err != nil {
		t.Fatalf("MetricsIn: %v", err)
	}
	if len(metrics) != 2 {
		t.Fatalf("expected 2 metric series kept under cap=2, got %d", len(metrics))
	}
	st, err := query.StoreState(ctx, telemetry.AllWorkspaces())
	if err != nil {
		t.Fatalf("StoreState: %v", err)
	}
	if st.DroppedMetricSeries != 1 {
		t.Fatalf("expected droppedMetricSeries=1, got %d", st.DroppedMetricSeries)
	}

	// Verify shedCount is omitted from TelemetrySourceDto JSON when zero.
	sources, err := query.Sources(ctx, telemetry.AllWorkspaces())
	if err != nil {
		t.Fatalf("Sources: %v", err)
	}
	raw, _ := json.Marshal(sources)
	var arr []map[string]any
	_ = json.Unmarshal(raw, &arr)
	if _, has := arr[0]["shedCount"]; has {
		t.Fatalf("expected shedCount to be omitted when 0, got %s", string(raw))
	}
}
