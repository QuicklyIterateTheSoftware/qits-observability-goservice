package telemetry_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestLoadShedderSlidingWindowAndNeverShedsWarnOrError(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	shedder := telemetry.NewLoadShedder(5, map[string]int{
		"_service/high-quota": 20,
	}, func() time.Time { return now })

	// Send 10 logs for svc-noisy in the same minute:
	// 5 INFO (accepted up to limit=5), 2 DEBUG/INFO (shed), 1 WARN (NEVER shed), 2 ERROR/FATAL (NEVER shed).
	logs := []telemetry.StoredLog{
		makeServiceLog("svc-noisy", "info-1", 9, "INFO", now.UnixMilli()),
		makeServiceLog("svc-noisy", "info-2", 9, "INFO", now.UnixMilli()),
		makeServiceLog("svc-noisy", "info-3", 9, "INFO", now.UnixMilli()),
		makeServiceLog("svc-noisy", "info-4", 9, "INFO", now.UnixMilli()),
		makeServiceLog("svc-noisy", "info-5", 9, "INFO", now.UnixMilli()),
		makeServiceLog("svc-noisy", "debug-shed", 5, "DEBUG", now.UnixMilli()),
		makeServiceLog("svc-noisy", "info-shed", 9, "INFO", now.UnixMilli()),
		makeServiceLog("svc-noisy", "warn-must-keep", 13, "WARN", now.UnixMilli()),
		makeServiceLog("svc-noisy", "error-must-keep", 17, "ERROR", now.UnixMilli()),
		makeServiceLog("svc-noisy", "fatal-must-keep", 21, "FATAL", now.UnixMilli()),
	}

	keptLogs, shedLogs := shedder.FilterLogs(ctx, logs)
	if len(keptLogs) != 8 {
		t.Fatalf("expected 8 kept logs (5 under cap + WARN + ERROR + FATAL), got %d", len(keptLogs))
	}
	if shedLogs[telemetry.Source{Key: "_service/svc-noisy"}] != 2 {
		t.Fatalf("expected 2 shed logs for _service/svc-noisy, got %v", shedLogs)
	}
	keptBodies := map[string]bool{}
	for _, lg := range keptLogs {
		keptBodies[lg.Body] = true
	}
	for _, mustKeep := range []string{"warn-must-keep", "error-must-keep", "fatal-must-keep"} {
		if !keptBodies[mustKeep] {
			t.Fatalf("shedder dropped protected log %q!", mustKeep)
		}
	}
	if keptBodies["debug-shed"] || keptBodies["info-shed"] {
		t.Fatalf("expected DEBUG/INFO logs over limit to be shed, kept=%v", keptBodies)
	}

	// Now send spans for the same over-limit source: normal span must be shed, ERROR span and exception-event span MUST be kept!
	excSpan := makeSpan("svc-noisy", "00000000000000e2", "GET /exc", "UNSET", now.UnixMilli(), "")
	excSpan.Events = []telemetry.SpanEvent{{Name: "exception", EpochNanos: now.UnixNano(), Attributes: map[string]string{}}}
	spans := []telemetry.StoredSpan{
		makeSpan("svc-noisy", "0000000000000001", "GET /ok-shed", "UNSET", now.UnixMilli(), ""),
		makeSpan("svc-noisy", "00000000000000e1", "GET /err-keep", "ERROR", now.UnixMilli(), "boom"),
		excSpan,
	}
	keptSpans, shedSpans := shedder.FilterSpans(ctx, spans)
	if len(keptSpans) != 2 {
		t.Fatalf("expected 2 kept error spans, got %d", len(keptSpans))
	}
	if shedSpans[telemetry.Source{Key: "_service/svc-noisy"}] != 1 {
		t.Fatalf("expected 1 shed span, got %v", shedSpans)
	}

	// Per-source override: high-quota allows 10 INFO logs without shedding.
	var highLogs []telemetry.StoredLog
	for i := 0; i < 10; i++ {
		highLogs = append(highLogs, makeServiceLog("high-quota", fmt.Sprintf("hi-%d", i), 9, "INFO", now.UnixMilli()))
	}
	keptHigh, shedHigh := shedder.FilterLogs(ctx, highLogs)
	if len(keptHigh) != 10 || len(shedHigh) != 0 {
		t.Fatalf("expected high-quota override to keep all 10 logs, kept=%d shed=%v", len(keptHigh), shedHigh)
	}

	// Sliding window recovery: advance clock by 61 seconds -> svc-noisy can accept INFO logs again.
	now = now.Add(61 * time.Second)
	recovered, shedRecovered := shedder.FilterLogs(ctx, []telemetry.StoredLog{
		makeServiceLog("svc-noisy", "after-window", 9, "INFO", now.UnixMilli()),
	})
	if len(recovered) != 1 || len(shedRecovered) != 0 {
		t.Fatalf("expected sliding window recovery after 61s, kept=%d shed=%v", len(recovered), shedRecovered)
	}
}

func TestShedCountsPersistedAndExposedInSources(t *testing.T) {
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
	query := &telemetry.QueryService{Ring: ring, Now: func() time.Time { return now }}

	if err := ring.AddLogs(ctx, []telemetry.StoredLog{
		makeServiceLog("svc-shed", "kept", 17, "ERROR", now.UnixMilli()),
	}); err != nil {
		t.Fatalf("AddLogs: %v", err)
	}
	if err := ring.RecordShed(ctx, telemetry.KindLogs, map[telemetry.Source]int64{{Key: "_service/svc-shed"}: 42}); err != nil {
		t.Fatalf("RecordShed: %v", err)
	}

	sources, err := query.Sources(ctx, telemetry.AllWorkspaces())
	if err != nil {
		t.Fatalf("Sources: %v", err)
	}
	if len(sources) != 1 || sources[0].ShedCount == nil || *sources[0].ShedCount != 42 {
		t.Fatalf("expected shedCount=42 on source, got %+v", sources)
	}
	raw, _ := json.Marshal(sources[0])
	var obj map[string]any
	_ = json.Unmarshal(raw, &obj)
	if obj["shedCount"] != float64(42) {
		t.Fatalf("expected JSON shedCount=42, got %s", string(raw))
	}
}
