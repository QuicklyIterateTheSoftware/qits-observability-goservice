package telemetry

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	shedWindowSeconds = 60
	// WorkspaceRecordsPerMinute is what one workspace may send, whatever its
	// severity: a loop in one must not cost everyone the database.
	WorkspaceRecordsPerMinute = 1000
)

// LoadShedder implements in-process per-source sliding 1-minute window load
// shedding (qits-4041). When a source exceeds its records/min threshold, it
// sheds non-error spans and logs below WARN while NEVER shedding WARN/ERROR
// logs or error spans. A workspace has a limit of its own, which spares nothing.
type LoadShedder struct {
	defaultLimit int
	overrides    map[string]int
	now          func() time.Time

	mu      sync.Mutex
	windows map[string]*slidingWindow

	shedCounter metric.Int64Counter
}

type slidingWindow struct {
	buckets [shedWindowSeconds]int
	epochs  [shedWindowSeconds]int64 // unix second each bucket belongs to
}

// NewLoadShedder builds a LoadShedder with defaultLimit records/min per source
// (<= 0 disables shedding) and optional per-source overrides.
func NewLoadShedder(defaultLimit int, overrides map[string]int, now func() time.Time) *LoadShedder {
	if now == nil {
		now = time.Now
	}
	cp := make(map[string]int, len(overrides))
	for k, v := range overrides {
		if v > 0 {
			cp[k] = v
		}
	}
	counter, _ := otel.Meter("qits-observability").Int64Counter(
		"qits.observability.records.shed",
		metric.WithDescription("Telemetry records shed per source and kind due to rate threshold"),
	)
	return &LoadShedder{
		defaultLimit: defaultLimit,
		overrides:    cp,
		now:          now,
		windows:      make(map[string]*slidingWindow),
		shedCounter:  counter,
	}
}

// LimitFor returns the effective records/min limit for source (<= 0 means unlimited).
func (s *LoadShedder) LimitFor(source string) int {
	if s == nil {
		return 0
	}
	if v, ok := s.overrides[source]; ok {
		return v
	}
	if IsWorkspaceSource(source) {
		return WorkspaceRecordsPerMinute
	}
	return s.defaultLimit
}

// FilterSpans applies load shedding to a batch of spans, returning the kept
// spans and the per-source shed counts. Error spans (status == ERROR or carrying
// an exception event) are NEVER shed, except a workspace's.
func (s *LoadShedder) FilterSpans(ctx context.Context, spans []StoredSpan) (kept []StoredSpan, shedBySource map[Source]int64) {
	if s == nil || len(spans) == 0 {
		return spans, nil
	}
	nowSec := s.now().Unix()
	kept = make([]StoredSpan, 0, len(spans))
	for _, sp := range spans {
		src := SourceOf(sp.ResourceAttributes)
		protected := sp.IsError() || sp.HasExceptionEvent()
		if s.admit(src.Key, nowSec, protected) {
			kept = append(kept, sp)
		} else {
			if shedBySource == nil {
				shedBySource = map[Source]int64{}
			}
			shedBySource[src]++
		}
	}
	s.recordMetrics(ctx, KindSpans, shedBySource)
	return kept, shedBySource
}

// FilterLogs applies load shedding to a batch of logs, returning the kept logs
// and the per-source shed counts. WARN, ERROR, and FATAL logs (severity >= 13)
// are NEVER shed, except a workspace's.
func (s *LoadShedder) FilterLogs(ctx context.Context, logs []StoredLog) (kept []StoredLog, shedBySource map[Source]int64) {
	if s == nil || len(logs) == 0 {
		return logs, nil
	}
	nowSec := s.now().Unix()
	kept = make([]StoredLog, 0, len(logs))
	for _, lg := range logs {
		src := SourceOf(lg.ResourceAttributes)
		protected := lg.IsWarnOrWorse()
		if s.admit(src.Key, nowSec, protected) {
			kept = append(kept, lg)
		} else {
			if shedBySource == nil {
				shedBySource = map[Source]int64{}
			}
			shedBySource[src]++
		}
	}
	s.recordMetrics(ctx, KindLogs, shedBySource)
	return kept, shedBySource
}

// Reset clears all in-memory sliding windows (test seam).
func (s *LoadShedder) Reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.windows = make(map[string]*slidingWindow)
}

func (s *LoadShedder) admit(source string, nowSec int64, protected bool) bool {
	limit := s.LimitFor(source)
	if limit <= 0 {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.windows[source]
	if w == nil {
		w = &slidingWindow{}
		s.windows[source] = w
	}
	count := w.sum(nowSec)
	if count >= limit && (!protected || IsWorkspaceSource(source)) {
		return false
	}
	w.inc(nowSec)
	return true
}

func (s *LoadShedder) recordMetrics(ctx context.Context, kind string, shed map[Source]int64) {
	if s.shedCounter == nil || len(shed) == 0 {
		return
	}
	for src, n := range shed {
		s.shedCounter.Add(ctx, n, metric.WithAttributes(
			attribute.String("source", publicName(src.Key)),
			attribute.String("kind", kind),
		))
	}
}

func (w *slidingWindow) sum(nowSec int64) int {
	cutoff := nowSec - shedWindowSeconds + 1
	total := 0
	for i := 0; i < shedWindowSeconds; i++ {
		if w.epochs[i] >= cutoff {
			total += w.buckets[i]
		}
	}
	return total
}

func (w *slidingWindow) inc(nowSec int64) {
	idx := int(nowSec % shedWindowSeconds)
	if idx < 0 {
		idx += shedWindowSeconds
	}
	if w.epochs[idx] != nowSec {
		w.epochs[idx] = nowSec
		w.buckets[idx] = 0
	}
	w.buckets[idx]++
}
