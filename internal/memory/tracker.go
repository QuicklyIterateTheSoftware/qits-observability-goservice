// Package memory keeps the daily memory table (qits-3830): per service,
// deployed version and container, the day's highest container.memory.peak,
// the day's highest container.memory.anon (the working set, qits-3831), the
// limit in force, the day's highest reading of the memory.events counters
// (oom_kill, max, oom) and when the row's first reading was taken, for as
// long as the retention says (35 days by default, at least the ten a limit is
// judged on). The telemetry ring keeps minutes; this table survives a restart
// and keeps days.
//
// The working set is what a memory limit is judged on: memory.peak is a
// high-water mark that includes the page cache, which fills any limit and is
// reclaimed at it, so it reaches the limit on every service that reads files.
//
// Only container.memory.* points whose resource carries container.id are
// taken: qits-system-go's sampler reads every service container's cgroup and
// stamps it, so one reading per container counts once. A service's own
// self-report (golib telemetry) carries none and is left to the ring. A
// workspace's points are never taken: memory limits are set from this table,
// and every project reads it.
package memory

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// The series the table is folded from, and the resource attribute that names
// the container (OpenTelemetry's container.id).
const (
	PeakMetric           = "container.memory.peak"
	AnonMetric           = "container.memory.anon"
	LimitMetric          = "container.memory.limit"
	EventsMetric         = "container.memory.events"
	EventAttribute       = "event"
	ContainerIDAttribute = "container.id"
	VersionAttribute     = "service.version"
)

// DefaultRetention is how long a day is kept unless configured otherwise.
const DefaultRetention = 35 * 24 * time.Hour

// Key names one row: a container of a service version on a UTC day.
type Key struct {
	Service   string
	Version   string
	Container string
	Day       time.Time
}

// Day is what one row holds.
type Day struct {
	Peak           *int64
	WorkingSetPeak *int64 // highest container.memory.anon
	Limit          *int64
	OOMKills       int64
	LimitHits      int64
	OOMEvents      int64

	limitAt   int64 // epoch nanos of the limit reading, so the latest wins
	firstSeen int64 // epoch nanos of the earliest reading; 0: none
}

// Tracker accumulates the points of the memory series between flushes and
// writes only the rows whose values moved.
type Tracker struct {
	q   *store.Queries
	now func() time.Time
	log *slog.Logger

	mu      sync.Mutex
	pending map[Key]*Day
	written map[Key]Day
}

// NewTracker builds a Tracker writing to pool. now defaults to time.Now.
func NewTracker(pool *db.Pool, now func() time.Time, log *slog.Logger) *Tracker {
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	return &Tracker{q: store.New(pool), now: now, log: log, pending: map[Key]*Day{}, written: map[Key]Day{}}
}

// Offer folds the memory points among points into the pending rows.
func (t *Tracker) Offer(points []telemetry.MetricPoint) {
	if t == nil || len(points) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, pt := range points {
		if pt.Name != PeakMetric && pt.Name != AnonMetric && pt.Name != LimitMetric && pt.Name != EventsMetric {
			continue
		}
		container := pt.ResourceAttributes[ContainerIDAttribute]
		if pt.ServiceName == "" || container == "" || telemetry.IsWorkspaceRecord(pt.ResourceAttributes) || math.IsNaN(pt.Value) || pt.Value < 0 {
			continue
		}
		at := pt.EpochNanos
		if at <= 0 {
			at = pt.ReceivedAtMillis * int64(time.Millisecond)
		}
		k := Key{
			Service:   pt.ServiceName,
			Version:   pt.ResourceAttributes[VersionAttribute],
			Container: container,
			Day:       DayOf(time.Unix(0, at)),
		}
		d := t.pending[k]
		if d == nil {
			d = &Day{}
			t.pending[k] = d
		}
		if d.firstSeen == 0 || at < d.firstSeen {
			d.firstSeen = at
		}
		v := int64(pt.Value)
		switch pt.Name {
		case PeakMetric:
			if d.Peak == nil || v > *d.Peak {
				d.Peak = &v
			}
		case AnonMetric:
			if d.WorkingSetPeak == nil || v > *d.WorkingSetPeak {
				d.WorkingSetPeak = &v
			}
		case LimitMetric:
			if d.Limit == nil || at >= d.limitAt {
				d.Limit, d.limitAt = &v, at
			}
		case EventsMetric:
			switch pt.Attributes[EventAttribute] {
			case "oom_kill":
				d.OOMKills = max(d.OOMKills, v)
			case "max":
				d.LimitHits = max(d.LimitHits, v)
			case "oom":
				d.OOMEvents = max(d.OOMEvents, v)
			}
		}
	}
}

// Flush writes every pending row that moved past what was last written and
// returns how many it wrote. A row that fails stays pending for the next.
func (t *Tracker) Flush(ctx context.Context) int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	batch := t.pending
	t.pending = map[Key]*Day{}
	t.mu.Unlock()

	wrote := 0
	now := t.now().UTC()
	for k, d := range batch {
		prev, seen := t.written[k]
		merged := merge(prev, *d, seen)
		if seen && !moved(prev, merged) {
			continue
		}
		err := t.q.UpsertMemoryDay(ctx, store.UpsertMemoryDayParams{
			ServiceName: k.Service,
			Version:     k.Version,
			ContainerID: k.Container,
			Day:         k.Day,
			PeakBytes:   merged.Peak,
			LimitBytes:  merged.Limit,
			LimitAt:     limitTime(merged),
			OomKills:    merged.OOMKills,
			LimitHits:   merged.LimitHits,
			OomEvents:   merged.OOMEvents,
			UpdatedAt:   now,
			WsPeakBytes: merged.WorkingSetPeak,
			FirstSeen:   firstSeenTime(merged),
		})
		if err != nil {
			t.log.Warn("memory day write failed", "service", k.Service, "error", err)
			t.requeue(k, *d)
			continue
		}
		t.written[k] = merged
		wrote++
	}
	// Only today's and yesterday's rows still move; forget the rest.
	cutoff := DayOf(now).AddDate(0, 0, -1)
	for k := range t.written {
		if k.Day.Before(cutoff) {
			delete(t.written, k)
		}
	}
	return wrote
}

func (t *Tracker) requeue(k Key, d Day) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if cur := t.pending[k]; cur != nil {
		m := merge(d, *cur, true)
		t.pending[k] = &m
		return
	}
	t.pending[k] = &d
}

// Prune deletes the days older than retention and returns how many rows went.
func (t *Tracker) Prune(ctx context.Context, retention time.Duration) (int64, error) {
	if retention <= 0 {
		retention = DefaultRetention
	}
	before := DayOf(t.now().UTC().Add(-retention))
	return t.q.DeleteMemoryDaysBefore(ctx, before)
}

// Clear deletes every row and forgets what was pending (tests).
func (t *Tracker) Clear(ctx context.Context) error {
	t.mu.Lock()
	t.pending = map[Key]*Day{}
	t.written = map[Key]Day{}
	t.mu.Unlock()
	return t.q.ClearMemoryDays(ctx)
}

// LimitAt sets when d's limit was read (seeding).
func (d Day) LimitAt(at time.Time) Day {
	d.limitAt = at.UnixNano()
	return d
}

// FirstSeen sets when d's first reading was taken (seeding).
func (d Day) FirstSeen(at time.Time) Day {
	d.firstSeen = at.UnixNano()
	return d
}

func firstSeenTime(d Day) *time.Time {
	if d.firstSeen == 0 {
		return nil
	}
	at := time.Unix(0, d.firstSeen).UTC()
	return &at
}

func limitTime(d Day) *time.Time {
	if d.Limit == nil {
		return nil
	}
	at := time.Unix(0, d.limitAt).UTC()
	return &at
}

// Put writes one row as it is, for seeding (tests and provider states).
func (t *Tracker) Put(ctx context.Context, k Key, d Day) error {
	return t.q.UpsertMemoryDay(ctx, store.UpsertMemoryDayParams{
		ServiceName: k.Service, Version: k.Version, ContainerID: k.Container, Day: DayOf(k.Day),
		PeakBytes: d.Peak, LimitBytes: d.Limit, LimitAt: limitTime(d), OomKills: d.OOMKills, LimitHits: d.LimitHits,
		OomEvents: d.OOMEvents, UpdatedAt: t.now().UTC(), WsPeakBytes: d.WorkingSetPeak, FirstSeen: firstSeenTime(d),
	})
}

// DayOf is the UTC day t falls on, at midnight.
func DayOf(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
}

// merge folds next over prev: the peaks and counters only grow, the limit is
// the later one, the first sighting the earlier one.
func merge(prev, next Day, havePrev bool) Day {
	if !havePrev {
		return next
	}
	out := prev
	if next.Peak != nil && (out.Peak == nil || *next.Peak > *out.Peak) {
		out.Peak = next.Peak
	}
	if next.WorkingSetPeak != nil && (out.WorkingSetPeak == nil || *next.WorkingSetPeak > *out.WorkingSetPeak) {
		out.WorkingSetPeak = next.WorkingSetPeak
	}
	if next.firstSeen != 0 && (out.firstSeen == 0 || next.firstSeen < out.firstSeen) {
		out.firstSeen = next.firstSeen
	}
	if next.Limit != nil && next.limitAt >= out.limitAt {
		out.Limit, out.limitAt = next.Limit, next.limitAt
	}
	out.OOMKills = max(out.OOMKills, next.OOMKills)
	out.LimitHits = max(out.LimitHits, next.LimitHits)
	out.OOMEvents = max(out.OOMEvents, next.OOMEvents)
	return out
}

func moved(prev, cur Day) bool {
	return !eqPtr(prev.Peak, cur.Peak) || !eqPtr(prev.WorkingSetPeak, cur.WorkingSetPeak) ||
		!eqPtr(prev.Limit, cur.Limit) || prev.firstSeen != cur.firstSeen ||
		prev.OOMKills != cur.OOMKills || prev.LimitHits != cur.LimitHits || prev.OOMEvents != cur.OOMEvents
}

func eqPtr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
