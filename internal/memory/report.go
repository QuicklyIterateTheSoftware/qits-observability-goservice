package memory

import (
	"context"
	"sort"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/store"
)

// DefaultDays and MaxDays bound the window a report covers.
const (
	DefaultDays = 10
	MaxDays     = 35
)

const dayLayout = "2006-01-02"

// Report is the answer of getMemoryReport: per service, the limit in force,
// the peak, the working-set peak and the OOM kills and limit hits over the
// last Days days.
type Report struct {
	Days     int             `json:"days"`
	From     string          `json:"from"`
	Until    string          `json:"until"`
	Services []ServiceMemory `json:"services"`
}

// Totals are what a service, a version or a day sums to. A counter is the
// rise of a container's cumulative memory.events reading, so a container
// that lives over midnight is not counted twice. WorkingSetPeakBytes is the
// highest container.memory.anon (qits-3831), the figure a limit is judged
// on; PeakBytes (memory.peak) includes the page cache.
type Totals struct {
	PeakBytes           *int64 `json:"peakBytes"`
	WorkingSetPeakBytes *int64 `json:"workingSetPeakBytes"`
	LimitBytes          *int64 `json:"limitBytes"`
	OOMKills            int64  `json:"oomKills"`
	LimitHits           int64  `json:"limitHits"`
	OOMEvents           int64  `json:"oomEvents"`
}

// ServiceMemory is one service of a Report.
type ServiceMemory struct {
	Service string `json:"service"`
	Totals
	PeakDay  *string         `json:"peakDay"`
	Versions []VersionMemory `json:"versions"`
	Daily    []DayMemory     `json:"daily"`
}

// VersionMemory is one deployed version of a service. FirstSeenAt is the
// earliest reading of the version within the window (RFC 3339, UTC); null
// when the rows of its first day predate qits-3831 and hold no sighting.
type VersionMemory struct {
	Version string `json:"version"`
	Totals
	FirstDay    string  `json:"firstDay"`
	LastDay     string  `json:"lastDay"`
	FirstSeenAt *string `json:"firstSeenAt"`
}

// DayMemory is one day of a service.
type DayMemory struct {
	Day string `json:"day"`
	Totals
}

// Report reads the last days days up to today (UTC), for service alone when
// it is not empty. days outside 1..MaxDays is DefaultDays or MaxDays.
func (t *Tracker) Report(ctx context.Context, days int, service string) (Report, error) {
	days = clampDays(days)
	until := DayOf(t.now())
	from := until.AddDate(0, 0, -(days - 1))
	var svc *string
	if service != "" {
		svc = &service
	}
	// The day before the window holds each container's reading to count from.
	rows, err := t.q.ListMemoryDaysSince(ctx, store.ListMemoryDaysSinceParams{Since: from.AddDate(0, 0, -1), Service: svc})
	if err != nil {
		return Report{}, err
	}
	return Build(rows, days, from, until), nil
}

func clampDays(days int) int {
	switch {
	case days <= 0:
		return DefaultDays
	case days > MaxDays:
		return MaxDays
	}
	return days
}

type counted struct {
	row                            store.MemoryDaily
	oomKills, limitHits, oomEvents int64
}

// Build folds rows (ordered by service, container and day, as
// ListMemoryDaysSince returns them) into a Report of the days from..until.
func Build(rows []store.MemoryDaily, days int, from, until time.Time) Report {
	rep := Report{Days: days, From: from.Format(dayLayout), Until: until.Format(dayLayout), Services: []ServiceMemory{}}

	// Each row's counters become the rise over the same container's
	// previous row; the day before the window only serves as that base.
	byService := map[string][]counted{}
	type ckey struct{ service, version, container string }
	last := map[ckey]store.MemoryDaily{}
	for _, r := range rows {
		k := ckey{r.ServiceName, r.Version, r.ContainerID}
		c := counted{row: r, oomKills: r.OomKills, limitHits: r.LimitHits, oomEvents: r.OomEvents}
		if prev, ok := last[k]; ok {
			c.oomKills = rise(r.OomKills, prev.OomKills)
			c.limitHits = rise(r.LimitHits, prev.LimitHits)
			c.oomEvents = rise(r.OomEvents, prev.OomEvents)
		}
		last[k] = r
		d := DayOf(r.Day)
		if d.Before(from) || d.After(until) {
			continue
		}
		byService[r.ServiceName] = append(byService[r.ServiceName], c)
	}

	names := make([]string, 0, len(byService))
	for n := range byService {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		rep.Services = append(rep.Services, serviceOf(n, byService[n]))
	}
	return rep
}

func serviceOf(name string, cs []counted) ServiceMemory {
	sm := ServiceMemory{Service: name, Versions: []VersionMemory{}, Daily: []DayMemory{}}
	versions := map[string]*VersionMemory{}
	daily := map[string]*DayMemory{}
	firstSeen := map[string]*time.Time{}
	var latest *store.MemoryDaily
	for i := range cs {
		c := cs[i]
		day := DayOf(c.row.Day).Format(dayLayout)

		if p := c.row.PeakBytes; p != nil {
			if sm.PeakBytes == nil || *p > *sm.PeakBytes || (*p == *sm.PeakBytes && day < *sm.PeakDay) {
				d := day
				sm.PeakDay = &d
			}
		}
		add(&sm.Totals, c)

		v := versions[c.row.Version]
		if v == nil {
			v = &VersionMemory{Version: c.row.Version, FirstDay: day, LastDay: day}
			versions[c.row.Version] = v
		}
		add(&v.Totals, c)
		v.FirstDay, v.LastDay = minStr(v.FirstDay, day), maxStr(v.LastDay, day)
		if fs := c.row.FirstSeen; fs != nil && (firstSeen[c.row.Version] == nil || fs.Before(*firstSeen[c.row.Version])) {
			firstSeen[c.row.Version] = fs
		}
		if c.row.LimitBytes != nil && day >= v.LastDay {
			v.LimitBytes = c.row.LimitBytes
		}

		dm := daily[day]
		if dm == nil {
			dm = &DayMemory{Day: day}
			daily[day] = dm
		}
		add(&dm.Totals, c)
		if c.row.LimitBytes != nil {
			dm.LimitBytes = c.row.LimitBytes
		}

		if c.row.LimitBytes != nil && (latest == nil || newer(c.row, *latest)) {
			r := c.row
			latest = &r
		}
	}
	if latest != nil {
		sm.LimitBytes = latest.LimitBytes
	}
	for name, v := range versions {
		// A sighting later than the version's first day means its earlier
		// rows predate the column: the true first reading is unknown.
		if fs := firstSeen[name]; fs != nil && DayOf(*fs).Format(dayLayout) == v.FirstDay {
			at := fs.UTC().Format(time.RFC3339)
			v.FirstSeenAt = &at
		}
		sm.Versions = append(sm.Versions, *v)
	}
	sort.Slice(sm.Versions, func(i, j int) bool {
		a, b := sm.Versions[i], sm.Versions[j]
		if a.LastDay != b.LastDay {
			return a.LastDay > b.LastDay
		}
		return a.Version > b.Version
	})
	for _, d := range daily {
		sm.Daily = append(sm.Daily, *d)
	}
	sort.Slice(sm.Daily, func(i, j int) bool { return sm.Daily[i].Day < sm.Daily[j].Day })
	return sm
}

// add folds one counted row into t: the highest peaks, the summed counters.
func add(t *Totals, c counted) {
	if c.row.PeakBytes != nil && (t.PeakBytes == nil || *c.row.PeakBytes > *t.PeakBytes) {
		p := *c.row.PeakBytes
		t.PeakBytes = &p
	}
	if c.row.WsPeakBytes != nil && (t.WorkingSetPeakBytes == nil || *c.row.WsPeakBytes > *t.WorkingSetPeakBytes) {
		p := *c.row.WsPeakBytes
		t.WorkingSetPeakBytes = &p
	}
	t.OOMKills += c.oomKills
	t.LimitHits += c.limitHits
	t.OOMEvents += c.oomEvents
}

// newer orders rows by day, then by when their limit was read.
func newer(a, b store.MemoryDaily) bool {
	if !a.Day.Equal(b.Day) {
		return a.Day.After(b.Day)
	}
	if a.LimitAt == nil || b.LimitAt == nil {
		return b.LimitAt == nil && a.LimitAt != nil
	}
	return a.LimitAt.After(*b.LimitAt)
}

// rise is a cumulative counter's growth; a lower reading is a reset.
func rise(cur, prev int64) int64 {
	if cur < prev {
		return cur
	}
	return cur - prev
}

func minStr(a, b string) string {
	if b < a {
		return b
	}
	return a
}

func maxStr(a, b string) string {
	if b > a {
		return b
	}
	return a
}
