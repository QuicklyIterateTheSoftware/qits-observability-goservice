package usage

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
)

const (
	// settledFor is how long a container or a difference exists before it counts: one sampler reads a moment before the other.
	settledFor = 10 * time.Minute
	// startSlack is how much later one sampler may see a container first and still have seen all of it.
	startSlack = 2 * time.Minute
	// mostNamed is how many containers the log line names.
	mostNamed = 5
)

// theirs is a container as the memory table has it.
type theirs struct {
	service               string
	peak, anon, limit     *int64
	anonAfter             *int64 // of the days that began after nodes-control had seen the container
	kills                 int64
	limitAt, first, moved time.Time // moved: a figure rose last. An idle container has one row a day and no later time
}

// comparison counts how the two samplers differ. Lower and higher are nodes-control's figures against qits-system-go's.
type comparison struct {
	both, missing, extra, stale, noFigure                                         int
	peakLower, peakHigher, anonLower, anonHigher, killsLower, killsHigher, limits int
	most                                                                          []difference
}

type difference struct {
	by   float64 // the share that differs; 2 for what is no matter of size
	text string
}

// Compare says in the log how the two samplers agree, as long as the memory
// table is qits-system-go's. Whether QITS_OBSERVABILITY_MEMORY_FROM can change
// is decided by it, so it warns when there is nothing to compare.
func (s *Store) Compare(ctx context.Context) error {
	if s.from != FromSystem {
		return nil
	}
	now := s.now().UTC()
	all, err := s.q.ListContainerUsage(ctx, store.ListContainerUsageParams{AllKinds: true})
	if err != nil {
		return err
	}
	since := memory.DayOf(now.Add(-keptFor))
	ours, began, last := map[string]store.ContainerUsage{}, now, time.Time{}
	for _, c := range all {
		if c.SeenAt.After(last) {
			last = c.SeenAt
		}
		if c.FirstSeen.Before(began) {
			began = c.FirstSeen
		}
		if c.OwnerKind == Deployment {
			ours[c.ContainerID] = c
			if day := memory.DayOf(c.FirstSeen); day.Before(since) {
				since = day
			}
		}
	}
	if last.Before(now.Add(-freshFor)) {
		s.log.WarnContext(ctx, "nothing arrives from "+FromNodes+" of what containers use, so there is nothing to compare: QITS_OBSERVABILITY_MEMORY_FROM has to stay "+FromSystem,
			"last", last)
		return nil
	}
	days, err := s.q.ListMemoryDaysSince(ctx, store.ListMemoryDaysSinceParams{Since: since})
	if err != nil {
		return err
	}
	table := theirDays(days, ours, memory.DayOf(now.Add(-keptFor)))
	if len(table) == 0 {
		s.log.WarnContext(ctx, "nothing arrives from "+FromSystem+" of what containers use, so there is nothing to compare "+FromNodes+" with")
		return nil
	}
	c := compare(ours, table, began, now)
	names := make([]string, 0, mostNamed)
	for _, d := range c.most {
		names = append(names, d.text)
	}
	s.log.InfoContext(ctx, "compared the memory of containers as "+FromNodes+" and "+FromSystem+" read it",
		"containers", c.both, "missing", c.missing, "only "+FromNodes, c.extra, "not read any more", c.stale, "without a figure", c.noFigure,
		"peak lower", c.peakLower, "peak higher", c.peakHigher, "anon lower", c.anonLower, "anon higher", c.anonHigher,
		"limit differs", c.limits, "kills lower", c.killsLower, "kills higher", c.killsHigher, "most", strings.Join(names, "; "))
	return nil
}

// theirDays folds the table's days by container, each over the time that nodes-control has of it. One that nodes-control does not have
// counts from the day before on.
func theirDays(days []store.MemoryDaily, ours map[string]store.ContainerUsage, since time.Time) map[string]*theirs {
	out := map[string]*theirs{}
	for _, d := range days {
		o, known := ours[d.ContainerID]
		first := since
		if known {
			first = memory.DayOf(o.FirstSeen)
		}
		if d.Day.Before(first) {
			continue
		}
		t := out[d.ContainerID]
		if t == nil {
			t = &theirs{}
			out[d.ContainerID] = t
		}
		t.service, t.kills = d.ServiceName, max(t.kills, d.OomKills)
		t.peak, t.anon = higher(t.peak, d.PeakBytes), higher(t.anon, d.WsPeakBytes)
		if known && d.Day.After(first) {
			t.anonAfter = higher(t.anonAfter, d.WsPeakBytes)
		}
		if d.LimitBytes != nil && d.LimitAt != nil && d.LimitAt.After(t.limitAt) {
			t.limit, t.limitAt = d.LimitBytes, *d.LimitAt
		}
		if d.FirstSeen != nil && (t.first.IsZero() || d.FirstSeen.Before(t.first)) {
			t.first = *d.FirstSeen
		}
		if d.UpdatedAt.After(t.moved) {
			t.moved = d.UpdatedAt
		}
	}
	return out
}

// compare looks at both directions. began is when nodes-control measured first at all: what ended before is nobody's fault.
func compare(ours map[string]store.ContainerUsage, table map[string]*theirs, began, now time.Time) comparison {
	var c comparison
	settled := now.Add(-settledFor)
	note := func(count *int, by float64, format string, args ...any) {
		*count++
		c.most = append(c.most, difference{by, fmt.Sprintf(format, args...)})
	}
	for id, t := range table {
		o, known := ours[id]
		if !known {
			// Its row here lives for a day after its end, and the table's has yesterday's from midnight on.
			if t.moved.After(now.Add(-keptFor+settledFor)) && t.moved.After(began.Add(settledFor)) && t.first.Before(settled) {
				note(&c.missing, 2, "%s %.12s is missing", t.service, id)
			}
			continue
		}
		c.both++
		name := o.OwnerID + " " + o.Name
		if t.moved.After(o.SeenAt.Add(settledFor)) {
			note(&c.stale, 2, "%s is not read any more since %s", name, o.SeenAt.Format(time.RFC3339))
		}
		if o.UsageBytes == nil || o.AnonPeakBytes == nil && t.anon != nil || o.PeakBytes == nil && t.peak != nil {
			note(&c.noFigure, 2, "%s has no figure", name)
		}
		size := func(what string, o, lower, higher *int64, less, more *int) {
			if o == nil {
				return
			}
			if lower != nil && *o < *lower-max(1<<20, *lower/50) {
				note(less, float64(*lower-*o)/float64(*lower), "%s %s %d, not %d", name, what, *o, *lower)
			}
			if higher != nil && *o > *higher+max(1<<20, *higher/50) {
				note(more, float64(*o-*higher)/float64(*o), "%s %s %d, not %d", name, what, *o, *higher)
			}
		}
		size("peak", o.PeakBytes, t.peak, t.peak, &c.peakLower, &c.peakHigher)
		// The highest reading is only comparable for time that both have: the table's first day may have begun before nodes-control did, and the other way round.
		lower, higher := t.anonAfter, (*int64)(nil)
		if !o.FirstSeen.After(t.first.Add(startSlack)) {
			lower = t.anon
		}
		if !t.first.After(o.FirstSeen.Add(startSlack)) {
			higher = t.anon
		}
		size("anon", o.AnonPeakBytes, lower, higher, &c.anonLower, &c.anonHigher)
		if (o.LimitBytes == nil) != (t.limit == nil) || o.LimitBytes != nil && *o.LimitBytes != *t.limit {
			note(&c.limits, 2, "%s has the limit %s, not %s", name, limitText(o.LimitBytes), limitText(t.limit))
		}
		switch {
		case o.OomKills < t.kills:
			note(&c.killsLower, 2, "%s %d kills, not %d", name, o.OomKills, t.kills)
		case o.OomKills > t.kills:
			note(&c.killsHigher, 2, "%s %d kills, not %d", name, o.OomKills, t.kills)
		}
	}
	for id, o := range ours {
		if table[id] == nil && o.FirstSeen.Before(settled) {
			note(&c.extra, 2, "%s %s is only at %s", o.OwnerID, o.Name, FromNodes)
		}
	}
	slices.SortFunc(c.most, func(a, b difference) int { return cmp.Or(cmp.Compare(b.by, a.by), strings.Compare(a.text, b.text)) })
	c.most = c.most[:min(len(c.most), mostNamed)]
	return c
}

func limitText(v *int64) string {
	if v == nil {
		return "none"
	}
	return fmt.Sprint(*v)
}
