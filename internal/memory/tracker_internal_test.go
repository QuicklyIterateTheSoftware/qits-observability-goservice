package memory

import (
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/store"
)

func i64(v int64) *int64 { return &v }

func TestMergeKeepsHighestEarliestAndLatest(t *testing.T) {
	prev := Day{Peak: i64(10), WorkingSetPeak: i64(5), Limit: i64(100), limitAt: 50, firstSeen: 20, OOMKills: 2, LimitHits: 1, OOMEvents: 3}

	if got := merge(prev, Day{Peak: i64(1)}, false); *got.Peak != 1 || got.Limit != nil {
		t.Fatalf("without prev, next wins as is: %+v", got)
	}

	got := merge(prev, Day{Peak: i64(11), WorkingSetPeak: i64(6), Limit: i64(200), limitAt: 60, firstSeen: 10, OOMKills: 1, LimitHits: 4, OOMEvents: 3}, true)
	if *got.Peak != 11 || *got.WorkingSetPeak != 6 || *got.Limit != 200 || got.limitAt != 60 || got.firstSeen != 10 ||
		got.OOMKills != 2 || got.LimitHits != 4 || got.OOMEvents != 3 {
		t.Fatalf("higher/earlier/later must win: %+v", got)
	}

	got = merge(prev, Day{Peak: i64(9), WorkingSetPeak: i64(4), Limit: i64(1), limitAt: 40, firstSeen: 30}, true)
	if *got.Peak != 10 || *got.WorkingSetPeak != 5 || *got.Limit != 100 || got.firstSeen != 20 {
		t.Fatalf("lower/later/older must lose: %+v", got)
	}

	got = merge(Day{}, Day{Peak: i64(1), WorkingSetPeak: i64(2), firstSeen: 7}, true)
	if *got.Peak != 1 || *got.WorkingSetPeak != 2 || got.firstSeen != 7 {
		t.Fatalf("empty prev takes every reading: %+v", got)
	}
}

func TestMovedAndEqPtr(t *testing.T) {
	base := Day{Peak: i64(1)}
	if moved(base, Day{Peak: i64(1)}) {
		t.Fatal("equal days did not move")
	}
	for _, cur := range []Day{
		{Peak: i64(2)}, {Peak: i64(1), WorkingSetPeak: i64(1)}, {Peak: i64(1), Limit: i64(1)},
		{Peak: i64(1), firstSeen: 1}, {Peak: i64(1), OOMKills: 1}, {Peak: i64(1), LimitHits: 1}, {Peak: i64(1), OOMEvents: 1},
	} {
		if !moved(base, cur) {
			t.Errorf("%+v must count as moved", cur)
		}
	}
	if !eqPtr(nil, nil) || eqPtr(nil, i64(1)) || eqPtr(i64(1), i64(2)) {
		t.Fatal("eqPtr")
	}
}

// A failed write is requeued and folded with what arrived meanwhile.
func TestRequeueFoldsWithNewPending(t *testing.T) {
	tr := NewTracker(nil, nil, nil)
	k := Key{Service: "s", Container: "c", Day: DayOf(time.Now())}
	tr.requeue(k, Day{Peak: i64(5)})
	if p := tr.pending[k]; p == nil || *p.Peak != 5 {
		t.Fatalf("requeued into an empty slot: %+v", p)
	}
	tr.requeue(k, Day{Peak: i64(3), OOMKills: 2})
	if p := tr.pending[k]; *p.Peak != 5 || p.OOMKills != 2 {
		t.Fatalf("requeue must merge with the pending row: %+v", p)
	}
}

func TestClampDays(t *testing.T) {
	for in, want := range map[int]int{-1: DefaultDays, 0: DefaultDays, 1: 1, MaxDays: MaxDays, MaxDays + 1: MaxDays} {
		if got := clampDays(in); got != want {
			t.Errorf("clampDays(%d) = %d, want %d", in, got, want)
		}
	}
}

func TestNewerOrdersByDayThenLimitTime(t *testing.T) {
	d0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1, t2 := d0.Add(time.Hour), d0.Add(2*time.Hour)
	row := func(day time.Time, at *time.Time) store.MemoryDaily { return store.MemoryDaily{Day: day, LimitAt: at} }
	cases := []struct {
		a, b store.MemoryDaily
		want bool
	}{
		{row(d0.AddDate(0, 0, 1), nil), row(d0, &t2), true},
		{row(d0, &t2), row(d0.AddDate(0, 0, 1), nil), false},
		{row(d0, &t1), row(d0, nil), true},
		{row(d0, nil), row(d0, &t1), false},
		{row(d0, nil), row(d0, nil), false},
		{row(d0, &t2), row(d0, &t1), true},
		{row(d0, &t1), row(d0, &t2), false},
	}
	for i, c := range cases {
		if got := newer(c.a, c.b); got != c.want {
			t.Errorf("case %d: newer = %v, want %v", i, got, c.want)
		}
	}
}

func TestDaySeedingSetters(t *testing.T) {
	at := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
	d := Day{Limit: i64(1)}.LimitAt(at).FirstSeen(at)
	if !limitTime(d).Equal(at) || !firstSeenTime(d).Equal(at) {
		t.Fatalf("setters: %+v", d)
	}
	if limitTime(Day{}) != nil || firstSeenTime(Day{}) != nil {
		t.Fatal("unset times are nil")
	}
}
