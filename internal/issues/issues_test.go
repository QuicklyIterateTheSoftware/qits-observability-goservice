package issues_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

type recordedEvent struct {
	name string
	body any
}

type fakePublisher struct {
	mu     sync.Mutex
	events []recordedEvent
}

func (f *fakePublisher) Publish(_ context.Context, name string, payload any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, recordedEvent{name: name, body: payload})
	return nil
}

func (f *fakePublisher) snapshot() []recordedEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedEvent, len(f.events))
	copy(out, f.events)
	return out
}

func TestFingerprinterNormalizationAndStability(t *testing.T) {
	fp := issues.NewFingerprinter([]string{"eu.wohlben."})

	log1 := telemetry.StoredLog{
		SeverityNumber: 17,
		SeverityText:   "ERROR",
		ServiceName:    "qits-ci",
		Body:           "job 550e8400-e29b-41d4-a716-446655440000 failed after 42 ms",
		Attributes: map[string]string{
			"exception.type":       "java.lang.IllegalStateException",
			"exception.message":    "boom 12345",
			"exception.stacktrace": "java.lang.IllegalStateException: boom 12345\n\tat eu.wohlben.qits.ci.Runner$$Lambda$1/0x001.run(Unknown Source)\n\tat eu.wohlben.qits.ci.Runner.execute(Runner.java:88)\n",
		},
		ResourceAttributes: map[string]string{"service.name": "qits-ci"},
	}
	log2 := log1
	log2.Body = "job 11111111-2222-3333-4444-555555555555 failed after 999 ms"
	log2.Attributes = map[string]string{
		"exception.type":       "java.lang.IllegalStateException",
		"exception.message":    "boom 99999",
		"exception.stacktrace": "java.lang.IllegalStateException: boom 99999\n\tat eu.wohlben.qits.ci.Runner$$Lambda$9/0x009.run(Unknown Source)\n\tat eu.wohlben.qits.ci.Runner.execute(Runner.java:91)\n",
	}

	r1 := fp.Compute(log1)
	r2 := fp.Compute(log2)
	if r1.Hash == "" || r2.Hash == "" {
		t.Fatalf("expected non-empty fingerprints")
	}
	if r1.Hash != r2.Hash {
		t.Fatalf("expected identical fingerprints across lambda/number/UUID variations: %q vs %q", r1.Hash, r2.Hash)
	}
	if r1.Location != "eu.wohlben.qits.ci.Runner.execute" {
		t.Fatalf("expected location eu.wohlben.qits.ci.Runner.execute, got %q", r1.Location)
	}
}

func TestAggregatorStoreDismissAndRegressionEvents(t *testing.T) {
	ctx := context.Background()
	pool := testkit.OpenDB(t)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	pub := &fakePublisher{}
	st := issues.NewStore(pool, pub, nil)
	fp := issues.NewFingerprinter([]string{"eu.wohlben."})
	agg := issues.NewAggregator(fp, st, 1000, func() time.Time { return now }, nil)

	// Ingest two matching ERROR logs and one INFO log (ignored).
	makeErr := func(at time.Time, version, traceID string) telemetry.StoredLog {
		return telemetry.StoredLog{
			EpochNanos:       at.UnixNano(),
			SeverityNumber:   17,
			SeverityText:     "ERROR",
			Body:             "database connection failed",
			TraceID:          traceID,
			ServiceName:      "qits-ci",
			ReceivedAtMillis: at.UnixMilli(),
			Attributes: map[string]string{
				"exception.type":       "java.sql.SQLException",
				"exception.message":    "connection refused",
				"exception.stacktrace": "java.sql.SQLException: connection refused\n\tat eu.wohlben.qits.ci.Db.query(Db.java:10)\n",
			},
			ResourceAttributes: map[string]string{
				"service.name":    "qits-ci",
				"service.version": version,
			},
		}
	}
	info := telemetry.StoredLog{
		EpochNanos:         now.UnixNano(),
		SeverityNumber:     9,
		SeverityText:       "INFO",
		Body:               "normal info log",
		ServiceName:        "qits-ci",
		ReceivedAtMillis:   now.UnixMilli(),
		Attributes:         map[string]string{},
		ResourceAttributes: map[string]string{"service.name": "qits-ci"},
	}

	stamped := fp.Stamp([]telemetry.StoredLog{
		makeErr(now, "2026.0501.100000", "aaaa"),
		makeErr(now.Add(10*time.Second), "2026.0501.100000", "bbbb"),
		info,
	})
	agg.Offer(stamped)
	if n := agg.Flush(ctx); n != 1 {
		t.Fatalf("Flush 1: want 1 flushed issue, got %d", n)
	}

	// Verify 1 OPEN issue with occurrences=2 and ErrorIssueOpened event published.
	page, err := st.List(ctx, apigen.ErrorIssueStateOpen, nil, 50)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Issues) != 1 || page.Issues[0].Occurrences != 2 {
		t.Fatalf("expected 1 open issue with 2 occurrences, got %+v", page)
	}
	evs := pub.snapshot()
	if len(evs) != 1 || evs[0].name != "ErrorIssueOpened" {
		t.Fatalf("expected 1 ErrorIssueOpened event, got %+v", evs)
	}

	// Dismiss the issue (and verify idempotency).
	fpID := page.Issues[0].Fingerprint
	op1 := "operator"
	op2 := "another-operator"
	d1, err := st.Dismiss(ctx, fpID, &op1, now)
	if err != nil || d1.State != apigen.ErrorIssueStateDismissed {
		t.Fatalf("Dismiss 1: err=%v dto=%+v", err, d1)
	}
	d2, err := st.Dismiss(ctx, fpID, &op2, now)
	if err != nil || d2.DismissedBy == nil || *d2.DismissedBy != "operator" {
		t.Fatalf("Dismiss 2 idempotency failed: err=%v dto=%+v", err, d2)
	}

	// New occurrence after dismissal reopens the issue and emits ErrorIssueRegressed!
	now = now.Add(5 * time.Minute)
	agg.Offer(fp.Stamp([]telemetry.StoredLog{makeErr(now, "2026.0501.110000", "cccc")}))
	if n := agg.Flush(ctx); n != 1 {
		t.Fatalf("Flush 2: want 1 flushed issue, got %d", n)
	}

	reopened, err := st.Get(ctx, fpID, now.Add(-24*time.Hour))
	if err != nil || reopened.State != apigen.ErrorIssueStateOpen || reopened.Occurrences != 3 || reopened.Regressions != 1 {
		t.Fatalf("expected reopened issue with occurrences=3 regressions=1, got err=%v dto=%+v", err, reopened)
	}
	evs = pub.snapshot()
	if len(evs) != 2 || evs[1].name != "ErrorIssueRegressed" {
		t.Fatalf("expected ErrorIssueRegressed as 2nd event, got %+v", evs)
	}
}
