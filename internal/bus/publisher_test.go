package bus_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-observability-goservice/internal/bus"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "svc", nil }

// announced is one PUT the bus made to qits-events.
type announced struct {
	ID         string
	Name       string
	OccurredAt time.Time
	Payload    map[string]any
	Raw        string
}

// fakeEvents is qits-events answering every PUT with 201 and recording it.
type fakeEvents struct {
	mu   sync.Mutex
	puts []announced
	srv  *httptest.Server
}

func newFakeEvents(t *testing.T) *fakeEvents {
	f := &fakeEvents{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || !strings.HasPrefix(r.URL.Path, "/events/api/events/") {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var env struct {
			Name       string `json:"name"`
			OccurredAt string `json:"occurredAt"`
			Payload    string `json:"payload"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			t.Errorf("PUT body is no envelope: %v", err)
		}
		a := announced{ID: strings.TrimPrefix(r.URL.Path, "/events/api/events/"), Name: env.Name, Raw: env.Payload}
		a.OccurredAt, _ = time.Parse(time.RFC3339Nano, env.OccurredAt)
		_ = json.Unmarshal([]byte(env.Payload), &a.Payload)
		f.mu.Lock()
		f.puts = append(f.puts, a)
		f.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeEvents) take() []announced {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.puts
	f.puts = nil
	return out
}

func newPublisher(t *testing.T, f *fakeEvents) *bus.Publisher {
	t.Helper()
	b, err := eventstream.New(eventstream.Options{
		EventsURL:   f.srv.URL,
		Tokens:      staticTokens{},
		DB:          testkit.OpenDB(t),
		Publisher:   "qits-observability-goservice",
		Environment: "dev",
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	p := &bus.Publisher{}
	p.SetBus(b)
	return p
}

func TestPublisherWithoutBusIsNoOp(t *testing.T) {
	var p bus.Publisher
	if err := p.Publish(context.Background(), "ErrorIssueOpened", map[string]string{"a": "b"}); err != nil {
		t.Fatal(err)
	}
}

// An event nobody declared a Keep for is refused, not published.
func TestPublisherRefusesAnEventWithoutKeep(t *testing.T) {
	f := newFakeEvents(t)
	p := newPublisher(t, f)
	if err := p.Publish(context.Background(), "Undeclared", map[string]string{}); err == nil {
		t.Fatal("an event without a Keep must fail")
	}
	if puts := f.take(); len(puts) != 0 {
		t.Fatalf("puts = %d", len(puts))
	}
}

// A payload the bus cannot encode is the publisher's error, not a silent drop.
func TestPublisherReportsUnencodablePayload(t *testing.T) {
	p := newPublisher(t, newFakeEvents(t))
	if err := p.Publish(context.Background(), "RuleStateChanged", map[string]any{"c": make(chan int)}); err == nil {
		t.Fatal("an unencodable payload must fail")
	}
}

// A payload without eventId/occurredAt (or with a non-UUID eventId) is still
// published, the bus choosing its id and time.
func TestPublisherWithoutStampsLetsBusChoose(t *testing.T) {
	f := newFakeEvents(t)
	p := newPublisher(t, f)
	before := time.Now().Add(-time.Second)
	for _, payload := range []any{
		map[string]string{"k": "v"},
		map[string]string{"eventId": "not-a-uuid", "occurredAt": "yesterday"},
		map[string]string{"eventId": "not-a-uuid"},
	} {
		if err := p.Publish(context.Background(), "RuleStateChanged", payload); err != nil {
			t.Fatal(err)
		}
	}
	puts := f.take()
	if len(puts) != 3 {
		t.Fatalf("puts = %d", len(puts))
	}
	for _, a := range puts {
		if a.ID == "" || a.ID == "not-a-uuid" || a.OccurredAt.Before(before) {
			t.Fatalf("bus-chosen stamps expected: %+v", a)
		}
	}
}

var t0 = time.Date(2026, 11, 26, 9, 0, 0, 123456000, time.UTC)

func ptr(s string) *string { return &s }

func delta(fingerprint string, at time.Time, version string, traceID *string, n int64) issues.Delta {
	return issues.Delta{
		Fingerprint:      fingerprint,
		ServiceName:      "qits-announced",
		ExceptionType:    ptr("java.lang.IllegalStateException"),
		Location:         ptr("eu.wohlben.Announced.run"),
		Message:          "announced failed: widget <n>",
		SampleMessage:    ptr("announced failed: widget 42"),
		SampleStacktrace: ptr("java.lang.IllegalStateException: announced failed\n\tat eu.wohlben.Announced.run"),
		SampleTraceID:    traceID,
		FirstSeen:        at,
		LastSeen:         at.Add(time.Second),
		FirstVersion:     ptr(version),
		LastVersion:      ptr(version),
		Occurrences:      n,
		Hourly:           map[time.Time]int64{issues.HourOf(at): n},
	}
}

// Port of ErrorIssueAnnouncerTest: ErrorIssueOpened / ErrorIssueRegressed on
// the wire, through the real eventstream bus against a fake qits-events.
func TestErrorIssueAnnouncements(t *testing.T) {
	ctx := context.Background()
	f := newFakeEvents(t)
	store := issues.NewStore(testkit.OpenDB(t), newPublisher(t, f), nil)

	t.Run("an inserted issue is announced opened once", func(t *testing.T) {
		fp := "a0000000000000000000000000000001"
		if _, err := store.Apply(ctx, []issues.Delta{delta(fp, t0, "2026.1126.1", ptr("4bf92f3577b34da6a3ce929d0e0e4736"), 3)}, t0); err != nil {
			t.Fatal(err)
		}
		puts := f.take()
		if len(puts) != 1 || puts[0].Name != "ErrorIssueOpened" {
			t.Fatalf("one fingerprint inserted, one event: %+v", puts)
		}
		a := puts[0]
		if !a.OccurredAt.Equal(t0) {
			t.Fatalf("occurredAt = %v, want first_seen %v", a.OccurredAt, t0)
		}
		if a.ID != a.Payload["eventId"] {
			t.Fatalf("envelope id %s != payload eventId %v", a.ID, a.Payload["eventId"])
		}
		for k, want := range map[string]string{
			"fingerprint":    fp,
			"serviceName":    "qits-announced",
			"serviceVersion": "2026.1126.1",
			"exceptionType":  "java.lang.IllegalStateException",
			"location":       "eu.wohlben.Announced.run",
			"message":        "announced failed: widget <n>",
			"traceId":        "4bf92f3577b34da6a3ce929d0e0e4736",
		} {
			if a.Payload[k] != want {
				t.Errorf("%s = %v, want %q", k, a.Payload[k], want)
			}
		}
		if strings.Contains(a.Raw, "\tat ") || strings.Contains(a.Raw, "\\tat ") {
			t.Fatalf("no stack trace on the wire: %s", a.Raw)
		}
	})

	t.Run("a count increase on an open issue publishes nothing", func(t *testing.T) {
		fp := "a0000000000000000000000000000002"
		if _, err := store.Apply(ctx, []issues.Delta{delta(fp, t0, "2026.1126.1", nil, 1)}, t0); err != nil {
			t.Fatal(err)
		}
		f.take()
		if _, err := store.Apply(ctx, []issues.Delta{delta(fp, t0.Add(time.Minute), "2026.1126.1", nil, 4)}, t0); err != nil {
			t.Fatal(err)
		}
		d, err := store.Get(ctx, fp, t0.Add(-time.Hour))
		if err != nil || d.Occurrences != 5 {
			t.Fatalf("the row moved: %+v %v", d, err)
		}
		if puts := f.take(); len(puts) != 0 {
			t.Fatalf("and nothing was announced: %+v", puts)
		}
	})

	t.Run("a dismissed issue seen again is announced regressed once", func(t *testing.T) {
		fp := "a0000000000000000000000000000003"
		if _, err := store.Apply(ctx, []issues.Delta{delta(fp, t0, "2026.1126.1", nil, 2)}, t0); err != nil {
			t.Fatal(err)
		}
		dismissed, err := store.Dismiss(ctx, fp, ptr("operator"), t0.Add(30*time.Second))
		if err != nil || dismissed.DismissedAt == nil {
			t.Fatalf("dismiss: %+v %v", dismissed, err)
		}
		f.take()

		again := t0.Add(2 * time.Minute)
		if _, err := store.Apply(ctx, []issues.Delta{delta(fp, again, "2026.1126.2", nil, 1)}, again); err != nil {
			t.Fatal(err)
		}
		puts := f.take()
		if len(puts) != 1 || puts[0].Name != "ErrorIssueRegressed" {
			t.Fatalf("one regression, one event: %+v", puts)
		}
		a := puts[0]
		if !a.OccurredAt.Equal(again) {
			t.Fatalf("occurredAt = %v, want the regressing occurrence's %v", a.OccurredAt, again)
		}
		at, _ := time.Parse(time.RFC3339Nano, a.Payload["dismissedAt"].(string))
		if a.Payload["fingerprint"] != fp || a.Payload["serviceVersion"] != "2026.1126.2" ||
			!at.Equal(*dismissed.DismissedAt) || a.Payload["regressions"] != 1.0 || a.Payload["occurrences"] != 3.0 {
			t.Fatalf("payload = %v", a.Payload)
		}
		if _, ok := a.Payload["traceId"]; ok {
			t.Fatalf("the occurrence carried no trace id: %v", a.Payload)
		}

		// Seen again while OPEN: a count increase, nothing more.
		if _, err := store.Apply(ctx, []issues.Delta{delta(fp, again.Add(time.Minute), "2026.1126.2", nil, 1)}, again); err != nil {
			t.Fatal(err)
		}
		if puts := f.take(); len(puts) != 0 {
			t.Fatalf("nothing more: %+v", puts)
		}
	})
}

// Port of RuleStateAnnouncerTest's wire side: a rule appearing on a release is
// one RuleStateChanged, stamped with the transition's time.
func TestRuleStateChangedAnnouncement(t *testing.T) {
	ctx := context.Background()
	f := newFakeEvents(t)
	at := time.Date(2026, 12, 10, 10, 15, 30, 123456000, time.UTC)
	svc := rules.NewService(rules.NewStore(testkit.OpenDB(t)), nil, decl{
		"2026.1210.1|.config/qits/observability.yml": {Text: rulesYAML},
	}, nil, newPublisher(t, f), "", 0, func() time.Time { return at }, nil)
	l := bus.Listeners(bus.Deps{Rules: svc})[0]
	if err := l.Handle(ctx, nil, frame("2026.1210.1")); err != nil {
		t.Fatal(err)
	}
	puts := f.take()
	if len(puts) != 1 || puts[0].Name != "RuleStateChanged" {
		t.Fatalf("puts = %+v", puts)
	}
	a := puts[0]
	if !a.OccurredAt.Equal(at) || a.ID != a.Payload["eventId"] {
		t.Fatalf("stamps: %+v", a)
	}
	if _, ok := a.Payload["from"]; ok {
		t.Fatalf("an appearing rule has no from: %v", a.Payload)
	}
	if a.Payload["to"] != "NO_DATA" || a.Payload["cause"] != "APPEARED" || a.Payload["repositoryId"] != "repo-1" ||
		a.Payload["projectId"] != "qits" || a.Payload["repoName"] != "qits-system-goservice" ||
		a.Payload["ruleId"] != "target-disk-free-bytes" || a.Payload["description"] != "free disk bytes" ||
		a.Payload["version"] != "2026.1210.1" {
		t.Fatalf("payload = %v", a.Payload)
	}
}

type failingDecl struct{ err error }

func (f failingDecl) Read(context.Context, string, string, string, string) (*peers.Blob, error) {
	return nil, f.err
}

func TestReleaseListenerEdges(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// No rules service: settled.
	if err := bus.Listeners(bus.Deps{})[0].Handle(ctx, nil, frame("1")); err != nil {
		t.Fatal(err)
	}

	pool := testkit.OpenDB(t)
	mk := func(err error) eventstream.Listener {
		svc := rules.NewService(rules.NewStore(pool), nil, failingDecl{err}, nil, nil, "", 0, nil, log)
		return bus.Listeners(bus.Deps{Rules: svc, Log: log})[0]
	}

	// A malformed payload is settled rather than blocking the catch-up.
	bad := eventstream.Frame{ID: "e-bad", Name: "SoftwareRelease", Payload: `{`}
	if err := mk(nil).Handle(ctx, nil, bad); err != nil {
		t.Fatalf("malformed: %v", err)
	}
	if err := bus.Listeners(bus.Deps{Rules: rules.NewService(rules.NewStore(pool), nil, nil, nil, nil, "", 0, nil, log)})[0].Handle(ctx, nil, bad); err != nil {
		t.Fatalf("malformed without a logger: %v", err)
	}

	// A non-retryable githost answer is settled; a retryable one is retried.
	if err := mk(&peers.ReadError{Msg: "400", Retryable: false}).Handle(ctx, nil, frame("2026.1220.1")); err != nil {
		t.Fatalf("non-retryable: %v", err)
	}
	nolog := rules.NewService(rules.NewStore(pool), nil, failingDecl{&peers.ReadError{Msg: "400"}}, nil, nil, "", 0, nil, log)
	if err := bus.Listeners(bus.Deps{Rules: nolog})[0].Handle(ctx, nil, frame("2026.1220.2")); err != nil {
		t.Fatalf("non-retryable without a logger: %v", err)
	}
	if err := mk(&peers.ReadError{Msg: "503", Retryable: true}).Handle(ctx, nil, frame("2026.1220.3")); err == nil {
		t.Fatal("a retryable read must be retried")
	}
	other := errors.New("db down")
	if err := mk(other).Handle(ctx, nil, frame("2026.1220.4")); !errors.Is(err, other) {
		t.Fatalf("other errors propagate: %v", err)
	}
}

func TestCertificateListener(t *testing.T) {
	if n := len(bus.Listeners(bus.Deps{})); n != 2 {
		t.Fatalf("no certificate holder, no certificate consumer: %d listeners", n)
	}
	holder, err := tlscert.New(tlscert.Options{
		URL:               "https://certificates.qits.example.test/certificates/api/public-certificate",
		Tokens:            staticTokens{},
		ServedHosts:       []string{"observability.qits.example.test"},
		StartWithoutFiles: true,
		Log:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	list := bus.Listeners(bus.Deps{Certificate: holder})
	if len(list) != 3 {
		t.Fatalf("listeners = %d", len(list))
	}
	l := list[2]
	if l.ConsumerID != bus.ConsumerCertificates || len(l.Names) != 2 ||
		l.Names[0] != tlscert.EventIssued || l.Names[1] != tlscert.EventExpiring {
		t.Fatalf("certificate listener = %+v", l)
	}
	ctx := context.Background()
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: tlscert.EventIssued, Payload: `{"kind":"private"}`}); err != nil {
		t.Fatal(err)
	}
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: tlscert.EventIssued, Payload: `{`}); err == nil {
		t.Fatal("an undecodable certificate event must fail")
	}
}
