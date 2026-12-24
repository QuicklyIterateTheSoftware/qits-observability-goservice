package issues

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// Port of ErrorFingerprinterTest: the worked examples of the dossier page
// "Fingerprint and ingest" (epic qits-2538), one case per normalising rule,
// and which logs feed an issue at all.

const maintenanceStack = "java.lang.IllegalStateException: EntityManagerFactory is closed\n" +
	"\tat org.hibernate.internal.SessionFactoryImpl.validateNotClosed(SessionFactoryImpl.java:591)\n" +
	"\tat org.hibernate.Session_5ppABaPEJjdJW8N_IsP06muQ8qg_Synthetic_ClientProxy.createSelectionQuery(Unknown Source)\n" +
	"\tat io.quarkus.hibernate.orm.panache.runtime.PanacheQueryImpl.firstResultOptional(PanacheQueryImpl.java:167)\n" +
	"\tat eu.wohlben.qits.maintenance.persistence.MaintenanceStore.lambda$newestOpenedRequest$0(MaintenanceStore.java:3774)\n" +
	"\tat eu.wohlben.qits.db.DbRetry.lambda$oneTransaction$0(DbRetry.java:286)\n"

const liveBrowserStack = "SyntaxError: qits-2766 live check: synthetic browser error, safe to dismiss\n" +
	"    at JSON.parse (<anonymous>)\n" +
	"    at m (https://qits.wohlben.eu/main-6V4LQOBD.js:21:7747)\n" +
	"    at v$1 (https://qits.wohlben.eu/main-6V4LQOBD.js:21:7927)"

func errLog(service, body string, attrs map[string]string) telemetry.StoredLog {
	return telemetry.StoredLog{EpochNanos: 1, SeverityNumber: 17, SeverityText: "ERROR", Body: body,
		ServiceName: service, Attributes: attrs, ResourceAttributes: map[string]string{}, ReceivedAtMillis: 1}
}

func TestFingerprintWorkedExamples(t *testing.T) {
	f := NewFingerprinter(nil)
	for _, tc := range []struct {
		name                string
		log                 telemetry.StoredLog
		typ, loc, msg, hash string
	}{
		{
			name: "maintenance: keyed on the first in-app frame",
			log: errLog("qits-maintenance", "EntityManagerFactory is closed", map[string]string{
				"exception.type": "java.lang.IllegalStateException", "exception.message": "EntityManagerFactory is closed",
				"exception.stacktrace": maintenanceStack, "code.function.name": "eu.wohlben.qits.maintenance.Something.else",
				"code.line.number": "120",
			}),
			typ:  "java.lang.IllegalStateException",
			loc:  "eu.wohlben.qits.maintenance.persistence.MaintenanceStore.newestOpenedRequest",
			hash: "f6b59211f7afcfc5bf4c59892a1a5605",
		},
		{
			name: "edge: bridge name and message",
			log: errLog("qits-edge", "Connection was closed", map[string]string{
				"code.function.name": "null.null", "code.line.number": "-1",
				"bridge.name": "io.vertx.core.http.impl.HttpClientRequestImpl",
			}),
			loc:  "io.vertx.core.http.impl.HttpClientRequestImpl",
			msg:  "Connection was closed",
			hash: "4fc94e9609571754b919ac1c5182cc4e",
		},
		{
			name: "landing: a minified browser stack has no location",
			log: errLog("qits-landing", "Cannot read properties of undefined (reading 'id') in 3 places", map[string]string{
				"exception.type": "TypeError",
				"exception.stacktrace": "TypeError: Cannot read properties of undefined (reading 'id')\n" +
					"    at e.ngOnInit (https://qits.wohlben.eu/projects/main-7QX2LJ4K.js:1:23456)\n" +
					"    at Array.forEach (<anonymous>)\n" +
					"    at https://qits.wohlben.eu/projects/chunk-ABCD1234.js:2:345\n",
			}),
			typ: "TypeError",
			msg: "Cannot read properties of undefined (reading <s>) in <n> places",
		},
		{
			name: "a mapped browser error is keyed on its source file and function",
			log: errLog("qits-landing-browser", "qits-2766 live check: synthetic browser error, safe to dismiss", map[string]string{
				"exception.type": "SyntaxError", "exception.stacktrace": liveBrowserStack,
				sourcemap.MappedLocation: "src/app/core/events/refresh-on.ts#payloadOf",
			}),
			typ:  "SyntaxError",
			loc:  "src/app/core/events/refresh-on.ts#payloadOf",
			hash: "0475605b4e52a343cf51ca9259e16ffd",
		},
		{
			name: "an unmapped browser error keeps today's fingerprint",
			log: errLog("qits-landing-browser", "qits-2766 live check: synthetic browser error, safe to dismiss", map[string]string{
				"exception.type": "SyntaxError", "exception.message": "qits-2766 live check: synthetic browser error, safe to dismiss",
				"exception.stacktrace": liveBrowserStack,
			}),
			typ:  "SyntaxError",
			msg:  "qits-<n> live check: synthetic browser error, safe to dismiss",
			hash: "e9217bc2547e222761a71fb6f9a58a12",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := f.Compute(tc.log)
			if got.Type != tc.typ || got.Location != tc.loc || got.Message != tc.msg {
				t.Fatalf("got %+v, want type %q loc %q msg %q", got, tc.typ, tc.loc, tc.msg)
			}
			if tc.hash != "" && got.Hash != tc.hash {
				t.Fatalf("hash = %s, want %s", got.Hash, tc.hash)
			}
		})
	}
}

func TestTheSameMappedErrorInALaterReleaseKeepsItsFingerprint(t *testing.T) {
	f := NewFingerprinter(nil)
	first := errLog("qits-landing-browser", "x is undefined", map[string]string{
		"exception.type": "TypeError", "exception.stacktrace": "TypeError: x is undefined\n    at m (https://q/main-A.js:21:7747)",
		sourcemap.MappedLocation: "src/app/a.ts#load",
	})
	next := errLog("qits-landing-browser", "x is undefined (2nd)", map[string]string{
		"exception.type": "TypeError", "exception.stacktrace": "TypeError: x is undefined\n    at Qz (https://qits.wohlben.eu/main-NEWER123.js:3:120)",
		sourcemap.MappedLocation: "src/app/a.ts#load",
	})
	if f.Compute(first).Hash != f.Compute(next).Hash {
		t.Fatal("a mapped location keeps the fingerprint across releases")
	}
}

func TestLocationFallbacks(t *testing.T) {
	f := NewFingerprinter([]string{" ", ""}) // blank prefixes fall back to the default
	for _, tc := range []struct {
		name  string
		attrs map[string]string
		want  string
	}{
		{"mapped wins over a java frame", map[string]string{"exception.stacktrace": maintenanceStack, sourcemap.MappedLocation: "src/app/a.ts"}, "src/app/a.ts"},
		{"a blank mapped location is ignored", map[string]string{"exception.stacktrace": maintenanceStack, sourcemap.MappedLocation: " "},
			"eu.wohlben.qits.maintenance.persistence.MaintenanceStore.newestOpenedRequest"},
		{"no in-app frame: the first frame", map[string]string{"exception.stacktrace": "java.lang.IllegalStateException: closed\n" +
			"\tat org.hibernate.internal.SessionFactoryImpl.validateNotClosed(Impl.java:591)\n\tat io.quarkus.Other.run(Other.java:1)\n"},
			"org.hibernate.internal.SessionFactoryImpl.validateNotClosed"},
		{"function name first", map[string]string{"code.function.name": "eu.wohlben.qits.ci.Runner.lease",
			"code.namespace": "eu.wohlben.qits.ci.Runner", "bridge.name": "bridge"}, "eu.wohlben.qits.ci.Runner.lease"},
		{"null.null skips to the namespace", map[string]string{"code.function.name": "null.null",
			"code.namespace": "eu.wohlben.qits.system.Runner", "bridge.name": "bridge"}, "eu.wohlben.qits.system.Runner"},
		{"blank function: the bridge name", map[string]string{"code.function.name": " ", "bridge.name": "bridge"}, "bridge"},
		{"nothing at all", map[string]string{}, ""},
	} {
		if got := f.location(tc.attrs); got != tc.want {
			t.Errorf("%s: location = %q, want %q", tc.name, got, tc.want)
		}
	}

	custom := NewFingerprinter([]string{" io.quarkus. ", "com.example."})
	if got := custom.location(map[string]string{"exception.stacktrace": maintenanceStack}); got !=
		"io.quarkus.hibernate.orm.panache.runtime.PanacheQueryImpl.firstResultOptional" {
		t.Fatalf("configurable prefixes: %q", got)
	}
}

func TestNormaliseFrame(t *testing.T) {
	for _, tc := range []struct{ cls, method, want string }{
		{"a.B", "lambda$run$12", "a.B.run"},
		{"a.B$1", "call", "a.B.call"},
		{"a.B$Inner$2", "call", "a.B$Inner.call"},
		{"a.Store_Subclass", "find", "a.Store.find"},
		{"a.Store_ClientProxy", "find", "a.Store.find"},
		{"a.Store$$QuarkusImpl$1", "find", "a.Store.find"},
		{"org.hibernate.Session_5ppABaPEJjdJW8N_IsP06muQ8qg_Synthetic_ClientProxy", "createSelectionQuery", "org.hibernate.Session.createSelectionQuery"},
		{"a.My_Store", "find", "a.My_Store.find"},
		{"NoPackage", "run", "NoPackage.run"},
	} {
		if got := normaliseFrame(tc.cls, tc.method); got != tc.want {
			t.Errorf("normaliseFrame(%q, %q) = %q, want %q", tc.cls, tc.method, got, tc.want)
		}
	}
}

func TestNormaliseMessage(t *testing.T) {
	for in, want := range map[string]string{
		"workspace 3f2b8c1e-9d4a-4e7b-8c2d-1a2b3c4d5e6f gone": "workspace <uuid> gone",
		"commit 0eaaca7f9b2c4d1e missing, short abc1234":      "commit <hex> missing, short abc<n>",
		"no repo 'qits-ci' in \"x y\"":                        "no repo <s> in <s>",
		"took 1534 ms, attempt 3":                             "took <n> ms, attempt <n>",
		"  a \n\t b   c  ":                                    "a b c",
		"":                                                    "",
	} {
		if got := NormaliseMessage(in); got != want {
			t.Errorf("NormaliseMessage(%q) = %q, want %q", in, got, want)
		}
	}
	if got := NormaliseMessage(strings.Repeat("x", 500)); len(got) != MaxMessageLength {
		t.Fatalf("cut to %d, got %d", MaxMessageLength, len(got))
	}
}

func TestMessageIsUsedWhenTypeOrLocationIsMissing(t *testing.T) {
	f := NewFingerprinter(nil)
	first := f.Compute(errLog("svc", "failed for order 1", map[string]string{"exception.type": "X"}))
	second := f.Compute(errLog("svc", "failed for order 2", map[string]string{"exception.type": "X"}))
	other := f.Compute(errLog("svc", "something else", map[string]string{"exception.type": "X"}))
	if first.Hash != second.Hash || first.Hash == other.Hash {
		t.Fatalf("first %s second %s other %s", first.Hash, second.Hash, other.Hash)
	}
}

func TestLineNumberAndVersionAreNotInputs(t *testing.T) {
	f := NewFingerprinter(nil)
	a := errLog("qits-maintenance", "EntityManagerFactory is closed", map[string]string{
		"exception.type": "java.lang.IllegalStateException", "exception.stacktrace": maintenanceStack})
	b := errLog("qits-maintenance", "EntityManagerFactory is closed", map[string]string{
		"exception.type": "java.lang.IllegalStateException", "exception.stacktrace": strings.ReplaceAll(maintenanceStack, "3774", "3801")})
	b.ResourceAttributes = map[string]string{"service.version": "2027.101.10101"}
	if f.Compute(a).Hash != f.Compute(b).Hash {
		t.Fatal("line number and version moved the fingerprint")
	}
}

func TestFeedsAndStamp(t *testing.T) {
	f := NewFingerprinter(nil)
	warn := errLog("svc", "w", nil)
	warn.SeverityNumber = 13
	ws := errLog("svc", "boom", nil)
	ws.ResourceAttributes = map[string]string{telemetry.WorkspaceAttribute: "ws-1"}
	unnamed := errLog("svc", "boom", nil)
	unnamed.ResourceAttributes = map[string]string{telemetry.WorkspaceAttribute: ""}
	program := errLog("svc", "boom", nil)
	program.ResourceAttributes = map[string]string{telemetry.ProgramAttribute: "true"}
	if f.Feeds(program) || !f.Feeds(errLog("svc", "boom", nil)) || f.Feeds(warn) || f.Feeds(errLog(" ", "boom", nil)) || f.Feeds(ws) || f.Feeds(unnamed) {
		t.Fatal("only service errors outside workspaces feed")
	}

	if got := f.Stamp(nil); got != nil {
		t.Fatal("stamping nothing returns nothing")
	}
	fed := errLog("svc", "boom", map[string]string{"exception.type": "X"})
	info := errLog("svc", "body", map[string]string{"k": "v"})
	info.SeverityNumber = 9
	out := f.Stamp([]telemetry.StoredLog{fed, info})
	print := out[0].Attributes[telemetry.FingerprintAttribute]
	if print != f.Compute(fed).Hash || !IsFingerprint(print) || out[0].Attributes["exception.type"] != "X" {
		t.Fatalf("stamped = %+v", out[0])
	}
	if _, ok := fed.Attributes[telemetry.FingerprintAttribute]; ok {
		t.Fatal("stamp must copy, not mutate")
	}
	if _, ok := out[1].Attributes[telemetry.FingerprintAttribute]; ok || out[1].Body != "body" {
		t.Fatalf("a non-feeding log is left alone: %+v", out[1])
	}
}

func TestIsFingerprint(t *testing.T) {
	if !IsFingerprint("f6b59211f7afcfc5bf4c59892a1a5605") {
		t.Fatal("lower hex is a fingerprint")
	}
	for _, v := range []string{"F6B59211F7AFCFC5BF4C59892A1A5605", "f6b59211", ""} {
		if IsFingerprint(v) {
			t.Errorf("%q is no fingerprint", v)
		}
	}
}

// --- Aggregator (port of ErrorIssueAggregatorTest's fold, cap and sample rules) ---

var aggT = time.Date(2026, 3, 1, 10, 15, 0, 0, time.UTC)

func aggError(f *Fingerprinter, service, typ string, at time.Time, version, body, traceID, stack string) telemetry.StoredLog {
	attrs := map[string]string{}
	if typ != "" {
		attrs["exception.type"] = typ
		attrs["code.function.name"] = "eu.wohlben.qits.Example.run"
	}
	if stack != "" {
		attrs["exception.stacktrace"] = stack
	}
	res := map[string]string{"service.name": service}
	if version != "" {
		res["service.version"] = version
	}
	var nanos int64
	if !at.IsZero() {
		nanos = at.UnixNano()
	}
	lg := telemetry.StoredLog{EpochNanos: nanos, SeverityNumber: 17, SeverityText: "ERROR", Body: body, TraceID: traceID,
		ServiceName: service, Attributes: attrs, ResourceAttributes: res, ReceivedAtMillis: aggT.UnixMilli()}
	return f.Stamp([]telemetry.StoredLog{lg})[0]
}

// newOfferOnly is an aggregator whose window is inspected, never flushed.
func newOfferOnly(max int, log *slog.Logger) (*Aggregator, *Fingerprinter) {
	f := NewFingerprinter(nil)
	return NewAggregator(f, &Store{}, max, func() time.Time { return aggT }, log), f
}

func onlyPending(t *testing.T, a *Aggregator) *pendingIssue {
	t.Helper()
	if len(a.pending) != 1 {
		t.Fatalf("pending = %d fingerprints, want 1", len(a.pending))
	}
	for _, p := range a.pending {
		return p
	}
	return nil
}

func TestOccurrencesOfOneFingerprintFoldIntoOne(t *testing.T) {
	a, f := newOfferOnly(1000, nil)
	const typ = "java.lang.IllegalStateException"
	a.Offer([]telemetry.StoredLog{
		aggError(f, "qits-a", typ, aggT, "v1", "first 1", "aa01", "st-1"),
		aggError(f, "qits-a", typ, aggT.Add(time.Minute), "v2", "newest 2", "", ""),
	})
	a.Offer([]telemetry.StoredLog{aggError(f, "qits-a", typ, aggT.Add(-time.Minute), "v0", "earliest 0", "aa00", "st-0")})
	p := onlyPending(t, a)
	if p.count != 3 || !p.first.Equal(aggT.Add(-time.Minute)) || !p.last.Equal(aggT.Add(time.Minute)) {
		t.Fatalf("fold: %+v", p)
	}
	if *p.firstVersion != "v0" || *p.lastVersion != "v2" || *p.sampleMessage != "newest 2" {
		t.Fatalf("versions/sample: %+v", p)
	}
	if *p.sampleStacktrace != "st-1" || *p.sampleTraceID != "aa01" {
		t.Fatalf("the newest stack and trace that were present: %q %q", *p.sampleStacktrace, *p.sampleTraceID)
	}
	if *p.exceptionType != typ || *p.location != "eu.wohlben.qits.Example.run" || p.message != "first <n>" {
		t.Fatalf("title: %+v", p)
	}
}

func TestAnOccurrenceLandsInTheHourOfItsOwnTime(t *testing.T) {
	a, f := newOfferOnly(0, nil) // 0: the default cap
	if a.maxPending != 1000 || a.now == nil {
		t.Fatalf("defaults: %+v", a)
	}
	mk := func(at time.Time) telemetry.StoredLog { return aggError(f, "qits-a", "X", at, "v1", "x", "", "") }
	a.Offer([]telemetry.StoredLog{
		mk(time.Date(2026, 3, 1, 10, 15, 0, 0, time.UTC)),
		mk(time.Date(2026, 3, 1, 10, 45, 0, 0, time.UTC)),
		mk(time.Date(2026, 3, 1, 11, 5, 0, 0, time.UTC)),
		mk(time.Time{}), // no record time: the ingest stamp stands in
	})
	p := onlyPending(t, a)
	if p.hourly[time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)] != 3 || p.hourly[time.Date(2026, 3, 1, 11, 0, 0, 0, time.UTC)] != 1 {
		t.Fatalf("hourly = %v", p.hourly)
	}
	if !p.first.Equal(aggT) {
		t.Fatalf("first = %v", p.first)
	}
}

func TestTheWindowIsCappedAndTheRestDroppedAndCounted(t *testing.T) {
	var buf bytes.Buffer
	a, f := newOfferOnly(2, slog.New(slog.NewTextHandler(&buf, nil)))
	a.Offer([]telemetry.StoredLog{
		aggError(f, "qits-a", "java.lang.A", aggT, "v1", "a", "", ""),
		aggError(f, "qits-b", "java.lang.B", aggT, "v1", "b", "", ""),
		aggError(f, "qits-c", "java.lang.C", aggT, "v1", "c", "", ""),
		aggError(f, "qits-d", "java.lang.D", aggT, "v1", "d", "", ""),
	})
	// A fingerprint already held still folds.
	a.Offer([]telemetry.StoredLog{aggError(f, "qits-a", "java.lang.A", aggT.Add(time.Second), "v1", "a", "", "")})
	if len(a.pending) != 2 || a.dropped.Load() != 2 {
		t.Fatalf("pending %d dropped %d", len(a.pending), a.dropped.Load())
	}
	// Another overflow within the minute is counted but not logged again.
	a.Offer([]telemetry.StoredLog{aggError(f, "qits-e", "java.lang.E", aggT, "v1", "e", "", "")})
	if a.dropped.Load() != 3 || strings.Count(buf.String(), "window full") != 1 {
		t.Fatalf("dropped %d, log %q", a.dropped.Load(), buf.String())
	}
}

func TestOnlyStampedLogsFoldAndNothingIsHeldWithoutAStore(t *testing.T) {
	a, f := newOfferOnly(10, nil)
	info := telemetry.StoredLog{SeverityNumber: 9, Body: "fine", ServiceName: "qits-a"}
	a.Offer([]telemetry.StoredLog{info})
	a.Offer(nil)
	if len(a.pending) != 0 {
		t.Fatal("an unstamped log must not fold")
	}
	storeless := NewAggregator(f, nil, 10, nil, nil)
	storeless.Offer([]telemetry.StoredLog{aggError(f, "qits-a", "X", aggT, "v1", "x", "", "")})
	if len(storeless.pending) != 0 || storeless.Flush(context.Background()) != 0 {
		t.Fatal("without a store nothing is held")
	}
	var nilAgg *Aggregator
	nilAgg.Offer([]telemetry.StoredLog{info})
}

func TestSamplesAreCut(t *testing.T) {
	a, f := newOfferOnly(10, nil)
	a.Offer([]telemetry.StoredLog{aggError(f, "qits-a", "X", aggT, "",
		strings.Repeat("b", MaxSampleMessage+10), "", strings.Repeat("s", MaxSampleStacktrace+10))})
	p := onlyPending(t, a)
	if len(*p.sampleMessage) != MaxSampleMessage || len(*p.sampleStacktrace) != MaxSampleStacktrace {
		t.Fatalf("cut: %d %d", len(*p.sampleMessage), len(*p.sampleStacktrace))
	}
	if p.firstVersion != nil || p.sampleTraceID != nil || len(p.message) > MaxMessageLength {
		t.Fatalf("pending = %+v", p)
	}
}

// qits-2766: a mapped browser stack is the sample; the fingerprint ignores it.
func TestTheMappedStackIsTheSampleAndTheFingerprintIgnoresIt(t *testing.T) {
	a, f := newOfferOnly(10, nil)
	minified := aggError(f, "qits-x-browser", "TypeError", aggT, "v1", "boom", "", "TypeError: boom\n    at a (https://h/main-ABC.js:1:5)")
	mapped := minified
	mapped.Attributes = map[string]string{}
	for k, v := range minified.Attributes {
		mapped.Attributes[k] = v
	}
	mapped.Attributes[sourcemap.MappedStacktrace] = "TypeError: boom\n    at src/app/x.ts:3:7"
	if f.Compute(minified).Hash != f.Compute(mapped).Hash {
		t.Fatal("qits-2766 changes no fingerprint")
	}
	a.Offer([]telemetry.StoredLog{mapped})
	if p := onlyPending(t, a); *p.sampleStacktrace != "TypeError: boom\n    at src/app/x.ts:3:7" {
		t.Fatalf("sample = %q", *p.sampleStacktrace)
	}
}
