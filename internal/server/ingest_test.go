package server_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// Ported from OtelReceiverResourceTest, OtelIngestAnonymousTest and OtelReceiverIT:
// every export is anonymous, decodes into the queryable store, and a body the
// receiver cannot read is a 400 that stores nothing.
func TestOTLPReceiver(t *testing.T) {
	const (
		repo = "repo-1"
		ws   = "ws-1"
	)
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	exporter := anon(t, env.URL)
	scope := "repositoryId=" + repo + "&workspaceId=" + ws
	q := func(path string) any { return admin.ok(queryBase + path) }

	t.Run("a trace export is stored with its resource attributes", func(t *testing.T) {
		env.Reset(t)
		r := exporter.post(ingestBase+"traces", protobufCT, pb(errorTraceRequest("my-service", repo, ws, traceIDA, spanIDA)))
		eq(t, "status", r.status, http.StatusOK)
		eq(t, "content type", r.header.Get("Content-Type"), protobufCT)
		eq(t, "empty ExportTraceServiceResponse", len(r.raw), 0)
		v := q("/errors?" + scope)
		eq(t, "groups", size(v, "groups"), 1)
		g := at(v, "groups", 0)
		eq(t, "traceId", at(g, "traceId"), traceIDA)
		eq(t, "serviceName", at(g, "serviceName"), "my-service")
		eq(t, "spanId", at(g, "errorSpans", 0, "spanId"), spanIDA)
		eq(t, "name", at(g, "errorSpans", 0, "name"), "GET /boom")
		eq(t, "repo attribute", at(g, "errorSpans", 0, "resourceAttributes", "qits.repository.name"), repo)
		eq(t, "exception event", at(g, "errorSpans", 0, "events", 0, "attributes", "exception.type"), "java.lang.IllegalStateException")
	})

	t.Run("a log export is stored, and a workspace error gets no fingerprint", func(t *testing.T) {
		env.Reset(t)
		r := exporter.post(ingestBase+"logs", protobufCT, pb(logsRequest("my-service", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "it broke", traceIDA)))
		eq(t, "status", r.status, http.StatusOK)
		eq(t, "content type", r.header.Get("Content-Type"), protobufCT)
		v := q("/logs?" + scope)
		eq(t, "logs", size(v, "logs"), 1)
		eq(t, "body", at(v, "logs", 0, "body"), "it broke")
		eq(t, "severityText", at(v, "logs", 0, "severityText"), "ERROR")
		eq(t, "traceId", at(v, "logs", 0, "traceId"), traceIDA)
		eq(t, "fingerprint", at(v, "logs", 0, "attributes", telemetry.FingerprintAttribute), nil)
	})

	t.Run("a metric export decodes both gauge and sum", func(t *testing.T) {
		env.Reset(t)
		r := exporter.post(ingestBase+"metrics", protobufCT, pb(metricsRequest("my-service", repo, ws, 12.5, 300)))
		eq(t, "status", r.status, http.StatusOK)
		eq(t, "content type", r.header.Get("Content-Type"), protobufCT)
		v := q("/metrics?" + scope)
		eq(t, "metrics", size(v, "metrics"), 2)
		eq(t, "gauge", at(find(v, "name", "jvm.memory.used", "metrics"), "value"), 12.5)
		eq(t, "gauge type", at(find(v, "name", "jvm.memory.used", "metrics"), "type"), "GAUGE")
		eq(t, "counter", at(find(v, "name", "http.server.requests", "metrics"), "value"), 300)
		eq(t, "counter type", at(find(v, "name", "http.server.requests", "metrics"), "type"), "COUNTER")
	})

	t.Run("a gzipped body is detected by its magic bytes", func(t *testing.T) {
		env.Reset(t)
		exporter.ingest("traces", gzipped(pb(okTraceRequest("my-service", repo, ws, traceIDB, spanIDB))))
		eq(t, "span", at(q("/traces/"+traceIDB+"?"+scope), "trace", "spans", 0, "spanId"), spanIDB)
		// And with the header the real exporter sends beside it.
		r := exporter.do(http.MethodPost, ingestBase+"logs", protobufCT,
			gzipped(pb(logsRequest("my-service", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "zipped", ""))),
			map[string]string{"Content-Encoding": "gzip"})
		eq(t, "gzip logs", r.status, http.StatusOK)
		eq(t, "zipped log", at(q("/logs?"+scope), "logs", 0, "body"), "zipped")
	})

	t.Run("OTLP/JSON is answered in JSON", func(t *testing.T) {
		env.Reset(t)
		for signal, body := range map[string][]byte{
			"traces":  mustJSON(okTraceRequest("json-service", repo, ws, traceIDA, spanIDA)),
			"logs":    mustJSON(logsRequest("json-service", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "as json", "")),
			"metrics": mustJSON(metricsRequest("json-service", repo, ws, 2, 2)),
		} {
			r := exporter.post(ingestBase+signal, "application/json; charset=utf-8", body)
			eq(t, signal+" status", r.status, http.StatusOK)
			eq(t, signal+" content type", r.header.Get("Content-Type"), "application/json")
			eq(t, signal+" body", string(r.raw), "{}")
			// An empty JSON export is a valid empty export too.
			eq(t, signal+" empty", exporter.post(ingestBase+signal, "application/json", nil).status, http.StatusOK)
			r = exporter.post(ingestBase+signal, "application/json", []byte(`{"resourceSpans":`))
			eq(t, signal+" malformed json", r.status, http.StatusBadRequest)
		}
		eq(t, "json log", at(q("/logs?"+scope), "logs", 0, "body"), "as json")
		eq(t, "json span", size(q("/traces/"+traceIDA+"?"+scope), "trace", "spans"), 1)
		eq(t, "json metrics", size(q("/metrics?"+scope), "metrics"), 2)
	})

	t.Run("garbage is a 400 that says why and stores nothing", func(t *testing.T) {
		env.Reset(t)
		for _, signal := range []string{"traces", "logs", "metrics"} {
			r := exporter.post(ingestBase+signal, protobufCT, []byte{0xff, 0xff, 0xff, 0x13})
			eq(t, signal, r.status, http.StatusBadRequest)
			mustContain(t, signal, r.message(), "Malformed OTLP protobuf payload")
			// A body that only looks like gzip is refused the same way.
			r = exporter.post(ingestBase+signal, protobufCT, []byte{0x1f, 0x8b, 0x00, 0x01, 0x02})
			eq(t, signal+" bad gzip", r.status, http.StatusBadRequest)
			mustContain(t, signal+" bad gzip", r.message(), "Malformed gzip payload")
		}
		v := q("/store")
		eq(t, "sourceCount", at(v, "sourceCount"), 0)
		eq(t, "totalBytes", at(v, "totalBytes"), 0)
	})

	t.Run("an empty body is a valid empty export from an anonymous exporter", func(t *testing.T) {
		for _, signal := range []string{"traces", "logs", "metrics"} {
			r := exporter.post(ingestBase+signal, protobufCT, []byte{})
			eq(t, signal, r.status, http.StatusOK)
			// Even with no Content-Type at all the answer is protobuf.
			r = exporter.post(ingestBase+signal, "", nil)
			eq(t, signal+" no content type", r.status, http.StatusOK)
			eq(t, signal+" answered as", r.header.Get("Content-Type"), protobufCT)
		}
	})

	t.Run("an unknown signal or a GET is not an ingest door", func(t *testing.T) {
		eq(t, "unknown signal", exporter.post(ingestBase+"profiles", protobufCT, nil).status, http.StatusNotFound)
		eq(t, "GET", exporter.get(ingestBase+"traces").status, http.StatusMethodNotAllowed)
	})

	t.Run("an unscoped export is bucketed by service and readable through source", func(t *testing.T) {
		env.Reset(t)
		const service = "it-unbucketed-service"
		const traceID = "9cf7651916cd43dd8448eb211c80319e"
		const spanID = "d9ad6b7169203339"
		src := "_service/" + service
		exporter.ingest("traces", pb(errorTraceRequest(service, "", "", traceID, spanID)))
		s := find(q("/sources"), "key", src, "sources")
		eq(t, "kind", at(s, "kind"), "SERVICE")
		eq(t, "label", at(s, "label"), service)
		eq(t, "spans", at(s, "spans"), 1)
		eq(t, "service", at(s, "services", 0, "name"), service)
		tr := find(q("/traces?source="+src), "traceId", traceID, "traces")
		for k, want := range map[string]any{"rootName": "GET /boom", "rootService": service, "errorSpanCount": 1, "hasException": true, "rootMissing": false} {
			eq(t, k, at(tr, k), want)
		}
		v := q("/traces/" + traceID + "?source=" + src)
		eq(t, "spanId", at(v, "trace", "spans", 0, "spanId"), spanID)
		eq(t, "exception", at(v, "trace", "spans", 0, "events", 0, "attributes", "exception.type"), "java.lang.IllegalStateException")
		admin.status(queryBase+"/logs?source="+src+"&limit=0", http.StatusBadRequest)
	})

	t.Run("the openapi and health doors are served under the observability segment", func(t *testing.T) {
		r := exporter.get("/observability/q/openapi")
		eq(t, "openapi", r.status, http.StatusOK)
		mustContain(t, "openapi", string(r.raw), "openapi")
		for _, p := range []string{"/observability/q/health", "/observability/q/health/live", "/observability/q/health/ready", "/observability/q/health/started"} {
			r := exporter.get(p)
			eq(t, p, r.status, http.StatusOK)
			mustContain(t, p, string(r.raw), "UP")
		}
	})
}

// Ported from CanaryLogStreamTest (and the canary arm of OtelReceiverIT): one
// batch shaped like a platform service's log bridge, read back through every
// query door.
func TestCanaryLogBatch(t *testing.T) {
	const (
		infoBody  = "canary handled GET /canary"
		errorBody = "canary failed to reach the widget service"
		src       = "_service/" + canaryService
	)
	env := testkit.Start(t)
	admin := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin"))
	exporter := anon(t, env.URL)
	q := func(path string) any { return admin.ok(queryBase + path) }
	postLogs := func(info, errBody string) {
		r := exporter.post(ingestBase+"logs", protobufCT, pb(canaryLogsRequest(info, errBody)))
		eq(t, "canary logs", r.status, http.StatusOK)
		eq(t, "canary logs content type", r.header.Get("Content-Type"), protobufCT)
	}

	t.Run("the source list names the canary rather than unscoping it", func(t *testing.T) {
		env.Reset(t)
		postLogs(infoBody, errorBody)
		v := q("/sources")
		s := find(v, "key", src, "sources")
		eq(t, "kind", at(s, "kind"), "SERVICE")
		eq(t, "label", at(s, "label"), canaryService)
		eq(t, "logs", at(s, "logs"), 2)
		eq(t, "service", at(s, "services", 0, "name"), canaryService)
		if contains(pluck(v, "key", "sources"), telemetry.UnscopedKey) {
			t.Fatal("the canary was swept into _unscoped")
		}
	})

	t.Run("both records keep their severity and identity", func(t *testing.T) {
		env.Reset(t)
		postLogs(infoBody, errorBody)
		v := q("/logs?source=" + src)
		eq(t, "logs", size(v, "logs"), 2)
		eq(t, "total", at(v, "total"), 2)
		eq(t, "truncated", at(v, "truncated"), false)
		for k, want := range map[string]any{"body": infoBody, "severityText": "INFO", "severityNumber": 9, "serviceName": canaryService, "traceId": canaryTraceID, "spanId": canarySpanID} {
			eq(t, "info "+k, at(v, "logs", 0, k), want)
		}
		for k, want := range map[string]any{"body": errorBody, "severityText": "ERROR", "severityNumber": 17} {
			eq(t, "error "+k, at(v, "logs", 1, k), want)
		}
		eq(t, "exception.type", at(v, "logs", 1, "attributes", "exception.type"), canaryExceptionType)
		for k, want := range map[string]string{"service.version": canaryVersion, "deployment.environment.name": canaryEnvironment, "service.instance.id": canaryInstanceID, "service.name": canaryService} {
			eq(t, k, at(v, "logs", 0, "resourceAttributes", k), want)
		}
		eq(t, "evictedLogs", at(q("/store"), "evictedLogs"), 0)
	})

	t.Run("the error carries its fingerprint and the logs route filters on it", func(t *testing.T) {
		env.Reset(t)
		postLogs(infoBody, errorBody)
		v := q("/logs?source=" + src)
		eq(t, "info has none", at(v, "logs", 0, "attributes", telemetry.FingerprintAttribute), nil)
		fp, _ := at(v, "logs", 1, "attributes", telemetry.FingerprintAttribute).(string)
		if len(fp) != 32 {
			t.Fatalf("fingerprint: %q", fp)
		}
		w := q("/logs?fingerprint=" + fp)
		eq(t, "by fingerprint", size(w, "logs"), 1)
		eq(t, "body", at(w, "logs", 0, "body"), errorBody)
		eq(t, "other service", size(q("/logs?fingerprint="+fp+"&service=qits-other"), "logs"), 0)
		eq(t, "unknown", size(q("/logs?fingerprint=00000000000000000000000000000000"), "logs"), 0)
		admin.status(queryBase+"/logs?fingerprint=NOT-A-FINGERPRINT", http.StatusBadRequest)
		admin.status(queryBase+"/logs?fingerprint="+bytesUpper(fp), http.StatusBadRequest)
		eq(t, "blank", size(q("/logs?fingerprint=&source="+src), "logs"), 2)
	})

	t.Run("the error is in the errors feed with its stack trace and build", func(t *testing.T) {
		env.Reset(t)
		exporter.ingest("traces", pb(canaryTraceRequest()))
		postLogs(infoBody, errorBody)
		v := q("/errors?source=" + src)
		eq(t, "groups", size(v, "groups"), 1)
		eq(t, "traceId", at(v, "groups", 0, "traceId"), canaryTraceID)
		eq(t, "service", at(v, "groups", 0, "serviceName"), canaryService)
		e := at(v, "groups", 0, "errorLogs")
		eq(t, "errorLogs", len(e.([]any)), 1)
		eq(t, "body", at(e, 0, "body"), errorBody)
		eq(t, "type", at(e, 0, "attributes", "exception.type"), canaryExceptionType)
		eq(t, "message", at(e, 0, "attributes", "exception.message"), canaryExceptionMessage)
		mustContain(t, "stacktrace", fmt.Sprint(at(e, 0, "attributes", "exception.stacktrace")), "CanaryResource.callWidgets(CanaryResource.java:42)")
		eq(t, "version", at(e, 0, "resourceAttributes", "service.version"), canaryVersion)
		eq(t, "instance", at(e, 0, "resourceAttributes", "service.instance.id"), canaryInstanceID)
	})

	t.Run("the correlated logs appear on their trace page", func(t *testing.T) {
		env.Reset(t)
		exporter.ingest("traces", pb(canaryTraceRequest()))
		postLogs(infoBody, errorBody)
		v := q("/traces/" + canaryTraceID + "?source=" + src)
		eq(t, "traceId", at(v, "trace", "traceId"), canaryTraceID)
		eq(t, "spans", size(v, "trace", "spans"), 1)
		eq(t, "spanId", at(v, "trace", "spans", 0, "spanId"), canarySpanID)
		eq(t, "name", at(v, "trace", "spans", 0, "name"), "GET /canary")
		eq(t, "span version", at(v, "trace", "spans", 0, "resourceAttributes", "service.version"), canaryVersion)
		eq(t, "span env", at(v, "trace", "spans", 0, "resourceAttributes", "deployment.environment.name"), canaryEnvironment)
		eq(t, "logs", size(v, "trace", "logs"), 2)
		eq(t, "info", at(v, "trace", "logs", 0, "body"), infoBody)
		eq(t, "error", at(v, "trace", "logs", 1, "severityText"), "ERROR")
		eq(t, "log version", at(v, "trace", "logs", 1, "resourceAttributes", "service.version"), canaryVersion)
		mustContain(t, "stacktrace", fmt.Sprint(at(v, "trace", "logs", 1, "attributes", "exception.stacktrace")), "java.lang.IllegalStateException")
		w := q("/traces?source=" + src)
		eq(t, "traces", size(w, "traces"), 1)
		eq(t, "rootName", at(w, "traces", 0, "rootName"), "GET /canary")
		eq(t, "rootService", at(w, "traces", 0, "rootService"), canaryService)
	})

	t.Run("a second batch on a new connection accumulates", func(t *testing.T) {
		env.Reset(t)
		r := exporter.do(http.MethodPost, ingestBase+"logs", protobufCT, pb(canaryLogsRequest(infoBody, errorBody)), map[string]string{"Connection": "close"})
		eq(t, "first batch", r.status, http.StatusOK)
		postLogs("canary handled GET /canary again", "canary failed again")
		v := q("/logs?source=" + src)
		eq(t, "logs", size(v, "logs"), 4)
		bodies := pluck(v, "body", "logs")
		for _, b := range []string{infoBody, "canary handled GET /canary again", "canary failed again"} {
			if !contains(bodies, b) {
				t.Fatalf("missing %q in %v", b, bodies)
			}
		}
		w := q("/errors?source=" + src)
		eq(t, "groups", size(w, "groups"), 1)
		eq(t, "errorLogs", size(w, "groups", 0, "errorLogs"), 2)
	})

	t.Run("malformed protobuf is a 400 and stores nothing", func(t *testing.T) {
		env.Reset(t)
		eq(t, "status", exporter.post(ingestBase+"logs", protobufCT, []byte{0xff, 0xff, 0xff, 0x13}).status, http.StatusBadRequest)
		eq(t, "logs", size(q("/logs?source="+src), "logs"), 0)
	})

	t.Run("an emptied buffer reports a new startedAt and nothing retained", func(t *testing.T) {
		env.Reset(t)
		postLogs(infoBody, errorBody)
		before, _ := time.Parse(time.RFC3339Nano, fmt.Sprint(at(q("/store"), "startedAt")))
		time.Sleep(5 * time.Millisecond)
		env.Reset(t)
		v := q("/store")
		for _, k := range []string{"sourceCount", "totalBytes", "evictedLogs", "evictedSpans"} {
			eq(t, k, at(v, k), 0)
		}
		after, err := time.Parse(time.RFC3339Nano, fmt.Sprint(at(v, "startedAt")))
		if err != nil || !after.After(before) {
			t.Fatalf("startedAt must move on a clear: before %v after %v (%v)", before, after, err)
		}
		if time.Since(after) > time.Hour || time.Until(after) > time.Minute {
			t.Fatalf("startedAt is not this process's own stamp: %v", after)
		}
		eq(t, "logs", size(q("/logs?source="+src), "logs"), 0)
		eq(t, "sources", size(q("/sources"), "sources"), 0)
	})
}

func bytesUpper(s string) string { return string(bytes.ToUpper([]byte(s))) }

func mustJSON(m proto.Message) []byte {
	b, err := protojson.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

// Ported from the 413 arms of CanaryLogStreamTest: a body over the ceiling,
// plain or as a gzip bomb, is refused and leaves the buffer as it was.
func TestBodyCeiling(t *testing.T) {
	env := testkit.Start(t)
	d := depsOf(env)
	d.MaxBodyBytes = 64 * 1024
	base := serve(t, d)
	exporter := anon(t, base)
	admin := as(t, base, env.Idp.Mint(t, "operator", "qits:admin"))
	src := "_service/" + canaryService

	exporter.ingest("logs", gzipped(pb(canaryLogsRequest("in", "out"))))
	eq(t, "logs", size(admin.ok(queryBase+"/logs?source="+src), "logs"), 2)

	for _, signal := range []string{"traces", "logs", "metrics"} {
		r := exporter.post(ingestBase+signal, protobufCT, make([]byte, d.MaxBodyBytes+1))
		eq(t, signal+" oversize", r.status, http.StatusRequestEntityTooLarge)
		eq(t, signal+" message", r.message(), "request body exceeds limit")
		r = exporter.post(ingestBase+signal, protobufCT, gzipped(make([]byte, 4*d.MaxBodyBytes)))
		eq(t, signal+" gzip bomb", r.status, http.StatusRequestEntityTooLarge)
		mustContain(t, signal+" gzip bomb", r.message(), "Decompressed OTLP payload exceeds")
	}
	eq(t, "logs after", size(admin.ok(queryBase+"/logs?source="+src), "logs"), 2)
}

// upstream is a stub parent collector recording what the forwarder relays.
type upstream struct {
	url string
	mu  sync.Mutex
	got []forwarded
	arm map[string]func(w http.ResponseWriter) // per path; nil answers 200 (400 on /v1/logs)
	ch  chan forwarded
}

type forwarded struct {
	method, path, contentType, contentEncoding string
	body                                       []byte
	status                                     int // 0: the parent hung up
}

func newUpstream(t *testing.T) *upstream {
	u := &upstream{arm: map[string]func(http.ResponseWriter){}, ch: make(chan forwarded, 64)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f := forwarded{method: r.Method, path: r.URL.Path, contentType: r.Header.Get("Content-Type"), contentEncoding: r.Header.Get("Content-Encoding"), body: body, status: http.StatusOK}
		u.mu.Lock()
		arm := u.arm[r.URL.Path]
		u.mu.Unlock()
		switch {
		case arm != nil:
			rec := &statusRecorder{ResponseWriter: w}
			arm(rec)
			f.status = rec.status
		case r.URL.Path == "/v1/logs":
			f.status = http.StatusBadRequest
			w.WriteHeader(f.status)
		default:
			w.WriteHeader(f.status)
		}
		u.mu.Lock()
		u.got = append(u.got, f)
		u.mu.Unlock()
		u.ch <- f
	}))
	t.Cleanup(srv.Close)
	u.url = srv.URL
	return u
}

func (u *upstream) set(path string, h func(http.ResponseWriter)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if h == nil {
		delete(u.arm, path)
	} else {
		u.arm[path] = h
	}
}

func (u *upstream) await(t *testing.T) forwarded {
	t.Helper()
	select {
	case f := <-u.ch:
		return f
	case <-time.After(5 * time.Second):
		t.Fatal("the upstream stub never received the forwarded export")
		return forwarded{}
	}
}

func (u *upstream) count(path string) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	n := 0
	for _, f := range u.got {
		if f.path == path {
			n++
		}
	}
	return n
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// Ported from OtelTeeTest, OtelTeeUnreachableTest, stories/ingest/UnreadableExportIT,
// stories/faults/ParentTierIT, stories/buffer/BufferEvictionIT and
// stories/refusals/OneDoorEachIT's export arm: the tee relays every export
// byte-verbatim before the decode, and the parent tier can never fail the local ingest.
func TestOTLPTee(t *testing.T) {
	const (
		repo = "repo-1"
		ws   = "ws-1"
	)
	env := testkit.Start(t)
	up := newUpstream(t)
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder(up.url+"/", nil)
	base := serve(t, d)
	exporter := anon(t, base)
	admin := as(t, base, env.Idp.Mint(t, "operator", "qits:admin"))
	scope := "repositoryId=" + repo + "&workspaceId=" + ws
	q := func(path string) any { return admin.ok(queryBase + path) }

	t.Run("a trace export is stored locally and forwarded byte-verbatim", func(t *testing.T) {
		env.Reset(t)
		body := pb(okTraceRequest("my-service", repo, ws, traceIDA, spanIDA))
		exporter.ingest("traces", body)
		eq(t, "stored", size(q("/traces/"+traceIDA+"?"+scope), "trace", "spans"), 1)
		f := up.await(t)
		eq(t, "method", f.method, http.MethodPost)
		eq(t, "path", f.path, "/v1/traces")
		if !bytes.Equal(f.body, body) {
			t.Fatal("the forward is not byte-verbatim")
		}
	})

	t.Run("an upstream rejection does not fail the local ingest", func(t *testing.T) {
		env.Reset(t)
		body := pb(logsRequest("my-service", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "it broke", traceIDA))
		exporter.ingest("logs", body)
		eq(t, "stored", size(q("/logs?"+scope), "logs"), 1)
		f := up.await(t)
		eq(t, "path", f.path, "/v1/logs")
		eq(t, "upstream status", f.status, http.StatusBadRequest)
		if !bytes.Equal(f.body, body) {
			t.Fatal("the forward is not byte-verbatim")
		}
	})

	t.Run("a gzipped body forwards still gzipped with its encoding relayed", func(t *testing.T) {
		env.Reset(t)
		zipped := gzipped(pb(okTraceRequest("my-service", repo, ws, traceIDB, spanIDB)))
		r := exporter.do(http.MethodPost, ingestBase+"traces", protobufCT, zipped, map[string]string{"Content-Encoding": "gzip"})
		eq(t, "status", r.status, http.StatusOK)
		eq(t, "stored", size(q("/traces/"+traceIDB+"?"+scope), "trace", "spans"), 1)
		f := up.await(t)
		if !bytes.Equal(f.body, zipped) {
			t.Fatal("the gzipped forward was altered")
		}
		eq(t, "encoding", f.contentEncoding, "gzip")
		eq(t, "content type", f.contentType, protobufCT)
	})

	t.Run("metrics are forwarded too, and a missing content type is sent as protobuf", func(t *testing.T) {
		env.Reset(t)
		body := pb(metricsRequest("my-service", repo, ws, 1, 1))
		eq(t, "status", exporter.post(ingestBase+"metrics", "", body).status, http.StatusOK)
		f := up.await(t)
		eq(t, "path", f.path, "/v1/metrics")
		eq(t, "content type", f.contentType, protobufCT)
		eq(t, "stored", size(q("/metrics?"+scope), "metrics"), 2)
	})

	t.Run("an unreadable batch is refused here and passed on anyway", func(t *testing.T) {
		env.Reset(t)
		before := q("/store")
		r := exporter.post(ingestBase+"traces", protobufCT, []byte{0xff, 0xff, 0xff, 0x13})
		eq(t, "refused", r.status, http.StatusBadRequest)
		mustContain(t, "refusal", r.message(), "Malformed OTLP protobuf payload")
		eq(t, "forwarded", up.await(t).status, http.StatusOK)
		after := q("/store")
		eq(t, "sourceCount", at(after, "sourceCount"), at(before, "sourceCount"))
		eq(t, "totalBytes", at(after, "totalBytes"), at(before, "totalBytes"))
	})

	t.Run("every way the parent fails stops at this process", func(t *testing.T) {
		env.Reset(t)
		const slowTrace, refusedTrace = "aa11aa11aa11aa11aa11aa11aa11aa11", "bb22bb22bb22bb22bb22bb22bb22bb22"
		const slowSpan, refusedSpan = "aa11aa11aa11aa11", "bb22bb22bb22bb22"
		traces0, logs0 := up.count("/v1/traces"), up.count("/v1/logs")

		// (a) the slow parent: the exporter never waits for it.
		up.set("/v1/traces", func(w http.ResponseWriter) { time.Sleep(1500 * time.Millisecond); w.WriteHeader(http.StatusOK) })
		started := time.Now()
		exporter.ingest("traces", pb(okTraceRequest("uf-parent", repo, ws, slowTrace, slowSpan)))
		if elapsed := time.Since(started); elapsed > time.Second {
			t.Fatalf("the ingest waited for the slow parent: %v", elapsed)
		}
		eq(t, "slow forward", up.await(t).status, http.StatusOK)

		// (b) the parent that is up and refuses the copy.
		up.set("/v1/traces", func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) })
		exporter.ingest("traces", pb(errorTraceRequest("uf-parent", repo, ws, refusedTrace, refusedSpan)))
		eq(t, "refused forward", up.await(t).status, http.StatusServiceUnavailable)
		up.set("/v1/traces", nil)

		// (c) the parent that accepts and says nothing.
		up.set("/v1/logs", func(w http.ResponseWriter) {
			if hj, ok := w.(*statusRecorder).ResponseWriter.(http.Hijacker); ok {
				if c, _, err := hj.Hijack(); err == nil {
					_ = c.Close()
				}
			}
		})
		exporter.ingest("logs", pb(logsRequest("uf-parent", repo, ws, logspb.SeverityNumber_SEVERITY_NUMBER_WARN, "said into the void", refusedTrace)))
		eq(t, "hung up", up.await(t).status, 0)
		up.set("/v1/logs", nil)

		v := q("/traces/" + refusedTrace + "?" + scope)
		eq(t, "spans", size(v, "trace", "spans"), 1)
		eq(t, "spanId", at(v, "trace", "spans", 0, "spanId"), refusedSpan)
		eq(t, "logs", size(v, "trace", "logs"), 1)
		eq(t, "log", at(v, "trace", "logs", 0, "body"), "said into the void")
		w := q("/logs?" + scope + "&minSeverity=WARN")
		eq(t, "warn logs", size(w, "logs"), 1)
		eq(t, "severityText", at(w, "logs", 0, "severityText"), "WARN")
		// No retry, no queue: three exports, three forwards.
		eq(t, "traces forwarded", up.count("/v1/traces")-traces0, 2)
		eq(t, "logs forwarded", up.count("/v1/logs")-logs0, 1)
	})
}

// Ported from OtelTeeUnreachableTest: an unreachable parent is invisible to the local ingest.
func TestOTLPTeeUnreachable(t *testing.T) {
	env := testkit.Start(t)
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder("http://127.0.0.1:1", nil)
	base := serve(t, d)
	anon(t, base).ingest("traces", pb(okTraceRequest("my-service", "repo-1", "ws-1", traceIDA, spanIDA)))
	admin := as(t, base, env.Idp.Mint(t, "operator", "qits:admin"))
	eq(t, "stored", size(admin.ok(queryBase+"/traces/"+traceIDA+"?repositoryId=repo-1&workspaceId=ws-1"), "trace", "spans"), 1)
}

// Ported from stories/buffer/BufferEvictionIT. The Go ring evicts by byte
// quota per (source, kind) rather than by the reported per-source span count, so
// the story is told with a small quota: the batch is relayed upstream whole
// first, the bucket keeps the newest spans oldest-out, /store counts what left,
// and the trace list is bounded on top with total and truncated beside it.
func TestBufferEviction(t *testing.T) {
	const (
		repo  = "uf-buffer"
		ws    = "ws-41"
		batch = 2001
	)
	env := testkit.Start(t)
	up := newUpstream(t)
	ring := telemetry.NewRingStore(env.Pool, telemetry.RingConfig{SegmentCount: 4, KindQuotaBytes: 256 * 1024, Now: env.Clock.Now})
	d := depsOf(env)
	d.Ring = ring
	d.Query = &telemetry.QueryService{Ring: ring, Now: env.Clock.Now}
	d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
	base := serve(t, d)
	admin := as(t, base, env.Idp.Mint(t, "operator", "qits:admin"))
	scope := "repositoryId=" + repo + "&workspaceId=" + ws
	q := func(path string) any { return admin.ok(queryBase + path) }
	trace := func(i int) string { return fmt.Sprintf("%032x", i+1) }

	eq(t, "evicted before", at(q("/store"), "evictedSpans"), 0)
	spans := make([]*tracepb.Span, batch)
	for i := range spans {
		spans[i] = defaultSpan(trace(i), fmt.Sprintf("%016x", i+1), fmt.Sprintf("GET /chatty/%d", i))
	}
	body := pb(traceRequest(resource("uf-chatty", repo, ws), spans...))
	anon(t, base).ingest("traces", body)
	f := up.await(t)
	if f.status != http.StatusOK || !bytes.Equal(f.body, body) {
		t.Fatalf("the batch was not relayed whole: status %d, %d of %d bytes", f.status, len(f.body), len(body))
	}

	held := num(at(find(q("/sources"), "key", "_workspace/"+testkit.ProjectSlug+"/"+repo+"/"+ws, "sources"), "spans"))
	evicted := num(at(q("/store"), "evictedSpans"))
	if evicted <= 0 || held <= 0 || held+evicted != batch {
		t.Fatalf("held %v + evicted %v must be the batch of %d, both above zero", held, evicted, batch)
	}
	eq(t, "the oldest span's page", size(q("/traces/"+trace(0)+"?"+scope), "trace", "spans"), 0)
	v := q("/traces/" + trace(batch-1) + "?" + scope)
	eq(t, "the newest span", at(v, "trace", "spans", 0, "name"), fmt.Sprintf("GET /chatty/%d", batch-1))
	w := q("/traces?" + scope)
	eq(t, "page", size(w, "traces"), 200)
	eq(t, "total", at(w, "total"), held)
	eq(t, "truncated", at(w, "truncated"), true)
}

// Load shedding at the ingest door: INFO logs and OK spans over a source's
// rate are shed and counted; WARN+ logs and error spans never are.
func TestIngestShedding(t *testing.T) {
	env := testkit.Start(t)
	d := depsOf(env)
	d.Shedder = telemetry.NewLoadShedder(1, nil, env.Clock.Now)
	base := serve(t, d)
	exporter := anon(t, base)
	admin := as(t, base, env.Idp.Mint(t, "operator", "qits:admin"))
	env.Clock.FixAt(time.Now())
	defer env.Clock.Release()

	ok := traceRequest(resource("shed-svc", "", ""),
		defaultSpan(traceIDA, spanIDA, "one"), defaultSpan(traceIDA, spanIDB, "two"), defaultSpan(traceIDB, "d9ad6b7169203339", "three"))
	exporter.ingest("traces", pb(ok))
	logs := logsRequest("shed-svc", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "kept", "")
	more := logsRequest("shed-svc", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "shed", "")
	logs.ResourceLogs[0].ScopeLogs[0].LogRecords = append(logs.ResourceLogs[0].ScopeLogs[0].LogRecords, more.ResourceLogs[0].ScopeLogs[0].LogRecords...)
	exporter.ingest("logs", pb(logs))
	exporter.ingest("logs", pb(logsRequest("shed-svc", "", "", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "never shed", "")))

	s := find(admin.ok(queryBase+"/sources"), "key", "_service/shed-svc", "sources")
	eq(t, "spans kept", at(s, "spans"), 1)
	// The window is per source, not per kind: the span already spent it, so
	// both INFO lines are shed and only the ERROR is kept.
	eq(t, "logs kept", at(s, "logs"), 1)
	eq(t, "the ERROR survives", at(admin.ok(queryBase+"/logs?source=_service/shed-svc"), "logs", 0, "body"), "never shed")
	if num(at(s, "shedCount")) < 4 {
		t.Fatalf("shedCount: %v", at(s, "shedCount"))
	}
}
