package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

const (
	soon    = 10 * time.Second
	briefly = 300 * time.Millisecond
)

// stream is one reader of /observability/stream.
type stream struct {
	t    *testing.T
	conn *websocket.Conn
	feed *telemetry.LiveFeed
}

func dialStream(t *testing.T, base, token string, feed *telemetry.LiveFeed) *stream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), soon)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+"/observability/stream",
		&websocket.DialOptions{HTTPHeader: bearerHeader(token)})
	if err != nil {
		t.Fatalf("dial stream: %v", err)
	}
	conn.SetReadLimit(1 << 20)
	s := &stream{t: t, conn: conn, feed: feed}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return s
}

func (s *stream) send(frame string) {
	s.t.Helper()
	if err := s.conn.Write(context.Background(), websocket.MessageText, []byte(frame)); err != nil {
		s.t.Fatalf("write frame: %v", err)
	}
}

// subscribe sends a subscribe frame and waits until the server has handled it.
func (s *stream) subscribe(groups string) {
	s.t.Helper()
	before := s.feed.SubscribeFrames()
	s.send(`{"subscribe":` + groups + `}`)
	deadline := time.Now().Add(soon)
	for s.feed.SubscribeFrames() <= before {
		if time.Now().After(deadline) {
			s.t.Fatal("the server never handled the subscribe frame")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// next answers the next frame within d, raw and decoded, or nil when none came.
func (s *stream) next(d time.Duration) (string, map[string]any) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	_, data, err := s.conn.Read(ctx)
	if err != nil {
		return "", nil
	}
	var v map[string]any
	if err := json.Unmarshal(data, &v); err != nil {
		s.t.Fatalf("frame is not JSON: %s", data)
	}
	return string(data), v
}

func (s *stream) must() map[string]any {
	s.t.Helper()
	_, v := s.next(soon)
	if v == nil {
		s.t.Fatal("no frame arrived")
	}
	return v
}

func (s *stream) quiet(why string) {
	s.t.Helper()
	if raw, v := s.next(briefly); v != nil {
		s.t.Fatalf("%s, yet a frame arrived: %s", why, raw)
	}
}

func cond(field, op, value string) string {
	return fmt.Sprintf(`{"field":%q,"op":%q,"value":%q}`, field, op, value)
}

func group(conds ...string) string { return `{"conditions":[` + strings.Join(conds, ",") + `]}` }

func groups(gs ...string) string { return "[" + strings.Join(gs, ",") + "]" }

var uniq atomic.Int64

func unique(label string) string { return fmt.Sprintf("svc-%s-%d", label, uniq.Add(1)) }

// Ported from TelemetryStreamSocketTest: a real WebSocket, real OTLP posted to
// the ingest door, frames read back off the socket. Where a test says "only
// this arrives" it posts the unwanted records first and the wanted one last:
// one dispatcher and one queue per connection keep the order.
func TestLiveStream(t *testing.T) {
	env := testkit.Start(t)
	token := env.Idp.Mint(t, "operator", "qits:admin")
	exporter := func(service string) client { return svc(t, env, env.URL, service) }
	dial := func(t *testing.T) *stream { return dialStream(t, env.URL, token, env.LiveFeed) }
	log := func(service string, sev logspb.SeverityNumber, body string) {
		exporter(service).ingest("logs", pb(logsRequest(service, "", "", sev, body, traceIDA)))
	}

	t.Run("only the matching record arrives, in the envelope", func(t *testing.T) {
		wanted, other := unique("wanted"), unique("other")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", wanted), cond("kind", "exact", "log"))))
		log(other, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "another service")
		exporter(wanted).ingest("traces", pb(okTraceRequest(wanted, "", "", traceIDA, spanIDA)))
		log(wanted, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "the one that matches")

		raw, f := c.next(soon)
		if f == nil {
			t.Fatal("no frame arrived")
		}
		order := []int{strings.Index(raw, `"kind"`), strings.Index(raw, `"receivedAtMillis"`), strings.Index(raw, `"source"`), strings.Index(raw, `"record"`)}
		for i := 1; i < len(order); i++ {
			if order[i-1] < 0 || order[i] <= order[i-1] {
				t.Fatalf("the envelope is kind, receivedAtMillis, source, record: %s", raw)
			}
		}
		eq(t, "kind", f["kind"], "log")
		if num(f["receivedAtMillis"]) <= 0 {
			t.Fatalf("receivedAtMillis: %v", f["receivedAtMillis"])
		}
		eq(t, "source", f["source"], telemetry.ServiceKeyPrefix+wanted)
		r := f["record"]
		eq(t, "body", at(r, "body"), "the one that matches")
		eq(t, "severityNumber", at(r, "severityNumber"), 17)
		eq(t, "serviceName", at(r, "serviceName"), wanted)
		eq(t, "traceId", at(r, "traceId"), traceIDA)
		eq(t, "resource", at(r, "resourceAttributes", "service.name"), wanted)
		c.quiet("nothing else matched")
	})

	t.Run("a span frame carries the span with its events", func(t *testing.T) {
		service := unique("spans")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", service), cond("event", "exact", "exception"))))
		exporter(service).ingest("traces", pb(okTraceRequest(service, "", "", traceIDB, spanIDB)))
		exporter(service).ingest("traces", pb(errorTraceRequest(service, "", "", traceIDA, spanIDA)))
		f := c.must()
		eq(t, "kind", f["kind"], "span")
		r := f["record"]
		eq(t, "traceId", at(r, "traceId"), traceIDA)
		eq(t, "status", at(r, "status"), "ERROR")
		eq(t, "durationMs", at(r, "durationMs"), 250)
		eq(t, "event", at(r, "events", 0, "name"), "exception")
		eq(t, "exception.type", at(r, "events", 0, "attributes", "exception.type"), "java.lang.IllegalStateException")
	})

	t.Run("a metric frame carries the metric", func(t *testing.T) {
		service := unique("metrics")
		c := dial(t)
		c.subscribe(groups(group(cond("kind", "exact", "metric"), cond("service", "exact", service), cond("name", "exact", "jvm.memory.used"))))
		exporter(service).ingest("metrics", pb(metricsRequest(service, "", "", 123.5, 7)))
		f := c.must()
		eq(t, "kind", f["kind"], "metric")
		eq(t, "name", at(f, "record", "name"), "jvm.memory.used")
		eq(t, "type", at(f, "record", "type"), "GAUGE")
		eq(t, "value", at(f, "record", "value"), 123.5)
		c.quiet("the counter in the same batch did not match")
	})

	t.Run("a workspace record names its workspace source", func(t *testing.T) {
		service := unique("workspace")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", service), `{"field":"resource","key":"qits.workspace.id","op":"exact","value":"ws-9"}`)))
		inContract(t, env, env.URL, "repo-7", "ws-9").ingest("logs", pb(logsRequest(service, "repo-7", "ws-9", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "hi", "")))
		eq(t, "source", c.must()["source"], "_workspace/contract/repo-7/ws-9")
	})

	t.Run("groups are ORed", func(t *testing.T) {
		one, two := unique("one"), unique("two")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", one)), group(cond("service", "exact", two))))
		log(one, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "first")
		log(two, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "second")
		eq(t, "first", at(c.must(), "record", "body"), "first")
		eq(t, "second", at(c.must(), "record", "body"), "second")
	})

	t.Run("a subscribe frame replaces the filters", func(t *testing.T) {
		before, after := unique("before"), unique("after")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", before))))
		c.subscribe(groups(group(cond("service", "exact", after))))
		log(before, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "no longer wanted")
		log(after, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "wanted now")
		eq(t, "body", at(c.must(), "record", "body"), "wanted now")
	})

	t.Run("a malformed frame is answered and the old filters stay", func(t *testing.T) {
		kept, other := unique("kept"), unique("other")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", kept))))

		c.send(`{"subscribe":[{"conditions":[{"field":"level","op":"exact","value":"x"}]}]}`)
		mustContain(t, "unknown field", fmt.Sprint(c.must()["error"]), "unknown field 'level'")
		c.send("not json at all")
		mustContain(t, "not JSON", fmt.Sprint(c.must()["error"]), "not JSON")
		c.send(`{"subscribe":"everything"}`)
		if _, ok := c.must()["error"]; !ok {
			t.Fatal("a subscribe that is not an array must be answered with an error")
		}
		// A binary frame is not a subscribe frame and is ignored.
		if err := c.conn.Write(context.Background(), websocket.MessageBinary, []byte{1, 2, 3}); err != nil {
			t.Fatal(err)
		}

		log(other, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "not asked for")
		log(kept, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "still asked for")
		eq(t, "body", at(c.must(), "record", "body"), "still asked for")
	})

	t.Run("a new connection is subscribed to nothing", func(t *testing.T) {
		c := dial(t)
		log(unique("silent"), logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "nobody asked")
		c.quiet("nobody subscribed")
	})

	t.Run("an empty subscribe means nothing", func(t *testing.T) {
		service := unique("emptied")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", service))))
		c.subscribe("[]")
		log(service, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "no longer asked")
		c.quiet("the filters were emptied")
	})

	t.Run("an empty group means everything", func(t *testing.T) {
		service := unique("everything")
		c := dial(t)
		c.subscribe(groups(group()))
		log(service, logspb.SeverityNumber_SEVERITY_NUMBER_DEBUG, "anything at all")
		eq(t, "service", at(c.must(), "record", "serviceName"), service)
	})

	t.Run("two connections each get only what they asked for", func(t *testing.T) {
		mine, yours := unique("mine"), unique("yours")
		one, two := dial(t), dial(t)
		one.subscribe(groups(group(cond("service", "exact", mine))))
		two.subscribe(groups(group(cond("service", "exact", yours))))
		log(mine, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "for one")
		log(yours, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, "for two")
		eq(t, "one", at(one.must(), "record", "body"), "for one")
		eq(t, "two", at(two.must(), "record", "body"), "for two")
		one.quiet("one asked only for its own service")
	})

	t.Run("ingest is unaffected by a closed reader", func(t *testing.T) {
		service := unique("gone")
		c := dial(t)
		c.subscribe(groups(group(cond("service", "exact", service))))
		_ = c.conn.Close(websocket.StatusNormalClosure, "bye")
		log(service, logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "nobody is left to read this")
		admin := as(t, env.URL, token)
		eq(t, "stored", size(admin.ok(queryBase+"/logs?source="+telemetry.ServiceKeyPrefix+service), "logs"), 1)
	})
}

// Ported from TelemetryStreamOverflowTest: with a queue of two frames, a reader
// that cannot keep up loses records and is told how many; every record is
// either sent or counted, and the connection recovers.
func TestLiveStreamOverflow(t *testing.T) {
	const batch = 500
	env := testkit.Start(t)
	feed := telemetry.NewLiveFeed(2, 1024, nil)
	t.Cleanup(feed.Close)
	d := depsOf(env)
	d.LiveFeed = feed
	base := serve(t, d)
	service := unique("flood")
	c := dialStream(t, base, env.Idp.Mint(t, "operator", "qits:admin"), feed)
	c.subscribe(groups(group(cond("service", "exact", service))))

	flood := func(n int, prefix string) []byte {
		req := logsRequest(service, "", "", logspb.SeverityNumber_SEVERITY_NUMBER_INFO, prefix+"0", "")
		recs := req.ResourceLogs[0].ScopeLogs[0].LogRecords
		for i := 1; i < n; i++ {
			recs = append(recs, &logspb.LogRecord{
				TimeUnixNano:   uint64(1_000_000_000 + i),
				SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
				Body:           strBody(fmt.Sprintf("%s%d", prefix, i)),
			})
		}
		req.ResourceLogs[0].ScopeLogs[0].LogRecords = recs
		return pb(req)
	}
	svc(t, env, base, service).ingest("logs", flood(batch, "line "))

	var records, notices int
	var dropped int64
	for int64(records)+dropped < batch {
		raw, f := c.next(soon)
		if f == nil {
			t.Fatalf("the stream went quiet with %d sent and %d counted as dropped", records, dropped)
		}
		if n, ok := f["dropped"]; ok {
			if num(n) <= 0 {
				t.Fatalf("a notice without a count: %s", raw)
			}
			dropped += int64(num(n))
			notices++
			continue
		}
		eq(t, "kind", f["kind"], "log")
		records++
	}
	eq(t, "every record is sent or counted", int64(records)+dropped, batch)
	if notices == 0 || dropped == 0 {
		t.Fatalf("a queue of 2 held a batch of %d: %d notices, %d dropped", batch, notices, dropped)
	}

	svc(t, env, base, service).ingest("logs", flood(1, "after "))
	eq(t, "recovered", at(c.must(), "record", "body"), "after 0")
}
