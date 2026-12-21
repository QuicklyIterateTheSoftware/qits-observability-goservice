package telemetry_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// The forwarder half of OtelTeeTest and OtelTeeUnreachableTest: with an upstream configured every
// export is relayed byte-verbatim to <endpoint>/v1/<signal>, and an upstream that is unreachable or
// rejects the export is swallowed (logged at DEBUG only).

type forwarded struct {
	method, path, contentType, contentEncoding string
	body                                       []byte
}

// upstreamStub answers every POST with status and reports what it received.
func upstreamStub(t *testing.T, status int) (*httptest.Server, <-chan forwarded) {
	t.Helper()
	got := make(chan forwarded, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- forwarded{r.Method, r.URL.Path, r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding"), body}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

func awaitForward(t *testing.T, got <-chan forwarded) forwarded {
	t.Helper()
	select {
	case f := <-got:
		return f
	case <-time.After(5 * time.Second):
		t.Fatal("upstream stub never received the forwarded export")
		return forwarded{}
	}
}

// logSink is a slog.Handler that hands every record's message to a channel.
type logSink chan string

func (s logSink) Enabled(context.Context, slog.Level) bool      { return true }
func (s logSink) Handle(_ context.Context, r slog.Record) error { s <- r.Message; return nil }
func (s logSink) WithAttrs([]slog.Attr) slog.Handler            { return s }
func (s logSink) WithGroup(string) slog.Handler                 { return s }

func awaitLog(t *testing.T, logs logSink, want string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case msg := <-logs:
			if msg == want {
				return
			}
		case <-deadline:
			t.Fatalf("never logged %q", want)
		}
	}
}

func TestForwarderTeesTraceExportByteVerbatim(t *testing.T) {
	srv, got := upstreamStub(t, http.StatusOK)
	body, _ := proto.Marshal(fxOkTraceRequest(t, "my-service", "repo-1", "wt-1", traceIDA, spanIDA))

	// Surrounding blanks and a trailing slash on the endpoint are tolerated.
	fwd := telemetry.NewOtelForwarder("  "+srv.URL+"/  ", nil)
	sent := append([]byte(nil), body...)
	fwd.Forward("traces", "application/x-protobuf", "", sent)
	// The forwarder copies the body: the caller may reuse its buffer at once.
	for i := range sent {
		sent[i] = 0
	}

	f := awaitForward(t, got)
	if f.method != http.MethodPost || f.path != "/v1/traces" {
		t.Errorf("forwarded %s %s", f.method, f.path)
	}
	if !bytes.Equal(f.body, body) {
		t.Error("forward must be byte-verbatim")
	}
	if f.contentType != "application/x-protobuf" || f.contentEncoding != "" {
		t.Errorf("headers: type=%q encoding=%q", f.contentType, f.contentEncoding)
	}
}

func TestForwarderRelaysGzippedBodyUndecompressed(t *testing.T) {
	srv, got := upstreamStub(t, http.StatusOK)
	raw, _ := proto.Marshal(fxOkTraceRequest(t, "my-service", "repo-1", "wt-1", traceIDB, spanIDB))
	gz := gzipBytes(t, raw)

	telemetry.NewOtelForwarder(srv.URL, slog.Default()).Forward("traces", "application/x-protobuf", "gzip", gz)

	f := awaitForward(t, got)
	if !bytes.Equal(f.body, gz) || f.contentEncoding != "gzip" || f.contentType != "application/x-protobuf" {
		t.Errorf("forwarded type=%q encoding=%q same=%v", f.contentType, f.contentEncoding, bytes.Equal(f.body, gz))
	}
}

func TestForwarderDefaultsTheContentTypeToProtobuf(t *testing.T) {
	srv, got := upstreamStub(t, http.StatusOK)
	telemetry.NewOtelForwarder(srv.URL, nil).Forward("metrics", "", "", []byte{1, 2, 3})
	if f := awaitForward(t, got); f.contentType != "application/x-protobuf" || f.path != "/v1/metrics" {
		t.Errorf("forwarded %q to %s", f.contentType, f.path)
	}
}

func TestForwarderSwallowsAnUpstreamRejection(t *testing.T) {
	srv, got := upstreamStub(t, http.StatusBadRequest)
	logs := make(logSink, 16)
	body, _ := proto.Marshal(fxLogsRequest(t, "my-service", "repo-1", "wt-1", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "it broke", traceIDA))

	telemetry.NewOtelForwarder(srv.URL, slog.New(logs)).Forward("logs", "application/x-protobuf", "", body)

	f := awaitForward(t, got)
	if f.path != "/v1/logs" || !bytes.Equal(f.body, body) {
		t.Errorf("forwarded %s", f.path)
	}
	awaitLog(t, logs, "OTLP forward rejected upstream")
}

func TestForwarderSwallowsAnUnreachableUpstream(t *testing.T) {
	// A port that was listening a moment ago and is not now: the connect fails fast.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	logs := make(logSink, 16)
	telemetry.NewOtelForwarder("http://"+addr, slog.New(logs)).Forward("traces", "application/x-protobuf", "", []byte{1})
	awaitLog(t, logs, "OTLP forward failed")
}

func TestForwarderSkipsATargetThatIsNoURL(t *testing.T) {
	logs := make(logSink, 16)
	telemetry.NewOtelForwarder("::not a url", slog.New(logs)).Forward("traces", "", "", []byte{1})
	awaitLog(t, logs, "OTLP forward skipped")
}

func TestForwarderIsDisabledWithoutAnEndpoint(t *testing.T) {
	logs := make(logSink, 16)
	telemetry.NewOtelForwarder("  ", slog.New(logs)).Forward("traces", "", "", []byte{1})
	var nilForwarder *telemetry.OtelForwarder
	nilForwarder.Forward("traces", "", "", []byte{1})
	select {
	case msg := <-logs:
		t.Fatalf("a disabled forwarder did something: %q", msg)
	case <-time.After(50 * time.Millisecond):
	}
}
