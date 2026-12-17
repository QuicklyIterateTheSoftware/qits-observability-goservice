package upstream_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"qits.wohlben.eu/qits-observability-goservice/internal/upstream"
)

type fakeFlag struct {
	on atomic.Bool
}

func (f *fakeFlag) BoolOr(_ context.Context, slug string, fallback bool) bool {
	if slug != "observability-go" {
		return fallback
	}
	return f.on.Load()
}

func TestProxyToggleOffForwardsRESTOTLPSSEAndWebSocket(t *testing.T) {
	var upstreamHits atomic.Int32
	sseRelease := make(chan struct{})

	legacy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		switch r.URL.Path {
		case "/observability/api/telemetry/sources":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"sources":[],"from":"legacy"}`))
		case "/observability/api/otel/v1/logs":
			b, _ := io.ReadAll(r.Body)
			w.Header().Set("X-Legacy-Bytes", fmt.Sprintf("%d", len(b)))
			w.Header().Set("Content-Type", r.Header.Get("Content-Type"))
			w.WriteHeader(http.StatusOK)
		case "/observability/api/sse":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte("data: chunk-1\n\n"))
			fl.Flush()
			<-sseRelease
			_, _ = w.Write([]byte("data: chunk-2\n\n"))
			fl.Flush()
		case "/observability/stream":
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
			if err != nil {
				return
			}
			defer conn.CloseNow()
			typ, msg, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			_ = conn.Write(r.Context(), typ, append([]byte("legacy:"), msg...))
			_ = conn.Close(websocket.StatusNormalClosure, "done")
		default:
			http.NotFound(w, r)
		}
	}))
	defer legacy.Close()

	flag := &fakeFlag{}
	flag.on.Store(false)

	proxy, err := upstream.New(legacy.URL, flag, "observability-go", false, nil)
	if err != nil {
		t.Fatalf("upstream.New: %v", err)
	}

	var nativeHits atomic.Int32
	native := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		nativeHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"sources":[],"from":"go"}`))
	})

	srv := httptest.NewServer(proxy.Gate(native))
	defer srv.Close()

	// 1. Toggle OFF: REST GET proxies to legacy.
	resp, err := http.Get(srv.URL + "/observability/api/telemetry/sources")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `"from":"legacy"`) {
		t.Fatalf("expected legacy response when toggle=false, got %s", string(body))
	}
	if nativeHits.Load() != 0 {
		t.Fatalf("expected 0 native hits when toggle=false, got %d", nativeHits.Load())
	}

	// 2. Toggle OFF: OTLP POST proxies transparently.
	resp, err = http.Post(srv.URL+"/observability/api/otel/v1/logs", "application/x-protobuf", bytes.NewReader([]byte{1, 2, 3, 4}))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Legacy-Bytes") != "4" {
		t.Fatalf("expected legacy OTLP proxy 200 with 4 bytes, got status=%d header=%q", resp.StatusCode, resp.Header.Get("X-Legacy-Bytes"))
	}

	// 3. Toggle OFF: SSE streams chunk-1 immediately (FlushInterval: -1) before upstream closes.
	resp, err = http.Get(srv.URL + "/observability/api/sse")
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(resp.Body)
	line1, err := reader.ReadString('\n')
	if err != nil || strings.TrimSpace(line1) != "data: chunk-1" {
		close(sseRelease)
		resp.Body.Close()
		t.Fatalf("expected immediate SSE chunk-1 before close, got %q err=%v", line1, err)
	}
	close(sseRelease)
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	// 4. Toggle OFF: WebSocket proxies transparently to legacy.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/observability/stream"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial ws via proxy: %v", err)
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte("ping")); err != nil {
		t.Fatalf("ws write: %v", err)
	}
	_, echoed, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("ws read: %v", err)
	}
	conn.CloseNow()
	if string(echoed) != "legacy:ping" {
		t.Fatalf("expected legacy:ping over proxied ws, got %q", string(echoed))
	}

	// 5. Flip toggle ON: serves natively from Go without hitting upstream.
	before := upstreamHits.Load()
	flag.on.Store(true)
	resp, err = http.Get(srv.URL + "/observability/api/telemetry/sources")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `"from":"go"`) {
		t.Fatalf("expected go native response when toggle=true, got %s", string(body))
	}
	if upstreamHits.Load() != before {
		t.Fatalf("expected upstream not called when toggle=true")
	}
	if nativeHits.Load() != 1 {
		t.Fatalf("expected 1 native hit when toggle=true, got %d", nativeHits.Load())
	}
}
