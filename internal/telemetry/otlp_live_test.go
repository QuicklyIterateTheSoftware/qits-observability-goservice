package telemetry_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// postAs exports logs with the token of service.
func postAs(t *testing.T, env *testkit.Env, service, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, env.URL+"/observability/api/otel/v1/logs", body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Authorization", "Bearer "+env.Idp.Mint(t, "dev-"+service, "qits:system"))
	return http.DefaultClient.Do(req)
}

func TestOTLPIngestFormatsGzipAndAuthRules(t *testing.T) {
	env := testkit.Start(t)

	logReq := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "svc-otlp"}}},
				},
			},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:   uint64(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano()),
					SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
					SeverityText:   "INFO",
					Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "hello otlp"}},
				}},
			}},
		}},
	}

	// 1. A protobuf POST with the service's token must succeed (200).
	pbBytes, err := proto.Marshal(logReq)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := postAs(t, env, "svc-otlp", "application/x-protobuf", bytes.NewReader(pbBytes))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("protobuf OTLP ingest: want 200, got %d", resp.StatusCode)
	}

	// 2. A JSON POST must succeed (200) and return {}.
	jsonBytes, err := protojson.Marshal(logReq)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = postAs(t, env, "svc-otlp", "application/json", bytes.NewReader(jsonBytes))
	if err != nil {
		t.Fatal(err)
	}
	var jsonResp map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&jsonResp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("JSON OTLP ingest: want 200, got %d", resp.StatusCode)
	}

	// 3. Gzipped protobuf POST must succeed (200).
	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	_, _ = gzw.Write(pbBytes)
	_ = gzw.Close()
	req, _ := http.NewRequest(http.MethodPost, env.URL+"/observability/api/otel/v1/logs", bytes.NewReader(gzBuf.Bytes()))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Authorization", "Bearer "+env.Idp.Mint(t, "dev-svc-otlp", "qits:system"))
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("gzipped protobuf OTLP ingest: want 200, got %d", resp.StatusCode)
	}

	// 4. Malformed protobuf must return 400.
	resp, err = postAs(t, env, "svc-otlp", "application/x-protobuf", bytes.NewReader([]byte{0xff, 0xff, 0xff}))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed protobuf: want 400, got %d", resp.StatusCode)
	}

	// 5. Query endpoint rejects anonymous caller with 401.
	resp, err = http.Get(env.URL + "/observability/api/telemetry/sources")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("anonymous query: want 401, got %d", resp.StatusCode)
	}

	// 6. qits:agent can read sources (200) and sees 3 ingested logs, but gets 403 on dismissErrorIssue.
	agentToken := env.Idp.Mint(t, "agent-1", "qits:agent")
	req, _ = http.NewRequest(http.MethodGet, env.URL+"/observability/api/telemetry/sources", nil)
	req.Header.Set("Authorization", "Bearer "+agentToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var srcResp struct {
		Sources []struct {
			Key  string `json:"key"`
			Logs int    `json:"logs"`
		} `json:"sources"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&srcResp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(srcResp.Sources) != 1 || srcResp.Sources[0].Logs != 3 {
		t.Fatalf("agent sources: status=%d resp=%+v", resp.StatusCode, srcResp)
	}

	req, _ = http.NewRequest(http.MethodPost, env.URL+"/observability/api/error-issues/0123456789abcdef0123456789abcdef/dismiss", nil)
	req.Header.Set("Authorization", "Bearer "+agentToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("agent dismissErrorIssue: want 403, got %d", resp.StatusCode)
	}
}

func TestLiveWebSocketStreamFiltering(t *testing.T) {
	env := testkit.Start(t)
	token := env.Idp.Mint(t, "operator", "qits:admin")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(env.URL, "http") + "/observability/stream"
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}},
	})
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer conn.CloseNow()

	// Subscribe to logs from svc-live only.
	sub := `{"subscribe":[{"conditions":[{"field":"kind","op":"exact","value":"log"},{"field":"service","op":"exact","value":"svc-live"}]}]}`
	if err := conn.Write(ctx, websocket.MessageText, []byte(sub)); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}
	// Give the server read loop a brief moment to apply the subscription before ingesting.
	time.Sleep(50 * time.Millisecond)

	// Ingest one non-matching log and one matching log.
	postLog := func(service, body string) {
		req := &collogspb.ExportLogsServiceRequest{
			ResourceLogs: []*logspb.ResourceLogs{{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{
						{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: service}}},
					},
				},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{
						TimeUnixNano:   uint64(time.Now().UnixNano()),
						SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
						SeverityText:   "INFO",
						Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: body}},
					}},
				}},
			}},
		}
		b, _ := proto.Marshal(req)
		resp, err := postAs(t, env, service, "application/x-protobuf", bytes.NewReader(b))
		if err != nil {
			t.Fatalf("post log %s: %v", service, err)
		}
		resp.Body.Close()
	}

	postLog("svc-ignored", "ignore me")
	postLog("svc-live", "deliver me")

	_, msg, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read ws frame: %v", err)
	}
	var frame struct {
		Kind   string `json:"kind"`
		Source string `json:"source"`
		Record struct {
			Body        string `json:"body"`
			ServiceName string `json:"serviceName"`
		} `json:"record"`
	}
	if err := json.Unmarshal(msg, &frame); err != nil {
		t.Fatalf("unmarshal frame %s: %v", string(msg), err)
	}
	if frame.Kind != "log" || frame.Source != "_service/svc-live" || frame.Record.Body != "deliver me" {
		t.Fatalf("unexpected live frame: %+v", frame)
	}

	// Send an invalid subscribe message and verify an error frame is returned.
	if err := conn.Write(ctx, websocket.MessageText, []byte(`{"subscribe":[{"conditions":[{"field":"service","op":"regex","value":"x"}]}]}`)); err != nil {
		t.Fatalf("write invalid subscribe: %v", err)
	}
	_, errMsg, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read error frame: %v", err)
	}
	var errFrame struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(errMsg, &errFrame)
	if errFrame.Error == "" {
		t.Fatalf("expected non-empty error frame for invalid subscribe, got %s", string(errMsg))
	}
}
