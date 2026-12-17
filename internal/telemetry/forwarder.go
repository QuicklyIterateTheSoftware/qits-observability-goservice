package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// OtelForwarder relays raw OTLP payloads byte-verbatim upstream when
// OTEL_EXPORTER_OTLP_ENDPOINT is configured (managed-service tee).
// Fire-and-forget: never blocks ingest, never fails ingest, logs DEBUG only.
type OtelForwarder struct {
	endpoint string
	client   *http.Client
	log      *slog.Logger
}

// NewOtelForwarder constructs a forwarder; an empty endpoint disables forwarding.
func NewOtelForwarder(endpoint string, log *slog.Logger) *OtelForwarder {
	if log == nil {
		log = slog.Default()
	}
	return &OtelForwarder{
		endpoint: strings.TrimRight(strings.TrimSpace(endpoint), "/"),
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
		log: log,
	}
}

// Forward dispatches an async byte-verbatim POST to <endpoint>/v1/<signal>.
func (f *OtelForwarder) Forward(signal, contentType, contentEncoding string, body []byte) {
	if f == nil || f.endpoint == "" {
		return
	}
	payload := append([]byte(nil), body...)
	if contentType == "" {
		contentType = "application/x-protobuf"
	}
	target := f.endpoint + "/v1/" + signal
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(payload))
		if err != nil {
			f.log.Debug("OTLP forward skipped", "signal", signal, "error", err)
			return
		}
		req.Header.Set("Content-Type", contentType)
		if contentEncoding != "" {
			req.Header.Set("Content-Encoding", contentEncoding)
		}
		resp, err := f.client.Do(req)
		if err != nil {
			f.log.Debug("OTLP forward failed", "signal", signal, "target", target, "error", err)
			return
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 400 {
			f.log.Debug("OTLP forward rejected upstream", "signal", signal, "target", target, "status", resp.StatusCode)
		}
	}()
}
