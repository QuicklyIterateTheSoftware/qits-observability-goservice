// Package upstream provides the temporary cutover proxy to legacy Java
// qits-observability (qits-4041). When the `observability-go` toggle is off,
// requests — including OTLP ingest, SSE/streaming responses, and /observability/stream
// WebSockets — are forwarded transparently to QITS_OBSERVABILITY_JAVA_ORIGIN.
package upstream

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

// ToggleReader abstracts qits-integrations-golib/toggles.Client.
type ToggleReader interface {
	BoolOr(ctx context.Context, slug string, fallback bool) bool
}

// Proxy forwards requests to the legacy Java qits-observability origin.
type Proxy struct {
	origin       *url.URL
	reverse      *httputil.ReverseProxy
	toggles      ToggleReader
	toggleSlug   string
	defaultUseGo bool
	log          *slog.Logger
}

// New constructs a Proxy for origin (empty disables proxying).
func New(origin string, toggles ToggleReader, toggleSlug string, defaultUseGo bool, log *slog.Logger) (*Proxy, error) {
	origin = strings.TrimRight(strings.TrimSpace(origin), "/")
	if origin == "" {
		return nil, nil
	}
	u, err := url.Parse(origin)
	if err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	rp := httputil.NewSingleHostReverseProxy(u)
	// Flush immediately for SSE and streaming responses; Go's ReverseProxy also
	// proxies WebSocket upgrades natively.
	rp.FlushInterval = -1
	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Warn("upstream java qits-observability proxy failed",
			"method", r.Method, "path", r.URL.Path, "error", err)
		http.Error(w, "upstream observability service unreachable", http.StatusBadGateway)
	}
	return &Proxy{
		origin:       u,
		reverse:      rp,
		toggles:      toggles,
		toggleSlug:   strings.TrimSpace(toggleSlug),
		defaultUseGo: defaultUseGo,
		log:          log,
	}, nil
}

// Enabled reports whether a legacy Java origin is configured.
func (p *Proxy) Enabled() bool {
	return p != nil && p.reverse != nil
}

// UseGo reports whether the given request should be handled by Go rather than
// proxied to legacy Java. When no proxy is configured, Go always handles it.
func (p *Proxy) UseGo(ctx context.Context) bool {
	if !p.Enabled() {
		return true
	}
	if p.toggleSlug == "" || p.toggles == nil {
		return p.defaultUseGo
	}
	return p.toggles.BoolOr(ctx, p.toggleSlug, p.defaultUseGo)
}

// Forward proxies r to the legacy Java service.
func (p *Proxy) Forward(w http.ResponseWriter, r *http.Request) {
	if !p.Enabled() {
		http.Error(w, "not implemented", http.StatusNotImplemented)
		return
	}
	p.reverse.ServeHTTP(w, r)
}

// Gate wraps a Go handler so that when UseGo(ctx) is false, requests proxy
// transparently to legacy Java instead.
func (p *Proxy) Gate(goHandler http.Handler) http.Handler {
	if !p.Enabled() {
		return goHandler
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.UseGo(r.Context()) {
			goHandler.ServeHTTP(w, r)
			return
		}
		p.Forward(w, r)
	})
}
