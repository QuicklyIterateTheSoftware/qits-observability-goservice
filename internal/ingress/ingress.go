// Package ingress puts the platform edge's credential gate and CORS rules in
// front of qits-observability-goservice when it serves direct TLS (`tls: wildcard`).
// OTLP ingest (/observability/api/otel/v1/*) stays open to exporters without a
// credential. One that is sent is checked here, and internal/server judges it.
package ingress

import (
	"net/http"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/cors"
)

// HealthPaths are the deployer's readiness/liveness probes under /observability/q.
var HealthPaths = []string{
	"/observability/q/health",
	"/observability/q/health/live",
	"/observability/q/health/ready",
	"/observability/q/health/started",
}

// AnonymousPaths are OTLP ingest prefixes open without credentials on both ports.
var AnonymousPaths = []string{
	"/observability/api/otel/v1",
}

// Options configure Wrap.
type Options struct {
	Gate   *auth.Normalizer
	CORS   bool
	Domain string
}

// Wrap puts CORS and the credential gate in front of h.
func Wrap(h http.Handler, o Options) http.Handler {
	out := h
	if o.Gate != nil {
		o.Gate.HealthPaths = append([]string{}, HealthPaths...)
		o.Gate.AnonymousPaths = append([]string{}, AnonymousPaths...)
		out = o.Gate.Middleware(h)
	}
	if o.CORS {
		out = cors.Middleware(o.Domain)(out)
	}
	return out
}
