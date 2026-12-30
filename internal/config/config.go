// Package config reads qits-observability-goservice's runtime configuration from
// environment variables, preserving qits-observability defaults alongside
// partition ring buffer and load shedding knobs.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds the service's runtime settings.
type Config struct {
	Addr            string
	TLSAddr         string
	Domain          string
	Environment     string
	DBRetryDeadline time.Duration

	// OTLP ingest limits & upstream tee.
	MaxBodyBytes       int64
	WorkspaceIngest    bool // workspaces may send (qits-5124)
	OtlpForwardURL     string
	SourceMapsEnabled  bool
	SourceMapsBaseURL  string
	SourceMapsMaxBytes int64

	// Quota-driven Postgres partition ring buffer.
	RingSegmentCount     int
	RingKindQuotaBytes   int64 // default 5 MiB per (source, kind) => 15 MiB per source
	MaxMetricSeries      int   // enforced per source, default 500
	MaxPointsPerSeries   int   // default 120
	WorkspaceTTL         time.Duration
	MaxSourcePartitions  int
	WorkspaceCleanupTick time.Duration

	// In-process load shedding (sliding 1-minute window per source).
	ShedDefaultPerMin int
	ShedOverrides     map[string]int

	// Live stream WebSocket back-pressure.
	StreamQueueSize       int
	StreamDispatchBacklog int

	// Error issues (epic qits-2538).
	InAppPrefixes    []string
	IssuesFlushEvery time.Duration
	IssuesPurgeEvery time.Duration
	IssuesMaxPending int
	IssuesHourRetain time.Duration

	// The daily memory table (qits-3830).
	MemoryFlushEvery time.Duration
	MemoryPruneEvery time.Duration
	MemoryRetain     time.Duration
	// MemoryFrom is whose readings of containers the table and the metrics take:
	// nodes-control, or qits-system-go until it is retired (nodes-146).
	MemoryFrom string

	// Metric rules (qits-3215).
	RulesFlushEvery       time.Duration
	RulesEvaluateEvery    time.Duration
	RulesPurgeEvery       time.Duration
	RulesIssueEvery       time.Duration
	RulesMaxPending       int
	RulesTransitionRetain time.Duration

	// Peer service origins.
	GithostEnabled  bool
	GithostURL      string
	GithostTimeout  time.Duration
	ProjectsEnabled bool
	ProjectsURL     string
	ProjectsTimeout time.Duration
	NodesURL        string
	NodesTimeout    time.Duration
	BoardURL        string

	// Direct ingress (tls: wildcard).
	Ingress IngressConfig
}

// IngressConfig toggles direct-ingress features.
type IngressConfig struct {
	TLS  bool
	Gate bool
	CORS bool
}

// Load reads Config from the process environment.
func Load() (Config, error) {
	domain := strings.TrimSpace(os.Getenv("QITS_DOMAIN"))
	env := envOr("QITS_ENVIRONMENT", "dev")

	peer := func(envKey, label, suffix string) string {
		if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
			return strings.TrimRight(v, "/")
		}
		if domain == "" {
			return ""
		}
		return fmt.Sprintf("https://%s.qits.%s%s", label, domain, suffix)
	}

	// The githost is addressed at https://githost.qits.<domain>, as
	// qits-projects and qits-release address it: that host gets the
	// service's bearer by default (httpx.BearerAllowed). The wire alias is
	// the fallback only when no domain is known; peers.NewGitHostBlobs
	// admits whatever origin is configured to the bearer (qits-4266).
	githostURL := peer("QITS_OBSERVABILITY_GITHOST_URL", "githost", "")
	if githostURL == "" {
		githostURL = fmt.Sprintf("http://%s-qits-githost-goservice:8080", env)
	}
	projectsURL := peer("QITS_OBSERVABILITY_PROJECTS_URL", "projects", "/projects/api")
	// nodes-control belongs to the project nodes, so its host has no "qits." in it.
	nodesURL := strings.TrimRight(strings.TrimSpace(os.Getenv("QITS_OBSERVABILITY_NODES_URL")), "/")
	if nodesURL == "" && domain != "" {
		nodesURL = fmt.Sprintf("https://nodes.%s", domain)
	}
	boardURL := strings.TrimRight(strings.TrimSpace(os.Getenv("QITS_OBSERVABILITY_BOARD_URL")), "/")
	if boardURL == "" && domain != "" {
		boardURL = fmt.Sprintf("https://qits.%s", domain)
	}
	sourcemapsURL := peer("QITS_OBSERVABILITY_SOURCEMAPS_BASE_URL", "docs", "/docs")

	kindQuota := envInt64("QITS_OBSERVABILITY_RING_KIND_QUOTA_BYTES", 5*1024*1024)
	if v := strings.TrimSpace(os.Getenv("QITS_TELEMETRY_MAX_BYTES_PER_SOURCE")); v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil && parsed > 0 {
			kindQuota = parsed / 3
		}
	}

	cfg := Config{
		Addr:            envOr("QITS_ADDR", ":8080"),
		TLSAddr:         envOr("QITS_TLS_ADDR", ":443"),
		Domain:          domain,
		Environment:     env,
		DBRetryDeadline: envDuration("QITS_DB_RETRY_DEADLINE", 15*time.Second),

		MaxBodyBytes:       envInt64("QITS_OBSERVABILITY_MAX_BODY_BYTES", 64*1024*1024),
		WorkspaceIngest:    envBool("QITS_OBSERVABILITY_WORKSPACE_INGEST", true),
		OtlpForwardURL:     strings.TrimRight(strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")), "/"),
		SourceMapsEnabled:  envBool("QITS_OBSERVABILITY_SOURCEMAPS_ENABLED", sourcemapsURL != ""),
		SourceMapsBaseURL:  sourcemapsURL,
		SourceMapsMaxBytes: envInt64("QITS_OBSERVABILITY_SOURCEMAPS_MAX_MAP_SIZE", 16*1024*1024),

		RingSegmentCount:     envInt("QITS_OBSERVABILITY_RING_SEGMENTS", 10),
		RingKindQuotaBytes:   kindQuota,
		MaxMetricSeries:      envInt("QITS_TELEMETRY_MAX_METRIC_SERIES_PER_WORKSPACE", 500),
		MaxPointsPerSeries:   envInt("QITS_TELEMETRY_MAX_POINTS_PER_SERIES", 120),
		WorkspaceTTL:         envDuration("QITS_OBSERVABILITY_WORKSPACE_TTL", 24*time.Hour),
		MaxSourcePartitions:  envInt("QITS_OBSERVABILITY_MAX_SOURCE_PARTITIONS", 200),
		WorkspaceCleanupTick: envDuration("QITS_OBSERVABILITY_WORKSPACE_CLEANUP_INTERVAL", 5*time.Minute),

		ShedDefaultPerMin: envInt("QITS_OBSERVABILITY_SHED_LIMIT_PER_MIN", 6000),
		ShedOverrides:     parseOverrides(os.Getenv("QITS_OBSERVABILITY_SHED_OVERRIDES")),

		StreamQueueSize:       envInt("QITS_TELEMETRY_STREAM_QUEUE_SIZE", 256),
		StreamDispatchBacklog: envInt("QITS_TELEMETRY_STREAM_DISPATCH_BACKLOG", 1024),

		InAppPrefixes:    splitCSV(envOr("QITS_OBSERVABILITY_ERROR_ISSUES_IN_APP_PREFIXES", "eu.wohlben.qits.")),
		IssuesFlushEvery: envDuration("QITS_OBSERVABILITY_ERROR_ISSUES_FLUSH_INTERVAL", 10*time.Second),
		IssuesPurgeEvery: envDuration("QITS_OBSERVABILITY_ERROR_ISSUES_PURGE_INTERVAL", time.Hour),
		IssuesMaxPending: envInt("QITS_OBSERVABILITY_ERROR_ISSUES_MAX_PENDING", 1000),
		IssuesHourRetain: envDuration("QITS_OBSERVABILITY_ERROR_ISSUES_HOUR_RETENTION", 30*24*time.Hour),

		MemoryFlushEvery: envDuration("QITS_OBSERVABILITY_MEMORY_FLUSH_INTERVAL", time.Minute),
		MemoryPruneEvery: envDuration("QITS_OBSERVABILITY_MEMORY_PRUNE_INTERVAL", time.Hour),
		MemoryRetain:     envDuration("QITS_OBSERVABILITY_MEMORY_RETENTION", 35*24*time.Hour),
		MemoryFrom:       envOr("QITS_OBSERVABILITY_MEMORY_FROM", "nodes-control"),

		RulesFlushEvery:       envDuration("QITS_OBSERVABILITY_RULES_FLUSH_INTERVAL", 10*time.Second),
		RulesEvaluateEvery:    envDuration("QITS_OBSERVABILITY_RULES_EVALUATE_INTERVAL", 30*time.Second),
		RulesPurgeEvery:       envDuration("QITS_OBSERVABILITY_RULES_PURGE_INTERVAL", 5*time.Minute),
		RulesIssueEvery:       envDuration("QITS_OBSERVABILITY_RULES_ISSUE_INTERVAL", 30*time.Second),
		RulesMaxPending:       envInt("QITS_OBSERVABILITY_RULES_MAX_PENDING", 10000),
		RulesTransitionRetain: envDuration("QITS_OBSERVABILITY_RULES_TRANSITION_RETENTION", 30*24*time.Hour),

		GithostEnabled:  envBool("QITS_OBSERVABILITY_GITHOST_ENABLED", true),
		GithostURL:      githostURL,
		GithostTimeout:  envDuration("QITS_OBSERVABILITY_GITHOST_TIMEOUT", 10*time.Second),
		ProjectsEnabled: envBool("QITS_OBSERVABILITY_PROJECTS_ENABLED", projectsURL != ""),
		ProjectsURL:     projectsURL,
		ProjectsTimeout: envDuration("QITS_OBSERVABILITY_PROJECTS_TIMEOUT", 5*time.Second),
		NodesURL:        nodesURL,
		NodesTimeout:    envDuration("QITS_OBSERVABILITY_NODES_TIMEOUT", 5*time.Second),
		BoardURL:        boardURL,

		Ingress: IngressConfig{
			TLS:  envBool("QITS_INGRESS_TLS_ENABLED", true),
			Gate: envBool("QITS_INGRESS_AUTH_ENABLED", true),
			CORS: envBool("QITS_INGRESS_CORS_ENABLED", true),
		},
	}
	return cfg, nil
}

// MaxBytesPerSource reports the total per-source byte quota (3 kinds * RingKindQuotaBytes).
func (c Config) MaxBytesPerSource() int64 {
	return c.RingKindQuotaBytes * 3
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func envInt(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func envInt64(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func envDuration(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// parseOverrides parses "source1=12000,source2=3000" into a map.
func parseOverrides(raw string) map[string]int {
	out := map[string]int{}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if k != "" && err == nil && n > 0 {
			out[k] = n
		}
	}
	return out
}
