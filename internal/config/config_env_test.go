package config

import (
	"reflect"
	"testing"
	"time"
)

// clearEnv blanks every variable Load reads so a test sees the defaults.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"QITS_DOMAIN", "QITS_ENVIRONMENT", "QITS_ADDR", "QITS_TLS_ADDR", "QITS_DB_RETRY_DEADLINE",
		"QITS_OBSERVABILITY_GITHOST_URL", "QITS_OBSERVABILITY_PROJECTS_URL", "QITS_OBSERVABILITY_SYSTEM_URL", "QITS_OBSERVABILITY_BOARD_URL",
		"QITS_OBSERVABILITY_SOURCEMAPS_BASE_URL", "QITS_OBSERVABILITY_SOURCEMAPS_ENABLED",
		"QITS_OBSERVABILITY_RING_KIND_QUOTA_BYTES", "QITS_TELEMETRY_MAX_BYTES_PER_SOURCE",
		"QITS_OBSERVABILITY_MAX_BODY_BYTES", "OTEL_EXPORTER_OTLP_ENDPOINT",
		"QITS_OBSERVABILITY_RING_SEGMENTS", "QITS_OBSERVABILITY_SHED_OVERRIDES",
		"QITS_OBSERVABILITY_ERROR_ISSUES_IN_APP_PREFIXES", "QITS_OBSERVABILITY_ERROR_ISSUES_FLUSH_INTERVAL",
		"QITS_OBSERVABILITY_PROJECTS_ENABLED", "QITS_OBSERVABILITY_SYSTEM_ENABLED", "QITS_OBSERVABILITY_SYSTEM_TIMEOUT", "QITS_OBSERVABILITY_GITHOST_ENABLED",
		"QITS_INGRESS_TLS_ENABLED", "QITS_INGRESS_AUTH_ENABLED", "QITS_INGRESS_CORS_ENABLED",
		"QITS_OBSERVABILITY_WORKSPACE_INGEST",
	} {
		t.Setenv(k, "")
	}
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8080" || cfg.TLSAddr != ":443" || cfg.Environment != "dev" {
		t.Fatalf("addresses/env: %+v", cfg)
	}
	if cfg.DBRetryDeadline != 15*time.Second || cfg.MaxBodyBytes != 64*1024*1024 {
		t.Fatalf("deadline/body: %v %d", cfg.DBRetryDeadline, cfg.MaxBodyBytes)
	}
	if cfg.RingKindQuotaBytes != 5*1024*1024 || cfg.MaxBytesPerSource() != 15*1024*1024 {
		t.Fatalf("quota: %d / %d", cfg.RingKindQuotaBytes, cfg.MaxBytesPerSource())
	}
	if cfg.ProjectsURL != "" || cfg.ProjectsEnabled || cfg.SystemURL != "" || cfg.SystemEnabled || cfg.SystemTimeout != 5*time.Second || cfg.BoardURL != "" || cfg.SourceMapsBaseURL != "" || cfg.SourceMapsEnabled {
		t.Fatalf("no domain must leave peers unset: %+v", cfg)
	}
	if !reflect.DeepEqual(cfg.InAppPrefixes, []string{"eu.wohlben.qits."}) {
		t.Fatalf("in-app prefixes: %v", cfg.InAppPrefixes)
	}
	if !cfg.WorkspaceIngest {
		t.Fatal("workspaces must be able to send unless switched off")
	}
	if len(cfg.ShedOverrides) != 0 {
		t.Fatalf("overrides: %v", cfg.ShedOverrides)
	}
	if !cfg.Ingress.TLS || !cfg.Ingress.Gate || !cfg.Ingress.CORS || !cfg.GithostEnabled {
		t.Fatalf("toggles default on: %+v", cfg)
	}
}

func TestLoadDomainDerivesPeers(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_DOMAIN", "example.test")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ProjectsURL != "https://projects.qits.example.test/projects/api" || !cfg.ProjectsEnabled {
		t.Fatalf("projects: %q %v", cfg.ProjectsURL, cfg.ProjectsEnabled)
	}
	if cfg.SystemURL != "https://system.qits.example.test/system/api" || !cfg.SystemEnabled {
		t.Fatalf("system: %q %v", cfg.SystemURL, cfg.SystemEnabled)
	}
	if cfg.BoardURL != "https://qits.example.test" {
		t.Fatalf("board: %q", cfg.BoardURL)
	}
	if cfg.SourceMapsBaseURL != "https://docs.qits.example.test/docs" || !cfg.SourceMapsEnabled {
		t.Fatalf("sourcemaps: %q %v", cfg.SourceMapsBaseURL, cfg.SourceMapsEnabled)
	}
}

func TestLoadOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_OBSERVABILITY_BOARD_URL", " https://board.example/ ")
	t.Setenv("QITS_OBSERVABILITY_PROJECTS_URL", "http://p:1/projects/api/")
	t.Setenv("QITS_OBSERVABILITY_SYSTEM_URL", "http://s:2/system/api/")
	t.Setenv("QITS_OBSERVABILITY_SYSTEM_TIMEOUT", "3s")
	t.Setenv("QITS_TELEMETRY_MAX_BYTES_PER_SOURCE", "300")
	t.Setenv("QITS_OBSERVABILITY_RING_SEGMENTS", "4")
	t.Setenv("QITS_OBSERVABILITY_MAX_BODY_BYTES", "1024")
	t.Setenv("QITS_DB_RETRY_DEADLINE", "2s")
	t.Setenv("QITS_OBSERVABILITY_SOURCEMAPS_ENABLED", "false")
	t.Setenv("QITS_INGRESS_AUTH_ENABLED", "0")
	t.Setenv("QITS_OBSERVABILITY_WORKSPACE_INGEST", "false")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel:4318/")
	t.Setenv("QITS_OBSERVABILITY_ERROR_ISSUES_IN_APP_PREFIXES", " a. , ,b. ")
	t.Setenv("QITS_OBSERVABILITY_SHED_OVERRIDES", "ws-1=12000, bad, =5, ws-2=x, ws-3=0, ws-4 = 30 ,")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BoardURL != "https://board.example" || cfg.ProjectsURL != "http://p:1/projects/api" ||
		cfg.SystemURL != "http://s:2/system/api" || cfg.SystemTimeout != 3*time.Second {
		t.Fatalf("urls/timeouts: %q %q %q %v", cfg.BoardURL, cfg.ProjectsURL, cfg.SystemURL, cfg.SystemTimeout)
	}
	if cfg.RingKindQuotaBytes != 100 || cfg.RingSegmentCount != 4 || cfg.MaxBodyBytes != 1024 {
		t.Fatalf("numbers: %+v", cfg)
	}
	if cfg.DBRetryDeadline != 2*time.Second || cfg.SourceMapsEnabled || cfg.Ingress.Gate || cfg.WorkspaceIngest {
		t.Fatalf("deadline/toggles: %+v", cfg)
	}
	if cfg.OtlpForwardURL != "http://otel:4318" {
		t.Fatalf("otlp: %q", cfg.OtlpForwardURL)
	}
	if !reflect.DeepEqual(cfg.InAppPrefixes, []string{"a.", "b."}) {
		t.Fatalf("prefixes: %v", cfg.InAppPrefixes)
	}
	if !reflect.DeepEqual(cfg.ShedOverrides, map[string]int{"ws-1": 12000, "ws-4": 30}) {
		t.Fatalf("overrides: %v", cfg.ShedOverrides)
	}
}

// Unparseable values fall back to the default rather than failing Load.
func TestLoadMalformedValuesFallBackToDefaults(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_TELEMETRY_MAX_BYTES_PER_SOURCE", "lots")
	t.Setenv("QITS_OBSERVABILITY_RING_KIND_QUOTA_BYTES", "big")
	t.Setenv("QITS_OBSERVABILITY_RING_SEGMENTS", "ten")
	t.Setenv("QITS_DB_RETRY_DEADLINE", "soon")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "maybe")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RingKindQuotaBytes != 5*1024*1024 || cfg.RingSegmentCount != 10 ||
		cfg.DBRetryDeadline != 15*time.Second || !cfg.Ingress.TLS {
		t.Fatalf("malformed values must default: %+v", cfg)
	}

	t.Setenv("QITS_TELEMETRY_MAX_BYTES_PER_SOURCE", "-3")
	t.Setenv("QITS_OBSERVABILITY_RING_KIND_QUOTA_BYTES", "42")
	cfg, _ = Load()
	if cfg.RingKindQuotaBytes != 42 {
		t.Fatalf("a non-positive per-source quota must not override the kind quota: %d", cfg.RingKindQuotaBytes)
	}
}
