-- Initial schema for qits-observability-goservice (qits-4041):
--   1. Durable error issues and hourly occurrence counts (epic qits-2538)
--   2. Metric rules, release sources, state transitions, and persisted rule points (qits-3215)
--   3. Quota-driven declarative Postgres partition ring buffer for spans, logs, and metrics

-- ---------------------------------------------------------------------------
-- Error issues
-- ---------------------------------------------------------------------------

CREATE TABLE error_issue (
  fingerprint        varchar(32) PRIMARY KEY,
  state              varchar(16) NOT NULL,          -- OPEN | DISMISSED
  service_name       text        NOT NULL,
  exception_type     text,
  location           text,
  message            text        NOT NULL,          -- normalised body, <= 200 chars
  sample_message     text,                          -- raw body of newest occurrence, <= 1000 chars
  sample_stacktrace  text,                          -- newest exception.stacktrace, <= 16384 chars
  sample_trace_id    varchar(32),                   -- newest non-empty traceId
  first_seen         timestamptz NOT NULL,
  last_seen          timestamptz NOT NULL,
  first_version      text,
  last_version       text,
  occurrences        bigint      NOT NULL,
  regressions        integer     NOT NULL DEFAULT 0,
  regressed_at       timestamptz,
  dismissed_at       timestamptz,
  dismissed_by       text,
  row_version        bigint      NOT NULL DEFAULT 0
);

CREATE INDEX error_issue_state_last_seen ON error_issue (state, last_seen DESC);

CREATE TABLE error_issue_hour (
  fingerprint varchar(32) NOT NULL REFERENCES error_issue ON DELETE CASCADE,
  hour        timestamptz NOT NULL,                 -- truncated to UTC hour
  count       bigint      NOT NULL,
  PRIMARY KEY (fingerprint, hour)
);

-- ---------------------------------------------------------------------------
-- Metric rules
-- ---------------------------------------------------------------------------

CREATE TABLE metric_rule_source (
  repository_id        text        PRIMARY KEY,
  project_id           text        NOT NULL,
  repo_name            text        NOT NULL,
  version              text        NOT NULL,
  commit_sha           text,
  application          text,
  application_declared boolean     NOT NULL,
  deploys              boolean     NOT NULL,
  loaded_at            timestamptz NOT NULL
);

CREATE TABLE metric_rule (
  repository_id  text             NOT NULL REFERENCES metric_rule_source ON DELETE CASCADE,
  rule_id        text             NOT NULL,
  project_id     text             NOT NULL,
  repo_name      text             NOT NULL,
  application    text,
  version        text             NOT NULL,
  commit_sha     text,
  definition     jsonb            NOT NULL,
  error          text,
  note           text,
  state          varchar(16)      NOT NULL,         -- OK | WARN | CRIT | NO_DATA | INVALID
  state_since    timestamptz      NOT NULL,
  last_value     double precision,
  warming_up     boolean          NOT NULL DEFAULT false,
  covered_from   timestamptz,
  open_issue     text,
  updated_at     timestamptz      NOT NULL,
  PRIMARY KEY (repository_id, rule_id)
);

CREATE INDEX metric_rule_state ON metric_rule (state, state_since DESC);

CREATE TABLE metric_rule_transition (
  repository_id text             NOT NULL,
  rule_id       text             NOT NULL,
  at            timestamptz      NOT NULL,
  from_state    varchar(16),
  to_state      varchar(16)      NOT NULL,
  value         double precision,
  PRIMARY KEY (repository_id, rule_id, at),
  FOREIGN KEY (repository_id, rule_id) REFERENCES metric_rule ON DELETE CASCADE
);

CREATE TABLE metric_rule_point (
  source_key   text             NOT NULL,
  series_key   text             NOT NULL,
  observed_at  timestamptz      NOT NULL,
  metric       text             NOT NULL,
  attributes   jsonb            NOT NULL,
  metric_type  varchar(32)      NOT NULL,
  temporality  varchar(16),
  value        double precision,
  histogram    jsonb,
  PRIMARY KEY (source_key, series_key, observed_at)
);

CREATE INDEX metric_rule_point_read ON metric_rule_point (source_key, metric, observed_at);
CREATE INDEX metric_rule_point_age ON metric_rule_point (observed_at);

-- ---------------------------------------------------------------------------
-- Quota-driven declarative Postgres partition ring buffer
-- ---------------------------------------------------------------------------

-- Control state persisted per (source, kind) so restarts resume each ring seamlessly.
-- Rotation advances current_segment = (current_segment + 1) % segment_count and
-- TRUNCATEs the target leaf partition without any row-wise DELETE or DDL churn.
CREATE TABLE telemetry_ring_state (
  source                text        NOT NULL,
  kind                  varchar(16) NOT NULL,       -- spans | logs | metrics
  partition_key         text        NOT NULL,       -- deterministic s_<sha256[:20]> suffix
  current_segment       smallint    NOT NULL DEFAULT 0,
  current_segment_bytes bigint      NOT NULL DEFAULT 0,
  segment_bytes         bigint[]    NOT NULL,
  segment_counts        bigint[]    NOT NULL,
  total_bytes           bigint      NOT NULL DEFAULT 0,
  evicted_count         bigint      NOT NULL DEFAULT 0,
  dropped_series_count  bigint      NOT NULL DEFAULT 0,
  shed_count            bigint      NOT NULL DEFAULT 0,
  is_workspace          boolean     NOT NULL DEFAULT false,
  last_seen_at          timestamptz NOT NULL,
  created_at            timestamptz NOT NULL,
  PRIMARY KEY (source, kind)
);

CREATE INDEX telemetry_ring_state_workspace_seen ON telemetry_ring_state (is_workspace, last_seen_at);

CREATE TABLE telemetry_spans (
  source              text        NOT NULL,
  segment             smallint    NOT NULL,
  seq                 bigint      GENERATED ALWAYS AS IDENTITY,
  trace_id            text        NOT NULL,
  span_id             text        NOT NULL,
  parent_span_id      text        NOT NULL,
  service_name        text        NOT NULL,
  scope_name          text        NOT NULL,
  name                text        NOT NULL,
  kind                text        NOT NULL,
  start_epoch_nanos   bigint      NOT NULL,
  end_epoch_nanos     bigint      NOT NULL,
  duration_ms         bigint      NOT NULL,
  status              text        NOT NULL,
  status_message      text        NOT NULL,
  has_exception       boolean     NOT NULL,
  attributes          jsonb       NOT NULL,
  events              jsonb       NOT NULL,
  resource_attributes jsonb       NOT NULL,
  received_at_millis  bigint      NOT NULL,
  size_bytes          integer     NOT NULL
) PARTITION BY LIST (source);

CREATE INDEX telemetry_spans_source_trace ON telemetry_spans (source, trace_id);
CREATE INDEX telemetry_spans_source_received ON telemetry_spans (source, received_at_millis DESC);
CREATE INDEX telemetry_spans_source_duration ON telemetry_spans (source, duration_ms DESC);

CREATE TABLE telemetry_logs (
  source              text        NOT NULL,
  segment             smallint    NOT NULL,
  seq                 bigint      GENERATED ALWAYS AS IDENTITY,
  epoch_nanos         bigint      NOT NULL,
  severity_number     integer     NOT NULL,
  severity_text       text        NOT NULL,
  body                text        NOT NULL,
  trace_id            text        NOT NULL,
  span_id             text        NOT NULL,
  service_name        text        NOT NULL,
  fingerprint         text,
  attributes          jsonb       NOT NULL,
  resource_attributes jsonb       NOT NULL,
  received_at_millis  bigint      NOT NULL,
  size_bytes          integer     NOT NULL
) PARTITION BY LIST (source);

CREATE INDEX telemetry_logs_source_received ON telemetry_logs (source, received_at_millis DESC);
CREATE INDEX telemetry_logs_epoch ON telemetry_logs (epoch_nanos DESC);
CREATE INDEX telemetry_logs_fingerprint ON telemetry_logs (fingerprint) WHERE fingerprint IS NOT NULL;
CREATE INDEX telemetry_logs_trace ON telemetry_logs (source, trace_id) WHERE trace_id <> '';

CREATE TABLE telemetry_metrics (
  source              text             NOT NULL,
  segment             smallint         NOT NULL,
  seq                 bigint           GENERATED ALWAYS AS IDENTITY,
  series_key          text             NOT NULL,
  name                text             NOT NULL,
  description         text             NOT NULL,
  unit                text             NOT NULL,
  metric_type         text             NOT NULL,
  temporality         text,
  value               double precision NOT NULL,
  epoch_nanos         bigint           NOT NULL,
  service_name        text             NOT NULL,
  attributes          jsonb            NOT NULL,
  resource_attributes jsonb            NOT NULL,
  histogram           jsonb,
  received_at_millis  bigint           NOT NULL,
  size_bytes          integer          NOT NULL
) PARTITION BY LIST (source);

CREATE INDEX telemetry_metrics_source_name ON telemetry_metrics (source, name, series_key, seq DESC);
CREATE INDEX telemetry_metrics_source_series ON telemetry_metrics (source, series_key, seq DESC);
