-- Per-metric declarations a sender makes in the OTLP Metric.metadata field
-- (qits-4268). Only `qits.*` keys are kept. The newest declaration of a metric
-- wins: a row is replaced when a sender declares something new, and removed
-- when a sender stops declaring anything.
--
-- The ring reads `qits.series-limit` (this metric's own series cap per source)
-- and `qits.series-ttl` (a series with no new point within that time is
-- removed). The read APIs return every key, so a client can draw by keys such
-- as `qits.chart`. Rows go with their source's partitions (DropSource).

CREATE TABLE telemetry_metric_declarations (
  source     text        NOT NULL,
  name       text        NOT NULL,          -- the metric name
  metadata   jsonb       NOT NULL,          -- qits.* key -> value, never empty
  updated_at timestamptz NOT NULL,
  PRIMARY KEY (source, name)
);
