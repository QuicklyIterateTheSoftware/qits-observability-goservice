-- name: ListRingStates :many
SELECT * FROM telemetry_ring_state
ORDER BY source ASC, kind ASC;

-- name: ListSources :many
SELECT DISTINCT source, project_id FROM telemetry_ring_state
ORDER BY source ASC;

-- name: GetRingStateForUpdate :one
SELECT * FROM telemetry_ring_state
WHERE source = $1 AND kind = $2
FOR UPDATE;

-- name: UpsertRingState :exec
INSERT INTO telemetry_ring_state (
  source, kind, partition_key, current_segment, current_segment_bytes,
  segment_bytes, segment_counts, total_bytes, evicted_count,
  dropped_series_count, shed_count, is_workspace, last_seen_at, created_at
) VALUES (
  $1, $2, $3, $4, $5,
  $6, $7, $8, $9,
  $10, $11, $12, $13, $14
)
ON CONFLICT (source, kind) DO UPDATE SET
  current_segment = EXCLUDED.current_segment,
  current_segment_bytes = EXCLUDED.current_segment_bytes,
  segment_bytes = EXCLUDED.segment_bytes,
  segment_counts = EXCLUDED.segment_counts,
  total_bytes = EXCLUDED.total_bytes,
  evicted_count = EXCLUDED.evicted_count,
  dropped_series_count = EXCLUDED.dropped_series_count,
  shed_count = EXCLUDED.shed_count,
  last_seen_at = EXCLUDED.last_seen_at;

-- name: AddRingShedCount :exec
UPDATE telemetry_ring_state
SET shed_count = shed_count + $3,
    last_seen_at = GREATEST(last_seen_at, $4)
WHERE source = $1 AND kind = $2;

-- name: AddRingDroppedSeriesCount :exec
UPDATE telemetry_ring_state
SET dropped_series_count = dropped_series_count + $3,
    last_seen_at = GREATEST(last_seen_at, $4)
WHERE source = $1 AND kind = $2;

-- name: ListIdleWorkspaceSources :many
SELECT source, partition_key, MAX(last_seen_at)::timestamptz AS last_seen_at
FROM telemetry_ring_state
WHERE is_workspace = true
GROUP BY source, partition_key
HAVING MAX(last_seen_at) < $1
ORDER BY MAX(last_seen_at) ASC;

-- name: ListSourcesByEvictionPriority :many
SELECT source, partition_key, bool_or(is_workspace)::boolean AS is_workspace, MAX(last_seen_at)::timestamptz AS last_seen_at
FROM telemetry_ring_state
GROUP BY source, partition_key
ORDER BY bool_or(is_workspace) DESC, MAX(last_seen_at) ASC;

-- name: DeleteRingStateBySource :exec
DELETE FROM telemetry_ring_state
WHERE source = $1;

-- name: ListSpansBySource :many
SELECT source, segment, seq, trace_id, span_id, parent_span_id,
       service_name, scope_name, name, kind,
       start_epoch_nanos, end_epoch_nanos, duration_ms,
       status, status_message, has_exception,
       attributes, events, resource_attributes, received_at_millis, size_bytes
FROM telemetry_spans
WHERE source = $1
ORDER BY seq ASC;

-- name: ListSpansByTrace :many
SELECT source, segment, seq, trace_id, span_id, parent_span_id,
       service_name, scope_name, name, kind,
       start_epoch_nanos, end_epoch_nanos, duration_ms,
       status, status_message, has_exception,
       attributes, events, resource_attributes, received_at_millis, size_bytes
FROM telemetry_spans
WHERE source = $1 AND trace_id = $2
ORDER BY start_epoch_nanos ASC, seq ASC;

-- name: ListLogsBySource :many
SELECT source, segment, seq, epoch_nanos, severity_number, severity_text,
       body, trace_id, span_id, service_name, fingerprint,
       attributes, resource_attributes, received_at_millis, size_bytes
FROM telemetry_logs
WHERE source = $1
ORDER BY seq ASC;

-- name: ListLogsBySources :many
SELECT source, segment, seq, epoch_nanos, severity_number, severity_text,
       body, trace_id, span_id, service_name, fingerprint,
       attributes, resource_attributes, received_at_millis, size_bytes
FROM telemetry_logs
WHERE source = ANY(sqlc.arg('sources')::text[])
ORDER BY epoch_nanos ASC, seq ASC;

-- name: ListLatestMetricsBySource :many
SELECT DISTINCT ON (series_key)
       source, segment, seq, series_key, name, description, unit,
       metric_type, temporality, value, epoch_nanos, service_name,
       attributes, resource_attributes, histogram, received_at_millis, size_bytes
FROM telemetry_metrics
WHERE source = $1
ORDER BY series_key ASC, seq DESC;

-- name: ListMetricHistoryBySourceAndName :many
SELECT source, segment, seq, series_key, name, description, unit,
       metric_type, temporality, value, epoch_nanos, service_name,
       attributes, resource_attributes, histogram, received_at_millis, size_bytes
FROM telemetry_metrics
WHERE source = $1 AND name = $2
ORDER BY seq ASC;

-- name: ListSourceSpanStats :many
SELECT source, service_name, COUNT(*)::int AS cnt,
       MIN(received_at_millis)::bigint AS oldest_ms,
       MAX(received_at_millis)::bigint AS newest_ms
FROM telemetry_spans
GROUP BY source, service_name;

-- name: ListSourceLogStats :many
SELECT source, service_name, COUNT(*)::int AS cnt,
       MIN(received_at_millis)::bigint AS oldest_ms,
       MAX(received_at_millis)::bigint AS newest_ms
FROM telemetry_logs
GROUP BY source, service_name;

-- name: ListSourceMetricStats :many
SELECT source, service_name, COUNT(DISTINCT series_key)::int AS cnt,
       MIN(received_at_millis)::bigint AS oldest_ms,
       MAX(received_at_millis)::bigint AS newest_ms
FROM telemetry_metrics
GROUP BY source, service_name;

-- name: ListMetricSeriesBySource :many
SELECT series_key, name, MAX(received_at_millis)::bigint AS last_received_millis
FROM telemetry_metrics
WHERE source = $1
GROUP BY series_key, name;

-- name: ListMetricDeclarationsBySource :many
SELECT name, metadata
FROM telemetry_metric_declarations
WHERE source = $1
ORDER BY name ASC;

-- name: UpsertMetricDeclaration :exec
INSERT INTO telemetry_metric_declarations (source, name, metadata, updated_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (source, name) DO UPDATE
SET metadata = EXCLUDED.metadata, updated_at = EXCLUDED.updated_at;

-- name: DeleteMetricDeclaration :exec
DELETE FROM telemetry_metric_declarations
WHERE source = $1 AND name = $2;

-- name: DeleteMetricDeclarationsBySource :exec
DELETE FROM telemetry_metric_declarations
WHERE source = $1;

-- name: ListDeclaredMetricSeries :many
SELECT d.source, d.name, d.metadata,
       COALESCE(m.series_key, '')::text AS series_key,
       COALESCE(MAX(m.received_at_millis), 0)::bigint AS last_received_millis
FROM telemetry_metric_declarations d
LEFT JOIN telemetry_metrics m ON m.source = d.source AND m.name = d.name
GROUP BY d.source, d.name, d.metadata, m.series_key
ORDER BY d.source ASC, d.name ASC;

-- name: DeleteMetricDeclarationsWithoutPoints :exec
DELETE FROM telemetry_metric_declarations d
WHERE d.source = $1
  AND NOT EXISTS (
    SELECT 1 FROM telemetry_metrics m
    WHERE m.source = d.source AND m.name = d.name
  );
