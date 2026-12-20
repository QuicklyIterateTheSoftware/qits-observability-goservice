-- name: UpsertMemoryDay :exec
-- Folds one accumulated reading into its day: the peak and the counters only
-- grow, the limit is the one last seen, the first sighting only moves earlier.
INSERT INTO memory_daily (
  service_name, version, container_id, day,
  peak_bytes, limit_bytes, limit_at, oom_kills, limit_hits, oom_events, updated_at,
  ws_peak_bytes, first_seen
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13
)
ON CONFLICT (service_name, version, container_id, day) DO UPDATE SET
  peak_bytes  = GREATEST(memory_daily.peak_bytes, EXCLUDED.peak_bytes),
  limit_bytes = CASE WHEN EXCLUDED.limit_bytes IS NOT NULL
                      AND (memory_daily.limit_at IS NULL OR EXCLUDED.limit_at >= memory_daily.limit_at)
                     THEN EXCLUDED.limit_bytes ELSE memory_daily.limit_bytes END,
  limit_at    = CASE WHEN EXCLUDED.limit_bytes IS NOT NULL
                      AND (memory_daily.limit_at IS NULL OR EXCLUDED.limit_at >= memory_daily.limit_at)
                     THEN EXCLUDED.limit_at ELSE memory_daily.limit_at END,
  oom_kills   = GREATEST(memory_daily.oom_kills, EXCLUDED.oom_kills),
  limit_hits  = GREATEST(memory_daily.limit_hits, EXCLUDED.limit_hits),
  oom_events  = GREATEST(memory_daily.oom_events, EXCLUDED.oom_events),
  ws_peak_bytes = GREATEST(memory_daily.ws_peak_bytes, EXCLUDED.ws_peak_bytes),
  first_seen  = LEAST(memory_daily.first_seen, EXCLUDED.first_seen),
  updated_at  = EXCLUDED.updated_at;

-- name: ListMemoryDaysSince :many
SELECT * FROM memory_daily
WHERE day >= sqlc.arg(since)::date
  AND (sqlc.narg(service)::text IS NULL OR service_name = sqlc.narg(service)::text)
ORDER BY service_name, container_id, day;

-- name: DeleteMemoryDaysBefore :execrows
DELETE FROM memory_daily WHERE day < sqlc.arg(before)::date;

-- name: ClearMemoryDays :exec
DELETE FROM memory_daily;
