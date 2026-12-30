-- name: UpsertContainerUsage :batchexec
-- The newest reading replaces the figures, an older one changes nothing. A peak
-- and a counter only grow. A closing record may know nothing but a kill: what
-- was read before it stays. A container that lost its reference keeps the owner
-- it had.
INSERT INTO container_usage (
  container_id, owner_kind, owner_id, node, name, version, running, first_seen, seen_at,
  usage_bytes, anon_bytes, file_bytes, in_use_bytes, limit_bytes, peak_bytes, anon_peak_bytes, in_use_peak_bytes,
  oom_kills, limit_hits, oom_events, cpu_seconds, disk_read_bytes, disk_write_bytes
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22
)
ON CONFLICT (container_id) DO UPDATE SET
  owner_kind = CASE WHEN EXCLUDED.owner_kind IN ('other', 'unknown') AND container_usage.owner_kind <> 'unknown' THEN container_usage.owner_kind ELSE EXCLUDED.owner_kind END,
  owner_id   = CASE WHEN EXCLUDED.owner_kind IN ('other', 'unknown') AND container_usage.owner_kind <> 'unknown' THEN container_usage.owner_id ELSE EXCLUDED.owner_id END,
  node = EXCLUDED.node, name = EXCLUDED.name, version = EXCLUDED.version, running = EXCLUDED.running, seen_at = EXCLUDED.seen_at,
  usage_bytes  = COALESCE(EXCLUDED.usage_bytes, container_usage.usage_bytes),
  anon_bytes   = COALESCE(EXCLUDED.anon_bytes, container_usage.anon_bytes),
  file_bytes   = COALESCE(EXCLUDED.file_bytes, container_usage.file_bytes),
  in_use_bytes = COALESCE(EXCLUDED.in_use_bytes, container_usage.in_use_bytes),
  limit_bytes  = CASE WHEN EXCLUDED.usage_bytes IS NULL THEN container_usage.limit_bytes ELSE EXCLUDED.limit_bytes END,
  peak_bytes        = GREATEST(container_usage.peak_bytes, EXCLUDED.peak_bytes),
  anon_peak_bytes   = GREATEST(container_usage.anon_peak_bytes, EXCLUDED.anon_peak_bytes),
  in_use_peak_bytes = GREATEST(container_usage.in_use_peak_bytes, EXCLUDED.in_use_peak_bytes),
  oom_kills  = GREATEST(container_usage.oom_kills, EXCLUDED.oom_kills),
  limit_hits = GREATEST(container_usage.limit_hits, EXCLUDED.limit_hits),
  oom_events = GREATEST(container_usage.oom_events, EXCLUDED.oom_events),
  cpu_cores = CASE WHEN EXCLUDED.cpu_seconds >= container_usage.cpu_seconds AND EXCLUDED.seen_at > container_usage.seen_at
    THEN (EXCLUDED.cpu_seconds - container_usage.cpu_seconds) / EXTRACT(EPOCH FROM EXCLUDED.seen_at - container_usage.seen_at)::double precision END,
  cpu_seconds      = COALESCE(EXCLUDED.cpu_seconds, container_usage.cpu_seconds),
  disk_read_bytes  = COALESCE(EXCLUDED.disk_read_bytes, container_usage.disk_read_bytes),
  disk_write_bytes = COALESCE(EXCLUDED.disk_write_bytes, container_usage.disk_write_bytes)
WHERE EXCLUDED.seen_at > container_usage.seen_at OR EXCLUDED.running IS DISTINCT FROM container_usage.running AND EXCLUDED.seen_at = container_usage.seen_at;

-- name: UpsertNodeUsage :batchexec
INSERT INTO node_usage (node, seen_at, cores, cpu_seconds, memory_total_bytes, memory_used_bytes, disk_read_bytes, disk_write_bytes)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (node) DO UPDATE SET
  seen_at = EXCLUDED.seen_at, cores = EXCLUDED.cores,
  cpu_cores = CASE WHEN EXCLUDED.cpu_seconds >= node_usage.cpu_seconds
    THEN (EXCLUDED.cpu_seconds - node_usage.cpu_seconds) / EXTRACT(EPOCH FROM EXCLUDED.seen_at - node_usage.seen_at)::double precision END,
  cpu_seconds = EXCLUDED.cpu_seconds, memory_total_bytes = EXCLUDED.memory_total_bytes, memory_used_bytes = EXCLUDED.memory_used_bytes,
  disk_read_bytes = EXCLUDED.disk_read_bytes, disk_write_bytes = EXCLUDED.disk_write_bytes
WHERE EXCLUDED.seen_at > node_usage.seen_at;

-- name: ListContainerUsage :many
SELECT * FROM container_usage
WHERE (sqlc.narg(kind)::text IS NULL OR owner_kind = sqlc.narg(kind)::text)
  AND (sqlc.narg(id)::text IS NULL OR owner_id = sqlc.narg(id)::text)
  AND (sqlc.arg(all_kinds)::boolean OR owner_kind = 'deployment')
ORDER BY owner_kind, owner_id, running DESC, name, container_id;

-- name: ListNodeUsage :many
SELECT * FROM node_usage ORDER BY node;

-- name: DeleteContainerUsageBefore :execrows
DELETE FROM container_usage WHERE seen_at < $1;

-- name: DeleteNodeUsageBefore :execrows
DELETE FROM node_usage WHERE seen_at < $1;

-- name: ClearUsage :exec
WITH nodes AS (DELETE FROM node_usage) DELETE FROM container_usage;

-- name: CompareUsage :one
-- The deployments' containers as both samplers have them, of the last day:
-- memory_daily has qits-system's as long as it is the one chosen for it.
-- first_seen keeps out a peak that only the other one can have seen.
WITH theirs AS (
  SELECT container_id, max(peak_bytes) AS peak, max(ws_peak_bytes) AS anon, max(oom_kills) AS kills, min(first_seen) AS first_seen,
         (array_agg(limit_bytes ORDER BY day DESC))[1] AS limit_bytes
  FROM memory_daily WHERE day >= sqlc.arg(since)::date GROUP BY container_id
)
SELECT count(o.container_id) AS both,
       count(*) FILTER (WHERE o.container_id IS NULL) AS only_there,
       count(*) FILTER (WHERE abs(o.peak_bytes - t.peak) > greatest(1048576, t.peak / 50)) AS peak_differs,
       count(*) FILTER (WHERE o.first_seen <= t.first_seen AND o.anon_peak_bytes < t.anon - greatest(1048576, t.anon / 50)) AS anon_lower,
       count(o.container_id) FILTER (WHERE o.limit_bytes IS DISTINCT FROM t.limit_bytes) AS limit_differs,
       count(*) FILTER (WHERE o.oom_kills <> t.kills) AS kills_differ
FROM theirs t LEFT JOIN container_usage o USING (container_id);
