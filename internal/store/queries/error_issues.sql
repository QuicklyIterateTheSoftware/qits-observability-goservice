-- name: GetErrorIssueForUpdate :one
SELECT * FROM error_issue
WHERE fingerprint = $1
FOR UPDATE;

-- name: GetErrorIssue :one
SELECT * FROM error_issue
WHERE fingerprint = $1;

-- name: InsertErrorIssue :exec
INSERT INTO error_issue (
  fingerprint, state, service_name, exception_type, location, message,
  sample_message, sample_stacktrace, sample_trace_id,
  first_seen, last_seen, first_version, last_version,
  occurrences, regressions, regressed_at, dismissed_at, dismissed_by, row_version
) VALUES (
  $1, $2, $3, $4, $5, $6,
  $7, $8, $9,
  $10, $11, $12, $13,
  $14, $15, $16, $17, $18, 0
);

-- name: UpdateErrorIssue :exec
UPDATE error_issue
SET state = $2,
    sample_message = $3,
    sample_stacktrace = $4,
    sample_trace_id = $5,
    first_seen = $6,
    last_seen = $7,
    first_version = $8,
    last_version = $9,
    occurrences = $10,
    regressions = $11,
    regressed_at = $12,
    dismissed_at = $13,
    dismissed_by = $14,
    row_version = row_version + 1
WHERE fingerprint = $1;

-- name: UpsertErrorIssueHour :exec
INSERT INTO error_issue_hour (fingerprint, hour, count)
VALUES ($1, $2, $3)
ON CONFLICT (fingerprint, hour)
DO UPDATE SET count = error_issue_hour.count + EXCLUDED.count;

-- name: ListErrorIssues :many
SELECT * FROM error_issue
WHERE (sqlc.narg('state')::varchar IS NULL OR state = sqlc.narg('state'))
  AND (sqlc.narg('service_name')::text IS NULL OR service_name = sqlc.narg('service_name'))
ORDER BY last_seen DESC, fingerprint ASC
LIMIT $1;

-- name: CountErrorIssues :one
SELECT count(*) FROM error_issue
WHERE (sqlc.narg('state')::varchar IS NULL OR state = sqlc.narg('state'))
  AND (sqlc.narg('service_name')::text IS NULL OR service_name = sqlc.narg('service_name'));

-- name: ListErrorIssueHours :many
SELECT fingerprint, hour, count
FROM error_issue_hour
WHERE fingerprint = $1 AND hour >= $2 AND count > 0
ORDER BY hour ASC;

-- name: PurgeErrorIssueHoursBefore :execrows
DELETE FROM error_issue_hour
WHERE hour < $1;
